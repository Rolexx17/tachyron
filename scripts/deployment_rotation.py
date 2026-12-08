# Copyright (c) 2026 Hans Valerie
"""Rotate only managed operator or broker secrets of an owned stopped deployment."""

from __future__ import annotations

import json
import platform
import re
from collections.abc import Iterator
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from secrets import token_urlsafe
from time import monotonic
from typing import TYPE_CHECKING, Any, TypedDict, cast
from uuid import uuid4

from scripts import deployment_ownership as ownership
from scripts.compose_preflight import ROOT, Docker, PreflightError, render, report
from scripts.deployment_config import (
    broker_users,
    grant_service_reads,
    private_root,
    private_subdirectory,
    write_private,
)
from scripts.deployment_permissions import verify_private_root, verify_renewal_access
from scripts.deployment_renewal import (
    credential_hash,
    direct,
    is_fingerprint,
    mount_source,
    present,
)
from scripts.preflight_config import Model, bind, file_bytes
from scripts.preflight_project import rows

if TYPE_CHECKING:
    from scripts.compose_launch import OwnedDeployment

CAPABILITY_FILE = "operator.token"
AUTH = "authorization.conf"
PASSWORDS = {
    "operator": "operator.password",
    "consumer": "consumer.password",
    "producer1": "producer/password",
}
SCOPES: dict[str, tuple[str, ...]] = {
    "operator": (CAPABILITY_FILE,),
    "broker": (*PASSWORDS.values(), AUTH),
}
ACTIONS = {"rotate-operator-token": "operator", "rotate-broker-secrets": "broker"}
VALUE = re.compile(rb"[A-Za-z0-9_-]{43}")
FINGERPRINT = dict[str, str]
Bind = tuple[str, str, Path]


class Intent(TypedDict):
    """Bind a single allowed credential group to the completed ownership receipt."""

    version: int
    operation: str
    scope: str
    before: str
    after: str
    resources: str
    fixed: str
    old: FINGERPRINT
    new: FINGERPRINT


def conflict() -> PreflightError:
    return PreflightError(
        "rotation-conflict",
        "Could not verify the secret transition. Preserve the receipt and private files for inspection.",
    )


def read_intent(record: Path) -> Intent:
    if not present(record):
        raise PreflightError(
            "rotation-missing", "No pending secret rotation was found."
        )
    direct(record, directory=False, error=conflict)
    verify_renewal_access([record], service=False)
    raw: object = json.loads(file_bytes(record, 8192))
    if not isinstance(raw, dict):
        raise conflict()
    data = cast("dict[str, object]", raw)
    scope = data.get("scope")
    operation = data.get("operation")
    if (
        set(data) != Intent.__required_keys__
        or data["version"] != 1
        or not isinstance(scope, str)
        or scope not in SCOPES
        or not isinstance(operation, str)
        or not re.fullmatch(r"[a-f0-9]{32}", operation)
        or data["before"] == data["after"]
        or not all(
            is_fingerprint(data[k]) for k in ("before", "after", "fixed", "resources")
        )
    ):
        raise conflict()
    for name in ("old", "new"):
        generation = data[name]
        if not isinstance(generation, dict):
            raise conflict()
        hashes_by_name = cast("dict[str, object]", generation)
        if set(hashes_by_name) != set(SCOPES[scope]) or not all(
            is_fingerprint(h) for h in hashes_by_name.values()
        ):
            raise conflict()
    intent = cast("Intent", data)
    if any(intent["old"][name] == intent["new"][name] for name in SCOPES[scope]):
        raise conflict()
    return intent


@dataclass(frozen=True)
class Workspace:
    root: Path
    record: Path
    home: Path
    device: int

    @property
    def writing(self) -> Path:
        return self.home / "writing"

    @property
    def candidate(self) -> Path:
        return self.home / "candidate"

    @property
    def swap(self) -> Path:
        return self.home / "swap"

    def verify(self) -> None:
        if not present(self.home):
            return
        direct(self.home, directory=True, device=self.device, error=conflict)
        verify_renewal_access([self.home], service=False)
        if any(
            x.name not in {"writing", "candidate", "swap"} for x in self.home.iterdir()
        ):
            raise conflict()


def authorized_name(name: str) -> str:
    # Keep staging flat, and never interpret a path supplied by the record.
    return name.replace("/", "-")


def stored(folder: Path, names: tuple[str, ...], device: int) -> FINGERPRINT | None:
    """Read only allowlisted, owner-only scratch files."""
    if not present(folder):
        return None
    direct(folder, directory=True, device=device, error=conflict)
    expected = {authorized_name(name): name for name in names}
    files = list(folder.iterdir())
    for file in files:
        if file.name not in expected:
            raise conflict()
        direct(file, directory=False, device=device, error=conflict)
    verify_renewal_access([folder, *files], service=False)
    return {expected[file.name]: credential_hash(file) for file in files}


def remove_generation(folder: Path, names: tuple[str, ...], device: int) -> None:
    files = stored(folder, names, device)
    if files is None:
        return
    for name in files:
        (folder / authorized_name(name)).unlink()
    folder.rmdir()


def remove_swap(paths: Workspace) -> None:
    if present(paths.swap):
        direct(paths.swap, directory=False, device=paths.device, error=conflict)
        verify_renewal_access([paths.swap], service=None)
        paths.swap.unlink()


def producer_files(paths: Workspace) -> list[Path]:
    producer = paths.root / "producer"
    direct(producer, directory=True, device=paths.device, error=conflict)
    if {entry.name for entry in producer.iterdir()} != {"password", "input"}:
        raise conflict()
    direct(producer / "input", directory=False, device=paths.device, error=conflict)
    return [producer, producer / "input"]


def active_files(paths: Workspace, names: tuple[str, ...]) -> FINGERPRINT:
    service_files = producer_files(paths) if "producer/password" in names else []
    for name in names:
        path = paths.root / name
        direct(path, directory=False, device=paths.device, error=conflict)
        if name != AUTH:
            service_files.append(path)
    if service_files:
        verify_renewal_access(service_files, service=True)
    if AUTH in names:
        verify_renewal_access([paths.root / AUTH], service=False)
    return {name: credential_hash(paths.root / name) for name in names}


def broker_config(passwords: dict[str, str]) -> bytes:
    return (
        "authorization: " + json.dumps({"users": broker_users(passwords)}) + "\n"
    ).encode("ascii")


def verify_payloads(payloads: dict[str, bytes], scope: str) -> None:
    if set(payloads) != set(SCOPES[scope]):
        raise conflict()
    secrets = [value for name, value in payloads.items() if name != AUTH]
    if len(set(secrets)) != len(secrets) or any(
        not VALUE.fullmatch(v) for v in secrets
    ):
        raise conflict()
    if scope == "broker":
        expected = broker_config(
            {role: payloads[path].decode("ascii") for role, path in PASSWORDS.items()}
        )
        if payloads[AUTH] != expected:
            raise conflict()


def fresh(paths: Workspace, scope: str, mode: str) -> dict[str, bytes]:
    names = (
        (CAPABILITY_FILE, *PASSWORDS.values())
        if mode == "stream"
        else (CAPABILITY_FILE,)
    )
    active_files(paths, names)
    retired = {file_bytes(paths.root / name) for name in names}
    payloads = {
        name: token_urlsafe(32).encode("ascii")
        for name in SCOPES[scope]
        if name != AUTH
    }
    if retired.intersection(payloads.values()):
        raise conflict()
    if scope == "broker":
        payloads[AUTH] = broker_config(
            {role: payloads[path].decode("ascii") for role, path in PASSWORDS.items()}
        )
    verify_payloads(payloads, scope)
    return payloads


def hashes(payloads: dict[str, bytes]) -> FINGERPRINT:
    return {name: sha256(value).hexdigest() for name, value in payloads.items()}


def fingerprints(
    deployment: OwnedDeployment, replacement: FINGERPRINT
) -> tuple[str, str]:
    names = ownership.private_input_paths(deployment.plan)
    fixed = ownership.selection_bytes(
        deployment.plan, [n for n in names if n not in replacement]
    )
    context = ownership.selection_context(
        deployment.docker,
        deployment.args,
        deployment.model,
        deployment.current_inputs(),
    )
    private = fixed | replacement
    return (
        ownership.digest([*context, list(fixed.values())]),
        ownership.digest([*context, [private[n] for n in names]]),
    )


def required_binds(deployment: OwnedDeployment, root: Path, scope: str) -> list[Bind]:
    role = "consumer" if deployment.plan.mode == "stream" else "coordinator"
    if scope == "operator":
        return [(role, "/run/operator-token", root / CAPABILITY_FILE)]
    return [
        ("broker", "/etc/nats/stream.conf", ROOT / "nats.stream.conf"),
        ("broker", "/etc/nats/authorization.conf", root / AUTH),
        ("stream-init", "/run/operator-password", root / PASSWORDS["operator"]),
        ("consumer", "/run/consumer-password", root / PASSWORDS["consumer"]),
        ("consumer", "/producer", root / "producer"),
    ]


def foreign_source(source: str, root: Path) -> bool:
    prefix = "/run/desktop/mnt/host/"
    if platform.system() == "Windows" and source.startswith(prefix):
        drive, _, suffix = source.removeprefix(prefix).partition("/")
        source = f"{drive}:/{suffix}"
    path = Path(source)
    if not path.is_absolute():
        return False
    canonical = path.resolve()
    return root.is_relative_to(canonical) or canonical.is_relative_to(root)


def inspect_binds(
    deployment: OwnedDeployment, root: Path, owned: frozenset[str], required: list[Bind]
) -> None:
    """Verify actual credential mounts and refuse foreign private bind attachments."""
    docker = deployment.docker
    identifiers = docker.call(
        "container", "ls", "--all", "--no-trunc", "--quiet"
    ).splitlines()
    if (
        len(identifiers) != len(set(identifiers))
        or not owned.issubset(identifiers)
        or not all(ownership.CONTAINER_ID.fullmatch(name) for name in identifiers)
    ):
        raise conflict()
    inspected: dict[str, list[Model]] = {}
    for identifier, service, phase, mounts in mount_observations(
        deployment.docker, identifiers
    ):
        inspect_container(root, owned, inspected, identifier, service, phase, mounts)
    for service, target, expected in required:
        matching = [m for m in inspected[service] if m["Destination"] == target]
        if len(matching) != 1 or not correct_bind(matching[0], expected):
            raise conflict()


def mount_observations(docker: Docker, identifiers: list[str]) -> Iterator[list[Any]]:
    for offset in range(0, len(identifiers), ownership.MOUNT_INSPECT_BATCH):
        batch = identifiers[offset : offset + ownership.MOUNT_INSPECT_BATCH]
        entries = rows(
            docker.call(
                "container",
                "inspect",
                "--format",
                '[{{json .Id}},{{json (index .Config.Labels "com.docker.compose.service")}},{{json .State.Status}},{{json .Mounts}}]',
                *batch,
            )
        )
        if sorted(row[0] for row in entries) != sorted(batch):
            raise conflict()
        yield from entries


def inspect_container(
    root: Path,
    owned: frozenset[str],
    inspected: dict[str, list[Model]],
    identifier: str,
    service: str,
    phase: str,
    mounts: list[Model],
) -> None:
    if identifier not in owned:
        if any(
            m["Type"] == "bind" and foreign_source(m["Source"], root) for m in mounts
        ):
            raise conflict()
        return
    if service in inspected or phase not in {"exited", "created"}:
        raise conflict()
    inspected[service] = mounts


def correct_bind(mount: Model, expected: Path) -> bool:
    return (
        mount["Type"] == "bind"
        and mount["RW"] is False
        and mount_source(mount["Source"], expected)
    )


def rendered_bind_matches(service: Model, target: str, expected: Path) -> bool:
    if expected != ROOT / "nats.stream.conf":
        return bind(service, target) == expected
    direct(expected, directory=False, error=conflict)
    matches = [mount for mount in service["volumes"] if mount["target"] == target]
    return (
        len(matches) == 1
        and matches[0]["type"] == "bind"
        and matches[0].get("read_only") is True
        and ROOT / Path(matches[0]["source"]) == expected
    )


def stopped(deployment: OwnedDeployment, root: Path, scope: str) -> None:
    deployment.docker.deadline = monotonic() + 35
    current = deployment.observe()
    if current.phase != "stopped":
        raise PreflightError(
            "rotation-running", "Stop the owned project before rotating secrets."
        )
    ownership.require_exclusive_volumes(
        deployment.docker, deployment.model, current.containers
    )
    required = required_binds(deployment, root, scope)
    services = deployment.model["services"]
    if any(
        not rendered_bind_matches(services[role], target, path)
        for role, target, path in required
    ):
        raise conflict()
    if scope == "broker":
        tools = render(
            deployment.docker,
            deployment.plan,
            base=True,
            stream_tools=True,
            settings=deployment.settings,
        )
        if (
            bind(tools["services"]["producer"], "/producer") != root / "producer"
            or bind(tools["services"]["operator"], "/run/operator-password")
            != root / PASSWORDS["operator"]
        ):
            raise conflict()
    inspect_binds(deployment, root, current.containers, required)


def validate_broker(deployment: OwnedDeployment, candidate: Path) -> None:
    """Parse with the same digest-pinned NATS image and no network or container logs."""
    broker = deployment.model["services"]["broker"]
    image = broker["image"]
    config = ROOT / "nats.stream.conf"
    if not isinstance(image, str) or not re.fullmatch(
        r"nats@sha256:[a-f0-9]{64}", image
    ):
        raise conflict()
    if not deployment.docker.context or any("," in str(p) for p in (config, candidate)):
        raise conflict()
    deployment.docker.deadline = monotonic() + 30
    try:
        deployment.docker.call(
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            "--log-driver",
            "none",
            "--read-only",
            "--security-opt",
            "no-new-privileges",
            "--mount",
            f"type=bind,source={config},target=/etc/nats/stream.conf,readonly",
            "--mount",
            f"type=bind,source={candidate},target=/etc/nats/authorization.conf,readonly",
            image,
            "-t",
            "-c",
            "/etc/nats/stream.conf",
        )
    except OSError:
        raise PreflightError(
            "rotation-broker-config",
            "The pinned broker could not validate the staged configuration.",
        ) from None


def start_intent(
    deployment: OwnedDeployment, paths: Workspace, scope: str
) -> tuple[Intent, dict[str, bytes]]:
    names = SCOPES[scope]
    old = active_files(paths, names)
    verify_payloads({name: file_bytes(paths.root / name) for name in names}, scope)
    fixed, before = fingerprints(deployment, old)
    resources = deployment.receipt["resources"]
    if (
        resources is None
        or before != deployment.receipt["selection"]
        or present(paths.home)
    ):
        raise conflict()
    payloads = fresh(paths, scope, deployment.plan.mode)
    new = hashes(payloads)
    fixed_again, after = fingerprints(deployment, new)
    if fixed_again != fixed:
        raise conflict()
    intent: Intent = {
        "version": 1,
        "scope": scope,
        "operation": paths.home.name.removeprefix(".secret-rotation-"),
        "before": before,
        "after": after,
        "fixed": fixed,
        "resources": resources,
        "old": old,
        "new": new,
    }
    ownership.write_record(paths.record, intent, exclusive=True)
    return intent, payloads


def verify_intent(deployment: OwnedDeployment, intent: Intent) -> bool:
    fixed, before = fingerprints(deployment, intent["old"])
    fixed_again, after = fingerprints(deployment, intent["new"])
    if (
        fixed != intent["fixed"]
        or fixed != fixed_again
        or before != intent["before"]
        or after != intent["after"]
        or deployment.receipt["resources"] != intent["resources"]
        or deployment.receipt["selection"] not in {before, after}
    ):
        raise conflict()
    return deployment.receipt["selection"] == after


def restage_intent(
    deployment: OwnedDeployment, paths: Workspace, intent: Intent
) -> tuple[Intent, dict[str, bytes]]:
    payloads = fresh(paths, intent["scope"], deployment.plan.mode)
    new = hashes(payloads)
    fixed, after = fingerprints(deployment, new)
    if fixed != intent["fixed"]:
        raise conflict()
    intent = {**intent, "new": new, "after": after}
    ownership.write_record(paths.record, intent)
    return intent, payloads


def prepare_candidate(
    deployment: OwnedDeployment,
    paths: Workspace,
    intent: Intent,
    active: FINGERPRINT,
    payloads: dict[str, bytes] | None,
) -> Intent:
    scope = intent["scope"]
    names = SCOPES[scope]
    current = stored(paths.candidate, names, paths.device)
    if current is not None and (current != intent["new"] or present(paths.writing)):
        raise conflict()
    if current is not None:
        return intent
    if active != intent["old"] or present(paths.swap):
        raise conflict()
    if not present(paths.home):
        private_subdirectory(paths.home)
    paths.verify()
    remove_generation(paths.writing, names, paths.device)
    if payloads is None:
        intent, payloads = restage_intent(deployment, paths, intent)
    private_subdirectory(paths.writing)
    for name, value in payloads.items():
        write_private(paths.writing / authorized_name(name), value)
    if stored(paths.writing, names, paths.device) != intent["new"] or present(
        paths.candidate
    ):
        raise conflict()
    ownership.retry_sharing(lambda: paths.writing.rename(paths.candidate))
    return intent


def install(paths: Workspace, name: str, payload: bytes) -> None:
    """Publish one copy and keep the verified candidate intact."""
    remove_swap(paths)
    write_private(paths.swap, payload)
    if name != AUTH:
        grant_service_reads([paths.swap], recursive=False)
    verify_renewal_access([paths.swap], service=name != AUTH)
    destination = paths.root / name
    direct(destination, directory=False, device=paths.device, error=conflict)
    ownership.retry_sharing(lambda: paths.swap.replace(destination))


def activate(
    deployment: OwnedDeployment,
    paths: Workspace,
    intent: Intent,
    payloads: dict[str, bytes] | None,
) -> Intent:
    scope = intent["scope"]
    names = SCOPES[scope]
    current = active_files(paths, names)
    if any(
        current[name] not in (intent["old"][name], intent["new"][name])
        for name in names
    ):
        raise conflict()
    intent = prepare_candidate(deployment, paths, intent, current, payloads)
    replacement = {
        name: file_bytes(paths.candidate / authorized_name(name)) for name in names
    }
    verify_payloads(replacement, scope)
    if hashes(replacement) != intent["new"]:
        raise conflict()
    if scope == "broker":
        validate_broker(deployment, paths.candidate / AUTH)
    for name in names:
        if current[name] != intent["new"][name]:
            stopped(deployment, paths.root, scope)
            install(paths, name, replacement[name])
    return intent


def confirm_active(
    deployment: OwnedDeployment, paths: Workspace, intent: Intent
) -> None:
    stopped(deployment, paths.root, intent["scope"])
    if active_files(paths, SCOPES[intent["scope"]]) != intent["new"]:
        raise conflict()
    fixed, _ = fingerprints(deployment, intent["new"])
    key = ownership.selection_key(
        deployment.docker,
        deployment.plan,
        deployment.args,
        deployment.model,
        deployment.current_inputs(),
    )
    if fixed != intent["fixed"] or key != intent["after"]:
        raise conflict()


def finish(paths: Workspace, intent: Intent) -> None:
    names = SCOPES[intent["scope"]]
    stage = stored(paths.candidate, names, paths.device) or {}
    if (
        any(intent["new"][name] != digest for name, digest in stage.items())
        or present(paths.writing)
        or present(paths.swap)
    ):
        raise conflict()
    remove_generation(paths.candidate, names, paths.device)
    if present(paths.home):
        paths.home.rmdir()
    paths.record.unlink()


def rotate(deployment: OwnedDeployment, receipt: Path, action: str) -> None:
    """Recover or commit a single stopped-deployment rotation under the launcher lock."""
    if deployment.plan.env_file is None:
        raise conflict()
    root = private_root(deployment.plan.env_file.parent)
    direct(root, directory=True, error=conflict)
    verify_private_root(root)
    record = ownership.rotation_path(receipt)
    direct(receipt, directory=False, error=conflict)
    verify_renewal_access([receipt], service=False)
    intent = None
    requested = ACTIONS.get(action)
    if requested is None:
        intent = read_intent(record)
        scope, operation = intent["scope"], intent["operation"]
    else:
        ownership.require_no_rotation(receipt)
        scope, operation = requested, uuid4().hex
    if scope == "broker" and deployment.plan.mode != "stream":
        raise conflict()
    paths = Workspace(
        root, record, root / f".secret-rotation-{operation}", root.stat().st_dev
    )
    paths.verify()
    stopped(deployment, root, scope)
    payloads = None
    if intent is None:
        intent, payloads = start_intent(deployment, paths, scope)
    committed = verify_intent(deployment, intent)
    if not committed:
        intent = activate(deployment, paths, intent, payloads)
    confirm_active(deployment, paths, intent)
    if ownership.read_receipt(receipt) != deployment.receipt:
        raise conflict()
    if not committed:
        ownership.complete(receipt, intent["after"], intent["resources"])
    if ownership.read_receipt(receipt) != {
        "selection": intent["after"],
        "resources": intent["resources"],
    }:
        raise conflict()
    finish(paths, intent)
    report(
        "PASS",
        "rotation-complete",
        "Secrets were rotated. The owned project remains stopped.",
    )
