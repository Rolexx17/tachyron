# Copyright (c) 2026 Hans Valerie
"""Renew the TLS generation of an already owned, stopped Compose deployment."""

from __future__ import annotations

import json
import platform
import re
import ssl
import stat
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Literal, TypedDict, cast
from uuid import uuid4

from scripts import deployment_ownership as ownership
from scripts.compose_preflight import PreflightError, report
from scripts.deployment_config import (
    WORKERS,
    grant_service_reads,
    private_root,
    private_subdirectory,
    tls_payloads,
    verify_key_identities,
    write_tls,
)
from scripts.deployment_permissions import verify_private_root, verify_renewal_access
from scripts.preflight_config import ExpiredTLSError, Model, bind, check_tls, file_bytes
from scripts.preflight_project import rows

if TYPE_CHECKING:
    from scripts.compose_launch import OwnedDeployment

ROLES = ("coordinator", *WORKERS)
HEX = re.compile(r"[0-9a-f]{64}")
Generation = dict[str, str]


class Intent(TypedDict):
    """Protected evidence authorizing only one TLS replacement."""

    version: int
    operation: str
    resources: str
    before: str
    after: str
    fixed: str
    old: Generation
    new: Generation
    compromised: bool
    rollback: bool


def blocked() -> PreflightError:
    return PreflightError(
        "renewal-conflict",
        "Could not verify the certificate transition. Preserve the receipt and private files for recovery.",
    )


def is_fingerprint(value: object) -> bool:
    return isinstance(value, str) and HEX.fullmatch(value) is not None


def is_generation(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    generation = cast("dict[str, object]", value)
    return set(generation) == set(ownership.TLS_INPUTS) and all(
        is_fingerprint(digest) for digest in generation.values()
    )


def read_intent(path: Path) -> Intent | None:
    if not present(path):
        return None
    direct(path, directory=False)
    verify_renewal_access([path], service=False)
    raw: object = json.loads(file_bytes(path, 8192))
    if not isinstance(raw, dict):
        raise blocked()
    value = cast("dict[str, object]", raw)
    operation = value.get("operation")
    if (
        set(value) != set(Intent.__required_keys__)
        or value["version"] != 1
        or not isinstance(operation, str)
        or not re.fullmatch(r"[0-9a-f]{32}", operation)
        or any(not isinstance(value[k], bool) for k in ("compromised", "rollback"))
    ):
        raise blocked()
    if not all(
        is_fingerprint(value[field])
        for field in ("resources", "before", "after", "fixed")
    ):
        raise blocked()
    if not is_generation(value["old"]) or not is_generation(value["new"]):
        raise blocked()
    if value["before"] == value["after"] or (
        value["compromised"] and value["rollback"]
    ):
        raise blocked()
    return cast("Intent", value)


def present(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def direct(
    path: Path,
    *,
    directory: bool,
    device: int | None = None,
    error: Callable[[], PreflightError] = blocked,
) -> None:
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if (
        not kind(info.st_mode)
        or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        or path.resolve(strict=True) != path
        or (not directory and info.st_nlink != 1)
        or (device is not None and info.st_dev != device)
    ):
        raise error()


def role_files(role: Path, device: int) -> dict[str, Path]:
    if role.name not in ROLES:
        raise blocked()
    direct(role, directory=True, device=device)
    files: dict[str, Path] = {}
    for item in role.iterdir():
        key = f"{role.name}/{item.name}"
        if key not in ownership.TLS_INPUTS:
            raise blocked()
        direct(item, directory=False, device=device)
        files[key] = item
    return files


def credential_hash(path: Path) -> str:
    with path.open("rb") as stream:
        payload = stream.read((2**20) + 1)
    if len(payload) > 2**20:
        raise blocked()
    return sha256(payload).hexdigest()


def tree(path: Path, device: int, *, service: bool | None = None) -> Generation | None:
    """Read an exact managed layout or a subset left by staging or cleanup."""
    if not present(path):
        return None
    direct(path, directory=True, device=device)
    children = list(path.iterdir())
    found: dict[str, Path] = {}
    for child in children:
        found.update(role_files(child, device))
    verify_renewal_access([path, *children, *found.values()], service=service)
    return {name: credential_hash(item) for name, item in found.items()}


def remove_tree(path: Path, device: int) -> None:
    """Remove only the known files of a verified disposable generation."""
    files = tree(path, device)
    if files is None:
        return
    for name in files:
        (path / name).unlink()
    for child in path.iterdir():
        child.rmdir()
    path.rmdir()


@dataclass(frozen=True)
class Paths:
    """Canonical sibling paths for one generation change."""

    active: Path
    work: Path
    record: Path
    device: int

    @property
    def stage(self) -> Path:
        return self.work / "stage"

    @property
    def previous(self) -> Path:
        return self.work / "previous"

    @property
    def writing(self) -> Path:
        return self.work / "writing"

    def verify_workspace(self) -> None:
        if present(self.work):
            direct(self.work, directory=True, device=self.device)
            verify_renewal_access([self.work], service=False)
            if any(
                child.name not in {"stage", "previous", "writing"}
                for child in self.work.iterdir()
            ):
                raise blocked()


def selection(deployment: OwnedDeployment, generation: Generation) -> tuple[str, str]:
    """Calculate the legacy fingerprint and separately bind every fixed input."""
    names = ownership.private_input_paths(deployment.plan)
    fixed = ownership.selection_bytes(
        deployment.plan, [name for name in names if not name.startswith("tls/")]
    )
    context = ownership.selection_context(
        deployment.docker,
        deployment.args,
        deployment.model,
        deployment.inputs,
    )
    private = [
        generation[name[4:]] if name.startswith("tls/") else fixed[name]
        for name in names
    ]
    return ownership.digest([*context, list(fixed.values())]), ownership.digest(
        [*context, private]
    )


def mount_source(source: object, path: Path) -> bool:
    if not isinstance(source, str):
        return False
    if Path(source) == path:
        return True
    if platform.system() == "Windows":
        desktop = "/run/desktop/mnt/host/" + path.drive[0].lower() + path.as_posix()[2:]
        return source == desktop
    return False


def verify_mount(mounts: list[Model], path: Path) -> None:
    matches = [mount for mount in mounts if mount["Destination"] == "/tls"]
    if len(matches) != 1:
        raise blocked()
    mount = matches[0]
    if (
        mount["Type"] != "bind"
        or mount["RW"] is not False
        or not mount_source(mount["Source"], path)
    ):
        raise blocked()


def verify_stopped(deployment: OwnedDeployment, active: Path) -> None:
    """Verify stopped ownership and actual read-only binds of the managed services."""
    deployment.docker.deadline = monotonic() + 35
    current = deployment.observe()
    if current.phase != "stopped":
        raise PreflightError(
            "renewal-running", "Stop the owned project before certificate renewal."
        )
    ownership.require_exclusive_volumes(
        deployment.docker, deployment.model, current.containers
    )
    server = "consumer" if deployment.plan.mode == "stream" else "coordinator"
    required = {
        server: active / "coordinator",
        **{worker: active / worker for worker in WORKERS},
    }
    if any(
        bind(deployment.model["services"][name], "/tls") != path
        for name, path in required.items()
    ):
        raise blocked()
    observations = rows(
        deployment.docker.call(
            "container",
            "inspect",
            "--format",
            '[{{json .Id}},{{json (index .Config.Labels "com.docker.compose.service")}},{{json .Mounts}}]',
            *sorted(current.containers),
        )
    )
    if {row[0] for row in observations} != current.containers:
        raise blocked()
    seen: set[str] = set()
    for _, service, mounts in observations:
        if service not in required:
            continue
        if service in seen:
            raise blocked()
        verify_mount(mounts, required[service])
        seen.add(service)
    if seen != required.keys():
        raise blocked()


def verify_generation(path: Path, device: int, mode: str, expected: Generation) -> None:
    """Check directory access, distinct keys, exact worker pins and real mTLS."""
    if tree(path, device, service=True) != expected:
        raise blocked()
    pins: object = json.loads(file_bytes(path / "coordinator" / "allow.json"))
    if not isinstance(pins, dict) or set(cast("dict[str, object]", pins)) != set(
        WORKERS
    ):
        raise blocked()
    verify_key_identities(tuple(path / role for role in ROLES))
    server = "consumer" if mode == "stream" else "coordinator"
    services: Model = {
        (server if role == "coordinator" else role): {
            "volumes": [
                {
                    "source": str(path / role),
                    "target": "/tls",
                    "type": "bind",
                    "read_only": True,
                }
            ]
        }
        for role in ROLES
    }
    check_tls(services, server)


def generation(payloads: dict[str, bytes]) -> Generation:
    return {name: sha256(payload).hexdigest() for name, payload in payloads.items()}


def finish(paths: Paths, *, previous: Generation | None) -> None:
    """Delete verified transaction files, leaving the journal until the end."""
    paths.verify_workspace()
    prior = tree(paths.previous, paths.device)
    if prior is not None and (
        previous is None
        or any(previous.get(name) != key for name, key in prior.items())
    ):
        raise blocked()
    remove_tree(paths.previous, paths.device)
    remove_tree(paths.stage, paths.device)
    remove_tree(paths.writing, paths.device)
    if present(paths.work):
        paths.work.rmdir()
    paths.record.unlink()


def move(source: Path, destination: Path) -> None:
    """Refuse a conflicting rename destination, including a dangling link."""

    def rename() -> None:
        if present(destination):
            raise blocked()
        source.rename(destination)

    ownership.retry_sharing(rename)


def rollback(deployment: OwnedDeployment, paths: Paths, intent: Intent) -> None:
    if intent["compromised"]:
        raise PreflightError(
            "renewal-rollback", "Compromised credentials cannot be restored."
        )
    active, previous = (
        tree(paths.active, paths.device),
        tree(paths.previous, paths.device),
    )
    if active == intent["old"] and previous is None:
        verify_generation(
            paths.active, paths.device, deployment.plan.mode, intent["old"]
        )
    elif previous == intent["old"] and active in (None, intent["new"]):
        verify_generation(
            paths.previous, paths.device, deployment.plan.mode, intent["old"]
        )
    else:
        raise blocked()
    if not intent["rollback"]:
        intent = {**intent, "rollback": True}
        ownership.write_record(paths.record, intent)
    if previous is not None:
        if active is not None:
            move(paths.active, paths.stage)
        move(paths.previous, paths.active)
    confirm_selection(deployment, paths, intent["before"])
    if (
        ownership.read_receipt(ownership.receipt_path(deployment.plan.project))
        != deployment.receipt
    ):
        raise blocked()
    finish(paths, previous=None)
    report(
        "PASS",
        "renewal-rollback",
        "Original valid certificates were restored. The project remains stopped.",
    )


def confirm_selection(deployment: OwnedDeployment, paths: Paths, expected: str) -> None:
    verify_stopped(deployment, paths.active)
    ordinary = ownership.selection_key(
        deployment.docker,
        deployment.plan,
        deployment.args,
        deployment.model,
        deployment.current_inputs(),
    )
    if ordinary != expected:
        raise blocked()


def stage(
    deployment: OwnedDeployment,
    paths: Paths,
    intent: Intent,
    payloads: dict[str, bytes] | None,
) -> Intent:
    """Publish a complete byte-verified stage, keeping incomplete writes separate."""
    if payloads is None:
        payloads = tls_payloads(deployment.plan.mode)
        new = generation(payloads)
        fixed, key = selection(deployment, new)
        if fixed != intent["fixed"]:
            raise blocked()
        remove_tree(paths.stage, paths.device)
        intent = {**intent, "new": new, "after": key}
        ownership.write_record(paths.record, intent)
    if not present(paths.work):
        private_subdirectory(paths.work)
    paths.verify_workspace()
    remove_tree(paths.writing, paths.device)
    write_tls(paths.writing, payloads)
    if tree(paths.writing, paths.device, service=False) != intent["new"]:
        raise blocked()
    move(paths.writing, paths.stage)
    return intent


def grant_stage_reads(path: Path) -> None:
    """Grant only the already verified managed paths, with no recursive walk."""
    files = [
        path,
        *(path / role for role in ROLES),
        *(path / name for name in ownership.TLS_INPUTS),
    ]
    grant_service_reads(files, recursive=False)


def reusable_stage(paths: Paths, mode: str, expected: Generation) -> bool:
    """Complete ACLs only after checking every staged byte and existing permission."""
    staged = tree(paths.stage, paths.device)
    if staged is None:
        return False
    if present(paths.writing) or any(
        expected.get(name) != key for name, key in staged.items()
    ):
        raise blocked()
    if staged != expected:
        return False
    grant_stage_reads(paths.stage)
    try:
        verify_generation(paths.stage, paths.device, mode, expected)
    except ExpiredTLSError:
        return False
    return True


def ready_stage(
    deployment: OwnedDeployment,
    paths: Paths,
    intent: Intent,
    payloads: dict[str, bytes] | None,
) -> Intent:
    mode = deployment.plan.mode
    if reusable_stage(paths, mode, intent["new"]):
        return intent
    intent = stage(deployment, paths, intent, payloads)
    grant_stage_reads(paths.stage)
    verify_generation(paths.stage, paths.device, mode, intent["new"])
    return intent


def retire_expired_active(
    deployment: OwnedDeployment, paths: Paths, intent: Intent
) -> bool:
    """Move an expired uncommitted replacement away from the service binds."""
    if present(paths.stage) or present(paths.writing):
        raise blocked()
    try:
        verify_generation(
            paths.active, paths.device, deployment.plan.mode, intent["new"]
        )
    except ExpiredTLSError:
        move(paths.active, paths.stage)
        return True
    return False


def advance(
    deployment: OwnedDeployment,
    paths: Paths,
    intent: Intent,
    payloads: dict[str, bytes] | None,
) -> Intent:
    active = tree(paths.active, paths.device)
    previous = tree(paths.previous, paths.device)
    if active == intent["new"] and previous == intent["old"]:
        if not retire_expired_active(deployment, paths, intent):
            return intent
        active = None
    if (active, previous) not in ((intent["old"], None), (None, intent["old"])):
        raise blocked()
    intent = ready_stage(deployment, paths, intent, payloads)
    if active is not None:
        confirm_selection(deployment, paths, intent["before"])
        move(paths.active, paths.previous)
        verify_generation(
            paths.stage, paths.device, deployment.plan.mode, intent["new"]
        )
    move(paths.stage, paths.active)
    return intent


def start_intent(
    deployment: OwnedDeployment, receipt: Path, root: Path, *, compromised: bool
) -> tuple[Intent, dict[str, bytes]]:
    old = tree(root / "tls", root.stat().st_dev, service=True)
    if old is None or old.keys() != set(ownership.TLS_INPUTS):
        raise blocked()
    pins = json.loads(file_bytes(root / "tls" / "coordinator" / "allow.json"))
    expected_pins = {
        role: sha256(
            ssl.PEM_cert_to_DER_cert(
                file_bytes(root / "tls" / role / "cert.pem").decode("ascii")
            )
        ).hexdigest()
        for role in WORKERS
    }
    if pins != expected_pins or len(set(expected_pins.values())) != len(WORKERS):
        raise blocked()
    resources = deployment.receipt["resources"]
    old_fixed, before = selection(deployment, old)
    if resources is None or deployment.receipt["selection"] != before:
        raise blocked()
    payloads = tls_payloads(deployment.plan.mode)
    new = generation(payloads)
    fixed, after = selection(deployment, new)
    if fixed != old_fixed:
        raise blocked()
    intent: Intent = {
        "version": 1,
        "operation": uuid4().hex,
        "resources": resources,
        "before": before,
        "after": after,
        "fixed": fixed,
        "old": old,
        "new": new,
        "compromised": compromised,
        "rollback": False,
    }
    if present(root / f".tls-renewal-{intent['operation']}"):
        raise blocked()
    ownership.write_record(ownership.renewal_path(receipt), intent, exclusive=True)
    return intent, payloads


def confirm_intent(deployment: OwnedDeployment, intent: Intent) -> bool:
    """Bind recovery to the original deployment and identify the commit point."""
    fixed, before = selection(deployment, intent["old"])
    _, after = selection(deployment, intent["new"])
    if (
        (fixed, before, after) != (intent["fixed"], intent["before"], intent["after"])
        or deployment.receipt["resources"] != intent["resources"]
        or deployment.receipt["selection"] not in {before, after}
    ):
        raise blocked()
    return deployment.receipt["selection"] == after


def commit_generation(
    deployment: OwnedDeployment,
    paths: Paths,
    receipt: Path,
    intent: Intent,
    payloads: dict[str, bytes] | None,
) -> Intent:
    """Activate and verify the replacement before committing receipt ownership."""
    intent = advance(deployment, paths, intent, payloads)
    verify_generation(paths.active, paths.device, deployment.plan.mode, intent["new"])
    confirm_selection(deployment, paths, intent["after"])
    if ownership.read_receipt(receipt) != deployment.receipt:
        raise blocked()
    ownership.complete(receipt, intent["after"], intent["resources"])
    return intent


def verify_committed(
    deployment: OwnedDeployment, paths: Paths, intent: Intent, *, rolling_back: bool
) -> None:
    """Verify the committed identity without making a service-start eligibility claim."""
    if rolling_back or present(paths.stage) or present(paths.writing):
        raise blocked()
    if tree(paths.active, paths.device, service=True) != intent["new"]:
        raise blocked()
    confirm_selection(deployment, paths, intent["after"])


def renew(
    deployment: OwnedDeployment,
    receipt: Path,
    action: Literal[
        "renew-certificates",
        "renew-compromised",
        "recover-certificates",
        "rollback-certificates",
        "recover-compromised",
    ],
) -> None:
    """Activate or recover only a journal-authorized TLS generation."""
    if deployment.plan.env_file is None:
        raise blocked()
    root = private_root(deployment.plan.env_file.parent)
    verify_private_root(root)
    direct(root, directory=True)
    record = ownership.renewal_path(receipt)
    verify_stopped(deployment, root / "tls")
    intent = read_intent(record)
    payloads = None
    if action in {"renew-certificates", "renew-compromised"}:
        ownership.require_no_renewal(receipt)
        intent, payloads = start_intent(
            deployment, receipt, root, compromised=action == "renew-compromised"
        )
    if intent is None:
        raise PreflightError(
            "renewal-missing", "No pending certificate renewal was found."
        )
    paths = Paths(
        root / "tls",
        root / f".tls-renewal-{intent['operation']}",
        record,
        root.stat().st_dev,
    )
    paths.verify_workspace()
    committed = confirm_intent(deployment, intent)
    if action == "recover-compromised" and not committed:
        intent["compromised"] = True
        intent["rollback"] = False
        ownership.write_record(paths.record, intent)
    rolling_back = action == "rollback-certificates" or intent["rollback"]
    if not committed and rolling_back:
        rollback(deployment, paths, intent)
        return
    if committed:
        verify_committed(deployment, paths, intent, rolling_back=rolling_back)
    else:
        intent = commit_generation(deployment, paths, receipt, intent, payloads)
    expected_receipt = {"selection": intent["after"], "resources": intent["resources"]}
    if ownership.read_receipt(receipt) != expected_receipt:
        raise blocked()
    finish(paths, previous=intent["old"])
    if committed:
        report(
            "PASS",
            "renewal-finalized",
            "The committed renewal is finalized. The project remains stopped. Resume checks current TLS validity.",
        )
    else:
        report(
            "PASS",
            "renewal-complete",
            "Certificates were renewed. The owned project remains stopped.",
        )
