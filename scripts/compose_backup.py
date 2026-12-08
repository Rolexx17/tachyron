# Copyright (c) 2026 Hans Valerie
"""Back up, verify or restore a stopped, launcher-owned standalone deployment."""

import argparse
import os
import shutil
import subprocess
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import BinaryIO, Literal, cast

from scripts import backup_archive as archive
from scripts import deployment_ownership as ownership
from scripts.backup_payload import MAX_PAYLOAD, MIN_FREE, STATE, UID, verify_payload
from scripts.compose_launch import (
    fingerprint,
    interpolation,
    startup_lock,
    verify_selection,
)
from scripts.compose_preflight import (
    ROOT,
    ComposeSettings,
    Docker,
    PreflightError,
    Selection,
    UsageError,
    compose_command,
    deployment_selection,
    docker_client,
    model_services,
    render,
    report,
)
from scripts.preflight_config import ConfigError, Model
from scripts.preflight_project import inventory, rows

TRANSFER_TIMEOUT = 600
CREATE_TIMEOUT = 120
ROLES = ("backend", "dashboard")
WATCHDOG = """
import signal
import sys
signal.alarm(int(sys.argv[2]))
"""
HELPER = """
try:
    if sys.argv[1] == "capture":
        entries = volume_inventory(STATE)
        verify_state(STATE)
        capture(STATE, entries, sys.stdout.buffer, int(sys.argv[3]))
        sys.stdout.buffer.flush()
    else:
        unpack(STATE, sys.stdin.buffer)
        entries = volume_inventory(STATE)
        sink = HashOutput()
        capture(STATE, entries, sink)
        if sink.digest.hexdigest() != sys.argv[3]:
            raise ValueError
        verify_state(STATE)
except OSError as error:
    sys.exit(73 if error.errno == ENOSPC else 1)
"""


def revision() -> str:
    executable = shutil.which("git")
    if executable is None:
        raise OSError
    result = subprocess.run(  # noqa: S603 -- Fixed local revision query.
        [executable, "rev-parse", "--verify", "HEAD"],
        cwd=ROOT,
        timeout=5,
        capture_output=True,
        text=True,
        check=False,
    )
    value = result.stdout.strip()
    if result.returncode or not archive.HEX40.fullmatch(value):
        raise ValueError
    return value


@dataclass(frozen=True)
class Project:
    """One validated standalone Compose selection for backup or fresh restore."""

    docker: Docker
    plan: Selection
    settings: ComposeSettings
    model: Model
    args: list[str]
    env: dict[str, str]
    inputs: tuple[bytes, ...]

    @property
    def volume(self) -> str:
        return f"{self.plan.project}_state"

    def selection(self) -> str:
        return ownership.selection_key(
            self.docker, self.plan, self.args, self.model, self.inputs
        )

    def compatibility(self) -> str:
        """Compare the full effective selection independent of the namespaced names."""
        model = deepcopy(self.model)
        model["name"] = "backup-compatibility"
        for kind in ("volumes", "networks"):
            for key, resource in model[kind].items():
                if resource["name"] != f"{self.plan.project}_{key}":
                    raise ValueError
                resource["name"] = key
        args = self.args.copy()
        args[args.index("-p") + 1] = model["name"]
        return ownership.selection_key(self.docker, self.plan, args, model, self.inputs)

    def observe(self) -> ownership.Observation:
        self.docker.deadline = monotonic() + 35
        return ownership.observe(
            self.docker, self.plan, self.model, self.args, self.env
        )

    def check_inputs(self, selection: str) -> None:
        if (
            fingerprint(self.plan, self.settings) != self.inputs
            or self.selection() != selection
        ):
            raise PreflightError(
                "backup-selection", "The checked deployment inputs changed."
            )


def project(docker: Docker, plan: Selection) -> Project:
    settings = interpolation(plan)
    inputs = fingerprint(plan, settings)
    model = render(docker, plan, settings=settings)
    check_layout(model, plan)
    args, env = compose_command(plan, settings)
    return Project(docker, plan, settings, model, args, env, inputs)


def check_layout(model: Model, plan: Selection) -> None:
    """Constrain the supported storage contract to one standalone state volume."""
    services = model_services(model, plan)
    volume = {"name": f"{plan.project}_state"}
    mounts = services["backend"].get("volumes", [])
    if (
        model.get("volumes") != {"state": volume}
        or services["dashboard"].get("volumes")
        or len(mounts) != 1
        or mounts[0].get("type") != "volume"
        or mounts[0].get("source") != "state"
        or mounts[0].get("target") != STATE.as_posix()
        or mounts[0].get("read_only")
        or any("image" in services[role] for role in ROLES)
        or services["backend"].get("environment")
        != {
            "TACHYRON_DATASET_DIR": f"{STATE.as_posix()}/datasets",
            "TACHYRON_DATA_DIR": f"{STATE.as_posix()}/results",
        }
    ):
        raise PreflightError(
            "backup-layout", "The standalone state layout is unsupported."
        )


def stopped_images(
    selected: Project, current: ownership.Observation, *, fresh: bool = False
) -> dict[str, str]:
    """Confirm process state and the actual local volume mounted by the backend."""
    if current.phase != "stopped":
        raise PreflightError(
            "backup-quiescence", "Stop the owned deployment before backup."
        )
    docker = selected.docker
    ownership.require_exclusive_volumes(docker, selected.model, current.containers)
    volumes = ownership.volume_fingerprints(docker, {selected.volume})
    if len(volumes) != 1 or volumes[0][-1]:
        raise ValueError
    states = rows(
        docker.call(
            "container",
            "inspect",
            "--format",
            '[{{json .Id}},{{json (index .Config.Labels "com.docker.compose.service")}},'
            "{{json .Image}},{{json .State.Status}},{{json .State.ExitCode}},"
            "{{json .State.OOMKilled}},{{json .Mounts}}]",
            *sorted(current.containers),
        )
    )
    if {state[0] for state in states} != current.containers or len(states) != len(
        ROLES
    ):
        raise ValueError
    images: dict[str, str] = {}
    for _, role, image, status, code, oom, mounts in states:
        if role not in ROLES or role in images or not archive.IMAGE_ID.fullmatch(image):
            raise ValueError
        if fresh and status != "created":
            raise ValueError
        if role == "backend":
            check_backend_state(selected.volume, status, code, oom, mounts, fresh)
        images[role] = image
    return images


def check_backend_state(
    volume: str, status: str, code: int, oom: bool, mounts: list[Model], fresh: bool
) -> None:
    if not fresh and (status != "exited" or code not in {0, 143} or oom is not False):
        raise PreflightError(
            "backup-quiescence",
            "Backend shutdown is unconfirmed. Resume and stop cleanly.",
        )
    expected: dict[str, str | bool] = {
        "Name": volume,
        "Type": "volume",
        "Driver": "local",
        "Destination": STATE.as_posix(),
        "RW": True,
    }
    if len(mounts) != 1 or any(mounts[0].get(k) != v for k, v in expected.items()):
        raise ValueError


def docker_operation(
    docker: Docker,
    args: list[str],
    *,
    timeout: int,
    env: dict[str, str] | None = None,
    source: BinaryIO | int = subprocess.DEVNULL,
    destination: BinaryIO | int = subprocess.DEVNULL,
) -> None:
    """Use fixed, bounded operations with no private Docker output on the console."""
    if docker.context is None:
        raise ValueError
    result = subprocess.run(  # noqa: S603 -- Fixed operations and checked resource identities.
        [docker.executable, "--context", docker.context, *args],
        cwd=ROOT,
        env=env,
        timeout=timeout,
        check=False,
        stdin=source,
        stdout=destination,
        stderr=subprocess.DEVNULL,
    )
    if result.returncode:
        message = (
            "Insufficient free space for the bounded volume transfer."
            if result.returncode == 73 and args[0] == "run"
            else "Docker did not confirm the operation. Check local capacity, state and pending evidence."
        )
        raise PreflightError("backup-operation", message)


def transfer(
    selected: Project,
    image: str,
    operation: Literal["capture", "restore"],
    stream: BinaryIO,
    constraint: str,
) -> None:
    """Run the consistency check and transfer with access to just the owned volume."""
    directory = Path(__file__).parent
    code = "\n".join(
        [WATCHDOG]
        + [
            (directory / name).read_text(encoding="utf-8")
            for name in ("backup_payload.py", "backup_state.py")
        ]
        + [HELPER]
    )
    mount = f"type=volume,src={selected.volume},dst={STATE.as_posix()},volume-nocopy"
    writing = operation == "restore"
    docker_operation(
        selected.docker,
        [
            "run",
            "--rm",
            "--log-driver",
            "none",
            "--pull",
            "never",
            "--network",
            "none",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--user",
            f"{UID}:{UID}",
            "--mount",
            mount if writing else f"{mount},readonly",
            *(["-i"] if writing else []),
            "--entrypoint",
            "/app/.venv/bin/python",
            image,
            "-c",
            code,
            operation,
            str(TRANSFER_TIMEOUT - 10),
            constraint,
        ],
        timeout=TRANSFER_TIMEOUT,
        source=stream if writing else subprocess.DEVNULL,
        destination=subprocess.DEVNULL if writing else stream,
    )


def backup(plan: Selection, path: Path) -> None:
    with startup_lock():
        path_receipt = ownership.receipt_path(plan.project)
        ownership.require_no_transition(path_receipt)
        receipt = ownership.read_receipt(path_receipt)
        if (
            receipt is None
            or receipt["resources"] is None
            or receipt["selection"] is None
        ):
            raise PreflightError(
                "deployment-owner", "A completed ownership receipt is required."
            )
        docker = docker_client()
        owned = verify_selection(docker, plan, receipt)
        check_layout(owned.model, plan)
        selected = Project(
            docker,
            plan,
            owned.settings,
            owned.model,
            owned.args,
            owned.env,
            owned.inputs,
        )
        current = owned.observe()
        images = stopped_images(selected, current)
        configuration = selected.compatibility()
        source_revision = revision()
        archive.create_archive(path)
        limit = min(MAX_PAYLOAD, shutil.disk_usage(path).free - MIN_FREE)
        with archive.private_output(path / archive.PAYLOAD) as stream:
            transfer(selected, images["backend"], "capture", stream, str(limit))
            os.fsync(stream.fileno())
        with (path / archive.PAYLOAD).open("rb") as stream:
            digest, size, entries = verify_payload(stream)
        docker.deadline = monotonic() + 35
        selected.check_inputs(receipt["selection"])
        if (
            stopped_images(selected, owned.observe()) != images
            or revision() != source_revision
        ):
            raise ValueError
        manifest_sha256 = archive.publish(
            path,
            archive.Manifest(
                source_revision,
                configuration,
                current.resources,
                selected.volume,
                images["backend"],
                images["dashboard"],
                digest,
                size,
                entries,
            ),
        )
    report(
        "PASS",
        "backup-complete",
        "The private standalone backup is complete and verified.",
    )
    report("PASS", "backup-manifest-sha256", manifest_sha256)


def check_destination(selected: Project, manifest: archive.Manifest) -> dict[str, str]:
    """Require a new namespace, local archived images and the same effective model."""
    docker, plan = selected.docker, selected.plan
    if (
        selected.volume == manifest.source_volume
        or revision() != manifest.revision
        or selected.compatibility() != manifest.compatibility
    ):
        raise PreflightError(
            "backup-compatibility",
            "The archive requires a different project on its original engine, revision and Compose selection.",
        )
    status, _ = inventory(docker.call, plan.project, ROOT, plan.files, selected.model)
    if (
        status != "clear"
        or ownership.read_receipt(ownership.receipt_path(plan.project)) is not None
    ):
        raise PreflightError(
            "restore-destination",
            "Choose an unused project with no ownership receipt or Docker resources.",
        )
    images = {"backend": manifest.backend, "dashboard": manifest.dashboard}
    for role, image in images.items():
        try:
            if docker.call("image", "inspect", "--format", "{{.Id}}", image) != image:
                raise OSError
        except (OSError, subprocess.TimeoutExpired):
            raise PreflightError(
                "backup-images",
                "Keep both source images available by their original image IDs.",
            ) from None
        if docker.call(
            "image",
            "ls",
            "--quiet",
            "--filter",
            f"reference={plan.project}-{role}:latest",
        ):
            raise PreflightError(
                "restore-destination", "A destination image tag is already in use."
            )
    return images


def restore(plan: Selection, manifest: archive.Manifest, stream: BinaryIO) -> None:
    with startup_lock():
        ownership.require_no_transition(ownership.receipt_path(plan.project))
        selected = project(docker_client(), plan)
        images = check_destination(selected, manifest)
        key = selected.selection()
        selected.check_inputs(key)
        path = ownership.receipt_path(plan.project)
        ownership.reserve(path, key)
        for role, image in images.items():
            docker_operation(
                selected.docker,
                ["image", "tag", image, f"{plan.project}-{role}:latest"],
                timeout=10,
            )
        docker_operation(
            selected.docker,
            [
                *selected.args,
                "create",
                "--no-recreate",
                "--no-build",
                "--pull",
                "never",
            ],
            env=selected.env,
            timeout=CREATE_TIMEOUT,
        )
        current = selected.observe()
        if stopped_images(selected, current, fresh=True) != images:
            raise ValueError
        transfer(selected, images["backend"], "restore", stream, manifest.sha256)
        final = selected.observe()
        if (
            final.resources != current.resources
            or stopped_images(selected, final, fresh=True) != images
        ):
            raise ValueError
        selected.check_inputs(key)
        if revision() != manifest.revision:
            raise ValueError
        ownership.complete(path, key, final.resources)
    report(
        "PASS",
        "restore-complete",
        "Verified data was restored into a new stopped deployment. Use launcher resume to start it.",
    )


def parse(argv: Sequence[str] | None) -> tuple[str, Selection, Path, str | None]:
    parser = argparse.ArgumentParser(
        description=__doc__, allow_abbrev=False, exit_on_error=False
    )
    parser.add_argument("action", choices=("backup", "verify", "restore"))
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--project")
    parser.add_argument("--env-file", type=Path)
    parser.add_argument(
        "--manifest-sha256",
        help="Separately recorded manifest SHA-256. Required for restore.",
    )
    parser.add_argument(
        "--mode", choices=("standalone", "batch", "stream"), default="standalone"
    )
    args, extra = parser.parse_known_args(argv)
    action = cast("str", args.action)
    if args.mode != "standalone":
        raise PreflightError(
            "backup-topology",
            "Distributed backup and restore require coordinated storage and ownership fencing.",
        )
    trusted_digest = cast("str | None", args.manifest_sha256)
    if (
        extra
        or (action == "restore" and (not args.project or trusted_digest is None))
        or (action == "verify" and (args.project or args.env_file))
        or (action == "backup" and trusted_digest is not None)
        or (trusted_digest is not None and not archive.HEX64.fullmatch(trusted_digest))
    ):
        raise UsageError
    plan = deployment_selection(
        args.mode, args.project, False, False, False, args.env_file
    )
    return action, plan, archive.archive_path(args.archive), trusted_digest


def main(argv: Sequence[str] | None = None) -> int:
    try:
        action, plan, path, trusted_digest = parse(argv)
        if action == "backup":
            backup(plan, path)
        else:
            with archive.checked_archive(path, trusted_digest) as (manifest, stream):
                if action == "restore":
                    restore(plan, manifest, stream)
                else:
                    report(
                        "PASS",
                        "backup-verified",
                        "The standalone archive structure and SHA-256 match its manifest.",
                    )
    except (UsageError, argparse.ArgumentError):
        report("BLOCKER", "usage", "Unsupported backup arguments. See --help.")
        return 2
    except PreflightError as exc:
        report("BLOCKER", *exc.args)
        return 1
    except (
        OSError,
        ValueError,
        ConfigError,
        KeyError,
        IndexError,
        TypeError,
        RuntimeError,
        subprocess.TimeoutExpired,
    ):
        report(
            "BLOCKER",
            "backup",
            "Could not confirm a required archive or deployment check. Inspect the private archive and pending project before retrying.",
        )
        return 1
    except KeyboardInterrupt:
        report(
            "BLOCKER",
            "interrupted",
            "Interrupted. Inspect the private archive and project before retrying.",
        )
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
