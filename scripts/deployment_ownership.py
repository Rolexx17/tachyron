# Copyright (c) 2026 Hans Valerie
"""Record and confirm the identity of a fresh local Compose deployment."""

import json
import os
import re
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import sleep
from typing import Literal, cast

from scripts.compose_preflight import ROOT, Docker, PreflightError, Selection
from scripts.deployment_permissions import protect_windows, verify_private_root
from scripts.preflight_config import Model, file_bytes, local_path
from scripts.preflight_project import inventory, rows

Ownership = dict[str, str | None]
Phase = Literal["running", "stopped", "partial"]
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
MOUNT_INSPECT_BATCH = 32


def digest(value: object) -> str:
    """Hash stable JSON without retaining the values in the receipt."""
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def receipt_directory(*, create: bool = False) -> Path:
    """Locate the owner-protected receipt directory on the local host."""
    try:
        root = local_path(str(Path.home() / ".tachyron-deployments"))
        if root != root.resolve():
            raise ValueError
    except (RuntimeError, ValueError, OSError):
        raise PreflightError(
            "deployment-owner", "Use a direct local ownership directory."
        ) from None
    if create and not root.exists():
        root.mkdir(mode=0o700)
        if os.name == "nt":
            protect_windows(root)
    if root.exists():
        verify_private_root(root)
    return root


def receipt_path(project: str) -> Path:
    return receipt_directory() / f"{project}.json"


def read_receipt(path: Path) -> Ownership | None:
    """Distinguish no receipt from an invalid or interrupted one."""
    if path.is_symlink():
        raise PreflightError(
            "deployment-owner", "Ownership evidence is not a direct file."
        )
    try:
        payload = json.loads(file_bytes(path, 4096))
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        raise PreflightError(
            "deployment-owner", "Ownership evidence is incomplete or unreadable."
        ) from None
    if (
        not isinstance(payload, dict)
        or set(cast("dict[str, object]", payload)) != {"selection", "resources"}
        or not isinstance(payload["selection"], str)
        or not (payload["resources"] is None or isinstance(payload["resources"], str))
    ):
        raise PreflightError(
            "deployment-owner", "Ownership evidence has an unsupported format."
        )
    return {"selection": payload["selection"], "resources": payload["resources"]}


def reserve(path: Path, selection: str) -> None:
    """Persist the pending intent before allowing a fresh Compose startup."""
    try:
        with path.open("x", encoding="utf-8") as stream:
            json.dump({"selection": selection, "resources": None}, stream)
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError:
        raise PreflightError(
            "deployment-owner",
            "Ownership evidence already exists. Inspect status before choosing another project.",
        ) from None


def retry_sharing(operation: Callable[[], object]) -> None:
    """Retry briefly when Windows temporarily locks a verified local path."""
    for delay in (0.05, 0.1, 0.2, 0.4, 0.8, 0.0):
        try:
            operation()
        except PermissionError as error:
            if not delay or getattr(error, "winerror", None) not in {5, 32, 33}:
                raise
            sleep(delay)
        else:
            return


def write_record(
    path: Path, payload: Mapping[str, object], *, exclusive: bool = False
) -> None:
    """Publish a flushed private record without exposing a partial JSON document."""
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump(dict(payload), stream)
            stream.flush()
            os.fsync(stream.fileno())

        # Callers serialize publication with the launcher lock. Moving the file
        # avoids leaving a second link if the writer dies just after publication.
        def publish() -> None:
            if exclusive:
                try:
                    path.lstat()
                except FileNotFoundError:
                    pass
                else:
                    raise FileExistsError
            source.replace(path)

        source = temporary
        retry_sharing(publish)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def complete(path: Path, selection: str, resources: str) -> None:
    """Atomically replace the pending intent after observing the full project."""
    write_record(path, {"selection": selection, "resources": resources})


TLS_INPUTS = (
    "coordinator/allow.json",
    *(
        f"{role}/{name}"
        for role in ("coordinator", "worker1", "worker2")
        for name in ("ca.pem", "cert.pem", "key.pem")
    ),
)


def private_input_paths(plan: Selection) -> list[str]:
    """Identify provisioned credentials in the original receipt hash order."""
    if plan.env_file is None or plan.mode == "standalone":
        return []
    files = ["deployment.json", "observer.json", "operator.token"]
    files.extend(f"tls/{name}" for name in TLS_INPUTS)
    if plan.mode == "stream":
        files.extend(
            (
                "authorization.conf",
                "consumer.password",
                "operator.password",
                "producer/password",
                "producer/input",
            )
        )
    return files


def selection_bytes(plan: Selection, names: list[str]) -> dict[str, str]:
    """Read the same bounded private inputs as the original selection check."""
    if plan.env_file is None:
        return {}
    bundle = plan.env_file.parent
    return {
        name: sha256(file_bytes(bundle / name, 2**20)).hexdigest() for name in names
    }


def selection_context(
    docker: Docker,
    args: list[str],
    model: Model,
    inputs: tuple[bytes, ...],
) -> list[object]:
    """Read the engine and fixed Compose components of a selection fingerprint."""
    try:
        engine = docker.call("info", "--format", "{{.ID}}")
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(
            "docker-engine", "Could not verify the local Docker engine identity."
        ) from None
    if not engine or len(engine) > 128:
        raise PreflightError(
            "docker-engine", "Docker did not report a usable engine identity."
        )
    stock_binds = {
        mount["source"]
        for service in model["services"].values()
        for mount in service.get("volumes", [])
        if mount["type"] == "bind" and not Path(mount["source"]).is_absolute()
    }
    stock_inputs = {
        name: sha256(file_bytes(ROOT / name, 2**20)).hexdigest() for name in stock_binds
    }
    return [engine, args, model, [item.hex() for item in inputs], stock_inputs]


def selection_key(
    docker: Docker,
    plan: Selection,
    args: list[str],
    model: Model,
    inputs: tuple[bytes, ...],
) -> str:
    """Bind ownership to the engine, exact invocation and original input order."""
    context = selection_context(docker, args, model, inputs)
    private = selection_bytes(plan, private_input_paths(plan))
    return digest([*context, list(private.values())])


def renewal_path(receipt: Path) -> Path:
    """Locate a project's TLS transition record alongside its ownership receipt."""
    return receipt.with_suffix(".renewal.json")


def rotation_path(receipt: Path) -> Path:
    """Locate a project's secret transition record."""
    return receipt.with_suffix(".rotation.json")


def require_no_rotation(receipt: Path) -> None:
    """Block lifecycle operations even if the rotation record cannot be read."""
    try:
        rotation_path(receipt).lstat()
    except FileNotFoundError:
        return
    raise PreflightError(
        "rotation-pending",
        "Secret rotation is pending. Use recover-secrets before other operations.",
    )


def require_no_transition(receipt: Path) -> None:
    require_no_rotation(receipt)
    require_no_renewal(receipt)


def require_no_renewal(receipt: Path) -> None:
    """Treat even unreadable and dangling transition records as pending."""
    try:
        renewal_path(receipt).lstat()
    except FileNotFoundError:
        return
    raise PreflightError(
        "renewal-pending",
        "Certificate renewal is pending. Use recover-certificates before other operations.",
    )


def listed_services(
    docker: Docker, args: list[str], env: dict[str, str]
) -> list[Model]:
    """Support both Compose JSON arrays and newline-delimited service rows."""
    output = docker.call(
        *args, "ps", "--all", "--no-trunc", "--format", "json", env=env
    )
    if output.startswith("["):
        return json.loads(output)
    return [json.loads(line) for line in output.splitlines()]


def expected_names(model: Model, kind: str) -> set[str]:
    """Select named resources used by the active service roster."""
    if kind == "volumes":
        keys = {
            mount["source"]
            for service in model["services"].values()
            for mount in service.get("volumes", [])
            if mount["type"] == "volume" and mount.get("source")
        }
    else:
        keys = {
            key
            for service in model["services"].values()
            for key in (service.get("networks") or {"default": None})
        }
    return {model[kind][key]["name"] for key in keys}


def inspect_resources(
    docker: Docker, kind: str, names: set[str], columns: str
) -> list[list[object]]:
    """Require an inspection row for each expected resource, in receipt order."""
    if not names:
        return []
    ordered = sorted(names)
    items = rows(
        docker.call(
            kind, "inspect", "--format", "[{{json .Name}}," + columns + "]", *ordered
        )
    )
    if [row[0] for row in items] != ordered:
        raise ValueError
    return items


def volume_fingerprints(docker: Docker, names: set[str]) -> list[list[object]]:
    """Identify retained local volumes by their creation and mount metadata."""
    volumes = inspect_resources(
        docker,
        "volume",
        names,
        "{{json .CreatedAt}},{{json .Mountpoint}},{{json .Labels}},{{json .Options}}",
    )
    if any(not created or not mountpoint for _, created, mountpoint, _, _ in volumes):
        raise ValueError
    return volumes


def network_identifiers(
    docker: Docker, names: set[str], containers: frozenset[str]
) -> list[list[object]]:
    """Check network attachments and record IDs independently of endpoint state."""
    networks = inspect_resources(
        docker, "network", names, "{{json .Id}},{{json .Containers}}"
    )
    if any(
        set(cast("dict[str, object] | None", endpoints) or {}) - containers
        for _, _, endpoints in networks
    ):
        raise PreflightError(
            "deployment-conflict",
            "A project network has unverified container attachments.",
        )
    return [[name, identifier] for name, identifier, _ in networks]


def named_mounts(mounts: object) -> set[str]:
    """Read actual named-volume attachments from one container inspection."""
    if not isinstance(mounts, list):
        raise TypeError
    entries = cast("list[Model]", mounts)
    if any(
        not isinstance(mount["Type"], str) or not mount["Type"] for mount in entries
    ):
        raise ValueError
    names = {mount["Name"] for mount in entries if mount["Type"] == "volume"}
    if any(not isinstance(name, str) or not name for name in names):
        raise ValueError
    return names


def inspect_volume_attachments(
    docker: Docker, batch: list[str], names: set[str], owned: frozenset[str]
) -> set[str]:
    """Verify a bounded batch of container mount observations."""
    mounts = rows(
        docker.call(
            "container",
            "inspect",
            "--format",
            "[{{json .Id}},{{json .Mounts}}]",
            *batch,
        )
    )
    if sorted(row[0] for row in mounts) != sorted(batch):
        raise ValueError
    observed: set[str] = set()
    for identifier, entries in mounts:
        attached = named_mounts(entries) & names
        if attached and identifier not in owned:
            raise PreflightError(
                "deployment-conflict",
                "A persistent project volume has an unverified container attachment.",
            )
        observed.update(attached)
    return observed


def require_exclusive_volumes(
    docker: Docker, model: Model, owned: frozenset[str]
) -> None:
    """Refuse mutations without complete attachment evidence across the engine."""
    names = expected_names(model, "volumes")
    if not names:
        return
    try:
        identifiers = docker.call(
            "container", "ls", "--all", "--no-trunc", "--quiet"
        ).splitlines()
        listed = set(identifiers)
        if (
            not owned.issubset(listed)
            or len(listed) != len(identifiers)
            or not all(CONTAINER_ID.fullmatch(item) for item in listed)
        ):
            raise ValueError
        observed: set[str] = set()
        for offset in range(0, len(identifiers), MOUNT_INSPECT_BATCH):
            batch = identifiers[offset : offset + MOUNT_INSPECT_BATCH]
            observed.update(inspect_volume_attachments(docker, batch, names, owned))
        if observed != names:
            raise ValueError
    except PreflightError:
        raise
    except (
        OSError,
        ValueError,
        IndexError,
        KeyError,
        TypeError,
        subprocess.TimeoutExpired,
    ):
        raise PreflightError(
            "deployment-inventory",
            "Could not verify all attachments to the project's persistent volumes.",
        ) from None


@dataclass(frozen=True)
class Observation:
    resources: str
    phase: Phase
    published: bool
    containers: frozenset[str]
    startup_failed: bool = False


def phase(rows_: list[Model]) -> Phase:
    """Treat the stream initializer as a successful one-shot service."""
    if all(
        (row["State"] == "exited" and row["ExitCode"] == 0)
        if row["Service"] == "stream-init"
        else row["State"] == "running" and row["Health"] in {"", "healthy"}
        for row in rows_
    ):
        return "running"
    if all(row["State"] in {"exited", "created"} for row in rows_):
        return "stopped"
    return "partial"


def startup_failed(service: Model) -> bool:
    """Identify a service that cannot complete post-start readiness."""
    state = service["State"]
    if service["Service"] == "stream-init" and state == "exited":
        return service["ExitCode"] != 0
    return (
        state in {"dead", "exited", "paused", "removing"}
        or service["Health"] == "unhealthy"
    )


def observe(
    docker: Docker, plan: Selection, model: Model, args: list[str], env: dict[str, str]
) -> Observation:
    """Confirm namespace integrity and the complete existing resource set."""
    try:
        namespace, published = inventory(
            docker.call, plan.project, ROOT, plan.files, model
        )
        if namespace == "clear":
            raise PreflightError(
                "deployment-missing", "The recorded project resources are missing."
            )
        if namespace != "matching":
            raise PreflightError(
                "deployment-conflict",
                "Project resources are missing or have conflicting ownership.",
            )
        services = listed_services(docker, args, env)
        identifiers = {row["Service"]: row["ID"] for row in services}
        if len(identifiers) != len(services) or set(identifiers) != set(
            model["services"]
        ):
            raise PreflightError(
                "deployment-partial",
                "The selected project is missing services or has unexpected services.",
            )
        if not all(
            row["Project"] == plan.project and CONTAINER_ID.fullmatch(row["ID"])
            for row in services
        ):
            raise PreflightError(
                "deployment-conflict",
                "Could not verify the selected service identities.",
            )
        containers = frozenset(identifiers.values())
        volumes = volume_fingerprints(docker, expected_names(model, "volumes"))
        networks = network_identifiers(
            docker, expected_names(model, "networks"), containers
        )
        return Observation(
            digest([identifiers, [volumes, networks]]),
            phase(services),
            published,
            containers,
            any(startup_failed(service) for service in services),
        )
    except PreflightError:
        raise
    except (
        OSError,
        ValueError,
        IndexError,
        KeyError,
        TypeError,
        subprocess.TimeoutExpired,
    ):
        raise PreflightError(
            "deployment-inventory",
            "Could not verify all project containers, networks and persistent volumes.",
        ) from None


def scoped_states(docker: Docker, project: str) -> tuple[int, int, int, int]:
    """Count label-scoped resources when the deployment has no verified receipt."""
    scope = f"label=com.docker.compose.project={project}"
    try:
        containers = docker.call(
            "container", "ls", "--all", "--filter", scope, "--format", "{{.State}}"
        ).splitlines()
        volumes = docker.call("volume", "ls", "--filter", scope, "--quiet").splitlines()
        networks = docker.call(
            "network", "ls", "--filter", scope, "--quiet"
        ).splitlines()
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(
            "docker-engine",
            "Docker is unavailable or did not report project resources in time.",
        ) from None
    return len(containers), containers.count("running"), len(volumes), len(networks)
