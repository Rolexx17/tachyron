# Copyright (c) 2026 Hans Valerie
"""Prepare, start and manage an owned local Tachyron Compose deployment."""

import argparse
import json
import os
import subprocess
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from time import monotonic, sleep
from typing import Literal, cast

from scripts import deployment_ownership as ownership
from scripts.compose_preflight import (
    ROOT,
    ComposeSettings,
    Docker,
    PreflightError,
    Selection,
    UsageError,
    capacity,
    check_namespace,
    check_startup,
    compose_command,
    compose_env,
    deployment_selection,
    docker_client,
    engine_info,
    model_services,
    private_config,
    render,
    report,
)
from scripts.preflight_config import ConfigError, Model, bind, disjoint_batch_dataset
from scripts.preflight_project import dashboard_port

WAIT_TIMEOUT = 420
START_TIMEOUT = 720
READ_FILES = """
import os
import sys
from pathlib import Path
if os.getuid() != 10001:
    sys.exit(1)
for value in sys.argv[1:]:
    path = Path(value)
    if path.is_dir():
        with os.scandir(path):
            pass
    else:
        with path.open('rb') as stream:
            stream.read(1)
"""
AUTH_PROBE = """
from http.client import HTTPConnection
from pathlib import Path
connection = HTTPConnection('127.0.0.1', 8000, timeout=3)
path = '/api/distributed/v1/summary'
headers = {'X-Tachyron-Request': '1'}
try:
    connection.request('GET', path, headers=headers)
    denied = connection.getresponse()
    status = denied.status
    denied.read(1024)
    connection.close()
    if status != 401:
        raise SystemExit(1)
    with Path('/run/operator-token').open('rb') as capability:
        token = capability.read(131).decode('ascii').strip()
    connection.request('GET', path, headers={**headers, 'Authorization': 'Bearer ' + token})
    if connection.getresponse().status != 200:
        raise SystemExit(1)
finally:
    connection.close()
"""


def parse(
    argv: Sequence[str] | None,
) -> tuple[str, Selection, Path | None, Path | None]:
    """Require an explicit action and constrain distributed flags to managed bundles."""
    parser = argparse.ArgumentParser(
        description=__doc__, exit_on_error=False, allow_abbrev=False
    )
    parser.add_argument(
        "action",
        nargs="?",
        choices=(
            "prepare",
            "start",
            "status",
            "stop",
            "resume",
            "restart",
            "renew-certificates",
            "recover-certificates",
            "rotate-operator-token",
            "rotate-broker-secrets",
            "recover-secrets",
        ),
    )
    parser.add_argument(
        "--mode", choices=("standalone", "batch", "stream"), default="standalone"
    )
    parser.add_argument("--project")
    parser.add_argument(
        "--config-dir",
        type=Path,
        help="Private directory for a distributed deployment.",
    )
    parser.add_argument(
        "--input",
        type=Path,
        help="Batch input directory or one stream input file for prepare.",
    )
    parser.add_argument("--topology", action="store_true")
    parser.add_argument("--storage-fourth", action="store_true")
    parser.add_argument(
        "--env-file", type=Path, help="Explicit standalone interpolation file."
    )
    parser.add_argument(
        "--compromised",
        action="store_true",
        help="Forbid rollback of revoked credentials.",
    )
    parser.add_argument(
        "--rollback",
        action="store_true",
        help="Recover an uncommitted routine renewal by restoring valid originals.",
    )
    args, extra = parser.parse_known_args(argv)
    distributed = args.mode != "standalone"
    renewing = args.action in {"renew-certificates", "recover-certificates"}
    rotating = args.action in {
        "rotate-operator-token",
        "rotate-broker-secrets",
        "recover-secrets",
    }
    if (
        extra
        or args.action is None
        or ((renewing or rotating) and not distributed)
        or (args.action == "rotate-broker-secrets" and args.mode != "stream")
        or (args.compromised and not renewing)
        or (args.compromised and args.rollback)
        or (args.rollback and args.action != "recover-certificates")
        or (not distributed and args.config_dir is not None)
        or (distributed and args.config_dir is None and args.action != "status")
        or (distributed and args.env_file is not None)
        or (args.action == "prepare" and (not distributed or args.input is None))
        or (args.action != "prepare" and args.input is not None)
    ):
        raise UsageError
    env_file = args.config_dir / "compose.env" if args.config_dir else args.env_file
    plan = deployment_selection(
        args.mode,
        args.project,
        distributed,
        args.topology,
        args.storage_fourth,
        env_file,
    )
    action = args.action
    if args.compromised:
        action = (
            "renew-compromised"
            if action == "renew-certificates"
            else "recover-compromised"
        )
    if args.rollback:
        action = "rollback-certificates"
    return action, plan, args.config_dir, args.input


@contextmanager
def startup_lock() -> Generator[None, None, None]:
    """Serialize changes within the same protected receipt directory."""
    lock = ownership.receipt_directory(create=True) / "operation.lock"
    try:
        lock.mkdir(mode=0o700)
    except FileExistsError:
        raise PreflightError(
            "startup-lock",
            "Another launcher operation may be active. Inspect the lock before retrying.",
        ) from None
    created = lock.lstat()
    try:
        yield
    finally:
        current = lock.lstat()
        if (
            not os.path.samestat(created, current)
            or created.st_ctime_ns != current.st_ctime_ns
        ):
            raise PreflightError(
                "startup-lock",
                "The operation lock changed. Preserve it for inspection.",
            )
        lock.rmdir()


def interpolation(plan: Selection) -> ComposeSettings:
    """Use one settings snapshot and isolate bundle-managed variables from the shell."""
    flags, env = compose_env(plan)
    if plan.mode != "standalone":
        env = {
            key: value
            for key, value in env.items()
            if not key.upper().startswith("TACHYRON_")
        }
    env["COMPOSE_REMOVE_ORPHANS"] = "false"
    return flags, env


def fingerprint(plan: Selection, settings: ComposeSettings) -> tuple[bytes, ...]:
    """Detect changes to Compose files or the chosen interpolation file during checks."""
    flags, _ = settings
    files = (*plan.files, Path(flags[1])) if flags else plan.files
    return tuple(sha256(path.read_bytes()).digest() for path in files)


def start_stack(docker: Docker, args: list[str], env: dict[str, str]) -> None:
    """Request one bounded, non-recreating Compose startup."""
    if docker.context is None:
        raise PreflightError(
            "docker-context", "A verified local Docker context is required."
        )
    cmd = [
        docker.executable,
        "--context",
        docker.context,
        *args,
        "up",
        "--detach",
        "--build",
        "--no-recreate",
        "--wait",
        "--wait-timeout",
        str(WAIT_TIMEOUT),
    ]
    try:
        result = subprocess.run(  # noqa: S603 -- Fixed startup operation for the verified Compose selection.
            cmd,
            cwd=ROOT,
            env=env,
            timeout=START_TIMEOUT,
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(
            "startup",
            "Docker startup was interrupted or timed out. Inspect the selected project for partial resources.",
        ) from None
    if result.returncode:
        if b"all predefined address pools have been fully subnetted" in result.stderr:
            raise PreflightError(
                "startup",
                "Docker's default network address pools are exhausted. Review network capacity before retrying.",
            )
        raise PreflightError(
            "startup",
            "Compose did not confirm startup. Inspect the selected project for partial resources.",
        )
    report(
        "PASS",
        "containers",
        "Compose confirmed the expected service startup conditions.",
    )


def dashboard_responds() -> bool:
    """Check loopback HTTP health without sending any operator capability."""
    connection = HTTPConnection("127.0.0.1", 8000, timeout=2)
    try:
        connection.request("GET", "/health")
        response = connection.getresponse()
        return response.status == 200 and json.loads(response.read(512)) == {
            "status": "ok"
        }
    except (OSError, HTTPException, ValueError):
        return False
    finally:
        connection.close()


def dashboard_health() -> None:
    """Allow the gateway to bind after Compose observes a running container."""
    deadline = monotonic() + 12
    while monotonic() < deadline:
        if dashboard_responds():
            report(
                "PASS",
                "dashboard-health",
                "Loopback dashboard and API health are reachable.",
            )
            return
        sleep(0.25)
    raise PreflightError(
        "dashboard-health",
        "The dashboard HTTP health probe failed. Inspect the selected project.",
    )


def verify_container_files(
    docker: Docker,
    args: list[str],
    env: dict[str, str],
    plan: Selection,
) -> None:
    """Exercise the required mounts under each running service's configured UID."""
    role = "coordinator" if plan.mode == "batch" else "consumer"
    tls = ("/tls/ca.pem", "/tls/cert.pem", "/tls/key.pem")
    paths = (*tls, "/tls/allow.json", "/run/distributed.json", "/run/operator-token")
    if plan.mode == "batch":
        paths += ("/inputs",)
    else:
        paths += ("/run/consumer-password", "/producer/password", "/producer/input")
    if plan.topology:
        paths += ("/run/tachyron-topology",)
    for service, mounts in ((role, paths), ("worker1", tls), ("worker2", tls)):
        try:
            docker.call(
                *args,
                "exec",
                "-T",
                service,
                "/app/.venv/bin/python",
                "-c",
                READ_FILES,
                *mounts,
                env=env,
            )
        except (OSError, subprocess.TimeoutExpired):
            raise PreflightError(
                "container-access",
                f"Could not verify required mounts as UID 10001 in {service}.",
            ) from None
    report(
        "PASS",
        "container-access",
        "Running services could access the required private mounts as UID 10001.",
    )


def verify_operator(
    docker: Docker, args: list[str], env: dict[str, str], mode: str
) -> None:
    """Probe the API from its own container so the token never enters host argv or output."""
    role = "coordinator" if mode == "batch" else "consumer"
    try:
        docker.call(
            *args,
            "exec",
            "-T",
            role,
            "/app/.venv/bin/python",
            "-c",
            AUTH_PROBE,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(
            "operator-access",
            "The operator API access check failed. Inspect the selected API service.",
        ) from None
    report(
        "PASS",
        "operator-access",
        "The API denied a missing capability and accepted the mounted operator token.",
    )
    report(
        "UNKNOWN",
        "workload-readiness",
        "Use Distributed diagnostics and Infrastructure for dependencies, worker sessions and committed results. Workloads start only on operator request.",
    )


def check_batch_dataset_mount(model: Model, env_file: Path | None) -> None:
    """Keep the effective coordinator dataset bind separate from the managed bundle."""
    if env_file is None:
        raise UsageError
    dataset = bind(model["services"]["coordinator"], "/inputs")
    disjoint_batch_dataset(dataset, env_file.parent)


def check_running(
    docker: Docker, plan: Selection, args: list[str], env: dict[str, str]
) -> None:
    """Verify process health and access while leaving workload admission to the operator."""
    dashboard_health()
    if plan.mode != "standalone":
        docker.deadline = monotonic() + 35
        verify_container_files(docker, args, env, plan)
        verify_operator(docker, args, env, plan.mode)


def start(plan: Selection) -> None:
    """Check and start the same invocation, keeping failed resources for inspection."""
    with startup_lock():
        path = ownership.receipt_path(plan.project)
        ownership.require_no_transition(path)
        docker = docker_client()
        settings = interpolation(plan)
        before = fingerprint(plan, settings)
        model = check_startup(docker, plan, settings)
        report("PASS", "preflight", "Fresh startup prerequisites passed.")
        check_namespace(docker, plan, model)
        if fingerprint(plan, settings) != before:
            raise PreflightError(
                "compose-config",
                "Compose inputs changed during preflight. Run startup again.",
            )
        if plan.mode == "batch":
            check_batch_dataset_mount(model, plan.env_file)
        args, env = compose_command(plan, settings)
        key = ownership.selection_key(docker, plan, args, model, before)
        ownership.reserve(path, key)
        start_stack(docker, args, env)
        docker.deadline = monotonic() + 35
        current = ownership.observe(docker, plan, model, args, env)
        if (
            ownership.selection_key(
                docker, plan, args, model, fingerprint(plan, settings)
            )
            != key
        ):
            raise PreflightError(
                "deployment-selection",
                "Deployment inputs or engine changed during startup. Inspect the pending project.",
            )
        ownership.complete(path, key, current.resources)
        check_running(docker, plan, args, env)


def run_lifecycle_step(
    docker: Docker, args: list[str], env: dict[str, str], step: Literal["stop", "start"]
) -> None:
    """Use Compose ordering and grace periods while keeping all existing resources."""
    if docker.context is None:
        raise PreflightError(
            "docker-context", "A verified local Docker context is required."
        )
    try:
        result = subprocess.run(  # noqa: S603 -- Fixed operations on the verified Compose invocation.
            [docker.executable, "--context", docker.context, *args, step],
            cwd=ROOT,
            env=env,
            timeout=START_TIMEOUT,
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if result.returncode:
            raise OSError
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(
            "deployment-transition",
            "Compose did not confirm the transition. Run status before retrying.",
        ) from None
    docker.deadline = monotonic() + 35


def check_resume(
    docker: Docker, plan: Selection, settings: ComposeSettings, model: Model
) -> None:
    """Check current capacity, private inputs and the effective dataset before resuming."""
    cores, memory = engine_info(docker, plan.mode)
    services = model["services"]
    capacity(services, cores, memory)
    private_config(docker, plan, services, settings)
    if plan.mode == "batch":
        check_batch_dataset_mount(model, plan.env_file)


def check_resume_port(current: ownership.Observation) -> None:
    if not current.published and dashboard_port() != "free":
        raise PreflightError(
            "dashboard-port",
            "The loopback dashboard port is occupied or could not be verified.",
        )


def describe_unverified(
    docker: Docker, plan: Selection, record: ownership.Ownership | None
) -> None:
    """Report label-only observations without admitting them as ownership evidence."""
    count, running, volumes, networks = ownership.scoped_states(docker, plan.project)
    report(
        "UNKNOWN",
        "deployment-owner",
        f"Unverified project labels show {running}/{count} running containers, {volumes} volumes and {networks} networks.",
    )
    if record is None:
        report(
            "UNKNOWN", "deployment-status", "No launcher ownership receipt was found."
        )
    elif record["resources"] is None:
        report(
            "UNKNOWN",
            "deployment-status",
            "Initial startup was interrupted or incomplete.",
        )
    else:
        report(
            "UNKNOWN",
            "deployment-status",
            "Supply the original private directory and selection to verify ownership.",
        )


@dataclass(frozen=True)
class OwnedDeployment:
    """Hold one verified selection and recheck its resources across a transition."""

    docker: Docker
    plan: Selection
    settings: ComposeSettings
    model: Model
    inputs: tuple[bytes, ...]
    receipt: ownership.Ownership
    args: list[str]
    env: dict[str, str]

    def current_inputs(self) -> tuple[bytes, ...]:
        return fingerprint(self.plan, self.settings)

    def observe(self) -> ownership.Observation:
        current = ownership.observe(
            self.docker, self.plan, self.model, self.args, self.env
        )
        if current.resources != self.receipt["resources"]:
            raise PreflightError(
                "deployment-conflict",
                "A recorded container, network or volume was replaced. Preserve remaining resources for inspection.",
            )
        return current

    def step(
        self, operation: Literal["stop", "start"], current: ownership.Observation
    ) -> None:
        ownership.require_exclusive_volumes(self.docker, self.model, current.containers)
        run_lifecycle_step(self.docker, self.args, self.env, operation)


def resolve_selection(
    docker: Docker, plan: Selection, receipt: ownership.Ownership
) -> OwnedDeployment:
    """Render the exact requested invocation for ownership verification."""
    settings = interpolation(plan)
    inputs = fingerprint(plan, settings)
    model = render(docker, plan, settings=settings)
    model_services(model, plan)
    args, env = compose_command(plan, settings)
    return OwnedDeployment(docker, plan, settings, model, inputs, receipt, args, env)


def verify_selection(
    docker: Docker, plan: Selection, receipt: ownership.Ownership
) -> OwnedDeployment:
    """Reconstruct and verify the invocation from the retained selection."""
    owned = resolve_selection(docker, plan, receipt)
    if receipt["selection"] != ownership.selection_key(
        docker, plan, owned.args, owned.model, owned.inputs
    ):
        raise PreflightError(
            "deployment-selection",
            "The engine, checkout, Compose selection or private configuration changed. Use the original deployment settings.",
        )
    return owned


def stop_owned(
    deployment: OwnedDeployment, current: ownership.Observation
) -> ownership.Observation:
    """Confirm the existing services stop without replacing their resources."""
    if current.phase == "stopped":
        return current
    deployment.step("stop", current)
    stopped = deployment.observe()
    if stopped.phase != "stopped":
        raise PreflightError(
            "deployment-partial",
            "Some owned services have not stopped. Run status before retrying.",
        )
    return stopped


def ready_after_start(current: ownership.Observation) -> bool:
    """Distinguish a service failure from a deployment still starting."""
    if current.startup_failed:
        raise PreflightError(
            "deployment-partial",
            "An owned service failed during startup. Run status before retrying.",
        )
    return current.phase == "running"


def wait_for_owned_services(deployment: OwnedDeployment) -> None:
    """Poll readiness and recheck receipt identities within one monotonic budget."""
    deadline = monotonic() + WAIT_TIMEOUT
    while (now := monotonic()) < deadline:
        deployment.docker.deadline = min(now + 35, deadline)
        if ready_after_start(deployment.observe()) and monotonic() < deadline:
            return
        sleep(max(0, min(1, deadline - monotonic())))
    raise PreflightError(
        "deployment-partial",
        "Owned services did not become ready before the startup deadline. Run status before retrying.",
    )


def resume_owned(
    deployment: OwnedDeployment, current: ownership.Observation, *, restarting: bool
) -> None:
    """Revalidate after a stop, then start the recorded services if needed."""
    if current.phase == "running":
        return
    if restarting:
        check_resume_port(current)
    inputs = fingerprint(deployment.plan, deployment.settings)
    if deployment.receipt["selection"] != ownership.selection_key(
        deployment.docker, deployment.plan, deployment.args, deployment.model, inputs
    ):
        raise PreflightError(
            "compose-config", "Deployment inputs changed before resume."
        )
    deployment.step("start", current)
    wait_for_owned_services(deployment)


def transition_owned(
    action: str, deployment: OwnedDeployment, current: ownership.Observation
) -> None:
    """Run prerequisites before stopping, then check process startup separately."""
    if action != "stop":
        check_resume(
            deployment.docker, deployment.plan, deployment.settings, deployment.model
        )
        check_resume_port(current)
    if fingerprint(deployment.plan, deployment.settings) != deployment.inputs:
        raise PreflightError(
            "compose-config", "Compose inputs changed during lifecycle checks."
        )
    if action in {"stop", "restart"}:
        current = stop_owned(deployment, current)
    if action == "stop":
        report(
            "PASS",
            "deployment-status",
            "Owned services are stopped. Containers, volumes and networks were retained.",
        )
        return
    resume_owned(deployment, current, restarting=action == "restart")
    check_running(deployment.docker, deployment.plan, deployment.args, deployment.env)


def describe_owned(current: ownership.Observation) -> None:
    report(
        "PASS", "deployment-status", f"Owned project process state is {current.phase}."
    )
    report(
        "UNKNOWN",
        "workload-readiness",
        "Use the dashboard and retained receipts to verify workload state.",
    )


def lifecycle(action: str, plan: Selection) -> None:
    """Dispatch read-only status and owned lifecycle requests."""
    path = ownership.receipt_path(plan.project)
    renewing = action in {
        "renew-certificates",
        "renew-compromised",
        "recover-certificates",
        "rollback-certificates",
        "recover-compromised",
    }
    rotating = action in {
        "rotate-operator-token",
        "rotate-broker-secrets",
        "recover-secrets",
    }
    if not rotating:
        ownership.require_no_rotation(path)
    if not renewing:
        ownership.require_no_renewal(path)
    docker = docker_client()
    record = ownership.read_receipt(path)
    if (
        record is None
        or record["resources"] is None
        or (plan.mode != "standalone" and plan.env_file is None)
    ):
        if action != "status":
            raise PreflightError(
                "deployment-owner",
                "No completed matching launcher ownership receipt. Run status to inspect the project.",
            )
        describe_unverified(docker, plan, record)
        return
    if rotating:
        from scripts.deployment_rotation import rotate  # noqa: PLC0415 -- Rotation is distributed-only.

        rotate(resolve_selection(docker, plan, record), path, action)
        return
    if action in {
        "renew-certificates",
        "renew-compromised",
        "recover-certificates",
        "rollback-certificates",
        "recover-compromised",
    }:
        from scripts.deployment_renewal import renew  # noqa: PLC0415 -- Renewal is distributed-only.

        renewal_action = cast(
            "Literal['renew-certificates', 'renew-compromised', 'recover-certificates', 'rollback-certificates', 'recover-compromised']",
            action,
        )
        renew(resolve_selection(docker, plan, record), path, renewal_action)
        return
    deployment = verify_selection(docker, plan, record)
    current = deployment.observe()
    if action == "status":
        describe_owned(current)
        return
    transition_owned(action, deployment, current)


def main(argv: Sequence[str] | None = None) -> int:
    """Run one explicit launcher operation with sanitized outcomes."""
    try:
        action, plan, root, source = parse(argv)
        if root is not None and action in {"prepare", "start", "resume", "restart"}:
            from scripts.deployment_config import prepare, verify_bundle  # noqa: PLC0415 -- TLS tooling is distributed-only.

            if action == "prepare" and source is not None:
                with startup_lock():
                    ownership.require_no_transition(
                        ownership.receipt_path(plan.project)
                    )
                    prepare(root, plan, source)
                report(
                    "PASS",
                    "prepared",
                    "Private configuration was created for the selected project.",
                )
                return 0
            ownership.require_no_transition(ownership.receipt_path(plan.project))
            verify_bundle(root, plan)
            report(
                "PASS",
                "prepared",
                "Private configuration matches the selected project.",
            )
        if action == "start":
            start(plan)
        elif action == "status":
            lifecycle(action, plan)
        else:
            with startup_lock():
                lifecycle(action, plan)
    except (UsageError, argparse.ArgumentError):
        report("BLOCKER", "usage", "Unsupported launcher arguments. See --help.")
        return 2
    except ImportError:
        report(
            "BLOCKER",
            "credentials",
            "Use the locked development environment for distributed TLS provisioning.",
        )
        return 1
    except PreflightError as exc:
        check, message = exc.args
        report("BLOCKER", check, message)
        return 1
    except ConfigError as exc:
        report("BLOCKER", "private-config", str(exc))
        return 1
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        IndexError,
        TimeoutError,
        subprocess.TimeoutExpired,
    ):
        report(
            "BLOCKER",
            "launcher",
            "A required launcher operation failed. Check files, permissions and partial resources before retrying.",
        )
        return 1
    except KeyboardInterrupt:
        report(
            "BLOCKER",
            "interrupted",
            "Interrupted. Inspect the selected project and private directory before retrying.",
        )
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
