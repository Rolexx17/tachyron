# Copyright (c) 2026 Hans Valerie
"""Test ownership and lifecycle refusal without modifying Docker resources."""

import json
import subprocess
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from typing import cast
from unittest.mock import Mock, call

import pytest

from scripts import compose_launch as launch
from scripts import compose_preflight as preflight
from scripts import deployment_config as config
from scripts import deployment_ownership as owner

PLAN = preflight.Selection("standalone", "tachyron", False, False, False, None)
OWNED_ID = "a" * 64
FOREIGN_ID = "b" * 64
CONTAINERS = frozenset({OWNED_ID})
RUNNING = owner.Observation("original", "running", True, CONTAINERS)
STOPPED = owner.Observation("original", "stopped", False, CONTAINERS)
PARTIAL = owner.Observation("original", "partial", False, CONTAINERS)


@pytest.fixture
def receipt(tmp_path: Path) -> Path:
    return tmp_path / "deployment.json"


@pytest.fixture
def controller(
    monkeypatch: pytest.MonkeyPatch, receipt: Path
) -> tuple[Mock, Mock, Mock]:
    """Drive the real CLI and receipt with a controlled local engine view."""
    docker = preflight.Docker("docker")
    docker.context = "desktop-linux"
    model: preflight.Model = {
        "services": {
            "backend": {},
            "dashboard": {
                "ports": [
                    {
                        "host_ip": "127.0.0.1",
                        "published": "8000",
                        "target": 8080,
                        "protocol": "tcp",
                    }
                ]
            },
        }
    }
    monkeypatch.setattr(launch, "startup_lock", nullcontext)
    monkeypatch.setattr(launch, "docker_client", Mock(return_value=docker))
    monkeypatch.setattr(launch, "render", Mock(return_value=model))
    monkeypatch.setattr(launch, "interpolation", Mock(return_value=([], {})))
    monkeypatch.setattr(launch, "dashboard_port", Mock(return_value="free"))
    monkeypatch.setattr(owner, "receipt_path", Mock(return_value=receipt))
    monkeypatch.setattr(owner, "selection_key", Mock(return_value="selection"))
    observe = Mock(return_value=RUNNING)
    mutate = Mock()
    probes = Mock()
    monkeypatch.setattr(owner, "observe", observe)
    monkeypatch.setattr(launch, "run_lifecycle_step", mutate)
    monkeypatch.setattr(launch, "check_resume", Mock())
    monkeypatch.setattr(launch, "check_running", probes)
    return observe, mutate, probes


def test_receipt_remains_pending_until_completed(receipt: Path) -> None:
    assert owner.read_receipt(receipt) is None
    owner.reserve(receipt, "selection")
    assert owner.read_receipt(receipt) == {"selection": "selection", "resources": None}
    with pytest.raises(preflight.PreflightError, match="already exists"):
        owner.reserve(receipt, "another")
    owner.complete(receipt, "selection", "original")
    assert owner.read_receipt(receipt) == {
        "selection": "selection",
        "resources": "original",
    }
    assert list(receipt.parent.iterdir()) == [receipt]


def test_selection_is_bound_to_engine_and_exact_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = preflight.Docker("docker")
    monkeypatch.setattr(
        docker,
        "call",
        Mock(side_effect=["engine-a", "engine-b", "engine-a", "engine-a"]),
    )
    args = ["compose", "--project-directory", str(preflight.ROOT), "-p", PLAN.project]
    model: preflight.Model = {"services": {}}
    original = owner.selection_key(docker, PLAN, args, model, (b"first",))
    assert owner.selection_key(docker, PLAN, args, model, (b"first",)) != original
    assert owner.selection_key(docker, PLAN, args, model, (b"updated",)) != original
    assert (
        owner.selection_key(
            docker, PLAN, [*args, "--profile", "extra"], model, (b"first",)
        )
        != original
    )


@pytest.mark.parametrize(
    "registered", [False, True], ids=["foreign", "interrupted-start"]
)
def test_unverified_deployment_can_be_inspected_but_not_stopped(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    registered: bool,
) -> None:
    if registered:
        owner.reserve(receipt, "selection")
    monkeypatch.setattr(owner, "scoped_states", Mock(return_value=(2, 1, 1, 2)))
    assert launch.main(["status"]) == 0
    assert "1/2 running containers" in capsys.readouterr().out
    assert launch.main(["stop"]) == 1
    controller[0].assert_not_called()
    controller[1].assert_not_called()


@pytest.mark.parametrize(
    ("action", "observed", "steps", "probed"),
    [
        ("stop", (RUNNING, STOPPED), ["stop"], False),
        ("stop", (STOPPED,), [], False),
        ("resume", (STOPPED, RUNNING), ["start"], True),
        ("resume", (RUNNING,), [], True),
        ("resume", (PARTIAL, RUNNING), ["start"], True),
        ("restart", (RUNNING, STOPPED, RUNNING), ["stop", "start"], True),
    ],
)
def test_owned_transitions_preserve_the_same_receipt(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    action: str,
    observed: tuple[owner.Observation, ...],
    steps: list[str],
    probed: bool,
) -> None:
    observe, mutate, probes = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    original = receipt.read_bytes()
    observe.side_effect = observed
    assert launch.main([action]) == 0
    assert [invocation.args[3] for invocation in mutate.call_args_list] == steps
    assert probes.called == probed
    assert receipt.read_bytes() == original


@pytest.mark.parametrize("mode", ["batch", "stream"])
def test_distributed_resume_keeps_profiles_and_mount_selection(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    env_file = bundle / "compose.env"
    env_file.write_text("", encoding="utf-8")
    checked = Mock()
    monkeypatch.setattr(config, "verify_bundle", checked)
    monkeypatch.setattr(
        launch, "interpolation", Mock(return_value=(["--env-file", str(env_file)], {}))
    )
    monkeypatch.setattr(launch, "model_services", Mock())
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    observe, mutate, probes = controller
    observe.side_effect = [STOPPED, RUNNING]

    assert (
        launch.main(
            [
                "resume",
                "--mode",
                mode,
                "--project",
                "test-a",
                "--config-dir",
                str(bundle),
                "--topology",
            ]
        )
        == 0
    )

    checked.assert_called_once()
    selection = checked.call_args.args[1]
    assert selection.project == "test-a"
    assert selection.files[-1].name == f"compose.topology.{mode}.yaml"
    mutate.assert_called_once()
    _, arguments, environment, step = mutate.call_args.args
    assert step == "start"
    assert arguments[arguments.index("-p") + 1] == "test-a"
    assert arguments[arguments.index("--env-file") + 1] == str(env_file)
    assert environment["COMPOSE_PROFILES"] == (
        "distributed" if mode == "batch" else "stream"
    )
    probes.assert_called_once()


@pytest.mark.parametrize("failure", ["selection", "resource", "missing", "port", "tls"])
def test_restart_refuses_before_mutation(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    observe, mutate, _ = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    action = "restart"
    if failure == "selection":
        monkeypatch.setattr(owner, "selection_key", Mock(return_value="changed"))
    elif failure == "resource":
        observe.return_value = owner.Observation(
            "replaced", "stopped", False, CONTAINERS
        )
    elif failure == "missing":
        observe.side_effect = preflight.PreflightError(
            "deployment-missing", "Project is missing."
        )
    elif failure == "port":
        observe.return_value = STOPPED
        action = "resume"
        monkeypatch.setattr(launch, "dashboard_port", Mock(return_value="occupied"))
    else:
        monkeypatch.setattr(
            launch,
            "check_resume",
            Mock(side_effect=preflight.ConfigError("Check TLS credentials.")),
        )
    assert launch.main([action]) == 1
    assert "BLOCKER " in capsys.readouterr().out
    mutate.assert_not_called()


def test_interrupted_stop_preserves_ownership_for_an_explicit_retry(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
) -> None:
    observe, mutate, _ = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    mutate.side_effect = KeyboardInterrupt
    assert launch.main(["stop"]) == 130
    assert owner.read_receipt(receipt) == {
        "selection": "selection",
        "resources": "original",
    }
    observe.side_effect = [PARTIAL, STOPPED]
    mutate.side_effect = None
    assert launch.main(["stop"]) == 0
    assert [invocation.args[3] for invocation in mutate.call_args_list] == [
        "stop",
        "stop",
    ]


def test_restart_checks_port_again_after_stop_before_revalidating_selection(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    observe, mutate, probes = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    observe.side_effect = [RUNNING, STOPPED]
    selection_key = Mock(side_effect=["selection", "changed after stop"])
    monkeypatch.setattr(owner, "selection_key", selection_key)
    monkeypatch.setattr(launch, "dashboard_port", Mock(return_value="occupied"))

    assert launch.main(["restart"]) == 1
    assert "BLOCKER dashboard-port:" in capsys.readouterr().out
    assert [invocation.args[3] for invocation in mutate.call_args_list] == ["stop"]
    selection_key.assert_called_once()
    probes.assert_not_called()
    assert owner.read_receipt(receipt) == {
        "selection": "selection",
        "resources": "original",
    }


def test_stream_initializer_success_is_a_running_stack() -> None:
    init: preflight.Model = {
        "Service": "stream-init",
        "State": "exited",
        "ExitCode": 0,
        "Health": "",
    }
    consumer: preflight.Model = {
        "Service": "consumer",
        "State": "running",
        "ExitCode": 0,
        "Health": "healthy",
    }
    assert owner.phase([init, consumer]) == "running"
    assert not owner.startup_failed(init)
    assert owner.startup_failed({**init, "ExitCode": 1})
    assert not owner.startup_failed({**init, "State": "running"})
    assert owner.startup_failed({**consumer, "State": "exited"})
    assert owner.startup_failed({**consumer, "Health": "unhealthy"})
    assert not owner.startup_failed({**consumer, "Health": "starting"})
    assert owner.phase([{**init, "ExitCode": 1}, consumer]) == "partial"
    assert owner.phase([init, {**consumer, "State": "exited"}]) == "stopped"


def test_required_volume_and_network_fingerprints_detect_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = preflight.Docker("docker")
    model: preflight.Model = {
        "services": {
            "backend": {
                "volumes": [{"type": "volume", "source": "state"}],
                "networks": {"api": None},
            },
        },
        "volumes": {"state": {"name": "tachyron_state"}},
        "networks": {"api": {"name": "tachyron_api"}},
    }
    volume: list[object] = [
        "tachyron_state",
        "initial",
        "/volume",
        {"scope": "tachyron"},
        None,
    ]
    network: list[object] = ["tachyron_api", "network-id", {"owned-container": {}}]
    list_resources = Mock(side_effect=[json.dumps(volume), json.dumps(network)])
    monkeypatch.setattr(docker, "call", list_resources)
    volumes = owner.expected_names(model, "volumes")
    networks = owner.expected_names(model, "networks")
    original = owner.volume_fingerprints(docker, volumes)
    assert original == [volume]
    assert owner.network_identifiers(
        docker, networks, frozenset({"owned-container"})
    ) == [network[:2]]
    assert [invocation.args[-1] for invocation in list_resources.call_args_list] == [
        "tachyron_state",
        "tachyron_api",
    ]
    list_resources.side_effect = [
        json.dumps([volume[0], "later", *volume[2:]]),
    ]
    assert owner.volume_fingerprints(docker, volumes) != original
    list_resources.side_effect = [json.dumps(network)]
    with pytest.raises(
        preflight.PreflightError, match="unverified container attachments"
    ):
        owner.network_identifiers(docker, networks, frozenset({"other-container"}))
    list_resources.side_effect = OSError("missing")
    with pytest.raises(OSError, match="missing"):
        owner.volume_fingerprints(docker, volumes)


def test_observation_keeps_the_existing_receipt_fingerprint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = preflight.Docker("docker")
    model: preflight.Model = {
        "services": {
            "backend": {
                "volumes": [{"type": "volume", "source": "state"}],
                "networks": {"api": None},
            },
        },
        "volumes": {"state": {"name": "tachyron_state"}},
        "networks": {"api": {"name": "tachyron_api"}},
    }
    volume: list[object] = ["tachyron_state", "initial", "/volume", {}, None]
    network: list[object] = ["tachyron_api", "network-id", {OWNED_ID: {}}]
    service = {
        "Service": "backend",
        "ID": OWNED_ID,
        "Project": PLAN.project,
        "State": "running",
        "Health": "",
    }
    monkeypatch.setattr(owner, "inventory", Mock(return_value=("matching", True)))
    monkeypatch.setattr(owner, "listed_services", Mock(return_value=[service]))
    monkeypatch.setattr(
        docker, "call", Mock(side_effect=[json.dumps(volume), json.dumps(network)])
    )

    current = owner.observe(docker, PLAN, model, [], {})

    assert current.resources == owner.digest(
        [{"backend": OWNED_ID}, [[volume], [network[:2]]]]
    )
    assert current.containers == CONTAINERS


@pytest.mark.parametrize(
    ("scenario", "diagnostic"),
    [
        ("owned", ""),
        ("foreign", "deployment-conflict"),
        ("missing-container", "deployment-inventory"),
        ("missing-inspection", "deployment-inventory"),
        ("missing-volume", "deployment-inventory"),
        ("malformed-mounts", "deployment-inventory"),
        ("engine-error", "deployment-inventory"),
    ],
)
def test_stop_requires_exclusive_persistent_volume_attachments(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    scenario: str,
    diagnostic: str,
) -> None:
    observe, mutate, _ = controller
    observe.side_effect = [RUNNING, STOPPED]
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    model: preflight.Model = cast("Mock", launch.render).return_value
    volume = "private-volume-sentinel"
    model["services"]["backend"]["volumes"] = [{"type": "volume", "source": "state"}]
    model["volumes"] = {"state": {"name": volume}}
    mount = {"Type": "volume", "Name": volume}
    owned: list[object] = [OWNED_ID, [mount]]
    foreign: list[object] = [FOREIGN_ID, [{"Type": "bind", "Source": "/unrelated"}]]
    if scenario == "foreign":
        foreign[1] = [mount]
    if scenario == "missing-volume":
        owned[1] = []
    if scenario == "malformed-mounts":
        foreign[1] = None
    listed = (
        FOREIGN_ID if scenario == "missing-container" else f"{OWNED_ID}\n{FOREIGN_ID}"
    )
    inspected = json.dumps(owned)
    if scenario != "missing-inspection":
        inspected += "\n" + json.dumps(foreign)
    report: str | OSError = OSError(volume) if scenario == "engine-error" else inspected
    docker: preflight.Docker = cast("Mock", launch.docker_client).return_value
    query = Mock(side_effect=[listed, report])
    monkeypatch.setattr(docker, "call", query)

    result = launch.main(["stop"])

    assert query.call_args_list[0] == call(
        "container", "ls", "--all", "--no-trunc", "--quiet"
    )
    if diagnostic:
        assert result == 1
        mutate.assert_not_called()
        output = capsys.readouterr()
        assert f"BLOCKER {diagnostic}:" in output.out
        assert volume not in output.out + output.err
        assert FOREIGN_ID not in output.out + output.err
    else:
        assert result == 0
        mutate.assert_called_once()
    assert owner.read_receipt(receipt) == {
        "selection": "selection",
        "resources": "original",
    }


def test_restart_rechecks_volume_attachments_before_start(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    observe, mutate, probes = controller
    observe.side_effect = [RUNNING, STOPPED]
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    guard = Mock(
        side_effect=[
            None,
            preflight.PreflightError(
                "deployment-conflict", "Unverified volume attachment."
            ),
        ]
    )
    monkeypatch.setattr(owner, "require_exclusive_volumes", guard)

    assert launch.main(["restart"]) == 1
    assert "BLOCKER deployment-conflict:" in capsys.readouterr().out
    assert [invocation.args[3] for invocation in mutate.call_args_list] == ["stop"]
    assert guard.call_count == 2
    probes.assert_not_called()


def test_resume_waits_for_the_same_services_to_become_ready(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observe, mutate, probes = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    observe.side_effect = [STOPPED, PARTIAL, PARTIAL, RUNNING]
    wait = Mock()
    monkeypatch.setattr(launch, "sleep", wait)

    assert launch.main(["resume"]) == 0
    assert [invocation.args[3] for invocation in mutate.call_args_list] == ["start"]
    assert observe.call_count == 4
    assert wait.call_count == 2
    probes.assert_called_once()


def test_resume_uses_one_monotonic_readiness_budget(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    observe, mutate, probes = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    observe.side_effect = [STOPPED, PARTIAL, PARTIAL, PARTIAL]
    now = 0.0

    def advance(seconds: float) -> None:
        nonlocal now
        now += seconds

    monkeypatch.setattr(launch, "monotonic", lambda: now)
    monkeypatch.setattr(launch, "sleep", advance)
    monkeypatch.setattr(launch, "WAIT_TIMEOUT", 2.5)

    assert launch.main(["resume"]) == 1
    assert now == pytest.approx(2.5)
    assert observe.call_count == 4
    assert (
        "BLOCKER deployment-partial: Owned services did not become ready before"
        in capsys.readouterr().out
    )
    mutate.assert_called_once()
    probes.assert_not_called()


@pytest.mark.parametrize(
    ("last", "diagnostic"),
    [
        (
            replace(PARTIAL, startup_failed=True),
            "deployment-partial: An owned service failed",
        ),
        (
            replace(RUNNING, resources="replaced"),
            "deployment-conflict: A recorded container",
        ),
    ],
    ids=["service-failure", "identity-change"],
)
def test_resume_refuses_a_failed_or_replaced_service_while_waiting(
    controller: tuple[Mock, Mock, Mock],
    receipt: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    last: owner.Observation,
    diagnostic: str,
) -> None:
    observe, mutate, probes = controller
    owner.reserve(receipt, "selection")
    owner.complete(receipt, "selection", "original")
    observe.side_effect = [STOPPED, PARTIAL, last]
    monkeypatch.setattr(launch, "sleep", Mock())

    assert launch.main(["resume"]) == 1
    assert f"BLOCKER {diagnostic}" in capsys.readouterr().out
    assert [invocation.args[3] for invocation in mutate.call_args_list] == ["start"]
    assert observe.call_count == 3
    probes.assert_not_called()
    assert owner.read_receipt(receipt) == {
        "selection": "selection",
        "resources": "original",
    }


def test_compose_steps_reuse_existing_containers_and_sanitize_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = preflight.Docker("docker")
    docker.context = "desktop-linux"
    runner = Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(launch.subprocess, "run", runner)
    args = ["compose", "-p", "tachyron"]
    launch.run_lifecycle_step(docker, args, {}, "stop")
    launch.run_lifecycle_step(docker, args, {}, "start")
    prefix = ["docker", "--context", "desktop-linux", *args]
    assert [call(invocation.args[0]) for invocation in runner.call_args_list] == [
        call([*prefix, "stop"]),
        call([*prefix, "start"]),
    ]
    runner.side_effect = subprocess.TimeoutExpired("secret", 1)
    with pytest.raises(preflight.PreflightError, match="did not confirm") as error:
        launch.run_lifecycle_step(docker, args, {}, "stop")
    assert "secret" not in str(error.value)
