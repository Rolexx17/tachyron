# Copyright (c) 2026 Hans Valerie
"""Exercise launcher ownership and credentials without starting a real engine."""

import json
import os
import subprocess
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives import serialization

from scripts import compose_launch as launch
from scripts import compose_preflight as preflight
from scripts import deployment_config as config
from scripts.preflight_config import ConfigError, check_tls

SENTINEL = "disposable-private-sentinel"


@pytest.fixture
def local_permissions(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave OS permission application to the separately exercised live probe."""
    for method in ("protect_windows", "verify_private_root", "grant_container_reads"):
        monkeypatch.setattr(config, method, Mock())


@pytest.fixture
def simulated_receipt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Use real receipt persistence with a synthetic Docker observation."""
    monkeypatch.setattr(
        launch.ownership, "receipt_path", Mock(return_value=tmp_path / "ownership.json")
    )
    monkeypatch.setattr(
        launch.ownership, "selection_key", Mock(return_value="selection")
    )
    monkeypatch.setattr(
        launch.ownership,
        "observe",
        Mock(
            return_value=launch.ownership.Observation(
                "resources", "running", True, frozenset()
            )
        ),
    )


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["start", "--mode", "batch"],
        ["start", "--project", SENTINEL + "/"],
        ["prepare"],
        ["start", "--input", SENTINEL],
        ["start", "--config-dir", SENTINEL],
        ["start", "--topology"],
    ],
)
def test_launch_requires_explicit_supported_selection(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
) -> None:
    start = Mock()
    monkeypatch.setattr(launch, "start", start)
    assert launch.main(argv) == 2
    assert SENTINEL not in capsys.readouterr().out
    start.assert_not_called()


def test_standalone_needs_no_private_bundle(monkeypatch: pytest.MonkeyPatch) -> None:
    start = Mock()
    verification = Mock(
        side_effect=AssertionError("standalone does not use private configuration")
    )
    monkeypatch.setattr(config, "verify_bundle", verification)
    monkeypatch.setattr(launch, "start", start)
    assert launch.main(["start"]) == 0
    start.assert_called_once_with(
        preflight.Selection("standalone", "tachyron", False, False, False, None)
    )
    verification.assert_not_called()


def test_preflight_shares_interpolation_with_start(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    simulated_receipt: None,
) -> None:
    private, inputs = tmp_path / "private", tmp_path / "inputs"
    private.mkdir()
    inputs.mkdir()
    env_file = private / "read only settings.env"
    env_file.write_text("TACHYRON_BATCH_ID=template\n", encoding="ascii")
    plan = preflight.Selection("batch", "example", True, True, True, env_file)
    docker = preflight.Docker("docker")
    docker.context = "desktop-linux"
    monkeypatch.setenv("TACHYRON_BATCH_ID", SENTINEL)
    monkeypatch.setenv("COMPOSE_FILE", SENTINEL)
    monkeypatch.setenv("COMPOSE_REMOVE_ORPHANS", "true")
    monkeypatch.setattr(launch, "startup_lock", nullcontext)
    monkeypatch.setattr(launch, "docker_client", Mock(return_value=docker))
    perform = Mock()
    checked = Mock(return_value=batch_mount_model(inputs))
    monkeypatch.setattr(launch, "check_startup", checked)
    for method in (
        "check_namespace",
        "dashboard_health",
        "verify_container_files",
        "verify_operator",
    ):
        monkeypatch.setattr(launch, method, Mock())
    monkeypatch.setattr(launch, "start_stack", perform)
    launch.start(plan)
    docker_arg, checked_plan, settings = checked.call_args.args
    assert docker_arg is docker
    assert checked_plan == plan
    actual: tuple[preflight.Docker, list[str], dict[str, str]] = perform.call_args.args
    assert actual == (docker, *preflight.compose_command(plan, settings))
    assert "TACHYRON_BATCH_ID" not in actual[2]
    assert "COMPOSE_FILE" not in actual[2]
    assert actual[2]["COMPOSE_REMOVE_ORPHANS"] == "false"
    assert actual[2]["COMPOSE_PROFILES"] == "distributed,storage-fourth"
    assert str(env_file) in actual[1]
    assert list(map(str, plan.files)) == [
        value for value in actual[1] if value.endswith(".yaml")
    ]


def test_changed_interpolation_refuses_startup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    env_file = tmp_path / "settings.env"
    env_file.write_text("TACHYRON_COMPOSE_CPUS=4\n", encoding="ascii")

    def check(*_args: object) -> preflight.Model:
        env_file.write_text("TACHYRON_COMPOSE_CPUS=8\n", encoding="ascii")
        return {"services": {}}

    monkeypatch.setattr(launch, "startup_lock", nullcontext)
    monkeypatch.setattr(launch, "docker_client", Mock())
    monkeypatch.setattr(launch, "check_namespace", Mock())
    monkeypatch.setattr(launch, "check_startup", check)
    startup = Mock()
    monkeypatch.setattr(launch, "start_stack", startup)
    assert launch.main(["start", "--env-file", str(env_file)]) == 1
    assert "BLOCKER compose-config" in capsys.readouterr().out
    startup.assert_not_called()


@pytest.mark.parametrize(
    "reason", ["dashboard-port", "docker-engine", "project-ownership"]
)
def test_startup_never_calls_compose_up_after_failed_preflight(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    reason: str,
) -> None:
    monkeypatch.setattr(launch, "startup_lock", nullcontext)
    monkeypatch.setattr(launch, "docker_client", Mock())
    monkeypatch.setattr(
        launch,
        "check_startup",
        Mock(side_effect=preflight.PreflightError(reason, "Blocked.")),
    )
    startup = Mock()
    monkeypatch.setattr(launch, "start_stack", startup)
    assert launch.main(["start"]) == 1
    assert f"BLOCKER {reason}" in capsys.readouterr().out
    startup.assert_not_called()


@pytest.mark.parametrize("failure", [True, False], ids=["timeout", "partial-start"])
def test_start_stack_reports_failure_without_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    failure: bool,
) -> None:
    docker = preflight.Docker("docker")
    docker.context = "desktop-linux"
    runner = Mock(
        side_effect=subprocess.TimeoutExpired(SENTINEL, 1) if failure else None,
        return_value=subprocess.CompletedProcess(
            ["docker"], 1, stderr=SENTINEL.encode()
        ),
    )
    monkeypatch.setattr(launch.subprocess, "run", runner)
    with pytest.raises(preflight.PreflightError, match=r"^\('startup',") as error:
        launch.start_stack(docker, ["compose", "-p", "example"], {})
    assert SENTINEL not in str(error.value)
    argv = runner.call_args.args[0]
    assert argv[:6] == [
        "docker",
        "--context",
        "desktop-linux",
        "compose",
        "-p",
        "example",
    ]
    assert "up" in argv
    assert "--no-recreate" in argv
    assert runner.call_args.kwargs["timeout"] == launch.START_TIMEOUT
    assert runner.call_args.kwargs["stderr"] == subprocess.PIPE
    runner.assert_called_once()


def test_exhausted_pool_is_reported_without_engine_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker = preflight.Docker("docker")
    docker.context = "desktop-linux"
    failure = subprocess.CompletedProcess(
        ["docker"],
        1,
        stderr=f"{SENTINEL} all predefined address pools have been fully subnetted".encode(),
    )
    monkeypatch.setattr(launch.subprocess, "run", Mock(return_value=failure))
    with pytest.raises(
        preflight.PreflightError, match="network address pools are exhausted"
    ) as error:
        launch.start_stack(docker, ["compose", "-p", "example"], {})
    assert SENTINEL not in str(error.value)


def test_dashboard_health_allows_a_bounded_startup_delay(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    probe = Mock(side_effect=[False, True])
    sleep = Mock()
    monkeypatch.setattr(launch, "dashboard_responds", probe)
    monkeypatch.setattr(launch, "sleep", sleep)
    launch.dashboard_health()
    assert probe.call_count == 2
    sleep.assert_called_once_with(0.25)
    assert "PASS dashboard-health" in capsys.readouterr().out


def test_fixed_container_probes_compile() -> None:
    assert compile(launch.READ_FILES, "uid-probe", "exec")
    assert compile(launch.AUTH_PROBE, "operator-probe", "exec")


def test_launcher_lock_is_exclusive_and_released_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        launch.ownership, "receipt_directory", Mock(return_value=tmp_path)
    )
    with (
        launch.startup_lock(),
        pytest.raises(preflight.PreflightError, match="Another launcher operation"),
        launch.startup_lock(),
    ):
        pytest.fail("acquired a competing startup lock")
    with pytest.raises(ValueError, match="abort"), launch.startup_lock():
        raise ValueError("abort")
    assert list(tmp_path.iterdir()) == []


def bundle_selection(root: Path, mode: str) -> preflight.Selection:
    return preflight.Selection(
        mode, "fresh-project", True, True, False, root / config.ENV_FILE
    )


def dataset_alias(path: Path, target: Path) -> Path:
    try:
        path.symlink_to(target, target_is_directory=True)
    except (NotImplementedError, OSError):
        pytest.skip("Directory symlinks are unavailable")
    return path


def batch_mount_model(source: Path) -> preflight.Model:
    return {
        "services": {
            "coordinator": {
                "volumes": [
                    {
                        "type": "bind",
                        "source": str(source),
                        "target": "/inputs",
                        "read_only": True,
                    }
                ]
            }
        }
    }


@pytest.mark.parametrize("alias", [False, True], ids=["direct", "symlink"])
def test_batch_prepare_refuses_bundle_inside_dataset(
    tmp_path: Path,
    local_permissions: None,
    simulated_receipt: None,
    capsys: pytest.CaptureFixture[str],
    alias: bool,
) -> None:
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    root = inputs / SENTINEL
    dataset = dataset_alias(tmp_path / "alias", inputs) if alias else inputs
    result = launch.main(
        [
            "prepare",
            "--mode",
            "batch",
            "--project",
            "fresh-project",
            "--config-dir",
            str(root),
            "--input",
            str(dataset),
        ]
    )
    assert result == 1
    output = capsys.readouterr()
    assert "BLOCKER private-config" in output.out
    assert "must be disjoint" in output.out
    assert SENTINEL not in output.out + output.err
    assert not root.exists()


@pytest.mark.parametrize(
    "bind_source", ["parent", "same", "child", "symlink", "sibling"]
)
def test_batch_start_checks_effective_dataset_against_existing_bundle(
    tmp_path: Path,
    local_permissions: None,
    simulated_receipt: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    bind_source: str,
) -> None:
    root, inputs = tmp_path / SENTINEL, tmp_path / f"{SENTINEL}-inputs"
    inputs.mkdir()
    config.prepare(root, bundle_selection(root, "batch"), inputs)
    key = root / "tls" / "worker1" / "key.pem"
    original_key = key.read_bytes()
    source = {
        "parent": tmp_path,
        "same": root,
        "child": root / "tls",
        "sibling": inputs,
    }.get(bind_source)
    if source is None:
        source = dataset_alias(tmp_path / "alias", root)
    monkeypatch.setattr(launch, "startup_lock", nullcontext)
    monkeypatch.setattr(
        launch, "docker_client", Mock(return_value=preflight.Docker("docker"))
    )
    monkeypatch.setattr(
        launch, "check_startup", Mock(return_value=batch_mount_model(source))
    )
    for method in (
        "check_namespace",
        "dashboard_health",
        "verify_container_files",
        "verify_operator",
    ):
        monkeypatch.setattr(launch, method, Mock())
    startup = Mock()
    monkeypatch.setattr(launch, "start_stack", startup)

    result = launch.main(
        [
            "start",
            "--mode",
            "batch",
            "--project",
            "fresh-project",
            "--config-dir",
            str(root),
            "--topology",
        ]
    )

    if bind_source == "sibling":
        assert result == 0
        startup.assert_called_once()
    else:
        assert result == 1
        startup.assert_not_called()
        output = capsys.readouterr()
        assert "BLOCKER private-config" in output.out
        assert "must be disjoint" in output.out
        assert SENTINEL not in output.out + output.err
    assert key.read_bytes() == original_key


def test_linux_acl_grants_only_the_service_uid_access_to_mounts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(config.platform, "system", lambda: "Linux")
    monkeypatch.setattr(config.os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(config.shutil, "which", Mock(return_value="/usr/bin/setfacl"))
    permissions = Mock()
    monkeypatch.setattr(config, "permission_command", permissions)
    config.grant_container_reads(tmp_path, "stream", True)
    args = permissions.call_args.args
    assert args[1:4] == ("-R", "-m", "u:10001:rX")
    assert set(args[4:]) == {
        str(tmp_path / name)
        for name in (
            "observer.json",
            "operator.token",
            "tls",
            "consumer.password",
            "operator.password",
            "producer",
            "topology",
        )
    }


@pytest.mark.parametrize("mode", ["batch", "stream"])
def test_generated_bundles_use_real_mtls_and_preserve_identity(
    tmp_path: Path,
    local_permissions: None,
    mode: str,
) -> None:
    root = tmp_path / "private bundle"
    source = tmp_path / "input"
    if mode == "batch":
        source.mkdir()
    else:
        source.write_bytes(b"synthetic input")
    plan = bundle_selection(root, mode)
    config.prepare(root, plan, source)
    config.verify_bundle(root, plan)
    role = "coordinator" if mode == "batch" else "consumer"
    services: dict[str, dict[str, object]] = {}
    for label, folder in (
        (role, "coordinator"),
        ("worker1", "worker1"),
        ("worker2", "worker2"),
    ):
        services[label] = {
            "volumes": [
                {
                    "type": "bind",
                    "read_only": True,
                    "target": "/tls",
                    "source": str(root / "tls" / folder),
                }
            ]
        }
    check_tls(services, role)
    token = (root / "operator.token").read_bytes()
    observer = (root / "observer.json").read_bytes()
    assert len(token) >= 32
    assert (root / "topology").is_dir()
    if mode == "stream":
        secrets = [
            (root / path).read_bytes()
            for path in (
                "operator.password",
                "consumer.password",
                "producer/password",
            )
        ]
        assert len({token, *secrets}) == 4
        assert json.loads(observer)["broker"]["inputs"] == {"input": "/producer/input"}
        auth = (root / "authorization.conf").read_text().removeprefix("authorization: ")
        rules = {row["user"]: row["permissions"] for row in json.loads(auth)["users"]}
        assert rules["producer1"]["publish"] == ["tachyron.ingress.producer1"]
        assert all(
            rule["subscribe"] == [f"_INBOX.{role}.>"] for role, rule in rules.items()
        )
    elif os.name == "posix":
        assert (root / "tls/coordinator/key.pem").stat().st_mode & 0o077 == 0
    with pytest.raises(ConfigError, match="already exists"):
        config.prepare(root, plan, source)
    assert (root / "operator.token").read_bytes() == token
    assert (root / "observer.json").read_bytes() == observer


def test_bundle_rejects_modified_selection_and_same_public_key(
    tmp_path: Path,
    local_permissions: None,
) -> None:
    root, inputs = tmp_path / "private", tmp_path / "inputs"
    inputs.mkdir()
    plan = bundle_selection(root, "batch")
    config.prepare(root, plan, inputs)
    mismatch = preflight.Selection(
        "batch", "other-project", True, True, False, plan.env_file
    )
    with pytest.raises(ConfigError, match="differs"):
        config.verify_bundle(root, mismatch)
    first = (root / "tls" / "worker1" / "key.pem").read_bytes()
    key = serialization.load_pem_private_key(first, password=None)
    alternate = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )
    assert first != alternate
    (root / "tls" / "worker2" / "key.pem").write_bytes(alternate)
    with pytest.raises(ConfigError, match="distinct TLS keys"):
        config.verify_bundle(root, plan)


def test_interrupted_preparation_is_never_reused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    local_permissions: None,
) -> None:
    root, inputs = tmp_path / "private", tmp_path / "inputs"
    inputs.mkdir()
    plan = bundle_selection(root, "batch")
    monkeypatch.setattr(config, "prepare_tls", Mock(side_effect=KeyboardInterrupt))
    with pytest.raises(KeyboardInterrupt):
        config.prepare(root, plan, inputs)
    assert root.is_dir()
    assert not (root / config.MANIFEST).exists()
    with pytest.raises(ConfigError, match="incomplete"):
        config.verify_bundle(root, plan)
    with pytest.raises(ConfigError, match="already exists"):
        config.prepare(root, plan, inputs)
