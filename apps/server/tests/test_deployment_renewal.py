# Copyright (c) 2026 Hans Valerie
"""Characterize managed certificate renewal on a controlled Docker selection."""

from __future__ import annotations

import json
import os
import shutil
import sys
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from unittest.mock import Mock

import pytest
from typing_extensions import override

from scripts import compose_launch as launch
from scripts import compose_preflight as preflight
from scripts import deployment_config as config
from scripts import deployment_ownership as ownership
from scripts import deployment_permissions as permissions
from scripts import deployment_renewal as renewal
from scripts.deployment_config import grant_service_reads
from scripts.preflight_config import ConfigError, ExpiredTLSError, Model, check_tls

IDS = {role: str(i) * 64 for i, role in enumerate(renewal.ROLES, 1)}
RESOURCES = "a" * 64


@dataclass(frozen=True)
class Deployment:
    root: Path
    receipt: Path
    owned: launch.OwnedDeployment

    @property
    def journal(self) -> Path:
        return ownership.renewal_path(self.receipt)

    @property
    def active(self) -> Path:
        return self.root / "tls"

    def current(self) -> launch.OwnedDeployment:
        receipt = ownership.read_receipt(self.receipt)
        assert receipt is not None
        return replace(self.owned, receipt=receipt, inputs=self.owned.current_inputs())

    def hashes(self) -> renewal.Generation | None:
        return renewal.tree(self.active, self.root.stat().st_dev)

    def staged(self) -> Path:
        return next(self.root.glob(".tls-renewal-*/stage"))

    def renew(self) -> None:
        renewal.renew(self.current(), self.receipt, "renew-certificates")

    def recover(self, *, rollback: bool = False) -> None:
        renewal.renew(
            self.current(),
            self.receipt,
            "rollback-certificates" if rollback else "recover-certificates",
        )


@pytest.fixture(params=["batch", "stream"])
def deployment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> Deployment:
    mode = str(request.param)
    root = tmp_path / "private"
    source = tmp_path / "input"
    if mode == "batch":
        source.mkdir()
    else:
        source.write_bytes(b"disposable input")
    plan = preflight.Selection(
        mode, "fixture-renewal", True, False, False, root / config.ENV_FILE
    )
    for method in ("protect_windows", "verify_private_root", "grant_service_reads"):
        monkeypatch.setattr(config, method, Mock())
    for method in (
        "verify_private_root",
        "verify_renewal_access",
        "grant_service_reads",
    ):
        monkeypatch.setattr(renewal, method, Mock())
    config.prepare(root, plan, source)
    names = {
        "coordinator": "consumer" if mode == "stream" else "coordinator",
        "worker1": "worker1",
        "worker2": "worker2",
    }
    sources = {role: str(root / "tls" / role) for role in renewal.ROLES}
    model: Model = {
        "services": {
            names[role]: {
                "volumes": [
                    {
                        "target": "/tls",
                        "type": "bind",
                        "read_only": True,
                        "source": sources[role],
                    }
                ]
            }
            for role in renewal.ROLES
        }
    }

    def docker_call(*args: str) -> str:
        if args[0] == "info":
            return "disposable-engine"
        assert args[:2] == ("container", "inspect")
        return "\n".join(
            json.dumps(
                [
                    ident,
                    names[role],
                    [
                        {
                            "Destination": "/tls",
                            "Type": "bind",
                            "RW": False,
                            "Source": sources[role],
                        }
                    ],
                ]
            )
            for role, ident in IDS.items()
        )

    docker = preflight.Docker("docker")
    monkeypatch.setattr(docker, "call", docker_call)
    settings = launch.interpolation(plan)
    inputs = launch.fingerprint(plan, settings)
    args, env = preflight.compose_command(plan, settings)
    path = tmp_path / "fixture.json"
    key = ownership.selection_key(docker, plan, args, model, inputs)
    ownership.complete(path, key, RESOURCES)
    receipt = ownership.read_receipt(path)
    assert receipt is not None
    monkeypatch.setattr(ownership, "receipt_path", Mock(return_value=path))
    monkeypatch.setattr(ownership, "require_exclusive_volumes", Mock())
    monkeypatch.setattr(
        ownership,
        "observe",
        Mock(
            return_value=ownership.Observation(
                RESOURCES, "stopped", False, frozenset(IDS.values())
            )
        ),
    )
    owned = launch.OwnedDeployment(
        docker, plan, settings, model, inputs, receipt, args, env
    )
    return Deployment(root, path, owned)


def test_renewal_preserves_non_tls_inputs_and_retires_old_ca(
    deployment: Deployment,
) -> None:
    old_receipt = ownership.read_receipt(deployment.receipt)
    old_tls = deployment.hashes()
    fixed = [
        name
        for name in ownership.private_input_paths(deployment.owned.plan)
        if not name.startswith("tls/")
    ]
    old_fixed = ownership.selection_bytes(deployment.owned.plan, fixed)
    deployment.renew()
    current = deployment.current()
    assert current.receipt["resources"] == RESOURCES
    assert current.receipt != old_receipt
    assert ownership.selection_bytes(current.plan, fixed) == old_fixed
    new_tls = deployment.hashes()
    assert new_tls is not None
    assert old_tls is not None
    assert set(new_tls) == set(old_tls)
    assert all(new_tls[name] != old_tls[name] for name in old_tls)
    assert current.receipt["selection"] == ownership.selection_key(
        current.docker, current.plan, current.args, current.model, current.inputs
    )
    assert not deployment.journal.exists()
    assert not list(deployment.root.glob(".tls-renewal-*"))


def interrupt_record_move(fault: pytest.MonkeyPatch, journal: Path) -> None:
    replace_path = Path.replace

    def interrupt_publish(path: Path, target: str | Path) -> Path:
        result = replace_path(path, target)
        if result == journal:
            raise KeyboardInterrupt
        return result

    fault.setattr(Path, "replace", interrupt_publish)


def inject_interruption(
    fault: pytest.MonkeyPatch, deployment: Deployment, boundary: str
) -> None:
    if boundary.startswith("journal"):
        publish = ownership.write_record

        def interrupt_record(
            path: Path, payload: dict[str, object], *, exclusive: bool = False
        ) -> None:
            if boundary == "journal-before":
                raise KeyboardInterrupt
            publish(path, payload, exclusive=exclusive)
            raise KeyboardInterrupt

        fault.setattr(ownership, "write_record", interrupt_record)
    elif boundary == "staging":

        def interrupt_file(path: Path, payload: bytes) -> None:
            path.write_bytes(payload[:5])
            raise KeyboardInterrupt

        fault.setattr(config, "write_private", interrupt_file)
    elif boundary == "staging-acl":
        fault.setattr(
            renewal, "grant_service_reads", Mock(side_effect=KeyboardInterrupt)
        )
    elif boundary.startswith("rename"):
        move = renewal.move

        def interrupt_rename(source: Path, destination: Path) -> None:
            move(source, destination)
            if (
                destination.name
                == {
                    "rename-stage": "stage",
                    "rename-old": "previous",
                    "rename-new": "tls",
                }[boundary]
            ):
                raise KeyboardInterrupt

        fault.setattr(renewal, "move", interrupt_rename)
    elif boundary == "receipt":
        complete = ownership.complete

        def interrupt_commit(path: Path, selection: str, resources: str) -> None:
            complete(path, selection, resources)
            raise KeyboardInterrupt

        fault.setattr(ownership, "complete", interrupt_commit)
    else:
        unlink = Path.unlink

        def interrupt_cleanup(path: Path, *, missing_ok: bool = False) -> None:
            if boundary == "finalize" and path == deployment.journal:
                raise KeyboardInterrupt
            unlink(path, missing_ok=missing_ok)
            if boundary == "cleanup" and path.name == "cert.pem":
                raise KeyboardInterrupt

        fault.setattr(Path, "unlink", interrupt_cleanup)


@pytest.mark.parametrize(
    "boundary",
    [
        "journal-before",
        "journal",
        "journal-moved",
        "staging",
        "staging-acl",
        "rename-stage",
        "rename-old",
        "rename-new",
        "receipt",
        "cleanup",
        "finalize",
    ],
)
def test_process_interruption_is_recoverable(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    """Interrupt each publication boundary with the real journal and directory layout."""
    start_hash = deployment.hashes()
    with monkeypatch.context() as fault:
        if boundary == "journal-moved":
            interrupt_record_move(fault, deployment.journal)
        else:
            inject_interruption(fault, deployment, boundary)
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    if boundary == "journal-before":
        assert not deployment.journal.exists()
        assert deployment.hashes() == start_hash
        deployment.renew()
    else:
        assert deployment.journal.exists()
        for action in ("status", "stop", "resume", "restart"):
            with pytest.raises(preflight.PreflightError, match="renewal is pending"):
                launch.lifecycle(action, deployment.owned.plan)
        deployment.recover()
    assert not deployment.journal.exists()
    assert deployment.hashes() != start_hash
    assert deployment.current().receipt["resources"] == RESOURCES


@pytest.mark.parametrize("compromised", [False, True])
def test_rollback_refuses_compromised_generation(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch, compromised: bool
) -> None:
    original = deployment.hashes()
    receipt = deployment.current().receipt
    move = renewal.move

    def interrupt_move(source: Path, destination: Path) -> None:
        move(source, destination)
        if destination.name == "tls":
            raise KeyboardInterrupt

    with monkeypatch.context() as fault:
        fault.setattr(renewal, "move", interrupt_move)
        with pytest.raises(KeyboardInterrupt):
            renewal.renew(
                deployment.current(),
                deployment.receipt,
                "renew-compromised" if compromised else "renew-certificates",
            )
    if compromised:
        with pytest.raises(preflight.PreflightError, match="Compromised credentials"):
            deployment.recover(rollback=True)
        assert deployment.journal.exists()
        deployment.recover()
        assert deployment.hashes() != original
    else:
        deployment.recover(rollback=True)
        assert deployment.hashes() == original
        assert deployment.current().receipt == receipt
    assert not deployment.journal.exists()


def test_invalid_replacement_cannot_activate(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = deployment.hashes()
    payloads = config.tls_payloads(deployment.owned.plan.mode)
    payloads["worker2/key.pem"] = payloads["worker1/key.pem"]
    with monkeypatch.context() as fault:
        fault.setattr(renewal, "tls_payloads", Mock(return_value=payloads))
        with pytest.raises(ConfigError, match="distinct TLS keys"):
            deployment.renew()
    assert deployment.hashes() == original
    assert deployment.journal.exists()
    deployment.recover(rollback=True)
    assert deployment.hashes() == original


def test_recovery_refuses_changed_fixed_input_and_unexpected_file(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = deployment.hashes()
    with monkeypatch.context() as fault:
        inject_interruption(fault, deployment, "staging-acl")
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    token = deployment.root / "operator.token"
    old = token.read_bytes()
    token.write_bytes(b"another credential")
    with pytest.raises(preflight.PreflightError, match="Could not verify"):
        deployment.recover()
    token.write_bytes(old)
    work = next(deployment.root.glob(".tls-renewal-*"))
    unknown = work / "stage" / "worker1" / "unexpected"
    unknown.write_text("foreign", encoding="utf-8")
    with pytest.raises(preflight.PreflightError, match="Could not verify"):
        deployment.recover()
    assert deployment.hashes() == original
    assert unknown.read_text(encoding="utf-8") == "foreign"
    assert deployment.journal.exists()


def test_renewal_refuses_actual_mount_drift_and_abandoned_lock(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = deployment.hashes()
    fn = deployment.owned.docker.call

    def writable(*args: str) -> str:
        return fn(*args).replace('"RW": false', '"RW": true')

    with monkeypatch.context() as fault:
        fault.setattr(deployment.owned.docker, "call", writable)
        with pytest.raises(preflight.PreflightError, match="Could not verify"):
            deployment.renew()
    lock = deployment.receipt.parent / "operation.lock"
    lock.mkdir()
    monkeypatch.setattr(ownership, "receipt_directory", Mock(return_value=lock.parent))
    with (
        pytest.raises(preflight.PreflightError, match="operation may be active"),
        launch.startup_lock(),
    ):
        pytest.fail("an abandoned lock was adopted")
    assert lock.is_dir()
    assert deployment.hashes() == original
    assert not deployment.journal.exists()


def test_hardlinked_private_key_is_rejected(deployment: Deployment) -> None:
    linked = deployment.root / "unexpected-link"
    linked.hardlink_to(deployment.active / "worker1" / "key.pem")
    with pytest.raises(preflight.PreflightError, match="Could not verify"):
        deployment.renew()
    assert linked.is_file()
    assert not deployment.journal.exists()


def test_renewal_rename_sharing_error_is_retried_without_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class SharingError(PermissionError):
        winerror = 32

    source, destination = tmp_path / "stage", tmp_path / "tls"
    source.mkdir()
    rename = Path.rename
    attempts = 0

    def sometimes_locked(path: Path, target: str | Path) -> Path:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise SharingError
        return rename(path, target)

    monkeypatch.setattr(Path, "rename", sometimes_locked)
    wait = Mock()
    monkeypatch.setattr(ownership, "sleep", wait)
    renewal.move(source, destination)
    assert destination.is_dir()
    assert attempts == 2
    wait.assert_called_once_with(0.05)


class Earlier(datetime):
    @classmethod
    @override
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return datetime.now(tz or UTC) - timedelta(days=91)


def test_expired_original_allows_forward_recovery_only(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    unavailable = deployment.root / "initial-fixture-tls"
    deployment.active.rename(unavailable)
    with monkeypatch.context() as clock:
        clock.setattr(config, "datetime", Earlier)
        config.prepare_tls(deployment.active, deployment.owned.plan.mode)
    owned = deployment.current()
    key = ownership.selection_key(
        owned.docker, owned.plan, owned.args, owned.model, owned.inputs
    )
    ownership.complete(deployment.receipt, key, RESOURCES)
    with monkeypatch.context() as fault:
        fault.setattr(renewal, "move", Mock(side_effect=KeyboardInterrupt))
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    with pytest.raises(ConfigError, match="trusted chains"):
        deployment.recover(rollback=True)
    assert deployment.journal.exists()
    deployment.recover()
    assert not deployment.journal.exists()
    assert deployment.current().receipt["selection"] != key


@pytest.mark.parametrize(
    "boundary", ["staging-acl", "rename-old", "rename-new", "receipt"]
)
def test_expired_replacement_recovery(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    original = deployment.current().receipt
    mode = deployment.owned.plan.mode
    with monkeypatch.context() as clock:
        clock.setattr(config, "datetime", Earlier)
        expired = config.tls_payloads(mode)
    with monkeypatch.context() as fault:
        fault.setattr(renewal, "tls_payloads", Mock(return_value=expired))
        # Only setup models a time when these exact bytes were eligible for activation.
        fault.setattr(renewal, "check_tls", Mock())
        inject_interruption(fault, deployment, boundary)
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    intent = renewal.read_intent(deployment.journal)
    assert intent is not None
    assert intent["new"] == renewal.generation(expired)
    if boundary == "receipt":
        assert deployment.current().receipt["selection"] == intent["after"]
        with pytest.raises(preflight.PreflightError, match="Could not verify"):
            deployment.recover(rollback=True)
        leaf = deployment.active / "worker2" / "cert.pem"
        leaf.write_bytes(b"wrong leaf")
        with pytest.raises(preflight.PreflightError, match="Could not verify"):
            deployment.recover()
        leaf.write_bytes(expired["worker2/cert.pem"])
        deployment.recover()
        assert deployment.hashes() == intent["new"]
        assert deployment.current().receipt["selection"] == intent["after"]
        role = "coordinator" if mode == "batch" else "consumer"
        with pytest.raises(ExpiredTLSError, match="trusted chains"):
            check_tls(deployment.current().model["services"], role)
        deployment.renew()
    else:
        assert deployment.current().receipt == original
        if boundary == "rename-new":
            # Leave a partial fresh write after the expired active tree was retired.
            with monkeypatch.context() as fault:
                inject_interruption(fault, deployment, "staging")
                with pytest.raises(KeyboardInterrupt):
                    deployment.recover()
            assert deployment.current().receipt == original
            assert not deployment.active.exists()
        deployment.recover()
    assert not deployment.journal.exists()
    assert deployment.hashes() not in (intent["old"], intent["new"])
    current = deployment.current()
    assert current.receipt["resources"] == original["resources"]
    assert current.receipt["selection"] == ownership.selection_key(
        current.docker, current.plan, current.args, current.model, current.inputs
    )


def test_recovery_rejects_staged_credential_mismatch_before_acl_grant(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = deployment.current().receipt
    with monkeypatch.context() as fault:
        inject_interruption(fault, deployment, "staging-acl")
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    leaf = deployment.staged() / "worker1" / "cert.pem"
    leaf.write_bytes(b"different staged certificate")
    grant = Mock()
    monkeypatch.setattr(renewal, "grant_service_reads", grant)
    with pytest.raises(preflight.PreflightError, match="Could not verify"):
        deployment.recover()
    grant.assert_not_called()
    assert leaf.read_bytes() == b"different staged certificate"
    assert deployment.current().receipt == original


@pytest.mark.skipif(
    sys.platform != "linux"
    or not (shutil.which("getfacl") and shutil.which("setfacl"))
    or getattr(os, "getuid", lambda: -1)() in {10001, 65534},
    reason="requires Linux ACL utilities and a distinct fixture owner",
)
@pytest.mark.parametrize("interrupted", ["before-acl", "partial-acl", "foreign-acl"])
def test_native_linux_stage_acl_recovery(
    deployment: Deployment, monkeypatch: pytest.MonkeyPatch, interrupted: str
) -> None:
    grant_service_reads([deployment.active])
    monkeypatch.setattr(
        renewal, "verify_renewal_access", permissions.verify_renewal_access
    )
    setfacl = shutil.which("setfacl")
    assert setfacl is not None

    def interrupt(paths: list[Path], *, recursive: bool = True) -> None:
        stage = deployment.staged()
        assert not recursive
        assert set(paths) == {
            stage,
            *(stage / role for role in renewal.ROLES),
            *(stage / name for name in ownership.TLS_INPUTS),
        }
        if interrupted != "before-acl":
            uid = 65534 if interrupted == "foreign-acl" else 10001
            permissions.permission_command(
                Path(setfacl),
                "-m",
                f"u:{uid}:r--",
                str(paths[0] / "coordinator" / "key.pem"),
            )
        raise KeyboardInterrupt

    original = deployment.current().receipt
    with monkeypatch.context() as fault:
        fault.setattr(renewal, "grant_service_reads", interrupt)
        with pytest.raises(KeyboardInterrupt):
            deployment.renew()
    stage = deployment.staged()
    intent = renewal.read_intent(deployment.journal)
    assert intent is not None
    with pytest.raises(ConfigError, match="private permissions"):
        permissions.verify_renewal_access([stage / "worker2" / "key.pem"], service=True)
    monkeypatch.setattr(renewal, "grant_service_reads", grant_service_reads)
    if interrupted == "foreign-acl":
        with pytest.raises(ConfigError, match="private permissions"):
            deployment.recover()
        assert deployment.current().receipt == original
        assert deployment.staged() == stage
        return
    deployment.recover()
    assert (
        renewal.tree(deployment.active, deployment.root.stat().st_dev, service=True)
        == intent["new"]
    )
    assert deployment.current().receipt["selection"] == intent["after"]
    assert not deployment.journal.exists()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows native DACL check")
def test_renewal_checks_native_windows_acl(tmp_path: Path) -> None:
    root = tmp_path / "private"
    root.mkdir()
    permissions.protect_windows(root)
    tls = root / "tls"
    tls.mkdir()
    key = tls / "disposable-key"
    key.write_bytes(b"synthetic")
    permissions.verify_renewal_access([tls, key], service=True)
    permissions.permission_command(
        permissions.windows_system() / "icacls.exe", str(key), "/grant", "*S-1-1-0:(R)"
    )
    with pytest.raises(ConfigError, match="private filesystem permissions"):
        permissions.verify_renewal_access([tls, key], service=True)
