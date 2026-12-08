# Copyright (c) 2026 Hans Valerie
"""Exercise rotation at its file and receipt boundaries with disposable inputs."""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import compose_launch as launch
from scripts import deployment_ownership as owner
from scripts import deployment_permissions as permissions
from scripts import deployment_rotation as rotation
from scripts.compose_preflight import PreflightError
from scripts.deployment_config import grant_service_reads
from tests.test_deployment_renewal import Deployment
from tests.test_deployment_renewal import deployment as renewal_fixture

deployment = renewal_fixture


@pytest.fixture
def rotating(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> Deployment:
    monkeypatch.setattr(rotation, "verify_private_root", Mock())
    monkeypatch.setattr(rotation, "verify_renewal_access", Mock())
    monkeypatch.setattr(rotation, "grant_service_reads", Mock())
    monkeypatch.setattr(rotation, "inspect_binds", Mock())
    monkeypatch.setattr(rotation, "validate_broker", Mock())
    current = deployment.owned
    scopes = ["operator", "broker"] if current.plan.mode == "stream" else ["operator"]
    for scope in scopes:
        for role, target, path in rotation.required_binds(
            current, deployment.root, scope
        ):
            current.model["services"].setdefault(role, {}).setdefault(
                "volumes", []
            ).append(
                {
                    "target": target,
                    "source": "./nats.stream.conf"
                    if target == "/etc/nats/stream.conf"
                    else str(path),
                    "type": "bind",
                    "read_only": True,
                }
            )
    monkeypatch.setattr(
        rotation,
        "render",
        Mock(
            return_value={
                "services": {
                    "producer": {
                        "volumes": [
                            {
                                "target": "/producer",
                                "source": str(deployment.root / "producer"),
                                "type": "bind",
                                "read_only": True,
                            }
                        ]
                    },
                    "operator": {
                        "volumes": [
                            {
                                "target": "/run/operator-password",
                                "source": str(deployment.root / "operator.password"),
                                "type": "bind",
                                "read_only": True,
                            }
                        ]
                    },
                }
            }
        ),
    )
    selection = owner.selection_key(
        current.docker, current.plan, current.args, current.model, current.inputs
    )
    owner.complete(deployment.receipt, selection, "a" * 64)
    return deployment


def start(fixture: Deployment, scope: str) -> None:
    if scope == "broker" and fixture.owned.plan.mode != "stream":
        pytest.skip("Broker rotation is stream-only")
    action = "rotate-broker-secrets" if scope == "broker" else "rotate-operator-token"
    rotation.rotate(fixture.current(), fixture.receipt, action)


def inject(
    fault: pytest.MonkeyPatch, fixture: Deployment, boundary: str, replacement: int
) -> None:
    if boundary == "journal":
        publish = owner.write_record

        def stop_record(
            path: Path, payload: dict[str, object], *, exclusive: bool = False
        ) -> None:
            publish(path, payload, exclusive=exclusive)
            raise KeyboardInterrupt

        fault.setattr(owner, "write_record", stop_record)
    elif boundary == "stage":
        write = rotation.write_private

        def stop_write(path: Path, data: bytes) -> None:
            write(path, data[:3])
            raise KeyboardInterrupt

        fault.setattr(rotation, "write_private", stop_write)
    elif boundary == "acl":
        fault.setattr(
            rotation, "grant_service_reads", Mock(side_effect=KeyboardInterrupt)
        )
    elif boundary == "replacement":
        install = rotation.install
        count = 0

        def stop_replace(paths: rotation.Workspace, name: str, data: bytes) -> None:
            nonlocal count
            install(paths, name, data)
            count += 1
            if count == replacement:
                raise KeyboardInterrupt

        fault.setattr(rotation, "install", stop_replace)
    elif boundary == "receipt":
        complete = owner.complete

        def stop_receipt(path: Path, selection: str, resources: str) -> None:
            complete(path, selection, resources)
            raise KeyboardInterrupt

        fault.setattr(owner, "complete", stop_receipt)
    else:
        unlink = Path.unlink

        def stop_final(path: Path, *, missing_ok: bool = False) -> None:
            if path == owner.rotation_path(fixture.receipt):
                raise KeyboardInterrupt
            unlink(path, missing_ok=missing_ok)
            if boundary == "cleanup" and path.parent.name == "candidate":
                raise KeyboardInterrupt

        fault.setattr(Path, "unlink", stop_final)


@pytest.mark.parametrize(
    ("scope", "boundary", "replacement"),
    [
        *[
            ("operator", boundary, 1)
            for boundary in (
                "journal",
                "stage",
                "acl",
                "replacement",
                "receipt",
                "cleanup",
                "finalization",
            )
        ],
        *[
            ("broker", boundary, 1)
            for boundary in (
                "journal",
                "stage",
                "acl",
                "receipt",
                "cleanup",
                "finalization",
            )
        ],
        *[("broker", "replacement", count) for count in range(1, 5)],
    ],
)
def test_rotation_recovers_without_restoring_retired_secrets(
    rotating: Deployment,
    monkeypatch: pytest.MonkeyPatch,
    scope: str,
    boundary: str,
    replacement: int,
) -> None:
    names = rotation.SCOPES[scope]
    inputs = owner.private_input_paths(rotating.owned.plan)
    before = owner.selection_bytes(rotating.owned.plan, inputs)
    original = rotating.current().receipt
    with monkeypatch.context() as fault:
        inject(fault, rotating, boundary, replacement)
        with pytest.raises(KeyboardInterrupt):
            start(rotating, scope)
    record = owner.rotation_path(rotating.receipt)
    assert record.is_file()
    for action in (
        "status",
        "stop",
        "resume",
        "restart",
        "renew-certificates",
        "recover-certificates",
    ):
        with pytest.raises(PreflightError, match="Secret rotation is pending"):
            launch.lifecycle(action, rotating.owned.plan)
    partial = owner.selection_bytes(rotating.owned.plan, inputs)
    rotation.rotate(rotating.current(), rotating.receipt, "recover-secrets")
    final = owner.selection_bytes(rotating.owned.plan, inputs)
    for name in inputs:
        if name in names:
            assert final[name] != before[name]
            if partial[name] != before[name]:
                assert final[name] == partial[name]
        else:
            assert final[name] == before[name]
    current = rotating.current()
    assert current.receipt["resources"] == original["resources"]
    assert current.receipt["selection"] == owner.selection_key(
        current.docker, current.plan, current.args, current.model, current.inputs
    )
    assert not record.exists()
    assert not list(rotating.root.glob(".secret-rotation-*"))


def test_rotation_rejects_foreign_active_bytes_and_existing_renewal(
    rotating: Deployment, monkeypatch: pytest.MonkeyPatch
) -> None:
    rotating.journal.write_text("{}", encoding="ascii")
    with pytest.raises(PreflightError, match="Certificate renewal is pending"):
        launch.lifecycle("rotate-operator-token", rotating.owned.plan)
    rotating.journal.unlink()
    with monkeypatch.context() as fault:
        inject(fault, rotating, "journal", 1)
        with pytest.raises(KeyboardInterrupt):
            start(rotating, "operator")
    token = rotating.root / rotation.CAPABILITY_FILE
    token.write_bytes(b"unexpected")
    with pytest.raises(PreflightError, match="Could not verify"):
        rotation.rotate(rotating.current(), rotating.receipt, "recover-secrets")
    assert token.read_bytes() == b"unexpected"


def test_rotation_refuses_extra_broker_permission() -> None:
    payloads = {
        path: rotation.token_urlsafe(32).encode()
        for path in rotation.PASSWORDS.values()
    }
    users = rotation.broker_users(
        {role: payloads[path].decode() for role, path in rotation.PASSWORDS.items()}
    )
    users.append({"user": "unexpected"})
    payloads[rotation.AUTH] = (
        "authorization: " + json.dumps({"users": users}) + "\n"
    ).encode()
    with pytest.raises(PreflightError, match="Could not verify"):
        rotation.verify_payloads(payloads, "broker")


def test_rotation_rejects_foreign_bind(rotating: Deployment) -> None:
    with pytest.raises(PreflightError, match="Could not verify"):
        rotation.inspect_container(
            rotating.root,
            frozenset(),
            {},
            "foreign",
            "producer",
            "exited",
            [{"Type": "bind", "Source": str(rotating.root / rotation.CAPABILITY_FILE)}],
        )


def test_rotation_cli_constrains_scope() -> None:
    with pytest.raises(launch.UsageError):
        launch.parse(
            [
                "rotate-broker-secrets",
                "--mode",
                "batch",
                "--project",
                "demo",
                "--config-dir",
                "demo",
            ]
        )
    action, *_ = launch.parse(
        [
            "recover-secrets",
            "--mode",
            "stream",
            "--project",
            "demo",
            "--config-dir",
            "demo",
        ]
    )
    assert action == "recover-secrets"


@pytest.mark.skipif(
    sys.platform != "linux"
    or not (shutil.which("getfacl") and shutil.which("setfacl"))
    or getattr(os, "getuid", lambda: -1)() in {10001, 65534},
    reason="requires native Linux ACLs and a distinct fixture owner",
)
def test_native_rotation_preserves_credential_specific_access(
    rotating: Deployment,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = rotating.owned.plan.mode == "stream"
    root = rotating.root
    readable = [root / rotation.CAPABILITY_FILE]
    if stream:
        readable.extend(
            (root / "consumer.password", root / "operator.password", root / "producer")
        )
    grant_service_reads(readable)
    monkeypatch.setattr(
        rotation, "verify_renewal_access", permissions.verify_renewal_access
    )
    with monkeypatch.context() as fault:
        inject(fault, rotating, "acl", 1)
        with pytest.raises(KeyboardInterrupt):
            start(rotating, "broker" if stream else "operator")
    monkeypatch.setattr(rotation, "grant_service_reads", grant_service_reads)
    paths = next(root.glob(".secret-rotation-*"))
    setfacl = shutil.which("setfacl")
    assert setfacl is not None
    permissions.permission_command(
        Path(setfacl), "-m", "u:65534:r--", str(paths / "swap")
    )
    with pytest.raises(permissions.ConfigError, match="private permissions"):
        rotation.rotate(rotating.current(), rotating.receipt, "recover-secrets")
    permissions.permission_command(Path(setfacl), "-b", str(paths / "swap"))
    rotation.rotate(rotating.current(), rotating.receipt, "recover-secrets")
    permissions.verify_renewal_access(readable, service=True)
    if stream:
        permissions.verify_renewal_access([root / "authorization.conf"], service=False)
