# Copyright (c) 2026 Hans Valerie
"""Exercise archive validation and the stopped ownership transition."""

import json
import os
import sqlite3
from contextlib import closing, nullcontext
from dataclasses import replace
from errno import ENOSPC
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import backup_archive as archive
from scripts import backup_payload as payload
from scripts import backup_state as state
from scripts import compose_backup as backup
from scripts.compose_preflight import Docker, PreflightError, Selection
from tachyron.imports.models import ImportLimits
from tachyron.imports.storage import Catalog
from tachyron.persistence import HistoryStore

RUN = "00000000-0000-4000-8000-000000000001"
PRIVATE_SENTINEL = "private-path-sentinel"


def inventory() -> list[list[object]]:
    return [
        [name, kind, 0o700 if kind == "d" else 0o600, 0, int(kind == "f"), ""]
        for name, kind in payload.REQUIRED.items()
    ]


def encoded(entries: list[list[object]], body: bytes = b"ab") -> bytes:
    header = json.dumps(entries).encode()
    return payload.MAGIC + len(header).to_bytes(4, "big") + header + body


@pytest.fixture
def archive_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / PRIVATE_SENTINEL
    path.mkdir()
    # Private filesystem ACLs are checked separately against the local Docker campaign.
    monkeypatch.setattr(archive, "verify_private_root", Mock())
    monkeypatch.setattr(archive, "verify_file", Path.stat)
    body = encoded(inventory())
    (path / archive.PAYLOAD).write_bytes(body)
    archive.publish(
        path,
        archive.Manifest(
            "a" * 40,
            "b" * 64,
            "c" * 64,
            "source_state",
            "sha256:" + "d" * 64,
            "sha256:" + "e" * 64,
            sha256(body).hexdigest(),
            len(body),
            len(inventory()),
        ),
    )
    return path


def test_verify_is_offline(
    archive_fixture: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    docker = Mock()
    monkeypatch.setattr(backup, "docker_client", docker)
    assert backup.main(["verify", "--archive", str(archive_fixture)]) == 0
    docker.assert_not_called()


def restore_args(path: Path, digest: str | None = None) -> list[str]:
    digest = digest or sha256((path / archive.MANIFEST).read_bytes()).hexdigest()
    return [
        "restore",
        "--project",
        "fresh",
        "--archive",
        str(path),
        "--manifest-sha256",
        digest,
    ]


@pytest.mark.parametrize("mode", ["batch", "stream"])
@pytest.mark.parametrize("action", ["backup", "restore"])
def test_distributed_actions_refuse_before_docker(
    archive_fixture: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    mode: str,
    action: str,
) -> None:
    docker = Mock()
    monkeypatch.setattr(backup, "docker_client", docker)
    assert backup.main([action, "--archive", str(archive_fixture), "--mode", mode]) == 1
    assert "backup-topology" in capsys.readouterr().out
    docker.assert_not_called()


@pytest.mark.parametrize(
    "problem", ["digest", "missing", "version", "extra", "duplicate"]
)
def test_restore_checks_complete_archive_before_docker(
    archive_fixture: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    problem: str,
) -> None:
    manifest = archive_fixture / archive.MANIFEST
    original_digest = sha256(manifest.read_bytes()).hexdigest()
    if problem == "digest":
        body = archive_fixture / archive.PAYLOAD
        body.write_bytes(body.read_bytes()[:-1] + b"x")
    elif problem == "missing":
        manifest.unlink()
    elif problem == "version":
        manifest.write_text(
            manifest.read_text().replace('"version": 1', '"version": 2')
        )
    elif problem == "duplicate":
        manifest.write_text(manifest.read_text().replace("{", '{"version": 2,', 1))
    else:
        (archive_fixture / "unexpected").touch()
    docker = Mock()
    monkeypatch.setattr(backup, "docker_client", docker)
    digest = None if problem in {"version", "duplicate"} else original_digest
    assert backup.main(restore_args(archive_fixture, digest)) == 1
    docker.assert_not_called()
    assert PRIVATE_SENTINEL not in capsys.readouterr().out


def test_restore_needs_independent_digest_even_for_valid_archive(
    archive_fixture: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    args = restore_args(archive_fixture)
    manifest = archive_fixture / archive.MANIFEST
    body = encoded(inventory(), b"cd")
    (archive_fixture / archive.PAYLOAD).write_bytes(body)
    old = sha256(encoded(inventory())).hexdigest()
    manifest.write_text(manifest.read_text().replace(old, sha256(body).hexdigest()))
    docker = Mock()
    monkeypatch.setattr(backup, "docker_client", docker)
    assert backup.main(["verify", "--archive", str(archive_fixture)]) == 0
    assert backup.main(args[:-2]) == 2
    assert backup.main(args) == 1
    output = capsys.readouterr().out
    assert "backup-trust" in output
    assert args[-1] not in output
    docker.assert_not_called()


def test_private_file_open_refuses_replaced_identity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = tmp_path / "original"
    replacement = tmp_path / "replacement"
    original.write_bytes(b"same size")
    replacement.write_bytes(b"same size")
    checked = original.stat()
    replacement.replace(original)
    monkeypatch.setattr(archive, "verify_file", Mock(return_value=checked))
    with pytest.raises(ValueError, match=r"^$"), archive.open_private(original):
        pytest.fail("A replaced archive file was opened")


@pytest.mark.parametrize(
    "members",
    [
        [["../secret", "f", 0o600, 0, 0, ""]],
        [["/datasets/objects", "d", 0o700, 0, 0, ""]],
        [[r"datasets\objects", "d", 0o700, 0, 0, ""]],
        [["results/history.sqlite3", "f", 0o600, 0, 0, ""]],
        [["results/unauthorized", "d", 0o700, 0, 0, ""]],
        [[f"results/{RUN}", "s", 0o700, 0, 0, "../outside"]],
        [[f"results/{RUN}", "h", 0o600, 0, 0, "results/missing"]],
        [[f"results/{RUN}", "h", 0o700, 0, 0, "datasets"]],
        [[f"results/{RUN}/entry", "f", 0o600, 0, 0, ""]],
        [[f"results/{RUN}", "f", 0o4600, 0, 0, ""]],
        [[f"results/{RUN}", "f", 0o600, 0, payload.MAX_DATA, ""]],
    ],
)
def test_rejects_unsafe_or_unbounded_members(members: list[list[object]]) -> None:
    with pytest.raises(ValueError, match=r"^$"):
        payload.verify_payload(BytesIO(encoded(inventory() + members)))


@pytest.mark.parametrize("body", [b"a", b"abc"])
def test_rejects_truncated_and_trailing_bytes(body: bytes) -> None:
    with pytest.raises(ValueError, match=r"^$"):
        payload.verify_payload(BytesIO(encoded(inventory(), body)))


def test_capture_refuses_insufficient_budget_before_writing(tmp_path: Path) -> None:
    output = BytesIO()
    entries = [payload.read_entry(item) for item in inventory()]
    with pytest.raises(OSError, match="Insufficient free space") as error:
        payload.capture(tmp_path, entries, output, limit=1)
    assert error.value.errno == ENOSPC
    assert output.getvalue() == b""


def test_refuses_to_unpack_into_nonempty_volume(tmp_path: Path) -> None:
    results = tmp_path / "results"
    results.mkdir()
    existing = results / "existing"
    existing.write_bytes(b"untouched")
    with pytest.raises(ValueError, match=r"^$"):
        payload.unpack(tmp_path, BytesIO(encoded(inventory())))
    assert list(tmp_path.iterdir()) == [results]
    assert existing.read_bytes() == b"untouched"


@pytest.mark.skipif(
    os.name != "posix", reason="Standalone data volumes use Linux ownership."
)
def test_round_trip_preserves_identity_metadata_and_hard_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(payload, "UID", tmp_path.stat().st_uid)
    source, destination = tmp_path / "source", tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    for name, kind in payload.REQUIRED.items():
        path = source / name
        if kind == "d":
            path.mkdir(mode=0o700, exist_ok=True)
        else:
            path.write_bytes(b"state")
            path.chmod(0o640)
    run = source / "results" / RUN / "experiment"
    run.mkdir(mode=0o700, parents=True)
    (run / "output").write_bytes(b"result")
    (run / "output").chmod(0o640)
    (run / "output-link").hardlink_to(run / "output")
    stream = BytesIO()
    entries = payload.volume_inventory(source)
    payload.capture(source, entries, stream)
    stream.seek(0)
    payload.unpack(destination, stream)
    assert payload.volume_inventory(destination) == entries
    restored = destination / "results" / RUN / "experiment"
    assert (restored / "output").samefile(restored / "output-link")


@pytest.fixture
def empty_state(tmp_path: Path) -> Path:
    results = tmp_path / "results"
    results.mkdir()
    HistoryStore(results / "history.sqlite3").close()
    Catalog(tmp_path / "datasets", ImportLimits()).close()
    return tmp_path


def test_checks_real_idle_sqlite_schemas(empty_state: Path) -> None:
    state.verify_state(empty_state)
    assert not (empty_state / "results/history.sqlite3-journal").exists()


@pytest.mark.parametrize(
    ("database", "statement"),
    [
        ("datasets/catalog.sqlite3", "PRAGMA user_version=2"),
        ("datasets/catalog.sqlite3", "PRAGMA journal_mode=WAL"),
        (
            "datasets/catalog.sqlite3",
            "INSERT INTO operations VALUES ('test', '', 'VALIDATING', zeroblob(8192), '')",
        ),
        (
            "results/history.sqlite3",
            "INSERT INTO jobs VALUES ('test', 'RUNNING', '', '{}', NULL, NULL)",
        ),
    ],
)
def test_refuses_unconfirmed_application_state(
    empty_state: Path, database: str, statement: str
) -> None:
    with closing(sqlite3.connect(empty_state / database)) as connection, connection:
        connection.execute(statement)
    with pytest.raises(state.StateError):
        state.verify_state(empty_state)


def test_rejects_sqlite_sidecars_even_without_open_writer(empty_state: Path) -> None:
    (empty_state / "results/history.sqlite3-journal").touch()
    with pytest.raises(state.StateError):
        state.verify_state(empty_state)


def test_incompatible_and_existing_destinations_refused_before_tags(
    archive_fixture: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    docker = Mock(spec=Docker)
    selected = backup.Project(
        docker,
        Selection("standalone", "fresh", False, False, False, None),
        ([], {}),
        {},
        [],
        {},
        (),
    )
    monkeypatch.setattr(backup.Project, "compatibility", Mock(return_value="b" * 64))
    monkeypatch.setattr(backup, "revision", Mock(return_value="a" * 40))
    inventoried = Mock(return_value=("ambiguous", False))
    monkeypatch.setattr(backup, "inventory", inventoried)
    with archive.checked_archive(archive_fixture) as (manifest, _):
        with pytest.raises(PreflightError, match="backup-compatibility"):
            backup.check_destination(selected, replace(manifest, revision="0" * 40))
        inventoried.assert_not_called()
        with pytest.raises(PreflightError, match="restore-destination"):
            backup.check_destination(selected, manifest)
    docker.call.assert_not_called()


def test_backup_refuses_missing_owned_resources_before_archive(
    archive_fixture: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    docker = Mock(spec=Docker)
    plan = Selection("standalone", "source", False, False, False, None)
    receipt: backup.ownership.Ownership = {"selection": "valid", "resources": "old"}
    owned = Mock()
    owned.observe.side_effect = PreflightError(
        "deployment-missing", "The recorded project resources are missing."
    )
    monkeypatch.setattr(backup, "startup_lock", nullcontext)
    monkeypatch.setattr(backup, "docker_client", Mock(return_value=docker))
    monkeypatch.setattr(backup.ownership, "read_receipt", Mock(return_value=receipt))
    monkeypatch.setattr(
        backup.ownership, "receipt_path", Mock(return_value=Path("unused"))
    )
    monkeypatch.setattr(backup, "verify_selection", Mock(return_value=owned))
    monkeypatch.setattr(backup, "check_layout", Mock())
    create = Mock()
    monkeypatch.setattr(archive, "create_archive", create)
    with pytest.raises(PreflightError, match="deployment-missing"):
        backup.backup(plan, archive_fixture)
    create.assert_not_called()


def test_interrupted_restore_leaves_pending_receipt(
    archive_fixture: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    receipt = tmp_path / "fresh.json"
    destination = Mock(spec=backup.Project)
    destination.docker = Mock(spec=Docker)
    destination.selection.return_value = "selection"
    monkeypatch.setattr(backup, "startup_lock", nullcontext)
    monkeypatch.setattr(backup, "docker_client", Mock())
    monkeypatch.setattr(backup, "project", Mock(return_value=destination))
    monkeypatch.setattr(
        backup, "check_destination", Mock(return_value={"backend": "image"})
    )
    monkeypatch.setattr(backup.ownership, "receipt_path", Mock(return_value=receipt))
    monkeypatch.setattr(backup, "docker_operation", Mock(side_effect=KeyboardInterrupt))
    assert backup.main(restore_args(archive_fixture)) == 130
    assert backup.ownership.read_receipt(receipt) == {
        "selection": "selection",
        "resources": None,
    }
    assert (archive_fixture / archive.MANIFEST).is_file()
