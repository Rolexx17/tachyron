# Copyright (c) 2026 Hans Valerie
"""Check standalone consistency through the application versions in the backend image."""

import sqlite3
from collections.abc import Iterable
from contextlib import closing
from hashlib import sha256
from pathlib import Path

from tachyron.benchmarking.exports import read_experiment
from tachyron.execution.adaptive_storage import read_adaptive_receipt
from tachyron.execution.storage import inspect_execution
from tachyron.imports.models import Operation
from tachyron.imports.storage import load_manifest, owner_document
from tachyron.jobs.models import DatasetInfo, Job, Metrics
from tachyron.processing.dataset import read_input

CatalogRow = tuple[str, str, str | bytes, str, str | None, str | None, str | None]
HistoryRow = tuple[str, str, str | bytes, str | bytes | None]


class StateError(ValueError):
    """The retained files do not establish a recoverable application state."""


def open_database(path: Path) -> sqlite3.Connection:
    """Inspect a rollback-mode snapshot without allowing SQLite recovery writes."""
    if any(
        path.with_name(path.name + suffix).exists()
        for suffix in ("-wal", "-shm", "-journal")
    ):
        raise StateError
    connection = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=1)
    try:
        if (
            connection.execute("PRAGMA user_version").fetchone() != (1,)
            or connection.execute("PRAGMA journal_mode").fetchone() != ("delete",)
            or connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
            or connection.execute("PRAGMA foreign_key_check").fetchone() is not None
        ):
            raise StateError
    except BaseException:
        connection.close()
        raise
    return connection


def verify_catalog(root: Path) -> dict[str, str]:
    """Bind each committed dataset to its receipt, owned object tree and input bytes."""
    with closing(open_database(root / "catalog.sqlite3")) as db:
        if db.execute("SELECT 1 FROM work LIMIT 1").fetchone() is not None:
            raise StateError
        rows = db.execute(
            "SELECT o.id, o.state, o.document, o.nonce, d.id, d.info, d.manifest "
            "FROM operations AS o LEFT JOIN datasets AS d ON d.operation=o.id"
        )
        return verify_catalog_rows(root / "objects", rows)


def verify_catalog_rows(objects: Path, rows: Iterable[CatalogRow]) -> dict[str, str]:
    datasets: dict[str, str] = {}
    retained: set[str] = set()
    for row in rows:
        dataset = verify_import(objects, row)
        if dataset is not None:
            dataset_id, manifest_sha256 = dataset
            datasets[dataset_id] = manifest_sha256
            retained.add(row[0])
    if {path.name for path in objects.iterdir()} != retained:
        raise ValueError
    return datasets


def verify_import(objects: Path, row: CatalogRow) -> tuple[str, str] | None:
    """Check a terminal import and reconcile committed objects when present."""
    identifier, state, document, nonce, dataset_id, info, manifest = row
    if state not in {"READY", "FAILED", "CANCELLED"}:
        raise StateError
    operation = Operation.model_validate_json(document)
    if (
        operation.operation_id != identifier
        or operation.state != state
        or (dataset_id is not None) != (state == "READY")
    ):
        raise ValueError
    if state != "READY":
        return None
    if info is None or manifest is None:
        raise ValueError
    item = DatasetInfo.model_validate_json(info)
    if (
        item != operation.dataset
        or item.dataset_id != dataset_id
        or item.manifest_sha256 is None
    ):
        raise ValueError
    verify_dataset(objects / identifier, nonce, manifest, item)
    return item.dataset_id, item.manifest_sha256


def verify_dataset(root: Path, nonce: str, document: str, info: DatasetInfo) -> None:
    if {path.name for path in root.iterdir()} != {".owner", "files"}:
        raise ValueError
    owner_document(root, nonce)
    manifest = load_manifest(document, root / "files")
    if (
        manifest.sha256 != info.manifest_sha256
        or len(manifest.entries) != info.input_count
    ):
        raise ValueError
    expected = {entry.relative_path for entry in manifest.entries}
    actual = {
        path.relative_to(manifest.root).as_posix()
        for path in manifest.root.rglob("*")
        if path.is_file()
    }
    if expected != actual:
        raise ValueError
    for entry in manifest.entries:
        data = read_input(manifest.root, entry.relative_path, manifest.limits)
        if (len(data), sha256(data).hexdigest()) != (entry.size_bytes, entry.sha256):
            raise ValueError


def verify_history(root: Path, datasets: dict[str, str]) -> None:
    with closing(open_database(root / "history.sqlite3")) as db:
        rows = db.execute("SELECT id, state, document, result FROM jobs")
        retained = {verify_job(root, datasets, row) for row in rows}
    if any(
        path.name not in retained | {"history.sqlite3", "operations"}
        for path in root.iterdir()
    ):
        raise ValueError


def verify_job(root: Path, datasets: dict[str, str], row: HistoryRow) -> str:
    """Validate one persisted job and its linked benchmark evidence."""
    identifier, state, document, result = row
    if state not in {"COMPLETED", "FAILED", "CANCELLED"}:
        raise StateError
    job = Job.model_validate_json(document)
    if (
        (identifier, state) != (job.id, job.state)
        or datasets.get(job.request.dataset_id) != job.manifest_sha256
        or (state == "COMPLETED" and result is None)
    ):
        raise ValueError
    if result is None:
        return identifier
    metrics = Metrics.model_validate_json(result)
    experiment = read_experiment(root / identifier / "experiment" / "runs.json")
    if experiment.context.digest != metrics.context_id:
        raise ValueError
    return identifier


def verify_operations(root: Path) -> None:
    """Require terminal evidence and check the presence of acknowledged output bytes."""
    if not root.exists():
        return
    for directory in root.iterdir():
        for execution in operation_executions(directory):
            verify_execution(execution)


def operation_executions(directory: Path) -> list[Path]:
    """Resolve the executions retained by a direct or adaptive operation."""
    if not (directory / "adaptive-admission.json").is_file():
        return [directory]
    receipt = read_adaptive_receipt(directory)
    if (
        receipt.calibration_id != directory.name
        or receipt.document.get("state") == "UNCONFIRMED"
    ):
        raise ValueError
    return [path for path in directory.iterdir() if (path / "admission.json").is_file()]


def verify_execution(directory: Path) -> None:
    result = inspect_execution(directory)
    if result.state == "UNCONFIRMED":
        raise ValueError
    outputs = (item.outcome.output_name for item in result.items if item.outcome)
    if any(name is not None and not (directory / name).is_file() for name in outputs):
        raise ValueError


def verify_state(root: Path) -> None:
    datasets = verify_catalog(root / "datasets")
    verify_history(root / "results", datasets)
    verify_operations(root / "results" / "operations")
