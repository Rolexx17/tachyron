# Copyright (c) 2026 Hans Valerie
"""Real operational API executions, local request trust and polling reconciliation."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from functools import partial
from pathlib import Path
from threading import Barrier, Event
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import TypeAdapter

from tachyron.api import create_app
from tachyron.execution import (
    adaptive,
    inspect_adaptive,
    inspect_execution,
    reuse,
    run_adaptive,
    runner,
)
from tachyron.execution.calibration import CalibrationPolicy
from tachyron.execution.live import TERMINAL, LiveSnapshot, LiveTelemetry
from tachyron.execution.resources import Resources
from tachyron.jobs import coordinator, operations
from tachyron.jobs.coordinator import Coordinator
from tachyron.jobs.models import Job
from tachyron.processing import (
    ImageOutcome,
    ManifestEntry,
    ResourceLimits,
    TransformConfig,
    process_image,
)
from tachyron.settings import Settings
from tachyron.workers import operational
from tests.benchmark_helpers import make_manifest
from tests.job_helpers import BODY, local_client
from tests.test_adaptive_execution import Clock, controlled, image_dataset
from tests.test_execution_telemetry import abrupt_exit

__all__ = ["controlled"]

_MANUAL: dict[str, object] = {
    "dataset_id": "tiny",
    "mode": "manual",
    "workers": 1,
    "width": 2,
    "height": 2,
}
_ADAPTIVE: dict[str, object] = {
    "dataset_id": "tiny",
    "mode": "adaptive",
    "width": 2,
    "height": 2,
}
_SNAPSHOT = TypeAdapter(LiveSnapshot)
_OPERATIONS = "/api/operations"


def _settings(tmp_path: Path, count: int = 3) -> Settings:
    """Provide settings behavior for the test.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        count: Number of inputs or observations used by the operation.
    """
    root = (
        make_manifest(tmp_path / "input").root
        if count == 3
        else image_dataset(tmp_path / "input", count)
    )
    return Settings({"tiny": root}, tmp_path / "history")


def _submit(client: TestClient, body: dict[str, object]) -> tuple[str, LiveSnapshot]:
    """Provide submit behavior for the test.

    Args:
        client: Test client used to send requests without an external server.
        body: Validated request body for admission.
    """
    response = client.post(_OPERATIONS, json=body)
    assert response.status_code == 202, response.text
    assert response.headers["cache-control"] == "no-store"
    accepted = _SNAPSHOT.validate_json(response.content)
    location = response.headers["location"]
    assert location == f"{_OPERATIONS}/{accepted.run_id}"
    assert accepted.state == "QUEUED"
    return location, accepted


def _poll(client: TestClient, path: str, after: int | None = None) -> LiveSnapshot:
    """Provide poll behavior for the test.

    Args:
        client: Test client used to send requests without an external server.
        path: Path supplied to the filesystem check or reader.
        after: Last observed sequence cursor. None requests the current retained
            view.

    Returns:
        Bounded operation state and retained worker observations.
    """
    response = client.get(path, params={"after": after} if after is not None else None)
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    return _SNAPSHOT.validate_json(response.content)


def _wait(
    client: TestClient, path: str, until: Callable[[LiveSnapshot], bool]
) -> LiveSnapshot:
    """Provide wait behavior for the test.

    Args:
        client: Test client used to send requests without an external server.
        path: Path supplied to the filesystem check or reader.
        until: Callable used for until in this operation.

    Returns:
        Bounded operation state and retained worker observations.
    """
    deadline = monotonic() + 75
    while monotonic() < deadline:
        snapshot = _poll(client, path)
        if until(snapshot):
            return snapshot
        sleep(0.02)
    pytest.fail("Operational snapshot did not reach the expected state")


def held_image(
    root: Path,
    entry: ManifestEntry,
    output: Path,
    config: TransformConfig,
    limits: ResourceLimits,
) -> ImageOutcome:
    """Hold genuine spawned work until the test releases the output namespace.

    Args:
        root: Root directory containing the applicable input or owned files.
        entry: Manifest item identifying the input bytes and relative path.
        output: Destination under the caller's output namespace.
        config: Fixed image transformation and dimensions.
        limits: Resource policy applied to the workload.

    Returns:
        One image result, with either a published output or a safe error code.

    Raises:
        RuntimeError: Test worker release timed out.
    """
    (output / "worker-entered").touch()
    deadline = monotonic() + 30
    while not (output / "worker-release").exists():
        if monotonic() >= deadline:
            raise RuntimeError("Test worker release timed out")
        sleep(0.01)
    return process_image(root, entry, output, config, limits)


def _state_is_terminal(snapshot: LiveSnapshot) -> bool:
    """Provide state is terminal behavior for the test.

    Args:
        snapshot: Point-in-time observation or retained snapshot being checked.

    Returns:
        True when the check described above succeeds, otherwise False.
    """
    return snapshot.state in TERMINAL


def test_operational_request_trust_and_validation(tmp_path: Path) -> None:
    """Check operational request trust and validation.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    with local_client(create_app(_settings(tmp_path))) as client:
        invalid_bodies: tuple[dict[str, object], ...] = (
            {**_MANUAL, "workers": True},
            {**_MANUAL, "workers": 3},
            {**_MANUAL, "output": "/private/output"},
            {**_MANUAL, "code": "private"},
            {**_ADAPTIVE, "workers": 2},
            {**_MANUAL, "dataset_id": "../private"},
        )
        for body in invalid_bodies:
            response = client.post(_OPERATIONS, json=body)
            assert response.status_code == 422
            assert response.json() == {"detail": "invalid_request"}
        assert (
            client.post(
                _OPERATIONS, json={**_MANUAL, "dataset_id": "unlisted"}
            ).status_code
            == 404
        )
        path = f"{_OPERATIONS}/{uuid4()}"
        assert client.get(path).json() == {"detail": "operation_unavailable"}
        assert client.get(path, headers={"Host": "hostile.local"}).status_code == 403
        assert (
            client.get(path, headers={"Origin": "https://hostile.example"}).status_code
            == 403
        )
        assert (
            client.get(path, headers={"Sec-Fetch-Site": "cross-site"}).status_code
            == 403
        )
        assert client.get(path, headers={"X-Tachyron-Request": ""}).status_code == 403
        assert (
            client.post(
                _OPERATIONS, json=_MANUAL, headers={"X-Tachyron-Request": ""}
            ).status_code
            == 403
        )
        assert client.get(path, params={"after": -1}).status_code == 422
        diagnostics = f"{path}/diagnostics"
        assert (
            client.get(diagnostics, headers={"X-Tachyron-Request": ""}).status_code
            == 403
        )
        assert (
            client.get(
                diagnostics, headers={"Origin": "https://hostile.example"}
            ).status_code
            == 403
        )
        assert client.get(diagnostics).json() == {"detail": "operation_unavailable"}


@pytest.mark.parametrize(
    ("max_seconds", "status", "workers", "fallback"),
    [(60.0, "SELECTED", 2, False), (1.0, "INCONCLUSIVE", 1, True)],
)
def test_adaptive_api_reports_the_measured_decision(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    controlled: Clock,
    max_seconds: float,
    status: str,
    workers: int,
    fallback: bool,
) -> None:
    """Check adaptive API reports the measured decision.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        max_seconds: Upper bound on seconds.
        status: HTTP response status or code expected by the caller.
        workers: Requested process count.
        fallback: Worker count to use when measurements do not support a selection.
    """
    settings = _settings(tmp_path, 512)
    monkeypatch.setattr(operations, "perf_counter", lambda: controlled.now)
    monkeypatch.setattr(reuse, "observe_resources", adaptive.observe_resources)
    monkeypatch.setattr(
        runner,
        "capture_environment",
        lambda: adaptive.observe_resources(TransformConfig(2, 2), 64, 1024).environment,
    )
    monkeypatch.setattr(
        operations,
        "_run_adaptive_manifest",
        partial(
            adaptive._run_adaptive_manifest,
            policy=CalibrationPolicy(
                sample_files=16,
                max_seconds=max_seconds,
            ),
        ),
    )
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, _ADAPTIVE)
        final = _wait(client, path, _state_is_terminal)
        replay: dict[str, object] = {
            "dataset_id": "tiny",
            "mode": "reuse",
            "calibration_id": accepted.run_id,
        }
        reused_path, reused_accepted = _submit(client, replay)
        reused = _wait(client, reused_path, _state_is_terminal)
        assert reused.source_calibration_id == accepted.run_id
        assert reused.calibration_trials_finished == 0
        assert reused.selection is None
        assert all(event["phase"] != "calibration" for event in reused.events)
        if fallback:
            assert reused.state == "FAILED"
            assert reused.error_code == "calibration_unselected"
            assert reused.progress["not_started"] == 512
        else:
            assert reused.state == "COMPLETED"
            assert reused.pool is not None
            assert reused.pool.requested_workers == workers
            assert reused.progress["succeeded"] == 512
            replay_root = settings.data_dir / "operations" / reused_accepted.run_id
            assert (replay_root / "calibration-reuse.json").is_file()
            changed = next(settings.datasets["tiny"].iterdir())
            changed.write_bytes(changed.read_bytes() + b"changed")
            changed_path, _ = _submit(client, replay)
            rejected = _wait(client, changed_path, _state_is_terminal)
            assert rejected.state == "FAILED"
            assert rejected.error_code == "calibration_incompatible"
            assert rejected.pool is None
    assert final.state == "COMPLETED"
    assert final.selection is not None
    assert final.selection["status"] == status
    assert final.selection["workers"] == workers
    assert final.selection["fallback"] is fallback
    assert final.calibration_trials_finished == controlled.trial_count
    assert final.calibration_trials_finished > 0
    assert final.pool is not None
    assert final.pool.trial is None
    assert final.pool.requested_workers == workers
    directory = settings.data_dir / "operations" / accepted.run_id
    receipt = inspect_execution(directory / "execution")
    assert final.final_execution_id == receipt.execution_id
    assert final.progress == {**receipt.counts, "total": 512, "pending": 0}
    assert final.progress["succeeded"] == 512
    assert inspect_adaptive(directory)["execution_id"] == receipt.execution_id
    selection = next(
        event for event in final.events if event["type"] == "selection_decided"
    )
    assert selection["phase"] == "calibration"
    assert selection["status"] == status
    assert selection["fallback"] is fallback


def test_manual_filter_capacity_refusal_is_retained(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the safe resource code and admitted pipeline when a pool cannot start.

    Args:
        tmp_path: Test-owned dataset and receipt directories.
        monkeypatch: Scope the deterministic stale-headroom refusal.
    """
    settings = _settings(tmp_path)
    operation = "resize-gaussian-blur-v1"
    monkeypatch.setattr(runner, "has_worker_capacity", Mock(return_value=False))
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, {**_MANUAL, "operation": operation})
        finished = _wait(client, path, _state_is_terminal)
        diagnostics = client.get(f"{path}/diagnostics").json()
    assert finished.state == "FAILED"
    assert finished.error_code == "resource_limit"
    assert finished.pool is None
    assert finished.progress["not_started"] == 3
    assert diagnostics["operation"] == operation
    assert diagnostics["error_code"] == "resource_limit"
    assert not (settings.data_dir / "operations" / accepted.run_id).exists()


def test_operation_never_overwrites_an_existing_output_namespace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check operation never overwrites an existing output namespace.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    settings = _settings(tmp_path)
    run_id = UUID("6477e209-306c-4ef6-9649-f83d940ac61d")
    work = settings.data_dir / "operations" / str(run_id)
    work.mkdir(parents=True)
    marker = work / "execution.json"
    marker.write_bytes(b"unowned prior evidence")
    monkeypatch.setattr(coordinator, "uuid4", Mock(return_value=run_id))
    with local_client(create_app(settings)) as client:
        path, _ = _submit(client, _MANUAL)
        finished = _wait(client, path, _state_is_terminal)
    assert finished.state == "FAILED"
    assert finished.error_code == "operation_failure"
    assert finished.pool is None
    assert finished.progress["not_started"] == 3
    assert marker.read_bytes() == b"unowned prior evidence"
    assert list(work.iterdir()) == [marker]


@pytest.mark.spawn
def test_operation_uses_frozen_registered_image_identity(tmp_path: Path) -> None:
    """Check operation uses frozen registered image identity.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    settings = Settings({"tiny": manifest.root}, tmp_path / "history")
    with local_client(create_app(settings)) as client:
        changed, replacement = manifest.entries[:2]
        (manifest.root / changed.relative_path).write_bytes(
            (manifest.root / replacement.relative_path).read_bytes()
        )
        path, accepted = _submit(client, _MANUAL)
        finished = _wait(client, path, _state_is_terminal)
    receipt = inspect_execution(settings.data_dir / "operations" / accepted.run_id)
    assert accepted.manifest_sha256 == receipt.manifest_sha256 == manifest.sha256
    assert finished.state == "FAILED"
    assert finished.progress["failed"] == 1
    assert finished.progress["succeeded"] == 2
    assert receipt.items[0].outcome is not None
    assert receipt.items[0].outcome.error_code == "input_changed"


@pytest.mark.spawn
def test_manual_polling_is_bounded_and_independent_of_slow_reader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check manual polling is bounded and independent of slow reader.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    settings = _settings(tmp_path, 80)
    monkeypatch.setattr(operational, "process_image", held_image)
    captured, release_reader = Event(), Event()
    original_snapshot = LiveTelemetry.snapshot

    def slow_response(live: LiveTelemetry, after: int | None = None) -> LiveSnapshot:
        """Provide slow response behavior for the test.

        Args:
            live: Optional live telemetry owner for the active operation.
            after: Last observed sequence cursor. None requests the current retained
                view.

        Returns:
            Bounded operation state and retained worker observations.
        """
        snapshot = original_snapshot(live, after)
        if after == 1:
            captured.set()
            assert release_reader.wait(30)
        return snapshot

    monkeypatch.setattr(LiveTelemetry, "snapshot", slow_response)
    with local_client(create_app(settings)) as client, ThreadPoolExecutor(2) as readers:
        barrier = Barrier(2)

        def submit_together() -> tuple[int, str]:
            """Provide submit together behavior for the test."""
            barrier.wait(timeout=10)
            response = client.post(_OPERATIONS, json=_MANUAL)
            return response.status_code, response.headers.get("location", "")

        submissions = [readers.submit(submit_together) for _ in range(2)]
        results = sorted(future.result(timeout=20) for future in submissions)
        assert [status for status, _ in results] == [202, 409]
        path = results[0][1]
        output = settings.data_dir / "operations" / path.rsplit("/", 1)[1]
        try:
            active = _wait(client, path, lambda _: (output / "worker-entered").exists())
            assert active.state == "RUNNING"
            assert active.pool is not None
            assert active.pool.requested_workers == 1
            assert active.progress["pending"] == 80
            assert client.post("/api/jobs", json=BODY).json() == {
                "detail": "workload_busy"
            }
            slow = readers.submit(_poll, client, path, 1)
            assert captured.wait(10)
            (output / "worker-release").touch()
            terminal = _wait(client, path, _state_is_terminal)
        finally:
            if output.is_dir():
                (output / "worker-release").touch()
            release_reader.set()
        assert slow.result(timeout=5).progress == active.progress
        assert terminal.state == "COMPLETED"
        receipt = inspect_execution(output)
        assert terminal.final_execution_id == receipt.execution_id
        assert terminal.progress == {**receipt.counts, "total": 80, "pending": 0}
        assert terminal.pool is not None
        assert terminal.pool.observed_workers[0]["state"] == "EXITED"
        assert terminal.event_window_evictions > 0
        diagnostics = client.get(f"{path}/diagnostics").json()
        coverage = diagnostics["telemetry"]
        assert coverage["status"] == "incomplete"
        assert coverage["event_window_evictions"] == terminal.event_window_evictions
        assert diagnostics["work"]["acknowledged"] == 80
        assert coverage["observed_worker_exits"] == [
            {"scope": "execution", "exit_code": 0, "workers": 1}
        ]
        assert len(terminal.events) == 256
        assert _poll(client, path, 1).resync_required
        assert _poll(client, path, terminal.snapshot_sequence + 1).resync_required
        assert _poll(client, path, terminal.snapshot_sequence).events == []
        suffix = _poll(client, path, terminal.snapshot_sequence - 1)
        assert [event["type"] for event in suffix.events] == ["operation_terminal"]
        assert not suffix.resync_required
        assert client.get("/api/benchmarks").json() == []

        next_path, next_job = _submit(client, _ADAPTIVE)
        fallback = _wait(client, next_path, lambda view: view.selection is not None)
        next_output = settings.data_dir / "operations" / next_job.run_id / "execution"
        try:
            assert fallback.selection is not None
            assert fallback.selection["fallback"] is True
            assert next_job.run_id != terminal.run_id
            assert _poll(client, path).run_id == terminal.run_id
            assert _poll(client, next_path, terminal.snapshot_sequence).resync_required
        finally:
            _wait(
                client,
                next_path,
                lambda view: (
                    _state_is_terminal(view)
                    or (next_output / "worker-entered").exists()
                ),
            )
            if next_output.is_dir():
                (next_output / "worker-release").touch()
        assert _wait(client, next_path, _state_is_terminal).state == "COMPLETED"
    with local_client(create_app(settings)) as restarted:
        assert restarted.get(path).json() == {"detail": "operation_unavailable"}
        assert receipt == inspect_execution(output)


@pytest.mark.spawn
def test_cancellation_drains_actual_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check cancellation drains actual worker.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    settings = _settings(tmp_path, 12)
    monkeypatch.setattr(operational, "process_image", held_image)
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, _MANUAL)
        output = settings.data_dir / "operations" / accepted.run_id
        try:
            _wait(client, path, lambda _: (output / "worker-entered").exists())
            response = client.post(f"{path}/cancel")
            assert response.status_code == 202
            draining = _SNAPSHOT.validate_json(response.content)
            assert draining.cancel_requested
            assert draining.state == "RUNNING"
            diagnosis = client.get(f"{path}/diagnostics").json()
            assert diagnosis["cancel_requested"] is True
            assert diagnosis["state"] == "RUNNING"
            assert diagnosis["work"]["pending"] > 0
        finally:
            if output.is_dir():
                (output / "worker-release").touch()
        finished = _wait(client, path, _state_is_terminal)
        assert finished.state == "CANCELLED"
        assert finished.progress["pending"] == 0
        assert finished.progress["unknown"] == 0
        diagnosis = client.get(f"{path}/diagnostics").json()
        assert diagnosis["state"] == "CANCELLED"
        assert diagnosis["cancel_requested"] is True
        assert diagnosis["work"]["not_started"] == finished.progress["not_started"] > 0
        assert finished.progress == {
            **inspect_execution(output).counts,
            "total": 12,
            "pending": 0,
        }


@pytest.mark.spawn
def test_crash_leaves_unknown_attempts_and_observed_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check crash leaves unknown attempts and observed exit.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    settings = _settings(tmp_path)
    monkeypatch.setattr(operational, "process_image", abrupt_exit)
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, _MANUAL)
        finished = _wait(client, path, _state_is_terminal)
        response = client.get(f"{path}/diagnostics")
        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "no-store"
        assert all(
            value not in response.text
            for value in (accepted.run_id, finished.manifest_sha256, str(tmp_path))
        )
        diagnosis = response.json()
        assert diagnosis["source"] == "live_snapshot"
        assert diagnosis["controller_exit"] == "not_established"
        assert diagnosis["failure_kinds"] == ["worker_failure"]
        assert diagnosis["work"]["unknown"] == finished.progress["unknown"]
        assert diagnosis["telemetry"]["observed_worker_exits"] == [
            {"scope": "execution", "exit_code": 23, "workers": 1}
        ]
    assert finished.state == "FAILED"
    assert finished.error_code == "worker_failure"
    assert finished.progress["unknown"] > 0
    assert finished.pool is not None
    assert finished.pool.observed_workers[0]["exit_code"] == 23
    assert finished.progress == {
        **inspect_execution(settings.data_dir / "operations" / accepted.run_id).counts,
        "total": 3,
        "pending": 0,
    }


@pytest.mark.spawn
@pytest.mark.parametrize("crash_trial", [False, True])
def test_adaptive_trials_stream_genuine_observations_and_reconcile(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    crash_trial: bool,
) -> None:
    """Check adaptive trials stream genuine observations and reconcile.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        crash_trial: Whether to exercise the crash trial case.
    """
    settings = _settings(tmp_path, 288)
    if crash_trial:
        monkeypatch.setattr(operational, "process_image", abrupt_exit)
    monkeypatch.setattr(
        operations,
        "_run_adaptive_manifest",
        partial(
            adaptive._run_adaptive_manifest, policy=CalibrationPolicy(sample_files=16)
        ),
    )
    observe = adaptive.observe_resources

    def two_candidates(
        config: TransformConfig, pixels: int, compressed_bytes: int
    ) -> Resources:
        """Provide two candidates behavior for the test.

        Args:
            config: Fixed image transformation and dimensions.
            pixels: Decoded size, measured in pixels.
            compressed_bytes: Compressed input size used in feasibility estimates.
        """
        return replace(observe(config, pixels, compressed_bytes), candidates=(1, 2))

    monkeypatch.setattr(adaptive, "observe_resources", two_candidates)
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, _ADAPTIVE)
        final, events = _adaptive_events(client, path, accepted.snapshot_sequence)
        diagnostics = client.get(f"{path}/diagnostics").json()
    directory = settings.data_dir / "operations" / accepted.run_id
    assert final.calibration_trials_finished > 0
    assert final.selection is not None
    assert final.selection["status"] in ("SELECTED", "INCONCLUSIVE")
    trial_events = [event for event in events if event["phase"] == "calibration"]
    assert "calibration_started" in {event["type"] for event in trial_events}
    assert "selection_decided" in {event["type"] for event in trial_events}
    if crash_trial:
        assert final.state == "FAILED"
        assert final.error_code == "worker_failure"
        assert final.final_execution_id is None
        assert final.progress["not_started"] == 288
        assert final.pool is not None
        assert final.pool.progress["unknown"] > 0
        assert diagnostics["work"]["not_started"] == 288
        assert diagnostics["failure_kinds"] == ["worker_failure"]
        assert {"scope": "calibration", "exit_code": 23, "workers": 1} in (
            diagnostics["telemetry"]["observed_worker_exits"]
        )
        assert any(
            event["type"] == "worker_exited" and event["exit_code"] == 23
            for event in trial_events
        )
        assert inspect_adaptive(directory)["execution_id"] is None
        return
    assert final.state == "COMPLETED"
    child_starts = [event for event in trial_events if event["type"] == "task_started"]
    assert child_starts
    assert all(
        event["execution_id"] != final.final_execution_id for event in child_starts
    )
    assert all(event["origin"] == "child" for event in child_starts)
    assert inspect_adaptive(directory)["execution_id"] == final.final_execution_id
    assert final.progress == {
        **inspect_execution(directory / "execution").counts,
        "total": 288,
        "pending": 0,
    }


def _adaptive_events(
    client: TestClient, path: str, cursor: int
) -> tuple[LiveSnapshot, list[dict[str, object]]]:
    """Provide adaptive events behavior for the test.

    Args:
        client: Test client used to send requests without an external server.
        path: Path supplied to the filesystem check or reader.
        cursor: Cursor supplied by the current test fixture.
    """
    events: list[dict[str, object]] = []
    deadline = monotonic() + 75
    while monotonic() < deadline:
        view = _poll(client, path, cursor)
        events.extend(view.events)
        cursor = view.snapshot_sequence
        if view.phase == "calibration":
            assert view.progress["succeeded"] == 0
            assert view.progress["failed"] == 0
            if view.pool is not None:
                assert view.pool.trial is not None
        if view.state in TERMINAL:
            return view, events
        sleep(0.015)
    pytest.fail("Adaptive operation did not reach a terminal state")


@pytest.mark.spawn
def test_unavailable_transport_keeps_receipt_progress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check unavailable transport keeps receipt progress.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    settings = _settings(tmp_path)
    monkeypatch.setattr(runner, "WorkerTelemetry", Mock(side_effect=OSError("private")))
    with local_client(create_app(settings)) as client:
        path, accepted = _submit(client, _MANUAL)
        finished = _wait(client, path, _state_is_terminal)
    assert finished.state == "COMPLETED"
    assert finished.transport_unavailable
    assert finished.coverage == "unavailable"
    assert finished.pool is not None
    assert finished.pool.observed_workers == []
    kinds = {event["type"] for event in finished.events}
    assert "worker_observations_unavailable" in kinds
    assert "task_started" not in kinds
    output = settings.data_dir / "operations" / accepted.run_id
    assert finished.progress == {
        **inspect_execution(output).counts,
        "total": 3,
        "pending": 0,
    }


@pytest.mark.spawn
def test_unconfirmed_shutdown_closes_admission(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check unconfirmed shutdown closes admission.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    shutdown = operational._shutdown_pool

    def lose_confirmation(pool: operational.ProcessPoolExecutor) -> None:
        """Inject the lose confirmation scenario at this boundary.

        Args:
            pool: Owned process executor for the current batch.

        Raises:
            OSError: Injected failure for this test path.
        """
        shutdown(pool)
        raise OSError("private")

    monkeypatch.setattr(operational, "_shutdown_pool", lose_confirmation)
    with local_client(create_app(_settings(tmp_path))) as client:
        path, _ = _submit(client, _MANUAL)
        finished = _wait(client, path, _state_is_terminal)
        assert finished.state == "UNCONFIRMED"
        assert finished.error_code == "execution_unconfirmed"
        assert finished.transport_loss_count_unquantified
        denied = client.post(_OPERATIONS, json=_MANUAL)
        assert denied.status_code == 503
        assert denied.json() == {"detail": "coordinator_unavailable"}
        assert _poll(client, path).state == "UNCONFIRMED"


def test_queued_cancellation_never_starts_a_pool(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check queued cancellation never starts a pool.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    ready = Event()
    next_job = Coordinator._next_job

    def gated_next_job(
        manager: Coordinator,
    ) -> operations.OperationalJob | tuple[Job, Event] | None:
        """Provide gated next job behavior for the test.

        Args:
            manager: Coordinator injected by the API request dependency.

        Returns:
            The matching result, or None when evidence is unavailable.

        Raises:
            RuntimeError: Test coordinator was not released.
        """
        if not ready.wait(10):
            raise RuntimeError("Test coordinator was not released")
        return next_job(manager)

    monkeypatch.setattr(Coordinator, "_next_job", gated_next_job)
    settings = _settings(tmp_path)
    with local_client(create_app(settings)) as client:
        try:
            path, accepted = _submit(client, _MANUAL)
            response = client.post(f"{path}/cancel")
            assert response.status_code == 202
            result = _SNAPSHOT.validate_json(response.content)
            assert result.state == "CANCELLED"
            assert result.cancel_requested
            assert result.progress["not_started"] == 3
            assert result.pool is None
            assert not (settings.data_dir / "operations" / accepted.run_id).exists()
        finally:
            ready.set()


@pytest.mark.spawn
def test_adaptive_cli_artifact_uses_the_same_workflow_snapshot(tmp_path: Path) -> None:
    """Check adaptive CLI artifact uses the same workflow snapshot.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    output = tmp_path / "output"
    result = run_adaptive(manifest.root, output, TransformConfig(2, 2), telemetry=True)
    view = _SNAPSHOT.validate_json((output / "adaptive-telemetry.json").read_bytes())
    assert view.run_id == result.calibration_id
    assert view.state == result.state == "COMPLETED"
    assert view.selection is not None
    assert view.selection["fallback"] is True
    evidence = inspect_adaptive(output)
    assert evidence["execution_id"] == view.final_execution_id
    assert evidence["mode"] == "adaptive-calibration-v6"


def test_old_job_snapshots_are_evicted_without_reusing_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check old job snapshots are evicted without reusing ids.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    monkeypatch.setattr(
        operations.OperationalJob,
        "execute",
        Mock(return_value=("FAILED", "operation_failure")),
    )
    with local_client(create_app(_settings(tmp_path))) as client:
        empty = client.get(_OPERATIONS)
        assert empty.status_code == 200
        assert empty.headers["cache-control"] == "no-store"
        assert empty.json() == []
        paths: list[str] = []
        for _ in range(operations.RETAINED_OPERATIONS + 1):
            path, _ = _submit(client, _MANUAL)
            assert _wait(client, path, _state_is_terminal).progress["not_started"] == 3
            paths.append(path)
        assert len(set(paths)) == len(paths)
        assert client.get(paths[0]).json() == {"detail": "operation_unavailable"}
        assert client.get(f"{paths[0]}/diagnostics").json() == {
            "detail": "operation_unavailable"
        }
        assert _poll(client, paths[1]).state == "FAILED"
        catalog = client.get(_OPERATIONS).json()
        assert [item["run_id"] for item in catalog] == [
            path.rsplit("/", 1)[-1] for path in reversed(paths[1:])
        ]
        for item in catalog:
            assert set(item) == {"run_id", "state", "mode", "dataset_id", "admitted_at"}
            assert item["state"] == "FAILED"
            assert item["mode"] == "manual"
            assert item["dataset_id"] == "tiny"
            assert item["admitted_at"].endswith("+00:00")


@pytest.mark.parametrize(
    "headers",
    [
        {"X-Tachyron-Request": ""},
        {"Host": "hostile.local"},
        {"Origin": "https://hostile.example"},
        {"Sec-Fetch-Site": "cross-site"},
    ],
)
def test_retained_operations_enforce_snapshot_trust(
    tmp_path: Path, headers: dict[str, str]
) -> None:
    """Apply the same local trust checks to the catalog and individual snapshots."""
    with local_client(create_app(_settings(tmp_path))) as client:
        response = client.get(_OPERATIONS, headers=headers)
        assert response.status_code == 403
        assert response.headers["cache-control"] == "no-store"


def test_reuse_api_only_accepts_a_local_calibration_id(tmp_path: Path) -> None:
    """Check reuse API only accepts a local calibration ID.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    settings = _settings(tmp_path)
    source = str(uuid4())
    request: dict[str, object] = {
        "dataset_id": "tiny",
        "mode": "reuse",
        "calibration_id": source,
    }
    with local_client(create_app(settings)) as client:
        for override in (
            {"calibration_id": "../private"},
            {"calibration_id": None},
            {"workers": 1},
            {"width": 256},
            {"mode": "adaptive"},
        ):
            rejected = client.post(_OPERATIONS, json={**request, **override})
            assert rejected.status_code == 422
        location, accepted = _submit(client, request)
        assert accepted.source_calibration_id == source
        assert accepted.requested_workers is None
        terminal = _wait(client, location, _state_is_terminal)
        assert terminal.state == "FAILED"
        assert terminal.error_code == "calibration_unavailable"
        assert terminal.pool is None
        assert terminal.calibration_trials_finished == 0
        assert terminal.progress["not_started"] == 3
        assert not (settings.data_dir / "operations" / accepted.run_id).exists()
