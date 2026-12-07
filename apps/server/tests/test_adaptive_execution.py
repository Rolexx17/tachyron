# Copyright (c) 2026 Hans Valerie
"""Operational integration with synthetic clocks, plus separate real spawn coverage."""

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from threading import Event
from typing import cast
from unittest.mock import Mock

import pytest
from PIL import Image

from tachyron.benchmarking.models import BenchmarkError, Telemetry
from tachyron.benchmarking.ownership import experiment_lock
from tachyron.execution import (
    CalibrationPolicy,
    adaptive,
    cli,
    inspect_adaptive,
    inspect_execution,
    reuse,
    run_adaptive,
    run_reusing_calibration,
    runner,
)
from tachyron.execution.live import LiveTelemetry, TrialScope
from tachyron.execution.models import ExecutionResult
from tachyron.execution.resources import Resources
from tachyron.processing import (
    DatasetManifest,
    ImageOutcome,
    ProcessingError,
    TransformConfig,
)
from tachyron.processing.processor import process_image
from tachyron.workers import operational
from tachyron.workers.operational import PoolAccounting
from tachyron.workers.telemetry import WorkerTelemetry
from tests.benchmark_helpers import example_experiment, make_manifest
from tests.calibration_helpers import record_first_acknowledgement
from tests.test_adaptive_sampling import image_dataset
from tests.test_calibration import observations
from tests.test_workers import crash_in_worker


@dataclass
class Clock:
    """Synthetic time only; these unit fixtures are not benchmark evidence."""

    now: float = 0
    trial_count: int = 0
    constrain: bool = False


@pytest.fixture
def controlled(monkeypatch: pytest.MonkeyPatch) -> Clock:
    """Provide controlled behavior for the test.

    Args:
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    clock = Clock()
    environment = replace(
        example_experiment().context.environment,
        logical_cpus=8,
        physical_cpus=4,
        cpu_affinity=tuple(range(8)),
        available_memory_mib=8192,
    )

    def observe(
        config: TransformConfig, pixels: int, compressed_bytes: int
    ) -> Resources:
        """Provide observe behavior for the test.

        Args:
            config: Fixed image transformation and dimensions.
            pixels: Decoded size, measured in pixels.
            compressed_bytes: Compressed input size used in feasibility estimates.
        """
        return Resources(
            environment,
            None,
            None,
            "unsupported_platform_constraints",
            4096,
            65,
            (1,) if clock.constrain else (1, 2),
        )

    def account(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        *,
        cancelled: Callable[[], bool],
        on_outcome: Callable[[int, ImageOutcome], None],
        telemetry: WorkerTelemetry | None = None,
    ) -> PoolAccounting:
        """Provide account behavior for the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            cancelled: Cooperative stop callback. A true result requests cancellation.
            on_outcome: Callback that durably acknowledges a validated image result.
            telemetry: Optional observation sink owned by this execution.

        Returns:
            Ordered outcomes, proven unstarted indices, and observed pool state.
        """
        outcomes: list[ImageOutcome | None] = [None] * len(manifest.entries)
        for index, entry in enumerate(manifest.entries):
            if cancelled():
                return PoolAccounting(
                    tuple(outcomes), frozenset(range(index, len(outcomes))), True, None
                )
            outcomes[index] = outcome = process_image(
                manifest.root, entry, directory, config, manifest.limits
            )
            on_outcome(index, outcome)
        return PoolAccounting(tuple(outcomes), frozenset(), False, None)

    def measure(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        cancelled: Callable[[], bool],
        *,
        live: LiveTelemetry | None = None,
        trial: TrialScope | None = None,
    ) -> tuple[ExecutionResult, float, Telemetry]:
        """Provide measure behavior for the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            cancelled: Cooperative stop callback. A true result requests cancellation.
            live: Optional live telemetry owner for the active operation.
            trial: Scope identifying a calibration measurement in the live view.

        Returns:
            Execution result, elapsed wall time in seconds, and sampled resources.
        """
        with (
            pytest.raises(BenchmarkError, match="Another benchmark"),
            experiment_lock(),
        ):
            pytest.fail("The outer lock must cover every trial and final execution")
        result = runner._run_manifest(
            manifest,
            directory,
            config,
            workers,
            cancelled=cancelled,
            live=live,
            trial=trial,
        )
        seconds = 0.2 + len(manifest.entries) * 0.05 / workers
        clock.now += seconds
        if directory.name.startswith("trial-"):
            clock.trial_count += 1
            # Same model: fixed startup, then one image before the first output.
            record_first_acknowledgement(0.2 + 0.05 / workers)
        return result, seconds, observations()

    monkeypatch.setattr(adaptive, "perf_counter", lambda: clock.now)
    # Trial durations and linked receipts must use the same synthetic clock.
    monkeypatch.setattr(runner, "perf_counter", lambda: clock.now)
    monkeypatch.setattr(adaptive, "observe_resources", observe)
    monkeypatch.setattr(adaptive, "_measure", measure)
    monkeypatch.setattr(runner, "run_accounted", account)
    return clock


def test_measured_selection_and_linked_receipts_under_one_lock(
    tmp_path: Path, controlled: Clock
) -> None:
    """Check measured selection and linked receipts under one lock.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
    """
    root = image_dataset(tmp_path / "input", 512)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.state == "COMPLETED"
    assert result.calibration.selection.status == "SELECTED"
    assert result.calibration.selection.workers == 2
    assert result.execution is not None
    assert result.execution.counts["succeeded"] == 512
    assert controlled.trial_count == 12
    loaded = inspect_adaptive(tmp_path / "output")
    assert loaded["state"] == "COMPLETED"
    timing = cast("dict[str, object]", loaded["timing"])
    assert timing["through_result_publication_seconds"] == result.total_seconds
    with experiment_lock():
        pass


@pytest.mark.parametrize(
    ("failure", "state", "reason"),
    [
        (KeyboardInterrupt, "CANCELLED", "cancelled"),
        (OSError, "FAILED", "adaptive_failure"),
    ],
)
def test_adaptive_telemetry_preserves_preselection_interruption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    controlled: Clock,
    failure: type[BaseException],
    state: str,
    reason: str,
) -> None:
    """Check adaptive telemetry preserves preselection interruption.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        failure: Failure retained from the owned operation or supplied by the
            caller.
        state: Current or requested lifecycle state.
        reason: Recorded reason for an unavailable observation or fallback.
    """
    manifest = make_manifest(tmp_path / "input")
    output = tmp_path / "output"
    monkeypatch.setattr(adaptive, "_calibrate", Mock(side_effect=failure))
    result = run_adaptive(manifest.root, output, TransformConfig(2, 2), telemetry=True)
    snapshot = json.loads(
        (output / "adaptive-telemetry.json").read_text(encoding="utf-8")
    )
    assert result.state == snapshot["state"] == state
    assert result.calibration.selection.reason == reason
    assert result.calibration.selection.workers == 1
    assert snapshot["progress"]["not_started"] == 3
    assert snapshot["progress"]["unknown"] == 0
    assert snapshot["cancel_requested"] == (state == "CANCELLED")
    assert inspect_adaptive(output)["state"] == state
    assert (result.execution is not None) == (state == "CANCELLED")


def test_budget_abstains_and_still_executes_full_workload(
    tmp_path: Path, controlled: Clock
) -> None:
    """Check budget abstains and still executes full workload.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
    """
    root = image_dataset(tmp_path / "input", 512)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16, max_seconds=1),
    )
    assert result.state == "COMPLETED"
    assert result.calibration.selection.status == "INCONCLUSIVE"
    assert result.calibration.stop_reason == "calibration_stopped"
    assert result.calibration.trials
    assert result.execution is not None
    assert result.execution.workers == 1
    assert result.execution.counts["succeeded"] == 512
    assert inspect_adaptive(tmp_path / "output")["state"] == "COMPLETED"


def test_user_cancellation_during_calibration_does_not_start_full_work(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check user cancellation during calibration does not start full work.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    root = image_dataset(tmp_path / "input", 512)
    cancelled = Event()
    measure = adaptive._measure

    def cancel_after_trial(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        stop: Callable[[], bool],
    ) -> tuple[ExecutionResult, float, Telemetry]:
        """Coordinate the cancel after trial step in the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            stop: End of the measured interval.

        Returns:
            Execution result, elapsed wall time in seconds, and sampled resources.
        """
        result = measure(manifest, directory, config, workers, stop)
        cancelled.set()
        return result

    monkeypatch.setattr(adaptive, "_measure", cancel_after_trial)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
        cancelled=cancelled.is_set,
    )
    assert result.state == "CANCELLED"
    assert len(result.calibration.trials) == 1
    assert result.execution is not None
    assert result.execution.counts == {
        "succeeded": 0,
        "failed": 0,
        "unknown": 0,
        "not_started": 512,
    }
    assert not list((tmp_path / "output" / "execution").glob("*.png"))
    assert inspect_adaptive(tmp_path / "output")["state"] == "CANCELLED"


def test_resource_change_invalidates_selection_before_full_execution(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check resource change invalidates selection before full execution.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    root = image_dataset(tmp_path / "input", 512)
    measure = adaptive._measure

    def constrain_after_trials(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        stop: Callable[[], bool],
    ) -> tuple[ExecutionResult, float, Telemetry]:
        """Provide constrain after trials behavior for the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            stop: End of the measured interval.

        Returns:
            Execution result, elapsed wall time in seconds, and sampled resources.
        """
        result = measure(manifest, directory, config, workers, stop)
        if controlled.trial_count == 12:
            controlled.constrain = True
        return result

    monkeypatch.setattr(adaptive, "_measure", constrain_after_trials)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.state == "COMPLETED"
    assert result.calibration.selection.reason == "resources_changed"
    assert result.execution is not None
    assert result.execution.workers == 1
    assert inspect_adaptive(tmp_path / "output")["state"] == "COMPLETED"


def test_resource_rejection_prevents_any_full_processing(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check resource rejection prevents any full processing.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    manifest = make_manifest(tmp_path / "input")
    current = adaptive.observe_resources(TransformConfig(2, 2), 1, 1)
    monkeypatch.setattr(
        adaptive,
        "observe_resources",
        Mock(return_value=replace(current, candidates=(), memory_budget_mib=0)),
    )
    result = run_adaptive(manifest.root, tmp_path / "output", TransformConfig(2, 2))
    assert result.state == "FAILED"
    assert result.calibration.error_code == "fallback_resource_limit"
    assert result.execution is None
    assert not (tmp_path / "output" / "execution").exists()
    assert inspect_adaptive(tmp_path / "output")["state"] == "FAILED"


def test_frozen_identity_survives_change_between_calibration_and_execution(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check frozen identity survives change between calibration and execution.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    manifest = make_manifest(tmp_path / "input")
    calibrate = adaptive._calibrate

    def mutate(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        policy: CalibrationPolicy,
        control: adaptive._Control,
        setup: float,
    ) -> adaptive.Calibration:
        """Provide mutate behavior for the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            policy: Calibration settings and resource budget for this selection.
            control: Control supplied by the current test fixture.
            setup: Observed setup cost in seconds.
        """
        result = calibrate(manifest, directory, config, policy, control, setup)
        (manifest.root / "0.png").write_bytes(b"changed after admission")
        return result

    monkeypatch.setattr(adaptive, "_calibrate", mutate)
    result = run_adaptive(manifest.root, tmp_path / "output", TransformConfig(2, 2))
    assert result.state == "FAILED"
    assert result.execution is not None
    assert result.execution.counts["failed"] == 1
    assert result.execution.items[0].outcome is not None
    assert result.execution.items[0].outcome.error_code == "input_changed"


@pytest.mark.parametrize(
    "corruption", ["policy", "timing", "selected", "manifest", "counts"]
)
def test_inspection_rejects_corrupt_or_contradictory_evidence(
    tmp_path: Path, controlled: Clock, corruption: str
) -> None:
    """Check inspection rejects corrupt or contradictory evidence.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        corruption: Corruption supplied by the current test fixture.
    """
    manifest = make_manifest(tmp_path / "input")
    output = tmp_path / "output"
    run_adaptive(manifest.root, output, TransformConfig(2, 2))
    name = (
        "adaptive-admission.json"
        if corruption == "policy"
        else "timing.json"
        if corruption == "timing"
        else "adaptive.json"
    )
    path = output / name
    data = cast("dict[str, object]", json.loads(path.read_text()))
    if corruption == "policy":
        data["policy"] = {"unbounded": True}
    elif corruption == "timing":
        data["through_result_publication_seconds"] = float("nan")
    elif corruption == "selected":
        calibration = cast("dict[str, object]", data["calibration"])
        selection = cast("dict[str, object]", calibration["selection"])
        selection["status"] = "SELECTED"
    elif corruption == "manifest":
        data["manifest_sha256"] = "0" * 64
    else:
        data["state"] = "CANCELLED"
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ProcessingError, match="invalid or unavailable"):
        inspect_adaptive(output)


@pytest.mark.parametrize(
    "invalid_seconds",
    [True, float("inf"), 10**309],
    ids=["bool", "infinite", "overflow"],
)
def test_invalid_adaptive_timing_preserves_inspection_and_reuse_errors(
    tmp_path: Path,
    controlled: Clock,
    capsys: pytest.CaptureFixture[str],
    invalid_seconds: bool | float | int,
) -> None:
    """Check invalid adaptive timing preserves inspection and reuse errors.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        capsys: Pytest capture fixture for stdout and stderr verification.
        invalid_seconds: Invalid seconds supplied by the current test fixture.
    """
    manifest = make_manifest(tmp_path / "input")
    source = tmp_path / "source"
    run_adaptive(manifest.root, source, TransformConfig(2, 2))
    assert inspect_adaptive(source)["state"] == "COMPLETED"
    timing = source / "timing.json"
    document = cast("dict[str, object]", json.loads(timing.read_bytes()))
    document["through_result_publication_seconds"] = invalid_seconds
    timing.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ProcessingError, match="invalid or unavailable") as inspected:
        inspect_adaptive(source)
    assert inspected.value.code == "invalid_path"
    output = tmp_path / "reused"
    with pytest.raises(
        reuse.CalibrationReuseError, match="linked execution evidence"
    ) as reused:
        run_reusing_calibration(manifest.root, output, source)
    assert reused.value.code == "calibration_invalid"
    assert not output.exists()
    assert cli.main(["inspect-adaptive", str(source)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert (
        captured.err
        == "error: invalid_path: Adaptive receipts are invalid or unavailable\n"
    )


def test_adaptive_publication_retains_distinct_timing_boundaries(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check adaptive publication retains distinct timing boundaries.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    costs = {"adaptive-admission.json": 1, "adaptive.json": 2, "timing.json": 4}
    written: list[str] = []
    publish = adaptive.publish_bytes

    def time_publication(directory: Path, name: str, data: bytes) -> None:
        """Provide time publication behavior for the test.

        Args:
            directory: Run or receipt directory associated with this operation.
            name: Filename or key used at this boundary.
            data: Bytes or decoded fields being consumed at this boundary.
        """
        publish(directory, name, data)
        written.append(name)
        controlled.now += costs[name]

    monkeypatch.setattr(adaptive, "publish_bytes", time_publication)
    root = make_manifest(tmp_path / "input").root
    output = tmp_path / "output"
    result = run_adaptive(root, output, TransformConfig(2, 2))
    assert written == ["adaptive-admission.json", "adaptive.json", "timing.json"]
    report = inspect_adaptive(output)
    assert report["state"] == result.state == "COMPLETED"
    assert report["setup_seconds"] == 1
    assert report["elapsed_before_publication_seconds"] == pytest.approx(1.35)
    timing = cast("dict[str, object]", report["timing"])
    assert (
        timing["report_sha256"]
        == hashlib.sha256((output / "adaptive.json").read_bytes()).hexdigest()
    )
    assert timing["through_result_publication_seconds"] == pytest.approx(3.35)
    assert result.total_seconds == pytest.approx(7.35)


@pytest.mark.parametrize("missing", ["adaptive.json", "timing.json"])
def test_final_publication_failure_remains_unconfirmed(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """Check final publication failure remains unconfirmed.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        missing: Missing supplied by the current test fixture.
    """
    manifest = make_manifest(tmp_path / "input")
    publish = adaptive.publish_bytes

    def fail_publication(directory: Path, name: str, data: bytes) -> None:
        """Inject the fail publication scenario at this boundary.

        Args:
            directory: Run or receipt directory associated with this operation.
            name: Filename or key used at this boundary.
            data: Bytes or decoded fields being consumed at this boundary.

        Raises:
            OSError: private storage failure.
        """
        if name == missing:
            raise OSError("private storage failure")
        publish(directory, name, data)

    monkeypatch.setattr(adaptive, "publish_bytes", fail_publication)
    with pytest.raises(OSError, match="private storage"):
        run_adaptive(manifest.root, tmp_path / "output", TransformConfig(2, 2))
    loaded = inspect_adaptive(tmp_path / "output")
    assert loaded["state"] == "UNCONFIRMED"
    if missing == "timing.json":
        assert loaded["recorded_state"] == "COMPLETED"
        assert loaded["timing"] is None
    else:
        assert "recorded_state" not in loaded


@pytest.mark.parametrize("execution_started", [False, True])
def test_interrupt_at_final_execution_boundary_preserves_partial_evidence(
    tmp_path: Path,
    controlled: Clock,
    monkeypatch: pytest.MonkeyPatch,
    execution_started: bool,
) -> None:
    """Check interrupt at final execution boundary preserves partial evidence.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        execution_started: Whether to exercise the execution started case.
    """
    root = make_manifest(tmp_path / "input").root
    output = tmp_path / "output"
    measure = adaptive._measure
    calls = 0

    def interrupt_once(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        stop: Callable[[], bool],
    ) -> tuple[ExecutionResult, float, Telemetry]:
        """Inject the interrupt once scenario at this boundary.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            stop: End of the measured interval.

        Returns:
            Execution result, elapsed wall time in seconds, and sampled resources.

        Raises:
            KeyboardInterrupt: Injected failure for this test path.
        """
        nonlocal calls
        calls += 1
        if calls == 1:
            if execution_started:
                directory.mkdir()
            raise KeyboardInterrupt
        assert stop()
        return measure(manifest, directory, config, workers, stop)

    monkeypatch.setattr(adaptive, "_measure", interrupt_once)
    result = run_adaptive(root, output, TransformConfig(2, 2))
    assert inspect_adaptive(output)["state"] == result.state
    if execution_started:
        assert calls == 1
        assert result.state == "UNCONFIRMED"
        assert result.execution is None
    else:
        assert calls == 2
        assert result.state == "CANCELLED"
        assert result.execution is not None
        assert result.execution.counts["not_started"] == 3


def test_unconfirmed_trial_preserves_prior_measurements_and_stops(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check unconfirmed trial preserves prior measurements and stops.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    root = image_dataset(tmp_path / "input", 512)
    measure = adaptive._measure

    def fail_second(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        stop: Callable[[], bool],
    ) -> tuple[ExecutionResult, float, Telemetry]:
        """Inject the fail second scenario at this boundary.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            stop: End of the measured interval.

        Returns:
            Execution result, elapsed wall time in seconds, and sampled resources.

        Raises:
            OSError: private second-trial failure.
        """
        if controlled.trial_count == 1:
            raise OSError("private second-trial failure")
        return measure(manifest, directory, config, workers, stop)

    monkeypatch.setattr(adaptive, "_measure", fail_second)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.state == "FAILED"
    assert result.execution is None
    assert len(result.calibration.trials) == 1
    assert result.calibration.unconfirmed_trial == "trial-001"
    assert inspect_adaptive(tmp_path / "output")["state"] == "FAILED"


def test_host_lock_rejects_before_adaptive_admission(tmp_path: Path) -> None:
    """Check host lock rejects before adaptive admission.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    with experiment_lock(), pytest.raises(BenchmarkError, match="Another benchmark"):
        run_adaptive(manifest.root, tmp_path / "output", TransformConfig(2, 2))
    assert not (tmp_path / "output").exists()


def test_adaptive_cli_and_inspection_share_python_contract(
    tmp_path: Path, controlled: Clock, capsys: pytest.CaptureFixture[str]
) -> None:
    """Check adaptive CLI and inspection share python contract.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        capsys: Pytest capture fixture for stdout and stderr verification.
    """
    manifest = make_manifest(tmp_path / "input")
    output = tmp_path / "output"
    assert (
        cli.main(
            [
                "adaptive",
                str(manifest.root),
                "--output",
                str(output),
                "--width",
                "2",
                "--height",
                "2",
                "--sample-files",
                "16",
            ]
        )
        == 0
    )
    document = json.loads(capsys.readouterr().out)
    assert document["selection"]["status"] == "INCONCLUSIVE"
    assert document["counts"]["succeeded"] == 3
    admission = json.loads((output / "adaptive-admission.json").read_text())
    assert admission["policy"]["sample_files"] == 16
    assert cli.main(["inspect-adaptive", str(output)]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "COMPLETED"


@pytest.mark.spawn
def test_actual_calibration_spawn_and_small_fallback_preserve_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check actual calibration spawn and small fallback preserve outputs.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    root = image_dataset(tmp_path / "input", 512)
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
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.state == "COMPLETED"
    assert result.calibration.trials
    assert result.execution is not None
    assert result.execution.counts["succeeded"] == 512
    assert inspect_adaptive(tmp_path / "output")["state"] == "COMPLETED"


@pytest.mark.spawn
@pytest.mark.parametrize("cancel_after_failure", [False, True])
def test_catastrophic_trial_failure_never_retries_full_workload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_after_failure: bool
) -> None:
    """Check catastrophic trial failure never retries full workload.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        cancel_after_failure: Whether to exercise the cancel after failure case.
    """
    root = image_dataset(tmp_path / "input", 512)
    monkeypatch.setattr(operational, "process_image", crash_in_worker)
    cancel = Event()
    account = runner.run_accounted

    def cancel_on_failure(
        manifest: DatasetManifest,
        directory: Path,
        config: TransformConfig,
        workers: int,
        *,
        cancelled: Callable[[], bool],
        on_outcome: Callable[[int, ImageOutcome], None],
    ) -> PoolAccounting:
        """Coordinate the cancel on failure step in the test.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            config: Fixed image transformation and dimensions.
            workers: Requested process count.
            cancelled: Cooperative stop callback. A true result requests cancellation.
            on_outcome: Callback that durably acknowledges a validated image result.

        Returns:
            Ordered outcomes, proven unstarted indices, and observed pool state.
        """
        result = account(
            manifest,
            directory,
            config,
            workers,
            cancelled=cancelled,
            on_outcome=on_outcome,
        )
        if result.error_code and cancel_after_failure:
            cancel.set()
        return result

    monkeypatch.setattr(runner, "run_accounted", cancel_on_failure)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
        cancelled=cancel.is_set,
    )
    assert result.state == "FAILED"
    assert result.execution is None
    assert result.calibration.error_code == "worker_failure"
    assert not (tmp_path / "output" / "execution").exists()
    assert inspect_adaptive(tmp_path / "output")["state"] == "FAILED"


def test_reuse_preserves_evidence_and_rechecks_current_boundaries(
    tmp_path: Path,
    controlled: Clock,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Check reuse preserves evidence and rechecks current boundaries.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
        capsys: Pytest capture fixture for stdout and stderr verification.
    """
    root = image_dataset(tmp_path / "images", 320)
    source = tmp_path / "calibrated"
    config = TransformConfig(7, 9)
    observe = adaptive.observe_resources
    monkeypatch.setattr(reuse, "observe_resources", observe)
    monkeypatch.setattr(
        runner, "capture_environment", lambda: observe(config, 64, 1024).environment
    )
    measured = run_adaptive(
        root, source, config, policy=CalibrationPolicy(sample_files=16)
    )
    assert measured.calibration.selection.status == "SELECTED"
    assert measured.calibration.selection.workers == 2
    before = controlled.trial_count
    destination = tmp_path / "reused"
    assert (
        cli.main(
            [
                "reuse",
                str(root),
                "--calibration",
                str(source),
                "--output",
                str(destination),
            ]
        )
        == 0
    )
    assert (
        json.loads(capsys.readouterr().out)["worker_selection"] == "reused_calibration"
    )
    reused = inspect_execution(destination)
    assert reused.workers == 2
    assert reused.state == "COMPLETED"
    assert controlled.trial_count == before
    origin = inspect_adaptive(source)
    timing = cast("dict[str, object]", origin["timing"])
    provenance = json.loads((destination / "calibration-reuse.json").read_text())
    assert provenance["execution_id"] == reused.execution_id
    assert provenance["source"]["calibration_id"] == measured.calibration_id
    assert provenance["source"]["report_sha256"] == timing["report_sha256"]
    assert provenance["source"]["config"] == {
        "width": 7,
        "height": 9,
        "output_format": "PNG",
    }
    with Image.open(next(destination.glob("*.png"))) as image:
        assert image.size == (7, 9)
    assert measured.execution is not None
    assert reused.counts == measured.execution.counts

    rejected = tmp_path / "rejected"
    with pytest.raises(reuse.CalibrationReuseError, match="No adaptive receipt"):
        run_reusing_calibration(root, rejected, tmp_path / "unavailable")
    fallback = tmp_path / "manual-fallback"
    run_adaptive(root, fallback, config, policy=CalibrationPolicy(max_trial_images=1))
    with pytest.raises(reuse.CalibrationReuseError, match="used a fallback"):
        run_reusing_calibration(root, rejected, fallback)

    controlled.constrain = True
    with pytest.raises(reuse.CalibrationReuseError, match="no longer feasible"):
        run_reusing_calibration(root, rejected, source)
    controlled.constrain = False
    with monkeypatch.context() as patch:
        current = observe(config, 64, 1024)

        def changed_runtime(
            _config: TransformConfig, _pixels: int, _compressed_bytes: int
        ) -> Resources:
            """Provide changed runtime behavior for the test.

            Args:
                _config: Config accepted for call compatibility and intentionally unused.
                _pixels: Pixels accepted for call compatibility and intentionally unused.
                _compressed_bytes: Compressed bytes accepted for call compatibility and
                    intentionally unused.
            """
            return replace(
                current,
                environment=replace(current.environment, python_version="0.0.0"),
            )

        patch.setattr(reuse, "observe_resources", changed_runtime)
        with pytest.raises(reuse.CalibrationReuseError, match="runtime has changed"):
            run_reusing_calibration(root, rejected, source)
    with pytest.raises(ProcessingError, match="output pixel limit"):
        run_reusing_calibration(
            root,
            rejected,
            source,
            limits=replace(reuse.LOCAL_LIMITS, max_output_pixels=320),
        )

    admission = source / "adaptive-admission.json"
    original = admission.read_bytes()
    receipt = json.loads(original)
    receipt["config"]["width"] = 6
    admission.write_text(json.dumps(receipt), encoding="utf-8")
    with pytest.raises(reuse.CalibrationReuseError, match="linked execution evidence"):
        run_reusing_calibration(root, rejected, source)
    admission.write_bytes(original)

    for relative, field, key, value, cause in (
        (
            "execution/admission.json",
            "environment",
            "python_version",
            "0.0.0",
            "Execution runtime contradicts the calibration",
        ),
        (
            "trial-000/admission.json",
            "config",
            "width",
            6,
            "Execution transform or identity contradicts the calibration",
        ),
    ):
        linked = source / relative
        original = linked.read_bytes()
        receipt = json.loads(original)
        receipt[field][key] = value
        linked.write_text(json.dumps(receipt), encoding="utf-8")
        assert inspect_adaptive(source)["state"] == "COMPLETED"
        with pytest.raises(reuse.CalibrationReuseError) as rejected_link:
            run_reusing_calibration(root, rejected, source)
        assert rejected_link.value.code == "calibration_invalid"
        assert str(rejected_link.value.__cause__) == cause
        assert not rejected.exists()
        linked.write_bytes(original)

    timing_path = source / "timing.json"
    original = timing_path.read_bytes()
    timing_path.write_text("{}", encoding="utf-8")
    with pytest.raises(reuse.CalibrationReuseError, match="linked execution evidence"):
        run_reusing_calibration(root, rejected, source)
    timing_path.write_bytes(original)

    original_image = sorted(root.iterdir())[0]
    original_image.write_bytes(original_image.read_bytes() + b"changed")
    with pytest.raises(reuse.CalibrationReuseError, match="dataset differs"):
        run_reusing_calibration(root, rejected, source)
    assert not rejected.exists()
