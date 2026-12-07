# Copyright (c) 2026 Hans Valerie
"""adaptive-calibration-v6 first-output timing, unchanged selection and receipts."""

import json
from collections.abc import Callable
from pathlib import Path
from typing import cast
from unittest.mock import Mock

import pytest

from tachyron.execution import adaptive, inspect_adaptive, reuse, run_adaptive, runner
from tachyron.execution.calibration import (
    METHOD_V5,
    METHOD_V6,
    CalibrationPolicy,
    Trial,
    candidate_schedule,
    select_supported_workers,
)
from tachyron.execution.live import LiveTelemetry, TrialScope
from tachyron.execution.reuse import CalibrationReuseError, run_reusing_calibration
from tachyron.processing import (
    DatasetManifest,
    ImageOutcome,
    ProcessingError,
    TransformConfig,
    build_manifest,
)
from tachyron.processing.processor import process_image
from tachyron.workers.operational import PoolAccounting
from tachyron.workers.telemetry import WorkerTelemetry
from tests import test_adaptive_execution
from tests.test_adaptive_execution import Clock
from tests.test_adaptive_sampling import image_dataset
from tests.test_calibration import observations
from tests.test_progressive_calibration import resign

controlled = test_adaptive_execution.controlled

# SYNTHETIC evidence shaped like issue #75 (996 inputs, 27/54-image samples,
# 57.958 s and 17.508 s full runs, 0.41-1.00 s four-worker startup). It is a
# model, not a replay of the retained receipts.
ISSUE_POLICY = CalibrationPolicy(sample_files=54)
ISSUE_COUNT = 996
ONE_WORKER_IMAGE = 57.958 / 996
FOUR_WORKER_IMAGE = 17.508 / 996


def _synthetic(
    policy: CalibrationPolicy,
    startup: dict[int, tuple[float, ...]],
    pre_output_image: dict[int, float],
    post_output_image: dict[int, float],
) -> tuple[Trial, ...]:
    """Build SYNTHETIC complete trials from a modeled two-phase duration.

    Each trial lasts ``startup + pre_output_image * size`` until its first
    committed output, then ``post_output_image * (size - 1)`` plus a 0.05 s tail.
    Startup values cycle per worker count in schedule order.

    Args:
        policy: Calibration settings and resource budget for this selection.
        startup: Fixed pre-first-output seconds, cycled per worker count.
        pre_output_image: Pre-first-output seconds that grow with batch size.
        post_output_image: Seconds per image after the first committed output.
    """
    result: list[Trial] = []
    used: dict[int, int] = {}
    for workers, size, repetition in candidate_schedule(tuple(startup), policy):
        position = used.get(workers, 0)
        used[workers] = position + 1
        cycle = startup[workers]
        first = cycle[position % len(cycle)] + pre_output_image[workers] * size
        seconds = first + post_output_image[workers] * (size - 1) + 0.05
        result.append(
            Trial(
                len(result),
                workers,
                size,
                repetition,
                "a" * 64,
                f"00000000-0000-4000-8000-{len(result):012d}",
                "COMPLETED",
                None,
                seconds,
                observations(),
                tuple(startup),
                None,
                first,
            )
        )
    return tuple(result)


def _modeled_full_run(
    startup: float, pre_output_image: float, post_output_image: float, count: int
) -> float:
    """Return the SYNTHETIC model's full-workload duration for one worker count.

    Args:
        startup: Fixed pre-first-output seconds.
        pre_output_image: Pre-first-output seconds per input.
        post_output_image: Seconds per image after the first committed output.
        count: Inputs in the full workload.
    """
    return startup + pre_output_image * count + post_output_image * (count - 1) + 0.05


def test_synthetic_issue_shaped_startup_jitter_remains_inconclusive() -> None:
    """SYNTHETIC: v6 keeps the v5 decision; this missed gain remains open in #75."""
    evidence = _synthetic(
        ISSUE_POLICY,
        {1: (0.30, 0.34, 0.32), 4: (0.41, 1.00, 0.55, 0.88, 0.47, 0.95)},
        {1: 0.0, 4: 0.0},
        {1: ONE_WORKER_IMAGE, 4: FOUR_WORKER_IMAGE},
    )
    choice = select_supported_workers(
        evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0
    )
    assert (choice.status, choice.workers, choice.reason) == (
        "INCONCLUSIVE",
        1,
        "inadequate_or_noisy_measurements",
    )


def test_synthetic_slower_worker_case_is_never_selected() -> None:
    """SYNTHETIC regression from review: pre-output work grows with batch size.

    Four workers emit outputs faster once running, but work before the first
    output scales with the batch. Their modeled full run is slower than one
    worker, so a fit that treats the pre-output interval as a fixed startup
    would wrongly select them. The selector must not.
    """
    startup = {1: (0.30,), 4: (0.50,)}
    pre_output = {1: 0.0, 4: 0.040}
    post_output = {1: 0.050, 4: 0.0125}
    evidence = _synthetic(ISSUE_POLICY, startup, pre_output, post_output)
    one = _modeled_full_run(0.30, 0.0, 0.050, ISSUE_COUNT)
    four = _modeled_full_run(0.50, 0.040, 0.0125, ISSUE_COUNT)
    assert one == pytest.approx(50.10)
    assert four > one
    post = [
        t.seconds - (t.first_acknowledgement_seconds or 0)
        for t in evidence
        if t.workers == 4
    ]
    fixed_startup_projection = (
        max(t.first_acknowledgement_seconds or 0 for t in evidence if t.workers == 4)
        + max(post)
        + (ISSUE_COUNT - 54) * 0.0125
    )
    assert fixed_startup_projection < 0.9 * one < four
    choice = select_supported_workers(
        evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0
    )
    assert choice.workers == 1
    assert choice.status != "SELECTED"
    estimates = {value.workers: value for value in choice.estimates}
    assert estimates[4].lower_seconds > estimates[1].upper_seconds * 0.9


# Windows 11, 20 logical CPUs, 600 uniform 1600x1200 progressive JPEGs (run-3,
# block 0): (workers, sample_count) -> (total seconds, first acknowledgement).
WINDOWS_RUN_3 = {
    (1, 16): ((1.086, 1.129, 1.09), (0.415, 0.467, 0.417)),
    (1, 32): ((1.8, 1.773, 1.782), (0.445, 0.409, 0.413)),
    (8, 16): ((0.731, 0.715, 0.724), (0.548, 0.517, 0.543)),
    (8, 32): ((0.975, 0.932, 0.886), (0.565, 0.607, 0.538)),
}


def test_recorded_windows_trials_select_eight_workers() -> None:
    """Measured trials whose full runs confirmed eight workers as fastest."""
    evidence: list[Trial] = []
    for (workers, size), (totals, firsts) in WINDOWS_RUN_3.items():
        for repetition, (seconds, first) in enumerate(zip(totals, firsts, strict=True)):
            evidence.append(
                Trial(
                    len(evidence),
                    workers,
                    size,
                    repetition,
                    "a" * 64,
                    f"00000000-0000-4000-8000-{len(evidence):012d}",
                    "COMPLETED",
                    None,
                    seconds,
                    observations(),
                    (1, 2, 4, 8),
                    None,
                    first,
                )
            )
    choice = select_supported_workers(
        tuple(evidence), 600, (1, 8), CalibrationPolicy(), 16.0, 0.5
    )
    assert (choice.status, choice.workers) == ("SELECTED", 8)


def test_first_acknowledgement_excludes_live_progress_latency(tmp_path: Path) -> None:
    """Measure first acknowledgement at publication before the live update.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    root = image_dataset(tmp_path / "input", 3)
    manifest = build_manifest(root)
    live = LiveTelemetry("test-run", "adaptive", manifest.sha256, len(manifest.entries))
    clock = Clock()
    publish_outcome = runner.publish_outcome
    acknowledge = live.acknowledge
    seen: list[int] = []

    def timed_publication(
        directory: Path, execution_id: str, index: int, outcome: ImageOutcome
    ) -> None:
        publish_outcome(directory, execution_id, index, outcome)
        clock.now += 1.0

    def delayed_progress(outcome: ImageOutcome) -> None:
        clock.now += 10.0
        acknowledge(outcome)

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
        """Process sequentially and count durable records after each callback.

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
        outcomes: list[ImageOutcome | None] = []
        for index, entry in enumerate(manifest.entries):
            outcome = process_image(
                manifest.root, entry, directory, config, manifest.limits
            )
            outcomes.append(outcome)
            on_outcome(index, outcome)
            seen.append(len(tuple((directory / "records").iterdir())))
        return PoolAccounting(tuple(outcomes), frozenset(), False, None)

    with (
        pytest.MonkeyPatch.context() as patch,
        adaptive._record_first_acknowledgement() as first,
    ):
        patch.setattr(adaptive, "perf_counter", lambda: clock.now)
        patch.setattr(adaptive.Sampler, "start", Mock())
        patch.setattr(adaptive.Sampler, "stop", Mock(return_value=observations()))
        patch.setattr(runner, "run_accounted", account)
        patch.setattr(runner, "publish_outcome", timed_publication)
        patch.setattr(live, "acknowledge", delayed_progress)
        result, elapsed, _ = adaptive._measure(
            manifest,
            tmp_path / "out",
            TransformConfig(2, 2),
            1,
            lambda: False,
            live=live,
            trial=TrialScope(0, 0),
        )
    assert result.state == "COMPLETED"
    assert seen == [1, 2, 3]
    assert elapsed == pytest.approx(33.0)
    assert first == [1.0]


def _v6_run(tmp_path: Path, count: int = 320) -> Path:
    """Produce a measured v6 receipt with the deterministic adaptive fixture.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        count: Number of generated inputs.
    """
    root = image_dataset(tmp_path / "input", count)
    directory = tmp_path / "output"
    result = run_adaptive(
        root,
        directory,
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.calibration.selection.status == "SELECTED"
    return directory


def test_v6_receipt_records_the_split_and_rejects_forgery(
    tmp_path: Path, controlled: Clock
) -> None:
    """Persist first-output seconds in every trial and revalidate the decision.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
    """
    directory = _v6_run(tmp_path)
    loaded = inspect_adaptive(directory)
    assert loaded["mode"] == "adaptive-calibration-v6"
    admission = json.loads((directory / "adaptive-admission.json").read_text())
    assert admission["method"] == METHOD_V6
    report = json.loads((directory / "adaptive.json").read_text())
    trials = report["calibration"]["trials"]
    assert trials
    assert all(0 < t["first_acknowledgement_seconds"] <= t["seconds"] for t in trials)
    original = json.dumps(report)
    for forge in ("missing", "after_end", "zero"):
        forged = json.loads(original)
        trial = forged["calibration"]["trials"][-1]
        if forge == "missing":
            trial["first_acknowledgement_seconds"] = None
        elif forge == "after_end":
            trial["first_acknowledgement_seconds"] = trial["seconds"] + 1
        else:
            trial["first_acknowledgement_seconds"] = 0
        resign(directory, forged)
        with pytest.raises(ProcessingError, match="invalid or unavailable"):
            inspect_adaptive(directory)
    resign(directory, json.loads(original))
    assert inspect_adaptive(directory)["mode"] == "adaptive-calibration-v6"


def _v5_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Produce a receipt exactly as the v5 producer decided and recorded it.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    with monkeypatch.context() as patch:
        patch.setattr(adaptive, "ADAPTIVE_MODE", "adaptive-calibration-v5")
        patch.setattr(adaptive, "METHOD_V6", METHOD_V5)
        directory = _v6_run(tmp_path)
    report = json.loads((directory / "adaptive.json").read_text())
    assert report["mode"] == "adaptive-calibration-v5"
    for trial in report["calibration"]["trials"]:
        del trial["first_acknowledgement_seconds"]
    resign(directory, report)
    return directory


def test_measured_v5_receipts_keep_their_original_selector(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Historical v5 evidence validates with the v5 fit and v5 trial fields only.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    directory = _v5_run(tmp_path, monkeypatch)
    loaded = inspect_adaptive(directory)
    assert loaded["mode"] == "adaptive-calibration-v5"
    calibration = cast("dict[str, dict[str, object]]", loaded["calibration"])
    assert calibration["selection"]["status"] == "SELECTED"
    admission = json.loads((directory / "adaptive-admission.json").read_text())
    assert admission["method"] == METHOD_V5
    report = json.loads((directory / "adaptive.json").read_text())
    for trial in report["calibration"]["trials"]:
        trial["first_acknowledgement_seconds"] = trial["seconds"] / 2
    resign(directory, report)
    with pytest.raises(ProcessingError, match="invalid or unavailable"):
        inspect_adaptive(directory)


def test_reuse_refuses_a_measured_v5_calibration(
    tmp_path: Path, controlled: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reuse accepts only the current method; older selections stay inspectable.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        controlled: Fixture supplying deterministic timing, workload, or worker
            behavior for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    monkeypatch.setattr(reuse, "observe_resources", adaptive.observe_resources)
    directory = _v5_run(tmp_path, monkeypatch)
    assert inspect_adaptive(directory)["mode"] == "adaptive-calibration-v5"
    with pytest.raises(CalibrationReuseError) as refused:
        run_reusing_calibration(tmp_path / "input", tmp_path / "reused", directory)
    assert refused.value.code == "calibration_incompatible"
    assert not (tmp_path / "reused").exists()


@pytest.mark.spawn
def test_real_spawn_trials_record_a_valid_first_output_split(tmp_path: Path) -> None:
    """Real pools record 0 < first output <= trial duration in a valid v6 receipt.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    root = image_dataset(tmp_path / "input", 288)
    result = run_adaptive(
        root,
        tmp_path / "output",
        TransformConfig(2, 2),
        policy=CalibrationPolicy(sample_files=16),
    )
    assert result.calibration.trials
    for trial in result.calibration.trials:
        assert trial.state == "COMPLETED"
        first = trial.first_acknowledgement_seconds
        assert first is not None
        assert 0 < first <= trial.seconds
    assert inspect_adaptive(tmp_path / "output")["mode"] == "adaptive-calibration-v6"
