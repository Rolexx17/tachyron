# Copyright (c) 2026 Hans Valerie
"""Startup-isolated adaptive-calibration-v6 projection, receipts and compatibility."""

import json
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from tachyron.execution import adaptive, inspect_adaptive, reuse, run_adaptive, runner
from tachyron.execution.calibration import (
    METHOD_V5,
    METHOD_V6,
    CalibrationPolicy,
    Trial,
    _estimate,
    candidate_schedule,
    estimate_startup_isolated,
    select_startup_isolated_workers,
    select_supported_workers,
)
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

# Issue #75: 996 inputs, 27/54-image samples, 57.958 s and 17.508 s full runs.
ISSUE_POLICY = CalibrationPolicy(sample_files=54)
ISSUE_COUNT = 996
ONE_WORKER_IMAGE = 57.958 / 996
FOUR_WORKER_IMAGE = 17.508 / 996


def _trials(
    policy: CalibrationPolicy,
    rates: dict[int, float],
    startups: dict[int, tuple[float, ...]],
    *,
    tail: float = 0.05,
    noise: dict[int, tuple[float, ...]] | None = None,
) -> tuple[Trial, ...]:
    """Build complete trials split at a modeled first committed acknowledgement.

    Each trial lasts startup + first image, then the remaining images and a fixed
    shutdown tail. Startup values cycle per worker in schedule order.

    Args:
        policy: Calibration settings and resource budget for this selection.
        rates: Seconds per image for each worker count.
        startups: Pre-first-output startup seconds, cycled per worker count.
        tail: Fixed seconds after the last output.
        noise: Optional extra post-first-output seconds, cycled per worker count.
    """
    result: list[Trial] = []
    used: dict[int, int] = {}
    for workers, size, repetition in candidate_schedule(tuple(rates), policy):
        position = used.get(workers, 0)
        used[workers] = position + 1
        startup = startups[workers][position % len(startups[workers])]
        extra = noise[workers][position % len(noise[workers])] if noise else 0.0
        first = startup + rates[workers]
        seconds = first + (size - 1) * rates[workers] + tail + extra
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
                tuple(rates),
                None,
                first,
            )
        )
    return tuple(result)


def _issue_trials() -> tuple[Trial, ...]:
    """Reproduce the reported shape: stable throughput, jittery four-worker startup."""
    return _trials(
        ISSUE_POLICY,
        {1: ONE_WORKER_IMAGE, 4: FOUR_WORKER_IMAGE},
        {1: (0.30, 0.34, 0.32), 4: (0.41, 1.00, 0.55, 0.88, 0.47, 0.95)},
    )


def test_startup_jitter_no_longer_vetoes_a_large_measured_gain() -> None:
    """The reported four-worker case selects in v6 but abstains under v5."""
    evidence = _issue_trials()
    small = [t.seconds for t in evidence if t.workers == 4 and t.sample_count == 27]
    assert (max(small) - min(small)) / sorted(small)[1] > 0.25
    v5 = select_supported_workers(evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0)
    assert (v5.status, v5.reason) == (
        "INCONCLUSIVE",
        "inadequate_or_noisy_measurements",
    )
    v6 = select_startup_isolated_workers(
        evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0
    )
    assert (v6.status, v6.workers, v6.reason) == (
        "SELECTED",
        4,
        "measured_execution_gain",
    )
    four = next(value for value in v6.estimates if value.workers == 4)
    assert four.seconds_per_image == pytest.approx(FOUR_WORKER_IMAGE)
    assert 17 < four.seconds < 19
    assert v6.amortized_gain_supported is True


def test_startup_range_enters_each_bound_exactly_once() -> None:
    """Bounds add the observed startup extremes once, not per image."""
    evidence = _issue_trials()
    estimate = estimate_startup_isolated(4, evidence, ISSUE_COUNT, ISSUE_POLICY)
    assert estimate is not None
    post = {
        size: [
            t.seconds - (t.first_acknowledgement_seconds or 0)
            for t in evidence
            if t.workers == 4 and t.sample_count == size
        ]
        for size in (27, 54)
    }
    first = [t.first_acknowledgement_seconds or 0 for t in evidence if t.workers == 4]
    remaining = ISSUE_COUNT - 54
    lower = (min(post[54]) - max(post[27])) / 27
    upper = (max(post[54]) - min(post[27])) / 27
    assert estimate.lower_seconds == pytest.approx(
        min(first) + min(post[54]) + remaining * lower
    )
    assert estimate.upper_seconds == pytest.approx(
        max(first) + max(post[54]) + remaining * upper
    )
    assert estimate.upper_seconds - estimate.lower_seconds == pytest.approx(
        max(first) - min(first), abs=1e-9
    )


def test_noise_free_evidence_reproduces_the_v5_projection() -> None:
    """Consistent linear trials give identical v5 and v6 estimates and decisions."""
    evidence = _trials(
        ISSUE_POLICY, {1: 0.05, 2: 0.025}, {1: (0.2,), 2: (0.2,)}, tail=0.0
    )
    for workers in (1, 2):
        v5 = _estimate(workers, evidence, ISSUE_COUNT, ISSUE_POLICY)
        v6 = estimate_startup_isolated(workers, evidence, ISSUE_COUNT, ISSUE_POLICY)
        assert v5 is not None
        assert v6 is not None
        assert v6.seconds == pytest.approx(v5.seconds)
        assert v6.lower_seconds == pytest.approx(v5.lower_seconds)
        assert v6.upper_seconds == pytest.approx(v5.upper_seconds)
        assert v6.startup_seconds == pytest.approx(v5.startup_seconds)
        assert v6.seconds_per_image == pytest.approx(v5.seconds_per_image)
    args = (evidence, ISSUE_COUNT, (1, 2), ISSUE_POLICY, 5.0, 0)
    v5_choice = select_supported_workers(*args)
    v6_choice = select_startup_isolated_workers(*args)
    assert (v5_choice.status, v5_choice.workers) == (v6_choice.status, 2)


def test_noisy_throughput_still_abstains() -> None:
    """The unchanged 25% gate still rejects variability after the first output."""
    evidence = _trials(
        ISSUE_POLICY,
        {1: ONE_WORKER_IMAGE, 4: FOUR_WORKER_IMAGE},
        {1: (0.3,), 4: (0.5,)},
        noise={1: (0.0,), 4: (0.0, 0.4, 0.0, 0.0, 0.0, 0.0)},
    )
    assert estimate_startup_isolated(4, evidence, ISSUE_COUNT, ISSUE_POLICY) is None
    choice = select_startup_isolated_workers(
        evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0
    )
    assert (choice.status, choice.workers, choice.reason) == (
        "INCONCLUSIVE",
        1,
        "inadequate_or_noisy_measurements",
    )


def test_startup_range_that_erases_the_gain_is_not_selected() -> None:
    """A wide startup range stays conservative: no claimed 10% execution gain."""
    evidence = _trials(
        ISSUE_POLICY,
        {1: ONE_WORKER_IMAGE, 4: FOUR_WORKER_IMAGE},
        {1: (0.3,), 4: (0.5, 40.0, 0.5, 0.5, 0.5, 0.5)},
    )
    estimate = estimate_startup_isolated(4, evidence, ISSUE_COUNT, ISSUE_POLICY)
    assert estimate is not None
    assert estimate.upper_seconds > 40
    choice = select_startup_isolated_workers(
        evidence, ISSUE_COUNT, (1, 4), ISSUE_POLICY, 9.0, 0
    )
    assert (choice.status, choice.reason) == ("INCONCLUSIVE", "no_clear_execution_gain")


@pytest.mark.parametrize("first", [None, 0.0, -1.0, float("nan"), 99.0])
def test_missing_or_impossible_first_output_gives_no_fit(first: float | None) -> None:
    """Completed trials without a valid split cannot support a v6 projection.

    Args:
        first: Forged pre-first-output time for one four-worker trial.
    """
    evidence = list(_issue_trials())
    index = next(i for i, t in enumerate(evidence) if t.workers == 4)
    evidence[index] = replace(evidence[index], first_acknowledgement_seconds=first)
    assert (
        estimate_startup_isolated(4, tuple(evidence), ISSUE_COUNT, ISSUE_POLICY) is None
    )


def test_runner_reports_each_acknowledgement_after_publication(tmp_path: Path) -> None:
    """The observation hook runs after the outcome record is durable.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    root = image_dataset(tmp_path / "input", 3)
    records = tmp_path / "out" / "records"
    calls: list[int] = []
    seen: list[int] = []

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

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(runner, "run_accounted", account)
        result = runner._run_manifest(
            build_manifest(root),
            tmp_path / "out",
            TransformConfig(2, 2),
            1,
            on_acknowledged=lambda: calls.append(len(tuple(records.iterdir()))),
        )
    assert result.state == "COMPLETED"
    assert calls == [1, 2, 3] == seen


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
        patch.setattr(adaptive, "estimate_with_startup_fallback", _estimate)
        patch.setattr(
            adaptive, "select_startup_isolated_workers", select_supported_workers
        )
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


# Windows 11, 20 logical CPUs, 600 uniform 1600x1200 progressive JPEGs (run-3,
# block 0): (workers, sample_count) -> (total seconds, first acknowledgement).
WINDOWS_RUN_3 = {
    (1, 16): ((1.086, 1.129, 1.09), (0.415, 0.467, 0.417)),
    (1, 32): ((1.8, 1.773, 1.782), (0.445, 0.409, 0.413)),
    (8, 16): ((0.731, 0.715, 0.724), (0.548, 0.517, 0.543)),
    (8, 32): ((0.975, 0.932, 0.886), (0.565, 0.607, 0.538)),
}


def _recorded(
    observed: dict[tuple[int, int], tuple[tuple[float, ...], ...]],
) -> tuple[Trial, ...]:
    """Rebuild complete trials from recorded totals and first-output times.

    Args:
        observed: Totals and first-output seconds per worker count and size.
    """
    result: list[Trial] = []
    for (workers, size), (totals, firsts) in observed.items():
        for repetition, (seconds, first) in enumerate(zip(totals, firsts, strict=True)):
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
                    (1, 2, 4, 8),
                    None,
                    first,
                )
            )
    return tuple(result)


def test_recorded_windows_evidence_keeps_the_v5_selection() -> None:
    """Low-jitter real trials select eight workers under both methods."""
    evidence = _recorded(WINDOWS_RUN_3)
    args = (evidence, 600, (1, 8), CalibrationPolicy(), 16.0, 0.5)
    v5 = select_supported_workers(*args)
    v6 = select_startup_isolated_workers(*args)
    assert (v5.status, v5.workers) == ("SELECTED", 8)
    assert v6 == v5


def test_staggered_worker_startup_cannot_lose_a_v5_fit() -> None:
    """Later worker startups after the first output must not veto a v5 fit."""
    observed = dict(WINDOWS_RUN_3)
    totals, firsts = observed[8, 32]
    observed[8, 32] = (totals, (firsts[0], 0.62, firsts[2]))
    evidence = _recorded(observed)
    policy = CalibrationPolicy()
    assert estimate_startup_isolated(8, evidence, 600, policy) is None
    assert _estimate(8, evidence, 600, policy) is not None
    choice = select_startup_isolated_workers(evidence, 600, (1, 8), policy, 16.0, 0.5)
    assert (choice.status, choice.workers) == ("SELECTED", 8)
