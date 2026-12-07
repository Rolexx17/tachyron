# Copyright (c) 2026 Hans Valerie
"""Bounded local calibration followed by one frozen full-workload execution."""

import hashlib
import logging
import shutil
from collections import Counter
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from time import perf_counter
from typing import TypedDict
from uuid import uuid4

from tachyron.benchmarking.models import Telemetry
from tachyron.benchmarking.monitoring import Sampler
from tachyron.benchmarking.ownership import experiment_lock
from tachyron.execution.adaptive_storage import (
    ADAPTIVE_ADMISSION_FILENAME,
    ADAPTIVE_REPORT_FILENAME,
    ADAPTIVE_TIMING_FILENAME,
)
from tachyron.execution.calibration import (
    ADAPTIVE_MODE,
    DEFAULT_CALIBRATION_POLICY,
    METHOD_V6,
    PROFILE_BYTES,
    CalibrationPolicy,
    Selection,
    Trial,
    candidate_schedule,
    estimate_with_startup_fallback,
    select_startup_isolated_workers,
    trial_image_budget,
)
from tachyron.execution.live import LiveTelemetry, TrialScope
from tachyron.execution.models import (
    LOCAL_LIMITS,
    ExecutionResult,
    ExecutionState,
    validate_limits,
)
from tachyron.execution.resources import Resources, observe_resources
from tachyron.execution.runner import _admit, _run_manifest
from tachyron.execution.sampling import (
    ImageProfile,
    choose_sample,
    profile_adaptive_images,
    sample_manifest,
)
from tachyron.execution.storage import encode
from tachyron.processing import (
    DatasetManifest,
    ManifestEntry,
    ResourceLimits,
    TransformConfig,
    build_manifest,
    prepare_run,
)
from tachyron.processing.processor import publish_bytes
from tachyron.workers import WorkerExecutionError

logger = logging.getLogger(__name__)

#: Per-trial sink for the first committed acknowledgement, set only while a
#: calibration trial is measured so _measure keeps its signature and result.
_FIRST_ACKNOWLEDGEMENT: ContextVar[list[float] | None] = ContextVar(
    "tachyron_first_acknowledgement", default=None
)


@contextmanager
def _record_first_acknowledgement() -> Generator[list[float]]:
    """Collect seconds from measurement start to the first committed outcome.

    Yields:
        A list that holds at most one elapsed time after the measurement.
    """
    sink: list[float] = []
    token = _FIRST_ACKNOWLEDGEMENT.set(sink)
    try:
        yield sink
    finally:
        _FIRST_ACKNOWLEDGEMENT.reset(token)


@dataclass(frozen=True)
class Calibration:
    """All retained evidence behind a selected or explicitly inconclusive policy."""

    selection: Selection
    resources: Resources
    trials: tuple[Trial, ...]
    sample_paths: tuple[str, ...]
    profiled_inputs: int
    max_input_pixels: int
    seconds: float
    error_code: str | None = None
    profile_categories: tuple[tuple[str, int, int], ...] = ()
    sample_profiles: tuple[ImageProfile, ...] = ()
    unconfirmed_trial: str | None = None
    stop_reason: str | None = None
    trial_image_budget: int = 0
    profile_seconds: float = 0.0
    trial_seconds: float = 0.0


@dataclass(frozen=True)
class AdaptiveResult:
    """Returned timing includes final publication; persisted timing has a named boundary."""

    calibration_id: str
    state: ExecutionState
    calibration: Calibration
    execution: ExecutionResult | None
    total_seconds: float

    def observed_terminal(self) -> tuple[ExecutionState, str | None]:
        """Conservatively reconcile workflow evidence for telemetry consumers.

        Returns:
            Observed terminal state and its safe error code, if present.
        """
        if (
            self.state == "UNCONFIRMED"
            or self.calibration.unconfirmed_trial is not None
        ):
            return "UNCONFIRMED", "execution_unconfirmed"
        error = (
            self.execution.error_code if self.execution else self.calibration.error_code
        )
        return self.state, error

    def to_dict(self) -> dict[str, object]:
        """Return a bounded console summary; full sample evidence lives in adaptive.json."""
        return {
            "schema_version": 1,
            "mode": ADAPTIVE_MODE,
            "calibration_id": self.calibration_id,
            "state": self.state,
            "selection": asdict(self.calibration.selection),
            "calibration_seconds": self.calibration.seconds,
            "total_seconds": self.total_seconds,
            "execution_id": self.execution.execution_id if self.execution else None,
            "counts": self.execution.counts if self.execution else None,
        }


class _Control:
    """Track the calibration deadline separately from an operator cancellation request."""

    def __init__(
        self,
        cancelled: Callable[[], bool] | None,
        deadline: float,
        live: LiveTelemetry | None = None,
    ) -> None:
        """Bind the optional cancellation callback, monotonic deadline, and live monitor.

        Args:
            cancelled: Cooperative stop callback. A true result requests cancellation.
            deadline: Monotonic time beyond which another trial should not be admitted.
            live: Optional live telemetry owner for the active operation.
        """
        self.started = perf_counter()
        self.callback = cancelled or (lambda: False)
        self.deadline = deadline
        self.requested = False
        self.budget_reached = False
        self.live = live

    def cancelled(self) -> bool:
        """Latch operator cancellation and report it to the live monitor when available.

        Returns:
            True when the check described above succeeds, otherwise False.
        """
        self.requested = self.requested or self.callback()
        if self.requested and self.live is not None:
            self.live.request_cancel()
        return self.requested

    def stopped(self) -> bool:
        """Stop trial admission on either an operator request or the calibration deadline.

        Returns:
            True when the check described above succeeds, otherwise False.
        """
        self.budget_reached = self.budget_reached or perf_counter() >= self.deadline
        return self.cancelled() or self.budget_reached


class _MeasurementOptions(TypedDict, total=False):
    """Optional live observation arguments passed to fixed-worker execution."""

    live: LiveTelemetry
    trial: TrialScope


def _measurement_options(
    live: LiveTelemetry | None, trial: TrialScope | None = None
) -> _MeasurementOptions:
    """Forward live and trial observation arguments only when available.

    Args:
        live: Optional live telemetry owner for the active operation.
        trial: Scope identifying a calibration measurement in the live view.
    """
    options: _MeasurementOptions = {}
    if live is not None:
        options["live"] = live
        if trial is not None:
            options["trial"] = trial
    return options


def _measure(
    manifest: DatasetManifest,
    directory: Path,
    config: TransformConfig,
    workers: int,
    cancelled: Callable[[], bool],
    *,
    live: LiveTelemetry | None = None,
    trial: TrialScope | None = None,
) -> tuple[ExecutionResult, float, Telemetry]:
    """Measure a fixed-worker run and settle its resource sampler before reporting
    evidence.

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
    start = perf_counter()
    sink = _FIRST_ACKNOWLEDGEMENT.get()

    def acknowledged() -> None:
        """Record only the first committed acknowledgement after measurement start."""
        if sink is not None and not sink:
            sink.append(perf_counter() - start)

    sampler = Sampler(0.1)
    sampler.start()
    try:
        result = _run_manifest(
            manifest,
            directory,
            config,
            workers,
            cancelled=cancelled,
            live=live,
            trial=trial,
            on_acknowledged=acknowledged,
        )
    finally:
        resources = sampler.stop(start, perf_counter())
    return result, perf_counter() - start, resources


def _measure_candidate_block(
    manifest: DatasetManifest,
    entries: tuple[ManifestEntry, ...],
    directory: Path,
    config: TransformConfig,
    policy: CalibrationPolicy,
    control: _Control,
    candidate: int,
    pixels: int,
    previous: tuple[Trial, ...] = (),
) -> tuple[tuple[Trial, ...], str | None, str | None]:
    """Measure one worker count and retain evidence through its first stop.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        entries: Manifest entries in their retained order.
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        control: Shared cancellation and monotonic deadline state for this calibration.
        candidate: Worker count being measured.
        pixels: Decoded size, measured in pixels.
        previous: Trials already retained before this candidate block.
    """
    schedule = candidate_schedule((candidate,), policy)
    trials: list[Trial] = list(previous)
    for workers, size, repetition in schedule:
        if control.stopped():
            return tuple(trials), "calibration_stopped", None
        current = observe_resources(
            config, pixels, max(entry.size_bytes for entry in manifest.entries)
        )
        if workers not in current.candidates:
            return tuple(trials), "resources_changed", None
        subset = sample_manifest(
            manifest, entries[::2] if size < policy.sample_files else entries
        )
        trial_name = f"trial-{len(trials):03d}"
        try:
            with _record_first_acknowledgement() as first:
                result, seconds, telemetry = _measure(
                    subset,
                    directory / trial_name,
                    config,
                    workers,
                    control.stopped,
                    **_measurement_options(
                        control.live, TrialScope(len(trials), repetition)
                    ),
                )
        except KeyboardInterrupt:
            control.requested = True
            return tuple(trials), "calibration_stopped", trial_name
        except (OSError, ValueError, WorkerExecutionError):
            return tuple(trials), "adaptive_failure", trial_name
        trials.append(
            Trial(
                len(trials),
                workers,
                size,
                repetition,
                subset.sha256,
                result.execution_id,
                result.state,
                result.error_code,
                seconds,
                telemetry,
                current.candidates,
                current.memory_budget_mib,
                first[0] if first else None,
            )
        )
        if result.cancel_requested and not control.budget_reached:
            control.requested = True
        if result.state != "COMPLETED":
            return tuple(trials), result.error_code or "calibration_stopped", None
        if telemetry.rss_peak_mib is None or (
            current.memory_budget_mib is not None
            and telemetry.rss_peak_mib > current.memory_budget_mib
        ):
            return tuple(trials), "resource_observations_inadequate", None
    return tuple(trials), None, None


def _progressive_trials(
    manifest: DatasetManifest,
    entries: tuple[ManifestEntry, ...],
    directory: Path,
    config: TransformConfig,
    policy: CalibrationPolicy,
    control: _Control,
    resources: Resources,
    pixels: int,
) -> tuple[tuple[Trial, ...], str | None, str | None]:
    """Admit whole evidence blocks while work and observed time budgets permit.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        entries: Manifest entries in their retained order.
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        control: Shared cancellation and monotonic deadline state for this calibration.
        resources: Observed resource and runtime constraints.
        pixels: Decoded size, measured in pixels.
    """
    trials: tuple[Trial, ...] = ()
    costs: list[float] = []
    block_images = policy.repetitions * (policy.sample_files + policy.sample_files // 2)
    order = tuple(
        dict.fromkeys(
            step[0] for step in candidate_schedule(resources.candidates, policy)
        )
    )
    for worker in order:
        if control.stopped():
            return trials, "calibration_stopped", None
        if sum(
            trial.sample_count for trial in trials
        ) + block_images > trial_image_budget(len(manifest.entries), policy):
            return trials, "trial_work_budget", None
        if costs and perf_counter() + max(costs) > control.deadline:
            return trials, "trial_time_budget", None
        start = perf_counter()
        trials, reason, unconfirmed = _measure_candidate_block(
            manifest,
            entries,
            directory,
            config,
            policy,
            control,
            worker,
            pixels,
            trials,
        )
        if reason is not None:
            return trials, reason, unconfirmed
        costs.append(perf_counter() - start)
        if (
            worker == policy.fallback_workers
            and estimate_with_startup_fallback(
                worker, trials, len(manifest.entries), policy
            )
            is None
        ):
            return trials, "baseline_evidence_inadequate", None
        comparison = select_startup_isolated_workers(
            trials,
            len(manifest.entries),
            resources.candidates,
            policy,
            perf_counter() - control.started,
            0,
        )
        if comparison.status != "SELECTED":
            continue
        baseline = next(
            estimate
            for estimate in comparison.estimates
            if estimate.workers == policy.fallback_workers
        )
        control.deadline = min(
            control.deadline, control.started + 0.5 * baseline.lower_seconds
        )
    return trials, None, None


def _trial_admission_reason(
    directory: Path,
    config: TransformConfig,
    policy: CalibrationPolicy,
    control: _Control,
    resources: Resources,
    sample_stop: str | None,
) -> str | None:
    """Resolve sampling, worker and disk constraints before measuring trials.

    Args:
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        control: Shared cancellation and monotonic deadline state for this calibration.
        resources: Observed resource and runtime constraints.
        sample_stop: Reason that prevented completing sample selection, if one was
            observed.

    Returns:
        The matching text or code, or None when unavailable.
    """
    if policy.fallback_workers not in resources.candidates and not control.cancelled():
        return "fallback_resource_limit"
    if len(resources.candidates) < 2:
        return sample_stop or "single_feasible_candidate"
    if sample_stop is not None:
        return sample_stop
    required = (
        2
        * config.width
        * config.height
        * policy.sample_files
        * policy.repetitions
        * len(resources.candidates)
        * 2
        + 64 * 1024**2
    )
    return (
        "calibration_disk_budget"
        if shutil.disk_usage(directory).free < required
        else None
    )


def _calibrate(
    manifest: DatasetManifest,
    directory: Path,
    config: TransformConfig,
    policy: CalibrationPolicy,
    control: _Control,
    setup_seconds: float,
) -> Calibration:
    """Profile the workload, measure admitted samples and retain the decision evidence.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        control: Shared cancellation and monotonic deadline state for this calibration.
        setup_seconds: Observed setup duration in seconds.

    Returns:
        Measured evidence and its selection or fallback.
    """
    start = perf_counter()
    budget = trial_image_budget(len(manifest.entries), policy)
    minimum_images = (
        2 * policy.repetitions * (policy.sample_files + policy.sample_files // 2)
    )
    profiles: tuple[ImageProfile, ...] = ()
    reason = None
    if len(manifest.entries) < 2 * policy.sample_files:
        reason = "workload_too_small"
    elif minimum_images > budget:
        reason = "calibration_work_budget_bypass"
    else:
        profiles, reason = profile_adaptive_images(manifest, control.stopped)
    profile_seconds = perf_counter() - start
    entries = ()
    if reason is None:
        entries, reason = choose_sample(profiles, policy)
    pixels = (
        max((value.pixels for value in profiles), default=manifest.limits.max_pixels)
        if len(profiles) == len(manifest.entries)
        else manifest.limits.max_pixels
    )
    resources = observe_resources(
        config, pixels, max(entry.size_bytes for entry in manifest.entries)
    )
    trials: tuple[Trial, ...] = ()
    unconfirmed_trial = None
    trial_seconds = 0.0
    reason = _trial_admission_reason(
        directory, config, policy, control, resources, reason
    )
    if reason is None:
        trial_start = perf_counter()
        trials, reason, unconfirmed_trial = _progressive_trials(
            manifest, entries, directory, config, policy, control, resources, pixels
        )
        trial_seconds = perf_counter() - trial_start
    elapsed = perf_counter() - start
    if (
        reason
        not in {
            None,
            "trial_work_budget",
            "trial_time_budget",
            "baseline_evidence_inadequate",
            "calibration_stopped",
        }
        or control.requested
    ):
        selection = Selection(
            "INCONCLUSIVE", policy.fallback_workers, reason or "cancelled"
        )
    else:
        selection = select_startup_isolated_workers(
            trials,
            len(manifest.entries),
            resources.candidates,
            policy,
            elapsed,
            setup_seconds,
        )
    fatal = (
        reason
        if reason
        in {
            "worker_failure",
            "receipt_failure",
            "fallback_resource_limit",
            "adaptive_failure",
        }
        else None
    )
    profiled = {value.entry.relative_path: value for value in profiles}
    return Calibration(
        selection,
        resources,
        trials,
        tuple(entry.relative_path for entry in entries),
        len(profiles),
        pixels,
        elapsed,
        fatal,
        tuple(
            (format_name, scale, count)
            for (format_name, scale), count in sorted(
                Counter(value.category for value in profiles).items()
            )
        ),
        tuple(profiled[entry.relative_path] for entry in entries),
        unconfirmed_trial,
        reason,
        budget,
        profile_seconds,
        trial_seconds,
    )


def _require_calibration_pipeline(config: TransformConfig) -> None:
    """Reject pipelines whose identity adaptive receipts cannot yet record.

    Adaptive admissions and reuse links store only dimensions and format, so any
    other pipeline would be read back as grayscale.

    Args:
        config: Requested image transformation.

    Raises:
        ValueError: Adaptive execution supports only resize-grayscale-v1.
    """
    if config.pipeline != TransformConfig.pipeline:
        raise ValueError("Adaptive execution supports only resize-grayscale-v1")


def run_adaptive(
    root: Path,
    output: Path,
    config: TransformConfig,
    *,
    policy: CalibrationPolicy | None = None,
    limits: ResourceLimits = LOCAL_LIMITS,
    cancelled: Callable[[], bool] | None = None,
    telemetry: bool = False,
) -> AdaptiveResult:
    """Calibrate locally under one lock, then execute the original full manifest once.

    Args:
        root: Explicitly authorized local image dataset; never an HTTP path.
        output: New workflow directory outside inputs; parent must exist.
        config: Unchanged image transformation for trials and full execution.
        policy: Explicit sample/run/time budgets and fixed fallback, or automatic defaults.
        limits: Existing local policy, optionally narrowed.
        cancelled: Cooperative user cancellation, independent of calibration budget.
        telemetry: Publish a bounded overview of calibration and execution observations.

    Returns:
        Actual measured workflow duration, decision and full execution if attempted.

    Raises:
        ProcessingError: Unsafe input/output or failed workflow setup/publication.
        BenchmarkError: Another cooperating workload owns the lock.
        KeyboardInterrupt: Interruption before the workflow admission was published.
        ValueError: The transform is not resize-grayscale-v1.
    """
    start = perf_counter()
    _require_calibration_pipeline(config)
    validate_limits(limits)
    with experiment_lock():
        manifest = build_manifest(root, limits)
        live = (
            LiveTelemetry(
                str(uuid4()), "adaptive", manifest.sha256, len(manifest.entries)
            )
            if telemetry
            else None
        )
        if live is not None:
            live.start()
        result = _run_adaptive_manifest(
            manifest,
            output,
            config,
            policy=policy,
            cancelled=cancelled,
            start=start,
            live=live,
        )
        if live is not None:
            live.finish(*result.observed_terminal())
            try:
                publish_bytes(
                    output, "adaptive-telemetry.json", encode(asdict(live.snapshot()))
                )
            except OSError:
                logger.warning("Optional adaptive telemetry could not be published")
        return result


def _revalidate_selection(
    calibration: Calibration,
    resources: Resources,
    policy: CalibrationPolicy,
    control: _Control,
) -> Calibration:
    """Recheck the measured choice against the latest feasible worker caps.

    Args:
        calibration: Retained calibration report or its validated evidence.
        resources: Observed resource and runtime constraints.
        policy: Calibration settings and resource budget for this selection.
        control: Shared cancellation and monotonic deadline state for this calibration.

    Returns:
        Measured evidence and its selection or fallback.
    """
    if calibration.selection.workers in resources.candidates or control.cancelled():
        return calibration
    if policy.fallback_workers not in resources.candidates:
        return replace(calibration, error_code="fallback_resource_limit")
    fallback = Selection(
        "INCONCLUSIVE",
        policy.fallback_workers,
        "resources_changed",
        calibration.selection.estimates,
    )
    return replace(calibration, selection=fallback)


def _interrupted_calibration(
    calibration: Calibration,
    fallback: int,
    reason: str,
    start: float,
    setup_seconds: float,
) -> Calibration:
    """Record a preselection interruption while retaining any completed calibration.

    Args:
        calibration: Retained calibration report or its validated evidence.
        fallback: Worker count to use when measurements do not support a selection.
        reason: Recorded reason for an unavailable observation or fallback.
        start: Start of the measured interval or slice, as used by the caller.
        setup_seconds: Observed setup duration in seconds.

    Returns:
        Measured evidence and its selection or fallback.
    """
    if calibration.selection.reason != "not_started":
        return calibration
    return replace(
        calibration,
        selection=Selection("INCONCLUSIVE", fallback, reason),
        seconds=perf_counter() - start - setup_seconds,
    )


def _measure_full_workload(
    manifest: DatasetManifest,
    directory: Path,
    config: TransformConfig,
    calibration: Calibration,
    control: _Control,
    *,
    admit: bool,
) -> tuple[ExecutionResult | None, float, Telemetry | None]:
    """Publish the decision and measure final processing only when admitted.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        calibration: Retained calibration report or its validated evidence.
        control: Shared cancellation and monotonic deadline state for this calibration.
        admit: Whether execution is allowed to dispatch after the resource recheck.
    """
    if control.live is not None:
        control.live.select(calibration.selection, calibration.profiled_inputs)
    if not admit:
        return None, 0.0, None
    return _measure(
        manifest,
        directory / "execution",
        config,
        calibration.selection.workers,
        control.cancelled,
        **_measurement_options(control.live),
    )


def _default_policy(manifest: DatasetManifest) -> CalibrationPolicy:
    """Use wider batches for the profiling overflow path when two blocks fit.

    Args:
        manifest: Frozen ordered input entries and their resource limits.

    Returns:
        Validated calibration budget and selection settings.
    """
    policy = DEFAULT_CALIBRATION_POLICY
    if manifest.total_bytes <= PROFILE_BYTES:
        return policy
    wider = replace(policy, sample_files=64)
    minimum_images = 3 * wider.sample_files * wider.repetitions
    if trial_image_budget(len(manifest.entries), wider) < minimum_images:
        return policy
    return wider


def _run_adaptive_manifest(
    manifest: DatasetManifest,
    output: Path,
    config: TransformConfig,
    *,
    policy: CalibrationPolicy | None = None,
    cancelled: Callable[[], bool] | None = None,
    start: float,
    live: LiveTelemetry | None = None,
) -> AdaptiveResult:
    """Run calibration and final processing under the caller-owned host lock.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        output: Destination under the caller's output namespace.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        cancelled: Cooperative stop callback. A true result requests cancellation.
        start: Start of the measured interval or slice, as used by the caller.
        live: Optional live telemetry owner for the active operation.

    Returns:
        Calibration evidence, optional full-run result, and observed duration.

    Raises:
        ValueError: The transform is not resize-grayscale-v1.
    """
    _require_calibration_pipeline(config)
    policy = policy or _default_policy(manifest)
    limits = manifest.limits
    _admit(manifest, output, config)
    directory = prepare_run(manifest, output, config)
    calibration_id = live.run_id if live is not None else str(uuid4())
    admission: dict[str, object] = {
        "schema_version": 1,
        "mode": ADAPTIVE_MODE,
        "calibration_id": calibration_id,
        "config": asdict(config),
        "limits": asdict(limits),
        "policy": asdict(policy),
        "method": METHOD_V6,
        "manifest": {
            "sha256": manifest.sha256,
            "total_bytes": manifest.total_bytes,
            "entries": [asdict(entry) for entry in manifest.entries],
        },
    }
    publish_bytes(directory, ADAPTIVE_ADMISSION_FILENAME, encode(admission))
    evidence = _run_calibration_and_execution(
        manifest, directory, config, policy, cancelled=cancelled, start=start, live=live
    )
    return _publish_adaptive_result(
        directory, calibration_id, manifest.sha256, evidence, start
    )


@dataclass(frozen=True)
class _AdaptiveEvidence:
    """Calibration and workload observations consumed by terminal publication."""

    state: ExecutionState
    calibration: Calibration
    execution: ExecutionResult | None
    resources_before_execution: Resources | None
    setup_seconds: float
    execution_seconds: float
    execution_resources: Telemetry | None


def _run_calibration_and_execution(
    manifest: DatasetManifest,
    directory: Path,
    config: TransformConfig,
    policy: CalibrationPolicy,
    *,
    cancelled: Callable[[], bool] | None,
    start: float,
    live: LiveTelemetry | None,
) -> _AdaptiveEvidence:
    """Own the two execution phases and reconcile interruptions before publication.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        directory: Run or receipt directory associated with this operation.
        config: Fixed image transformation and dimensions.
        policy: Calibration settings and resource budget for this selection.
        cancelled: Cooperative stop callback. A true result requests cancellation.
        start: Start of the measured interval or slice, as used by the caller.
        live: Optional live telemetry owner for the active operation.
    """
    limits = manifest.limits
    execution = None
    execution_seconds = 0.0
    full_resources = None
    execution_resources = None
    calibration = Calibration(
        Selection("INCONCLUSIVE", policy.fallback_workers, "not_started"),
        observe_resources(
            config,
            limits.max_pixels,
            max(entry.size_bytes for entry in manifest.entries),
        ),
        (),
        (),
        0,
        limits.max_pixels,
        0,
        trial_image_budget=trial_image_budget(len(manifest.entries), policy),
    )
    if live is not None:
        live.start_calibration()
    setup_seconds = perf_counter() - start
    control = _Control(cancelled, perf_counter() + policy.max_seconds, live)
    try:
        calibration = _calibrate(
            manifest, directory, config, policy, control, setup_seconds
        )
        full_resources = observe_resources(
            config,
            calibration.max_input_pixels,
            max(entry.size_bytes for entry in manifest.entries),
        )
        calibration = _revalidate_selection(
            calibration, full_resources, policy, control
        )
        execution, execution_seconds, execution_resources = _measure_full_workload(
            manifest,
            directory,
            config,
            calibration,
            control,
            admit=calibration.error_code is None,
        )
        state = execution.state if execution else "FAILED"
    except KeyboardInterrupt:
        control.requested = True
        calibration = _interrupted_calibration(
            calibration,
            policy.fallback_workers,
            "cancelled",
            start,
            setup_seconds,
        )
        if not (directory / "execution").exists():
            execution, execution_seconds, execution_resources = _measure_full_workload(
                manifest,
                directory,
                config,
                calibration,
                control,
                admit=True,
            )
        state = execution.state if execution else "UNCONFIRMED"
    except (OSError, ValueError, WorkerExecutionError):
        calibration = _interrupted_calibration(
            calibration,
            policy.fallback_workers,
            "adaptive_failure",
            start,
            setup_seconds,
        )
        calibration = replace(calibration, error_code="adaptive_failure")
        state = "UNCONFIRMED" if (directory / "execution").exists() else "FAILED"
    if live is not None and (
        control.requested or (execution and execution.cancel_requested)
    ):
        live.request_cancel()
    return _AdaptiveEvidence(
        state,
        calibration,
        execution,
        full_resources,
        setup_seconds,
        execution_seconds,
        execution_resources,
    )


def _publish_adaptive_result(
    directory: Path,
    calibration_id: str,
    manifest_sha256: str,
    evidence: _AdaptiveEvidence,
    start: float,
) -> AdaptiveResult:
    """Commit the primary receipt, then its hash-linked publication timing.

    Args:
        directory: Run or receipt directory associated with this operation.
        calibration_id: Identifier of the source or in-progress calibration.
        manifest_sha256: Digest of the frozen manifest.
        evidence: Settled calibration and optional full-run evidence for primary
            publication.
        start: Start of the measured interval or slice, as used by the caller.

    Returns:
        Calibration evidence, optional full-run result, and observed duration.
    """
    execution = evidence.execution
    report: dict[str, object] = {
        "schema_version": 1,
        "mode": ADAPTIVE_MODE,
        "calibration_id": calibration_id,
        "manifest_sha256": manifest_sha256,
        "state": evidence.state,
        "calibration": asdict(evidence.calibration),
        "resources_before_execution": asdict(evidence.resources_before_execution)
        if evidence.resources_before_execution
        else None,
        "setup_seconds": evidence.setup_seconds,
        "execution_seconds": evidence.execution_seconds,
        "execution_resources": asdict(evidence.execution_resources)
        if evidence.execution_resources
        else None,
        "elapsed_before_publication_seconds": perf_counter() - start,
        "execution_id": execution.execution_id if execution else None,
    }
    encoded = encode(report)
    publish_bytes(directory, ADAPTIVE_REPORT_FILENAME, encoded)
    timing: dict[str, object] = {
        "schema_version": 1,
        "mode": "adaptive-timing-v1",
        "calibration_id": calibration_id,
        "report_sha256": hashlib.sha256(encoded).hexdigest(),
        "through_result_publication_seconds": perf_counter() - start,
    }
    publish_bytes(directory, ADAPTIVE_TIMING_FILENAME, encode(timing))
    return AdaptiveResult(
        calibration_id,
        evidence.state,
        evidence.calibration,
        execution,
        perf_counter() - start,
    )
