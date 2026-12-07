# Copyright (c) 2026 Hans Valerie
"""Explicit operator-local admission and one fixed-N operational execution."""

import logging
import shutil
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from tachyron.benchmarking.ownership import experiment_lock
from tachyron.benchmarking.provenance import capture_environment
from tachyron.execution.live import LiveTelemetry, TrialScope
from tachyron.execution.models import (
    LOCAL_LIMITS,
    CalibrationReuse,
    ExecutionResult,
    ExecutionState,
    ItemResult,
    ItemState,
    validate_limits,
    validate_names,
)
from tachyron.execution.resources import has_worker_capacity
from tachyron.execution.storage import (
    EXECUTION_ADMISSION_FILENAME,
    encode,
    publish_outcome,
)
from tachyron.processing import (
    DatasetManifest,
    ImageOutcome,
    ProcessingError,
    ResourceLimits,
    TransformConfig,
    build_manifest,
    prepare_run,
)
from tachyron.processing.processor import publish_bytes
from tachyron.workers.operational import PoolAccounting, run_accounted
from tachyron.workers.telemetry import WorkerTelemetry

logger = logging.getLogger(__name__)


def _admit(manifest: DatasetManifest, output: Path, config: TransformConfig) -> None:
    """Reject excessive local policy, ambiguous input identity and low disk space.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        output: Destination under the caller's output namespace.
        config: Fixed image transformation and dimensions.

    Raises:
        ProcessingError: Insufficient observed output disk headroom.
    """
    validate_names(manifest)
    manifest.limits.check_output(config, len(manifest.entries))
    # Conservative admission headroom, not a disk reservation or encoded-byte quota.
    raw_bytes = config.output_channels * config.width * config.height
    required = 2 * raw_bytes * len(manifest.entries) + 64 * 1024**2
    if shutil.disk_usage(output.parent.resolve(strict=True)).free < required:
        raise ProcessingError(
            "resource_limit", "Insufficient observed output disk headroom"
        )


def _item_state(outcome: ImageOutcome | None, not_started: bool) -> ItemState:
    """Classify received results separately from proof that work never started.

    Args:
        outcome: Validated image result, including its success or failure evidence.
        not_started: Whether the controller can prove work did not start.
    """
    if outcome is not None and outcome.success:
        return "SUCCEEDED"
    if outcome is not None:
        return "FAILED"
    return "NOT_STARTED" if not_started else "UNKNOWN"


def _terminal_state(
    items: list[ItemResult], accounting: PoolAccounting
) -> tuple[ExecutionState, str | None]:
    """Give execution/image failures precedence over cooperative cancellation.

    Args:
        items: Manifest-ordered operational item states and known outcomes.
        accounting: Manifest-ordered outcomes, confirmed unstarted indices, and
            terminal pool state.

    Returns:
        Observed terminal state and its safe error code, if present.
    """
    error = accounting.error_code
    if error is None and any(item.state == "FAILED" for item in items):
        error = "image_failure"
    if error is not None:
        return "FAILED", error
    if all(item.state == "SUCCEEDED" for item in items):
        return "COMPLETED", None
    if accounting.cancel_requested:
        return "CANCELLED", None
    return "FAILED", "worker_failure"


def _result(
    execution_id: str,
    manifest: DatasetManifest,
    workers: int,
    accounting: PoolAccounting,
    seconds: float,
) -> ExecutionResult:
    """Build ordered terminal accounting from outcomes and work proven not to have
    started.

    Args:
        execution_id: Identifier of the owning execution receipt.
        manifest: Frozen ordered input entries and their resource limits.
        workers: Requested process count.
        accounting: Manifest-ordered outcomes, confirmed unstarted indices, and
            terminal pool state.
        seconds: Elapsed duration in seconds.

    Returns:
        Known outcomes in manifest order and the observed execution state.
    """
    items = [
        ItemResult(
            entry.relative_path,
            _item_state(outcome, index in accounting.not_started),
            outcome,
        )
        for index, (entry, outcome) in enumerate(
            zip(manifest.entries, accounting.outcomes, strict=True)
        )
    ]
    state, error = _terminal_state(items, accounting)
    return ExecutionResult(
        execution_id,
        manifest.sha256,
        workers,
        state,
        tuple(items),
        accounting.cancel_requested,
        error,
        seconds,
    )


def run_local(
    root: Path,
    output: Path,
    config: TransformConfig,
    workers: int,
    *,
    limits: ResourceLimits = LOCAL_LIMITS,
    cancelled: Callable[[], bool] | None = None,
    telemetry: bool = False,
) -> ExecutionResult:
    """Authorize a local root explicitly and process its frozen image workload once.

    Args:
        root: Operator-selected server-local directory; never a browser-supplied path.
        output: New output directory outside the input root; parent must exist.
        config: Existing Pillow image semantics, with separate local pixel budget.
        workers: Explicit 1/2/4/8 spawn pool cap; no automatic selection.
        limits: Local safety policy, optionally narrowed for a smaller workload.
        cancelled: Stop submitting; drain work already dispatched before returning.
        telemetry: Write a bounded, best-effort worker telemetry artifact.

    Returns:
        An independent operational result with full known/unstarted/unknown accounting.

    Raises:
        ProcessingError: Unsafe inputs/output, excessive resources or low disk space.
        BenchmarkError: A cooperating scientific benchmark or import owns the host lock.
        WorkerExecutionError: Pool shutdown is unconfirmed; no terminal receipt is written.
        OSError: Receipt publication failed; acknowledged partial records remain inspectable.
        KeyboardInterrupt: Interrupted during admission, before operational work began.
    """
    if type(workers) is not int or workers not in (1, 2, 4, 8):
        raise ValueError("Worker count must be 1, 2, 4 or 8")
    validate_limits(limits)
    with experiment_lock():
        manifest = build_manifest(root, limits)
        return _run_manifest(
            manifest,
            output,
            config,
            workers,
            cancelled=cancelled,
            telemetry=telemetry,
        )


def _run_manifest(
    manifest: DatasetManifest,
    output: Path,
    config: TransformConfig,
    workers: int,
    *,
    cancelled: Callable[[], bool] | None = None,
    telemetry: bool = False,
    live: LiveTelemetry | None = None,
    trial: TrialScope | None = None,
    calibration_reuse: CalibrationReuse | None = None,
    on_acknowledged: Callable[[], None] | None = None,
) -> ExecutionResult:
    """Run a frozen manifest while the caller owns the cooperative workload lock.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        output: Destination under the caller's output namespace.
        config: Fixed image transformation and dimensions.
        workers: Requested process count.
        cancelled: Cooperative stop callback. A true result requests cancellation.
        telemetry: Whether to retain observation evidence for this execution.
        live: Optional live telemetry owner for the active operation.
        trial: Scope identifying a calibration measurement in the live view.
        calibration_reuse: Validated link to a source calibration for reuse, when
            applicable.
        on_acknowledged: Optional observation hook called after each outcome is
            durably published; it cannot affect accounting.

    Returns:
        Known outcomes in manifest order and the observed execution state.
    """
    _admit(manifest, output, config)
    if config.extra_working_bytes and not has_worker_capacity(
        manifest, config, (workers,), cancelled
    ):
        raise ProcessingError(
            "resource_limit", "Requested workers exceed observed host capacity"
        )
    directory = prepare_run(manifest, output, config)
    (directory / "records").mkdir()
    execution_id = str(uuid4())
    admission: dict[str, object] = {
        "schema_version": 1,
        "mode": "local-execution-v1",
        "execution_id": execution_id,
        "created_at": datetime.now(UTC).isoformat(),
        "workers": workers,
        "pipeline": config.pipeline,
        "config": asdict(config),
        "limits": asdict(manifest.limits),
        "manifest": {
            "sha256": manifest.sha256,
            "total_bytes": manifest.total_bytes,
            "entries": [asdict(entry) for entry in manifest.entries],
        },
        "environment": asdict(capture_environment()),
    }
    publish_bytes(directory, EXECUTION_ADMISSION_FILENAME, encode(admission))
    if calibration_reuse is not None:
        publish_bytes(
            directory,
            "calibration-reuse.json",
            encode(
                {
                    "schema_version": 1,
                    "source": asdict(calibration_reuse),
                    "execution_id": execution_id,
                }
            ),
        )
    if live is not None:
        live.start_pool(
            execution_id, manifest.sha256, workers, len(manifest.entries), trial
        )
    observer = _start_observations(execution_id, manifest, workers, telemetry, live)
    terminal = None

    def acknowledge(index: int, outcome: ImageOutcome) -> None:
        """Persist one validated acknowledgement before publishing it to the live view.

        Args:
            index: Zero-based position within the manifest or retained sequence.
            outcome: Validated image result, including its success or failure evidence.
        """
        publish_outcome(directory, execution_id, index, outcome)
        if on_acknowledged is not None:
            on_acknowledged()
        if live is not None:
            live.acknowledge(outcome)

    try:
        start = perf_counter()
        accounting = run_accounted(
            manifest,
            directory,
            config,
            workers,
            cancelled=cancelled or (lambda: False),
            on_outcome=acknowledge,
            **({} if observer is None else {"telemetry": observer}),
        )
        result = _result(
            execution_id, manifest, workers, accounting, perf_counter() - start
        )
        publish_bytes(directory, "execution.json", encode(result.to_dict()))
        terminal = result
        if observer is not None:
            _finish_observations(directory, observer, result, publish=telemetry)
        return result
    finally:
        if live is not None:
            live.finish_pool(terminal)


def _start_observations(
    execution_id: str,
    manifest: DatasetManifest,
    workers: int,
    persist: bool,
    live: LiveTelemetry | None,
) -> WorkerTelemetry | None:
    """Create an observation channel only if persistence or live monitoring needs it.

    Args:
        execution_id: Identifier of the owning execution receipt.
        manifest: Frozen ordered input entries and their resource limits.
        workers: Requested process count.
        persist: Whether the caller requested a persisted telemetry artifact.
        live: Optional live telemetry owner for the active operation.

    Returns:
        The matching result, or None when evidence is unavailable.
    """
    if not persist and live is None:
        return None
    observer = None
    try:
        observer = WorkerTelemetry(
            execution_id,
            manifest.sha256,
            workers,
            on_event=live.observe if live is not None else None,
        )
    except (ImportError, OSError, RuntimeError):
        logger.warning("Optional worker telemetry could not be initialized")
    if live is not None:
        live.attach(observer.channel if observer is not None else None)
    return observer


def _finish_observations(
    directory: Path,
    observer: WorkerTelemetry,
    result: ExecutionResult,
    *,
    publish: bool,
) -> None:
    """Finalize observations against the settled receipt and persist telemetry when
    requested.

    Args:
        directory: Run or receipt directory associated with this operation.
        observer: Worker telemetry collector owned by the run.
        result: Result received from the execution or validation step.
        publish: Whether retained telemetry should be written to the run directory.
    """
    for index, item in enumerate(result.items):
        if item.state == "UNKNOWN":
            observer.task("task_unknown", index)
    if not publish:
        return
    snapshot = observer.terminal_snapshot(
        result.state,
        result.counts,
        cancel_requested=result.cancel_requested is True,
        error_code=result.error_code,
    )
    try:
        publish_bytes(directory, "telemetry.json", encode(snapshot))
    except OSError:
        logger.warning("Optional worker telemetry could not be published")
