# Copyright (c) 2026 Hans Valerie
"""Exclusive, reproducible orchestration over the existing bounded spawn runner."""

import logging
import sys
from collections.abc import Callable
from dataclasses import asdict, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from time import perf_counter
from typing import cast
from uuid import uuid4

from tachyron.benchmarking.capacity import admit_custom
from tachyron.benchmarking.exports import (
    encode_document,
    publish_exports,
    record_document,
)
from tachyron.benchmarking.models import (
    COMPARISON_MODE,
    COMPARISON_TIMING_POLICY,
    TIMING_POLICY,
    BenchmarkConfig,
    BenchmarkError,
    BenchmarkSchedule,
    Context,
    CustomBenchmarkConfig,
    Experiment,
    ParityBenchmarkConfig,
    RunRecord,
    Step,
    Telemetry,
    finite,
    make_plan,
)
from tachyron.benchmarking.monitoring import Sampler
from tachyron.benchmarking.ownership import experiment_lock
from tachyron.benchmarking.parity import verify_outputs
from tachyron.benchmarking.provenance import capture_environment
from tachyron.benchmarking.stats import throughput
from tachyron.processing import (
    BatchResult,
    DatasetManifest,
    TransformConfig,
    prepare_run,
    run_sequential,
)
from tachyron.processing.dataset import reject_link
from tachyron.processing.processor import output_filename, publish_bytes
from tachyron.workers import run_parallel

logger = logging.getLogger(__name__)
DEFAULT_CONFIG = BenchmarkConfig()
_PoolRunner = Callable[[DatasetManifest, Path, TransformConfig, int], BatchResult]


def _stamp() -> str:
    """Return a timezone-aware UTC timestamp for retained benchmark evidence.

    Returns:
        UTC timestamp formatted as ISO 8601.
    """
    return datetime.now(UTC).isoformat()


def _check_environment(context: Context) -> None:
    """Reject a change in comparison provenance during the experiment.

    Args:
        context: Frozen comparison context, including workload and provenance.

    Raises:
        BenchmarkError: Loaded code or machine configuration changed during the
            experiment.
    """
    current = capture_environment()
    # Free memory and unrelated working-tree changes vary without changing code.
    if replace(current, available_memory_mib=None, git_dirty=None) != replace(
        context.environment, available_memory_mib=None, git_dirty=None
    ):
        raise BenchmarkError(
            "Loaded code or machine configuration changed during the experiment"
        )


def _finish_sampler(
    sampler: Sampler,
    start: float | None,
    stop: float,
) -> Telemetry:
    """Settle the sampler and retain telemetry within the processing interval when
    available.

    Args:
        sampler: Owned process-tree sampler for the batch.
        start: Timer start, or None if processing did not reach the timed phase.
        stop: End of the measured interval.

    Returns:
        Resource observations with explicit availability and sample accounting.
    """
    pending = sys.exception()
    try:
        telemetry = sampler.stop(start if start is not None else stop, stop)
    except BaseException:
        if pending is None:
            raise
        logger.warning(
            "Resource sampler cleanup failed while an execution failure was already active"
        )
        telemetry = Telemetry(unavailable_reason="sampling_failed")
    return telemetry


def _remove_successful_images(batch: BatchResult) -> None:
    """Delete only successful outputs with the expected owned names after verification.

    Args:
        batch: Completed processing batch and its image accounting.

    Raises:
        BenchmarkError: Completed output does not match the owned filename mapping.
    """
    for outcome in batch.outcomes:
        expected = output_filename(outcome.relative_path)
        if outcome.output_name != expected:
            raise BenchmarkError(
                "Completed output does not match the owned filename mapping"
            )
        path = batch.output_dir / expected
        reject_link(path.lstat())
        path.unlink()


def _save_record(directory: Path, record: RunRecord, *, include_parity: bool) -> None:
    """Publish one retained run record using the selected evidence version.

    Args:
        directory: Run or receipt directory associated with this operation.
        record: Benchmark record associated with the planned step.
        include_parity: Whether the selected version includes output parity fields.
    """
    publish_bytes(
        directory / "records",
        f"{record.step.run_id}.json",
        encode_document(record_document(record, include_parity=include_parity)),
    )


def _batch_failure(record: RunRecord) -> str | None:
    """Classify completed processing and verification before output cleanup.

    Args:
        record: Benchmark record associated with the planned step.

    Returns:
        The matching text or code, or None when unavailable.
    """
    if record.failed:
        return "image_failure"
    if record.parity is not None and record.parity.pixels_sha256 is None:
        return "output_verification_failure"
    return None


def _publish_failed_attempt(
    experiment: Experiment, directory: Path, *, include_parity: bool
) -> None:
    """Retain partial evidence while preserving the active execution error.

    Args:
        experiment: Comparison context, frozen plan, and retained run records.
        directory: Run or receipt directory associated with this operation.
        include_parity: Whether the selected version includes output parity fields.
    """
    try:
        _save_record(directory, experiment.records[-1], include_parity=include_parity)
        publish_exports(experiment, directory)
    except (OSError, BenchmarkError):
        logger.warning(
            "Failure evidence could not be fully published; no successful comparison is available"
        )


def _prepare_experiment(
    manifest: DatasetManifest,
    output_dir: Path,
    transform: TransformConfig,
    config: BenchmarkSchedule,
) -> tuple[Path, Context, str, tuple[Step, ...]]:
    """Prepare owned storage and publish the immutable schedule before execution.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        output_dir: New output directory for this run.
        transform: Shared output dimensions and PNG transformation.
        config: Versioned schedule and sampling configuration.
    """
    directory = prepare_run(manifest, output_dir, transform)
    verify = isinstance(config, ParityBenchmarkConfig)
    context = Context(
        manifest.sha256,
        len(manifest.entries),
        manifest.total_bytes,
        transform,
        manifest.limits,
        capture_environment(),
        config.tiny,
        config.sampling_interval,
        pipeline=transform.pipeline,
        execution_mode=COMPARISON_MODE if verify else "process_pool",
        timing_policy=COMPARISON_TIMING_POLICY if verify else TIMING_POLICY,
    )
    identifier = str(uuid4())
    plan = make_plan(config, identifier)
    (directory / "batches").mkdir()
    (directory / "records").mkdir()
    publish_bytes(
        directory,
        "plan.json",
        encode_document(
            {
                "schema_version": config.schema_version,
                "experiment_id": identifier,
                "context_id": context.digest,
                "context": asdict(context),
                "config": asdict(config),
                "plan": [asdict(step) for step in plan],
                "status": "running",
            }
        ),
    )
    return directory, context, identifier, plan


class _BatchAttempt:
    """Own one sampler and preserve the latest batch evidence if a phase raises."""

    def __init__(self, step: Step, context: Context) -> None:
        """Own one sampler and initialize failed-by-default batch evidence until processing
        settles.

        Args:
            step: Planned configuration, repetition, and execution order.
            context: Frozen comparison context, including workload and provenance.
        """
        self._context = context
        self._sampler = Sampler(context.sampling_interval)
        stamp = _stamp()
        self.record = RunRecord(
            step,
            context.digest,
            stamp,
            stamp,
            None,
            None,
            None,
            "failed",
            "execution_failure",
            Telemetry(),
        )
        self._error_code = "provenance_changed"

    def _measure(
        self, manifest: DatasetManifest, directory: Path, batch_runner: _PoolRunner
    ) -> BatchResult:
        """Time processing and settle the sampler even when processing raises.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            batch_runner: Callable that runs the fixed manifest through a process pool.

        Returns:
            Batch outcomes and the owned output location.

        Raises:
            BenchmarkError: Pool returned no completed batch. Elapsed duration cannot
                produce a finite image rate.
        """
        batch: BatchResult | None = None
        start: float | None = None
        step = self.record.step
        transform = self._context.transform
        try:
            _check_environment(self._context)
            self._error_code = "execution_failure"
            self._sampler.start()
            self.record = replace(self.record, started_at=_stamp())
            start = perf_counter()
            batch_dir = directory / "batches" / step.run_id
            # Preserve the runtime guard if a pool violates its return contract.
            batch = cast(
                "BatchResult | None",
                batch_runner(manifest, batch_dir, transform, step.workers)
                if step.workers
                else run_sequential(manifest, batch_dir, transform),
            )
        finally:
            stop = perf_counter() if start is not None else 0.0
            elapsed = None if start is None else stop - start
            self.record = replace(
                self.record,
                ended_at=_stamp(),
                elapsed_seconds=elapsed if finite(elapsed) else None,
                succeeded=batch.succeeded if batch is not None else None,
                failed=batch.failed if batch is not None else None,
                telemetry=Telemetry(unavailable_reason="sampling_failed"),
            )
            self.record = replace(
                self.record, telemetry=_finish_sampler(self._sampler, start, stop)
            )
        self._error_code = "invalid_duration"
        if batch is None:
            raise BenchmarkError("Pool returned no completed batch")
        if throughput(batch.succeeded, self.record.elapsed_seconds) is None:
            raise BenchmarkError("Elapsed duration cannot produce a finite image rate")
        return batch

    def run(
        self,
        manifest: DatasetManifest,
        directory: Path,
        batch_runner: _PoolRunner,
        reference: tuple[str | None, ...] | None,
    ) -> tuple[str | None, tuple[str | None, ...] | None]:
        """Verify and clean up outside timing, keeping outputs on batch failure.

        Args:
            manifest: Frozen ordered input entries and their resource limits.
            directory: Run or receipt directory associated with this operation.
            batch_runner: Callable that runs the fixed manifest through a process pool.
            reference: Decoded sequential digests indexed by manifest position.
        """
        batch = self._measure(manifest, directory, batch_runner)
        self._error_code = "provenance_changed"
        _check_environment(self._context)
        if self._context.execution_mode == COMPARISON_MODE:
            self._error_code = "output_verification_failure"
            parity, reference = verify_outputs(
                manifest, batch, self._context.transform, reference
            )
            self.record = replace(self.record, parity=parity)
        failure = _batch_failure(self.record)
        self._error_code = "cleanup_failure"
        if failure is None:
            _remove_successful_images(batch)
        return failure, reference

    def failed_record(self, error: BaseException) -> RunRecord:
        """Retain measured evidence and classify the last phase as failed or interrupted.

        Args:
            error: Exception or error evidence handled at this boundary.

        Returns:
            Run evidence associated with the retained context and planned step.
        """
        return replace(
            self.record,
            status="interrupted" if isinstance(error, KeyboardInterrupt) else "failed",
            error_code=self._error_code,
        )


def run_experiment(
    manifest: DatasetManifest,
    output_dir: Path,
    transform: TransformConfig,
    config: BenchmarkSchedule = DEFAULT_CONFIG,
    *,
    cancelled: Callable[[], bool] | None = None,
    on_record: Callable[[RunRecord], None] | None = None,
) -> Experiment:
    """Run one controlled comparison and retain raw evidence.

    Args:
        manifest: Fixed ordered workload and existing resource limits.
        output_dir: New experiment directory outside the dataset; parent must exist.
        transform: One identical transform for all warm-ups and repetitions.
        config: Seeded schedule and observation policy; five repetitions by default.
        cancelled: Cooperative stop checked between fully drained pool batches.
        on_record: Observe published records outside timing; observer errors propagate.

    Returns:
        Successful evidence, or explicitly failed evidence after an image or parity failure.

    Raises:
        BenchmarkError: Incompatible provenance, invalid timing, or another owner.
        ProcessingError: Invalid workload or output ownership.
        WorkerExecutionError: Catastrophic execution; original cause is preserved.
        KeyboardInterrupt: Interrupted; failed evidence is published best effort.
        OSError: Output publication or successful-image cleanup failed.
    """
    with experiment_lock():
        batch_runner = run_parallel
        if isinstance(config, CustomBenchmarkConfig):
            admit_custom(manifest, transform, config, cancelled)
            batch_runner = partial(run_parallel, custom_comparison=True)
        directory, context, identifier, plan = _prepare_experiment(
            manifest, output_dir, transform, config
        )
        verify = context.execution_mode == COMPARISON_MODE
        records: list[RunRecord] = []
        status = "failed"
        reference: tuple[str | None, ...] | None = None
        for step in plan:
            if cancelled is not None and cancelled():
                status = "interrupted"
                break
            attempt = _BatchAttempt(step, context)
            try:
                failure, reference = attempt.run(
                    manifest, directory, batch_runner, reference
                )
            except BaseException as error:
                record = attempt.failed_record(error)
                records.append(record)
                failed = Experiment(
                    identifier, context, config, plan, tuple(records), record.status
                )
                _publish_failed_attempt(failed, directory, include_parity=verify)
                raise
            record = replace(
                attempt.record,
                status="failed" if failure else "success",
                error_code=failure,
            )
            records.append(record)
            _save_record(directory, record, include_parity=verify)
            if on_record is not None:
                on_record(record)
            if failure:
                break
        else:
            status = records[-1].status
        experiment = Experiment(
            identifier,
            context,
            config,
            plan,
            tuple(records),
            status,
        )
        publish_exports(experiment, directory)
        return experiment
