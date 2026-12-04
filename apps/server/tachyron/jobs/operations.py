# Copyright (c) 2026 Hans Valerie
"""Registered operational workloads owned by the existing coordinator."""

from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

import psutil
from pydantic import BaseModel, ConfigDict, Field, model_validator

from tachyron.benchmarking.models import WORKERS, BenchmarkError
from tachyron.benchmarking.ownership import experiment_lock
from tachyron.execution.adaptive import _run_adaptive_manifest
from tachyron.execution.live import LiveTelemetry, Mode
from tachyron.execution.models import ExecutionState, validate_limits
from tachyron.execution.reuse import CalibrationReuseError, _run_reused_manifest
from tachyron.execution.runner import _run_manifest
from tachyron.jobs.models import DatasetId
from tachyron.processing import (
    DatasetManifest,
    ProcessingError,
    TransformConfig,
    build_manifest,
    transform_config,
)
from tachyron.processing.dataset import dataset_root
from tachyron.processing.models import DEFAULT_TRANSFORM, PipelineId
from tachyron.workers import WorkerExecutionError

RETAINED_OPERATIONS = 8


class OperationRequest(BaseModel):
    """An explicit fixed-worker or experimental adaptive local execution."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    dataset_id: DatasetId
    mode: Mode
    workers: int | None = None
    calibration_id: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$",
    )
    operation: PipelineId = "resize-grayscale-v1"
    width: int = Field(default=DEFAULT_TRANSFORM.width, ge=1, le=4096)
    height: int = Field(default=DEFAULT_TRANSFORM.height, ge=1, le=4096)

    @model_validator(mode="after")
    def validate_workers(self) -> "OperationRequest":
        """Only fixed mode accepts a supported explicit worker cap.

        Raises:
            ValueError: Manual mode requires 1, 2, 4 or 8 workers. Only manual mode
                accepts an explicit worker count. Only manual mode accepts
                operations other than resize-grayscale-v1. Reuse requires a
                calibration ID and uses its recorded transform. Only reuse mode
                accepts a calibration ID.
        """
        if self.mode == "manual" and self.workers not in WORKERS:
            raise ValueError("Manual mode requires 1, 2, 4 or 8 workers")
        if self.mode != "manual" and self.workers is not None:
            raise ValueError("Only manual mode accepts an explicit worker count")
        if self.mode != "manual" and self.operation != TransformConfig.pipeline:
            raise ValueError(
                "Only manual mode accepts operations other than resize-grayscale-v1"
            )
        if self.mode == "reuse":
            if (
                self.calibration_id is None
                or {"operation", "width", "height"} & self.model_fields_set
            ):
                raise ValueError(
                    "Reuse requires a calibration ID and uses its recorded transform"
                )
        elif self.calibration_id is not None:
            raise ValueError("Only reuse mode accepts a calibration ID")
        return self

    def transform(self) -> TransformConfig:
        """Use the selected image transform with validated dimensions.

        Returns:
            Validated pipeline, output dimensions and format.
        """
        return transform_config(self.operation, self.width, self.height)


@dataclass(frozen=True, slots=True)
class OperationalJob:
    """One frozen registered input and a bounded, owner-local snapshot."""

    request: OperationRequest
    manifest: DatasetManifest
    telemetry: LiveTelemetry

    def execute(self, data_dir: Path) -> tuple[ExecutionState, str | None]:
        """Run inside the reserved slot and reconcile the actual receipt.

        Args:
            data_dir: Operator-owned application storage directory.

        Returns:
            Observed terminal state and its safe error code, if present.
        """
        started = perf_counter()
        try:
            with experiment_lock():
                validate_limits(self.manifest.limits)
                parent = data_dir / "operations"
                parent.mkdir(mode=0o700, exist_ok=True)
                directory = dataset_root(parent) / self.telemetry.run_id
                if self.request.calibration_id is not None:
                    return self._execute_reuse(directory, self.request.calibration_id)
                return self._execute_manifest(directory, started)
        except BenchmarkError:
            return "FAILED", "workload_busy"
        except WorkerExecutionError:
            return "UNCONFIRMED", "execution_unconfirmed"
        except (OSError, ValueError, psutil.Error):
            return "FAILED", "operation_failure"

    def _execute_reuse(
        self, directory: Path, calibration_id: str
    ) -> tuple[ExecutionState, str | None]:
        """Resolve a retained calibration and start reuse only if the current run is
        admissible.

        Args:
            directory: Run or receipt directory associated with this operation.
            calibration_id: Identifier of the source or in-progress calibration.

        Returns:
            Observed terminal state and its safe error code, if present.
        """
        live = self.telemetry
        if live.cancelled():
            return "CANCELLED", None
        try:
            current = build_manifest(self.manifest.root, self.manifest.limits)
            if current.sha256 != self.manifest.sha256:
                return "FAILED", "calibration_incompatible"
            result = _run_reused_manifest(
                current,
                directory,
                directory.with_name(calibration_id),
                expected_id=calibration_id,
                cancelled=live.cancelled,
                live=live,
            )
        except (CalibrationReuseError, ProcessingError) as error:
            return "FAILED", error.code
        return result.state, result.error_code

    def _execute_manifest(
        self, directory: Path, started: float
    ) -> tuple[ExecutionState, str | None]:
        """Dispatch Manual or Adaptive execution and reconcile its observed terminal state.

        Args:
            directory: Run or receipt directory associated with this operation.
            started: Monotonic workflow start used to calculate adaptive elapsed time.

        Returns:
            Observed terminal state and its safe error code, if present.
        """
        config = self.request.transform()
        live = self.telemetry
        if self.request.workers is not None:
            result = _run_manifest(
                self.manifest,
                directory,
                config,
                self.request.workers,
                cancelled=live.cancelled,
                live=live,
            )
            return result.state, result.error_code
        adaptive = _run_adaptive_manifest(
            self.manifest,
            directory,
            config,
            cancelled=live.cancelled,
            start=started,
            live=live,
        )
        return adaptive.observed_terminal()
