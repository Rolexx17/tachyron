# Copyright (c) 2026 Hans Valerie
"""Immutable benchmark records with explicit units, availability and provenance."""

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import ClassVar, Literal
from uuid import UUID, uuid5

from tachyron.processing import ResourceLimits, TransformConfig, transform_config
from tachyron.processing.models import PIPELINES

WORKERS = (1, 2, 4, 8)
MAX_CUSTOM_WORKERS = 16
MAX_CUSTOM_COUNTS = 10
MAX_CUSTOM_BATCHES = 120
MAX_CUSTOM_PROCESS_STARTS = 1024
MAX_CUSTOM_IMAGE_ATTEMPTS = 120_000
MAX_CUSTOM_OUTPUT_PIXELS = 8_000_000_000
TIMING_POLICY = "spawn-batch-e2e-v1"
COMPARISON_TIMING_POLICY = "sequential-pool-batch-e2e-v1"
COMPARISON_MODE = "sequential_and_process_pool"
CPU_POLICY = "observed-tree-logical-core-percent-v1"


class BenchmarkError(ValueError):
    """Benchmark configuration, evidence or comparison is invalid."""


class BenchmarkCapacityError(BenchmarkError):
    """The observed host capacity cannot support the requested custom matrix."""


def integer(value: object, minimum: int = 0) -> bool:
    """Check an integer trust boundary without accepting boolean values.

    Args:
        value: Untrusted decoded value or candidate to validate.
        minimum: Inclusive lower bound for the value.

    Returns:
        True when the check described above succeeds, otherwise False.
    """
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def finite(value: object, minimum: float = 0) -> bool:
    """Check finite nonnegative observations without accepting booleans.

    Args:
        value: Untrusted decoded value or candidate to validate.
        minimum: Inclusive lower bound for the value.

    Returns:
        True when the check described above succeeds, otherwise False.
    """
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= minimum
    )


def digest(value: str, length: int = 64) -> bool:
    """Recognize the lowercase hashes emitted by the local provenance collector.

    Args:
        value: Untrusted decoded value or candidate to validate.
        length: Required number of elements or characters.

    Returns:
        True when the check described above succeeds, otherwise False.
    """
    return (
        isinstance(value, str)
        and len(value) == length
        and all(c in "0123456789abcdef" for c in value)
    )


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    """Production schedule; tiny workloads explicitly permit fewer repetitions."""

    repetitions: int = 5
    seed: int = 2026
    sampling_interval: float = 0.1
    tiny: bool = False

    def __post_init__(self) -> None:
        """Enforce the fixed schedule's repetition, random seed, and sampling bounds.

        Raises:
            BenchmarkError: Tiny-workload selection must be boolean. Repetitions must be
                5-20, or 1-20 for an explicit tiny test. Seed must be an integer between
                0 and 2^32-1. Sampling interval must be between 0.01 and 10 seconds.
        """
        if not isinstance(self.tiny, bool):
            raise BenchmarkError("Tiny-workload selection must be boolean")
        if (
            not integer(self.repetitions, 1 if self.tiny else 5)
            or self.repetitions > 20
        ):
            raise BenchmarkError(
                "Repetitions must be 5-20, or 1-20 for an explicit tiny test"
            )
        if not integer(self.seed) or self.seed > 2**32 - 1:
            raise BenchmarkError("Seed must be an integer between 0 and 2^32-1")
        if not finite(self.sampling_interval, 0.01) or self.sampling_interval > 10:
            raise BenchmarkError(
                "Sampling interval must be between 0.01 and 10 seconds"
            )

    @property
    def counts(self) -> tuple[int, ...]:
        """Return the fixed benchmark-v1 matrix."""
        return WORKERS

    @property
    def schema_version(self) -> Literal[1, 2, 3]:
        """Discriminate the serialized schedule and its derived evidence."""
        return 1


@dataclass(frozen=True, slots=True, kw_only=True)
class CustomBenchmarkConfig:
    """Explicit v2 schedule using the same benchmark measurement method."""

    schema_version: ClassVar[Literal[2, 3]] = 2

    worker_counts: tuple[int, ...]
    repetitions: int = 5
    seed: int = 2026
    sampling_interval: float = 0.1
    tiny: bool = False

    def __post_init__(self) -> None:
        """Validate custom worker ordering and bound total batches and process starts.

        Raises:
            BenchmarkError: Choose 1-10 worker counts between 1 and 16. Custom worker
                counts must be distinct and ordered. Custom comparison schedule exceeds
                its batch or process-start budget.
        """
        BenchmarkConfig(self.repetitions, self.seed, self.sampling_interval, self.tiny)
        counts = self.worker_counts
        if not 1 <= len(counts) <= MAX_CUSTOM_COUNTS or any(
            not integer(count, 1) or count > MAX_CUSTOM_WORKERS for count in counts
        ):
            raise BenchmarkError("Choose 1-10 worker counts between 1 and 16")
        if tuple(sorted(set(counts))) != counts:
            raise BenchmarkError("Custom worker counts must be distinct and ordered")
        rounds = self.repetitions + 1
        if (
            len(self.scheduled_counts) * rounds > MAX_CUSTOM_BATCHES
            or sum(counts) * rounds > MAX_CUSTOM_PROCESS_STARTS
        ):
            raise BenchmarkError(
                "Custom comparison schedule exceeds its batch or process-start budget"
            )

    @property
    def counts(self) -> tuple[int, ...]:
        """Return the tested matrix, in numeric order."""
        return self.worker_counts

    @property
    def scheduled_counts(self) -> tuple[int, ...]:
        """Return every scheduled configuration, including any inline baseline."""
        return (0, *self.counts) if self.schema_version == 3 else self.counts

    def validate_budget(self, input_count: int, transform: TransformConfig) -> None:
        """Bound total attempts and output work, including all warm-ups.

        Args:
            input_count: Number of manifest entries.
            transform: Shared output dimensions and PNG transformation.

        Raises:
            BenchmarkError: Custom comparison exceeds its image-attempt or output-pixel
                budget.
        """
        attempts = input_count * len(self.scheduled_counts) * (self.repetitions + 1)
        if (
            attempts > MAX_CUSTOM_IMAGE_ATTEMPTS
            or attempts * transform.width * transform.height > MAX_CUSTOM_OUTPUT_PIXELS
        ):
            raise BenchmarkError(
                "Custom comparison exceeds its image-attempt or output-pixel budget"
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class ParityBenchmarkConfig(CustomBenchmarkConfig):
    """Explicit v3 comparison with a true inline baseline and decoded output checks."""

    schema_version: ClassVar[Literal[2, 3]] = 3

    include_sequential: Literal[True]

    def __post_init__(self) -> None:
        """Require explicit sequential opt-in on top of the custom schedule checks.

        Raises:
            BenchmarkError: Sequential comparison requires explicit opt-in.
        """
        if self.include_sequential is not True:
            raise BenchmarkError("Sequential comparison requires explicit opt-in")
        CustomBenchmarkConfig.__post_init__(self)


BenchmarkSchedule = CustomBenchmarkConfig | BenchmarkConfig | ParityBenchmarkConfig


def scheduled_counts(config: BenchmarkSchedule) -> tuple[int, ...]:
    """Return all comparable configurations in numeric order.

    Args:
        config: Versioned schedule and sampling configuration.
    """
    return (
        config.scheduled_counts
        if isinstance(config, CustomBenchmarkConfig)
        else config.counts
    )


DEFAULT_CONFIG = BenchmarkConfig()


@dataclass(frozen=True, slots=True)
class Environment:
    """Loaded code/runtime and hardware snapshot; unavailable information is null."""

    python_version: str
    pillow_version: str
    psutil_version: str
    tachyron_version: str
    os_name: str
    os_release: str
    architecture: str
    host_id: str
    source_hash: str
    cpu_model: str | None = None
    logical_cpus: int | None = None
    physical_cpus: int | None = None
    cpu_affinity: tuple[int, ...] | None = None
    total_memory_mib: float | None = None
    available_memory_mib: float | None = None
    git_commit: str | None = None
    git_dirty: bool | None = None

    def __post_init__(self) -> None:
        """Validate the recorded machine identity and represent missing provenance
        explicitly.

        Raises:
            BenchmarkError: Runtime provenance must contain nonempty strings. Invalid
                host or loaded-source identity. Invalid CPU description.
        """
        names = (
            self.python_version,
            self.pillow_version,
            self.psutil_version,
            self.tachyron_version,
            self.os_name,
            self.os_release,
            self.architecture,
        )
        if any(not isinstance(name, str) or not name for name in names):
            raise BenchmarkError("Runtime provenance must contain nonempty strings")
        if not digest(self.host_id) or not digest(self.source_hash):
            raise BenchmarkError("Invalid host or loaded-source identity")
        self._validate_resources()
        self._validate_git_state()
        if self.cpu_model is not None and not isinstance(self.cpu_model, str):
            raise BenchmarkError("Invalid CPU description")

    def _validate_resources(self) -> None:
        """Validate optional capacity observations without inferring missing values.

        Raises:
            BenchmarkError: CPU counts must be positive or unavailable. Memory
                provenance must be finite or unavailable. Invalid CPU affinity.
        """
        if any(
            value is not None and not integer(value, 1)
            for value in (self.logical_cpus, self.physical_cpus)
        ):
            raise BenchmarkError("CPU counts must be positive or unavailable")
        if any(
            value is not None and not finite(value)
            for value in (self.total_memory_mib, self.available_memory_mib)
        ):
            raise BenchmarkError("Memory provenance must be finite or unavailable")
        if self.cpu_affinity is not None and any(
            not integer(cpu) for cpu in self.cpu_affinity
        ):
            raise BenchmarkError("Invalid CPU affinity")

    def _validate_git_state(self) -> None:
        """Validate the optional commit identity and working-tree state together.

        Raises:
            BenchmarkError: Invalid Git commit identity. Git working-tree state must be
                boolean or unavailable.
        """
        if self.git_commit is not None and not digest(self.git_commit, 40):
            raise BenchmarkError("Invalid Git commit identity")
        if self.git_dirty is not None and not isinstance(self.git_dirty, bool):
            raise BenchmarkError(
                "Git working-tree state must be boolean or unavailable"
            )


@dataclass(frozen=True, slots=True)
class Context:
    """One fixed workload, transform, measurement policy and machine environment."""

    manifest_sha256: str
    input_count: int
    input_bytes: int
    transform: TransformConfig
    limits: ResourceLimits
    environment: Environment
    tiny: bool
    sampling_interval: float
    pipeline: str = "resize-grayscale-v1"
    execution_mode: str = "process_pool"
    timing_policy: str = TIMING_POLICY
    cpu_policy: str = CPU_POLICY
    cache_policy: str = "uncontrolled-os-cache-one-warmup"

    def __post_init__(self) -> None:
        """Check workload accounting against its declared resource and comparison policies.

        Raises:
            BenchmarkError: Invalid workload identity or accounting. Workload exceeds
                its resource policy. Unsupported comparison policy or execution mode.
        """
        if (
            not digest(self.manifest_sha256)
            or not integer(self.input_count, 1)
            or not integer(self.input_bytes)
        ):
            raise BenchmarkError("Invalid workload identity or accounting")
        self._restore_pipeline_transform()
        if (
            self.input_count > self.limits.max_files
            or self.input_bytes > self.limits.max_total_bytes
        ):
            raise BenchmarkError("Workload exceeds its resource policy")
        if (
            self.pipeline != self.transform.pipeline
            or self.cpu_policy != CPU_POLICY
            or self.cache_policy != "uncontrolled-os-cache-one-warmup"
            or (self.execution_mode, self.timing_policy)
            not in (
                ("process_pool", TIMING_POLICY),
                (COMPARISON_MODE, COMPARISON_TIMING_POLICY),
            )
        ):
            raise BenchmarkError("Unsupported comparison policy or execution mode")
        BenchmarkConfig(tiny=self.tiny, sampling_interval=self.sampling_interval)
        self.limits.check_output(self.transform, self.input_count)

    def _restore_pipeline_transform(self) -> None:
        """Rebuild the concrete transform named by the recorded pipeline.

        Serialized contexts store the pipeline beside plain dimensions, so structural
        decoders such as Pydantic can only rebuild the base transform. The recorded
        pipeline is authoritative for that case alone; a non-base transform must
        still match it exactly.
        """
        if (
            type(self.transform) is TransformConfig
            and self.pipeline != self.transform.pipeline
            and self.pipeline in PIPELINES
        ):
            object.__setattr__(
                self,
                "transform",
                transform_config(
                    self.pipeline, self.transform.width, self.transform.height
                ),
            )

    @property
    def digest(self) -> str:
        """Identify the complete portable comparison context canonically."""
        return hashlib.sha256(
            json.dumps(
                asdict(self), sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class Step:
    """One uniquely named execution at a reproducible position in the schedule."""

    run_id: str
    workers: int
    warmup: bool
    repetition: int
    order: int

    def __post_init__(self) -> None:
        """Validate the worker count and distinguish warm-up index zero from measured
        repetitions.

        Raises:
            BenchmarkError: Worker count is outside supported benchmark bounds. Invalid
                run order or warm-up flag. Warm-ups use repetition zero; measurements
                start at one.
        """
        UUID(self.run_id)
        if not integer(self.workers) or self.workers > MAX_CUSTOM_WORKERS:
            raise BenchmarkError("Worker count is outside supported benchmark bounds")
        if (
            not isinstance(self.warmup, bool)
            or not integer(self.order)
            or not integer(self.repetition)
        ):
            raise BenchmarkError("Invalid run order or warm-up flag")
        if self.warmup != (self.repetition == 0):
            raise BenchmarkError(
                "Warm-ups use repetition zero; measurements start at one"
            )


def make_plan(config: BenchmarkSchedule, experiment_id: str) -> tuple[Step, ...]:
    """Seed each round's interleaving without modifying global random state.

    Args:
        config: Versioned schedule and sampling configuration.
        experiment_id: Identifier shared by all evidence for this comparison.
    """
    namespace = UUID(experiment_id)
    plan: list[Step] = []
    for repetition in range(config.repetitions + 1):
        order = sorted(
            scheduled_counts(config),
            key=lambda count: hashlib.sha256(
                f"{config.seed}:{repetition}:{count}".encode()
            ).digest(),
        )
        if repetition == 0 and isinstance(config, ParityBenchmarkConfig):
            order.remove(0)
            order.insert(0, 0)
        for workers in order:
            index = len(plan)
            plan.append(
                Step(
                    str(uuid5(namespace, str(index))),
                    workers,
                    repetition == 0,
                    repetition,
                    index,
                )
            )
    return tuple(plan)


@dataclass(frozen=True, slots=True)
class Telemetry:
    """Sampled resource evidence, never an invented complete CPU/memory trace."""

    observations: int = 0
    cpu_samples: int = 0
    memory_samples: int = 0
    missed_observations: int = 0
    cpu_observed_seconds: float = 0.0
    cpu_mean_core_percent: float | None = None
    cpu_peak_core_percent: float | None = None
    rss_peak_mib: float | None = None
    observed_descendants_peak: int | None = None
    truncated: bool = False
    unavailable_reason: str | None = None

    def __post_init__(self) -> None:
        """Reject resource samples whose counts, values, or availability flags disagree.

        Raises:
            BenchmarkError: Invalid sample accounting. Sample counts exceed observation
                bounds. Invalid resource observation. Invalid descendant observation.
                Invalid truncation flag. Unsupported monitoring availability code.
                Missing CPU observations must remain unavailable. Missing memory
                observations must remain unavailable. CPU samples require positive
                observed time.
        """
        if any(
            not integer(value)
            for value in (
                self.observations,
                self.cpu_samples,
                self.memory_samples,
                self.missed_observations,
            )
        ):
            raise BenchmarkError("Invalid sample accounting")
        if (
            self.observations > 10_000
            or self.cpu_samples > self.observations
            or self.memory_samples > self.observations
            or self.missed_observations > self.observations
        ):
            raise BenchmarkError("Sample counts exceed observation bounds")
        values = (
            self.cpu_observed_seconds,
            self.cpu_mean_core_percent,
            self.cpu_peak_core_percent,
            self.rss_peak_mib,
        )
        if any(value is not None and not finite(value) for value in values):
            raise BenchmarkError("Invalid resource observation")
        if self.observed_descendants_peak is not None and not integer(
            self.observed_descendants_peak
        ):
            raise BenchmarkError("Invalid descendant observation")
        if not isinstance(self.truncated, bool):
            raise BenchmarkError("Invalid truncation flag")
        if self.unavailable_reason not in (
            None,
            "setup_failed",
            "sampling_failed",
            "sample_limit",
        ):
            raise BenchmarkError("Unsupported monitoring availability code")
        if (self.cpu_samples == 0) != (self.cpu_mean_core_percent is None) or (
            self.cpu_samples == 0
        ) != (self.cpu_peak_core_percent is None):
            raise BenchmarkError("Missing CPU observations must remain unavailable")
        if (self.memory_samples == 0) != (self.rss_peak_mib is None):
            raise BenchmarkError("Missing memory observations must remain unavailable")
        if (self.cpu_samples > 0) != (self.cpu_observed_seconds > 0):
            raise BenchmarkError("CPU samples require positive observed time")


OutputIssueCode = Literal[
    "missing_result",
    "missing_output",
    "invalid_output",
    "pixel_mismatch",
    "image_failure",
]


@dataclass(frozen=True, slots=True)
class OutputIssue:
    """Why an ordered manifest entry did not verify."""

    index: int
    code: OutputIssueCode

    def __post_init__(self) -> None:
        """Validate the manifest position and allowlisted issue code.

        Raises:
            BenchmarkError: Invalid output verification issue.
        """
        if not integer(self.index) or self.code not in (
            "missing_result",
            "missing_output",
            "invalid_output",
            "pixel_mismatch",
            "image_failure",
        ):
            raise BenchmarkError("Invalid output verification issue")


@dataclass(frozen=True, slots=True)
class OutputParity:
    """Verified manifest coverage and the digest of completely verified pixels."""

    verified: int
    issues: tuple[OutputIssue, ...]
    unexpected_output: bool
    pixels_sha256: str | None

    def __post_init__(self) -> None:
        """Enforce unique ordered issues and valid output verification coverage.

        Raises:
            BenchmarkError: Invalid output verification coverage.
        """
        indexes = tuple(issue.index for issue in self.issues)
        complete = not self.issues and not self.unexpected_output
        if (
            not integer(self.verified)
            or indexes != tuple(sorted(set(indexes)))
            or not isinstance(self.unexpected_output, bool)
            or complete != (self.pixels_sha256 is not None)
            or (self.pixels_sha256 is not None and not digest(self.pixels_sha256))
        ):
            raise BenchmarkError("Invalid output verification coverage")


@dataclass(frozen=True, slots=True)
class RunRecord:
    """Completed or explicitly unsuccessful attempt, retaining its schedule slot."""

    step: Step
    context_id: str
    started_at: str
    ended_at: str
    elapsed_seconds: float | None
    succeeded: int | None
    failed: int | None
    status: str
    error_code: str | None
    telemetry: Telemetry
    actual_workers: int | None = None
    parity: OutputParity | None = None

    def __post_init__(self) -> None:
        """Verify retained context identity, timestamps, and run-level evidence fields.

        Raises:
            BenchmarkError: Invalid run context identity. Run timestamps must carry a
                timezone.
        """
        if not digest(self.context_id):
            raise BenchmarkError("Invalid run context identity")
        for stamp in (self.started_at, self.ended_at):
            if datetime.fromisoformat(stamp).utcoffset() is None:
                raise BenchmarkError("Run timestamps must carry a timezone")
        self._validate_measurements()
        self._validate_outcome()

    def _validate_measurements(self) -> None:
        """Validate duration and paired image counts, allowing unknown evidence.

        Raises:
            BenchmarkError: Invalid elapsed duration. Invalid image accounting.
        """
        if self.elapsed_seconds is not None and not finite(self.elapsed_seconds):
            raise BenchmarkError("Invalid elapsed duration")
        if (self.succeeded is None) != (self.failed is None) or any(
            value is not None and not integer(value)
            for value in (self.succeeded, self.failed)
        ):
            raise BenchmarkError("Invalid image accounting")

    def _validate_outcome(self) -> None:
        """Validate status/failure consistency and reject unsupported worker claims.

        Raises:
            BenchmarkError: Invalid run status. Unsupported failure code. Run status
                contradicts its error code. This sampler cannot determine actual worker
                utilization.
        """
        if self.status not in ("success", "failed", "interrupted"):
            raise BenchmarkError("Invalid run status")
        if self.error_code not in (
            None,
            "image_failure",
            "execution_failure",
            "invalid_duration",
            "cleanup_failure",
            "output_verification_failure",
            "provenance_changed",
        ):
            raise BenchmarkError("Unsupported failure code")
        if (self.status == "success") != (self.error_code is None):
            raise BenchmarkError("Run status contradicts its error code")
        if self.actual_workers is not None:
            raise BenchmarkError(
                "This sampler cannot determine actual worker utilization"
            )


@dataclass(frozen=True, slots=True)
class Experiment:
    """Raw evidence; incomplete experiments remain distinct from valid comparisons."""

    experiment_id: str
    context: Context
    config: BenchmarkSchedule
    plan: tuple[Step, ...]
    records: tuple[RunRecord, ...]
    status: str
