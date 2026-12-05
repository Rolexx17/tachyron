# Copyright (c) 2026 Hans Valerie
"""Immutable processing contracts, independent of HTTP and benchmark timing."""

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import ClassVar, Literal, get_args

from PIL import __version__ as pillow_version

ErrorCode = Literal[
    "invalid_path",
    "input_changed",
    "invalid_image",
    "unsupported_image",
    "resource_limit",
    "output_collision",
    "io_error",
]


class ProcessingError(ValueError):
    """An expected validation failure with a safe message and stable code."""

    def __init__(self, code: ErrorCode, message: str) -> None:
        """Keep an allowlisted image-processing code alongside its message.

        Args:
            code: Machine-readable classification exposed by this result.
            message: Public diagnostic text for the error.
        """
        super().__init__(message)
        self.code: ErrorCode = code


PipelineId = Literal["resize-grayscale-v1", "resize-rgb-v1"]
#: Supported versioned pipeline identifiers; grayscale remains the default.
PIPELINES: tuple[PipelineId, ...] = get_args(PipelineId)


@dataclass(frozen=True, slots=True)
class TransformConfig:
    """Exact-size Lanczos resize followed by 8-bit grayscale PNG encoding.

    The pipeline identity and output mode are class attributes rather than fields,
    so serialized dimensions and historical context digests keep their exact shape.
    Documents record the identity beside the configuration in a ``pipeline`` field.
    Equality compares the concrete class, so different pipelines never compare equal.
    """

    #: Versioned identity of the fixed per-image stages.
    pipeline: ClassVar[PipelineId] = "resize-grayscale-v1"
    #: Decoded mode of every published PNG.
    output_mode: ClassVar[Literal["L", "RGB"]] = "L"
    #: Bytes per raw output pixel, used for conservative disk headroom.
    output_channels: ClassVar[int] = 1

    #: Output width in pixels, from 1 through 4096.
    width: int = 256
    #: Output height in pixels, from 1 through 4096.
    height: int = 256
    #: Lossless output format. Only PNG is accepted.
    output_format: Literal["PNG"] = "PNG"

    def __post_init__(self) -> None:
        """Validate integer dimensions and the lossless PNG output contract.

        Raises:
            TypeError: Output dimensions must be integers.
            ValueError: Output dimensions must be between 1 and 4096. Only lossless PNG
                output is supported.
        """
        for dimension in (self.width, self.height):
            if isinstance(dimension, bool) or not isinstance(dimension, int):
                raise TypeError("Output dimensions must be integers")
            if not 1 <= dimension <= 4096:
                raise ValueError("Output dimensions must be between 1 and 4096")
        if self.output_format not in ("PNG",):
            raise ValueError("Only lossless PNG output is supported")

    def max_output_bytes(self) -> int:
        """Bound one encoded PNG from this transform, for verifying generated outputs.

        PNG prefixes every row of raw samples with a filter byte. Deflate expands
        incompressible data by well under 0.1%, and IDAT framing adds 12 bytes per
        chunk. The bound allows 1/256 of the filtered size plus 64 KiB for both.

        Returns:
            Upper bound in bytes: about 16 MiB for 4096 x 4096 grayscale and 48 MiB
            for RGB.
        """
        filtered = self.height * (self.width * self.output_channels + 1)
        return filtered + filtered // 256 + 64 * 1024


@dataclass(frozen=True, slots=True)
class RgbTransformConfig(TransformConfig):
    """Exact-size Lanczos resize retaining normalized 8-bit RGB PNG output."""

    pipeline: ClassVar[PipelineId] = "resize-rgb-v1"
    output_mode: ClassVar[Literal["L", "RGB"]] = "RGB"
    output_channels: ClassVar[int] = 3


DEFAULT_TRANSFORM = TransformConfig()


def transform_config(pipeline: str, width: int, height: int) -> TransformConfig:
    """Return the fixed transform identified by a versioned pipeline identifier.

    Args:
        pipeline: Untrusted pipeline identifier from a request or document.
        width: Output width in pixels.
        height: Output height in pixels.

    Returns:
        The validated transform for exactly that pipeline.

    Raises:
        ValueError: Unsupported image pipeline or invalid dimensions.
    """
    if pipeline == RgbTransformConfig.pipeline:
        return RgbTransformConfig(width, height)
    if pipeline == TransformConfig.pipeline:
        return TransformConfig(width, height)
    raise ValueError("Unsupported image pipeline")


@dataclass(frozen=True, slots=True)
class ResourceLimits:
    """Local safety caps; callers may deliberately choose smaller workloads."""

    max_files: int = 1000
    max_file_bytes: int = 32 * 1024 * 1024
    max_total_bytes: int = 512 * 1024 * 1024
    max_pixels: int = 16_777_216
    max_output_pixels: int = 268_435_456
    max_dimension: int = 16_384
    max_entries: int = 10_000
    max_depth: int = 32

    def __post_init__(self) -> None:
        """Require positive integer limits before processing any dataset.

        Raises:
            TypeError: Resource limits must be integers.
            ValueError: Resource limits must be positive.
        """
        for value in asdict(self).values():
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError("Resource limits must be integers")
            if value <= 0:
                raise ValueError("Resource limits must be positive")

    def check_output(self, config: TransformConfig, count: int = 1) -> None:
        """Bound requested output pixels before allocating or writing.

        The cap counts pixels for every pipeline; it is not a channel-weighted byte
        budget.

        Args:
            config: Fixed image transformation and dimensions.
            count: Number of output images to include in the pixel budget.

        Raises:
            ProcessingError: Batch output pixel limit exceeded.
        """
        if config.width * config.height * count > self.max_output_pixels:
            raise ProcessingError("resource_limit", "Batch output pixel limit exceeded")


DEFAULT_LIMITS = ResourceLimits()


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    """One relative POSIX path and the identity of its compressed input bytes.

    Attributes:
        relative_path: Input name relative to the dataset root, using POSIX separators.
        size_bytes: Size of the compressed input when the manifest was built.
        sha256: Hexadecimal SHA-256 digest of those same bytes.
    """

    relative_path: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True, slots=True)
class DatasetManifest:
    """Ordered workload snapshot with a portable content identity.

    Attributes:
        root: Local dataset directory, excluded from the digest.
        entries: Frozen ordered inputs and their compressed-byte identities.
        sha256: Digest identifying the ordered workload.
        limits: Resource policy rechecked when consuming this manifest.
    """

    root: Path
    entries: tuple[ManifestEntry, ...]
    sha256: str
    limits: ResourceLimits

    @property
    def total_bytes(self) -> int:
        """Return the compressed size of the fixed workload."""
        return sum(entry.size_bytes for entry in self.entries)


@dataclass(frozen=True, slots=True)
class ImageOutcome:
    """Exactly one successful output or a sanitized failure for one input."""

    relative_path: str
    output_name: str | None = None
    error_code: ErrorCode | None = None
    input_size: tuple[int, int] | None = None

    @property
    def success(self) -> bool:
        """Return whether a complete image was published."""
        return self.output_name is not None and self.error_code is None


@dataclass(frozen=True, slots=True)
class BatchResult:
    """Complete accounting of an execution attempt, including per-image failures."""

    manifest: DatasetManifest
    config: TransformConfig
    output_dir: Path
    outcomes: tuple[ImageOutcome, ...]
    requested_workers: int | None = None

    @property
    def succeeded(self) -> int:
        """Return the count of published images."""
        return sum(outcome.success for outcome in self.outcomes)

    @property
    def failed(self) -> int:
        """Return the count of failed inputs."""
        return len(self.outcomes) - self.succeeded

    def to_dict(self) -> dict[str, object]:
        """Return a portable report without absolute input/output paths or timing."""
        report: dict[str, object] = {
            "schema_version": 1,
            "pipeline": self.config.pipeline,
            "pillow_version": pillow_version,
            "manifest": {
                "sha256": self.manifest.sha256,
                "total_bytes": self.manifest.total_bytes,
                "entries": [asdict(entry) for entry in self.manifest.entries],
            },
            "limits": asdict(self.manifest.limits),
            "config": asdict(self.config),
            "succeeded": self.succeeded,
            "failed": self.failed,
            "outcomes": [asdict(outcome) for outcome in self.outcomes],
        }
        if self.requested_workers is not None:
            report["execution"] = {
                "mode": "process_pool",
                "requested_workers": self.requested_workers,
                "start_method": "spawn",
                "max_in_flight": 2 * self.requested_workers,
            }
        return report
