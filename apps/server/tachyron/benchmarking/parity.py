# Copyright (c) 2026 Hans Valerie
"""Bounded decoded-output verification against the direct sequential reference."""

import hashlib
import warnings
from io import BytesIO
from pathlib import Path

from PIL import Image

from tachyron.benchmarking.models import (
    BenchmarkError,
    OutputIssue,
    OutputIssueCode,
    OutputParity,
)
from tachyron.processing import (
    BatchResult,
    DatasetManifest,
    ResourceLimits,
    TransformConfig,
)
from tachyron.processing.dataset import read_input
from tachyron.processing.processor import output_filename


def _pixel_digest(directory: Path, name: str, transform: TransformConfig) -> str:
    """Hash canonical decoded pixels after checking format, pipeline output mode,
    dimensions, and frame count.

    Args:
        directory: Run or receipt directory associated with this operation.
        name: Filename or key used at this boundary.
        transform: Shared output dimensions and PNG transformation.

    Returns:
        Hexadecimal SHA-256 digest of the decoded pixels.

    Raises:
        ValueError: Output must be a single-frame PNG in the pipeline output mode at
            the requested dimensions.
    """
    # Outputs are bounded by their transform, not by the compressed input file cap.
    limits = ResourceLimits(max_file_bytes=transform.max_output_bytes())
    data = read_input(directory, name, limits)
    with warnings.catch_warnings():
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        image = Image.open(BytesIO(data), formats=("PNG",))
    with image:
        if (
            image.mode != transform.output_mode
            or image.size != (transform.width, transform.height)
            or getattr(image, "n_frames", 1) != 1
        ):
            raise ValueError(
                "Output must be a single-frame PNG in the pipeline output mode at the "
                "requested dimensions"
            )
        return hashlib.sha256(image.tobytes()).hexdigest()


def _check_image(
    directory: Path,
    name: str,
    transform: TransformConfig,
    expected: str | None,
) -> tuple[str | None, OutputIssueCode | None]:
    """Classify one decoded output against its sequential reference, preserving missing
    and invalid cases.

    Args:
        directory: Run or receipt directory associated with this operation.
        name: Filename or key used at this boundary.
        transform: Shared output dimensions and PNG transformation.
        expected: Sequential pixel digest if one was verified for this position.
    """
    try:
        pixels = _pixel_digest(directory, name, transform)
    except FileNotFoundError:
        return None, "missing_output"
    except (
        OSError,
        ValueError,
        SyntaxError,
        Image.DecompressionBombError,
        Image.DecompressionBombWarning,
    ):
        return None, "invalid_output"
    if expected is not None and pixels != expected:
        return None, "pixel_mismatch"
    return pixels, None


def verify_outputs(
    manifest: DatasetManifest,
    batch: BatchResult,
    transform: TransformConfig,
    reference: tuple[str | None, ...] | None,
) -> tuple[OutputParity, tuple[str | None, ...]]:
    """Check every ordered input once and retain only digests for the reference.

    Args:
        manifest: Frozen ordered input entries and their resource limits.
        batch: Completed processing batch and its image accounting.
        transform: Shared output dimensions and PNG transformation.
        reference: Decoded sequential digests indexed by manifest position.

    Raises:
        BenchmarkError: Output verification requires the frozen manifest and
            transform.
    """
    if batch.manifest != manifest or batch.config != transform:
        raise BenchmarkError(
            "Output verification requires the frozen manifest and transform"
        )
    outcomes = {outcome.relative_path: outcome for outcome in batch.outcomes}
    issues: list[OutputIssue] = []
    pixels: list[str | None] = []
    owned: set[str] = set()
    for index, entry in enumerate(manifest.entries):
        outcome = outcomes.get(entry.relative_path)
        name = output_filename(entry.relative_path)
        pixel = None
        if outcome is None:
            code: OutputIssueCode | None = "missing_result"
        elif not outcome.success:
            code = "image_failure"
        elif outcome.output_name != name:
            code = "invalid_output"
        else:
            owned.add(name)
            pixel, code = _check_image(
                batch.output_dir,
                name,
                transform,
                None if reference is None else reference[index],
            )
        pixels.append(pixel)
        if code is not None:
            issues.append(OutputIssue(index, code))
    paths = {entry.relative_path for entry in manifest.entries}
    unexpected = (
        len(outcomes) != len(batch.outcomes)
        or not outcomes.keys() <= paths
        or any(
            path.name not in owned and path.suffix.lower() == ".png"
            for path in batch.output_dir.iterdir()
        )
    )
    digest = (
        hashlib.sha256(
            "".join(pixel for pixel in pixels if pixel is not None).encode("ascii")
        ).hexdigest()
        if not issues and not unexpected
        else None
    )
    parity = OutputParity(len(pixels) - len(issues), tuple(issues), unexpected, digest)
    return parity, tuple(pixels) if reference is None else reference
