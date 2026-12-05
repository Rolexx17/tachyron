# Copyright (c) 2026 Hans Valerie
"""Transform-derived output bounds for benchmark parity verification."""

from hashlib import shake_256
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from tachyron.benchmarking import parity
from tachyron.processing import (
    RgbTransformConfig,
    TransformConfig,
    build_manifest,
    run_sequential,
)
from tachyron.processing.models import DEFAULT_LIMITS
from tests.benchmark_helpers import make_manifest


def _noise_png(config: TransformConfig, compress_level: int) -> bytes:
    """Encode incompressible pixels at the transform's mode and dimensions.

    Args:
        config: Transform whose output mode and dimensions are used.
        compress_level: PNG compression level, including stored (0).

    Returns:
        Complete encoded PNG bytes.
    """
    size = config.width * config.height * config.output_channels
    pixels = shake_256(str(size).encode()).digest(size)
    buffer = BytesIO()
    with Image.frombytes(
        config.output_mode, (config.width, config.height), pixels
    ) as image:
        image.save(buffer, format="PNG", optimize=False, compress_level=compress_level)
    return buffer.getvalue()


def test_bound_is_output_specific_and_channel_scaled() -> None:
    """Check the documented formula for both pipelines at the largest size."""
    gray, rgb = TransformConfig(4096, 4096), RgbTransformConfig(4096, 4096)
    assert gray.max_output_bytes() == 4096 * 4097 + 4096 * 4097 // 256 + 65536
    assert rgb.max_output_bytes() == 4096 * 12289 + 4096 * 12289 // 256 + 65536
    assert gray.max_output_bytes() < DEFAULT_LIMITS.max_file_bytes
    assert DEFAULT_LIMITS.max_file_bytes < rgb.max_output_bytes() < 49 * 1024**2
    assert TransformConfig(1, 1).max_output_bytes() == 2 + 0 + 65536


@pytest.mark.parametrize("pipeline", [TransformConfig, RgbTransformConfig])
@pytest.mark.parametrize("size", [(1, 1), (7, 3), (4096, 2), (2, 4096), (301, 199)])
@pytest.mark.parametrize("compress_level", [0, 6])
def test_worst_case_encoded_outputs_fit_the_bound(
    pipeline: type[TransformConfig], size: tuple[int, int], compress_level: int
) -> None:
    """Incompressible pixels, stored or at the pipeline's level, stay within bounds.

    Args:
        pipeline: Transform class under test.
        size: Output width and height.
        compress_level: Stored (0) or the pipeline's fixed level (6).
    """
    config = pipeline(*size)
    assert len(_noise_png(config, compress_level)) <= config.max_output_bytes()


def test_valid_rgb_output_above_32_mib_verifies(tmp_path: Path) -> None:
    """Reproduce the reported 4096 x 4096 case through the real pipeline.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    dataset = tmp_path / "input"
    dataset.mkdir()
    pixels = shake_256(b"issue-52").digest(4096 * 4096 * 3)
    with Image.frombytes("RGB", (4096, 4096), pixels) as source:
        source.save(dataset / "noise.jpg", quality=75)
    assert (dataset / "noise.jpg").stat().st_size <= DEFAULT_LIMITS.max_file_bytes
    manifest = build_manifest(dataset)
    config = RgbTransformConfig(4096, 4096)
    batch = run_sequential(manifest, tmp_path / "run", config)
    assert batch.succeeded == 1
    name = batch.outcomes[0].output_name
    assert name is not None
    assert DEFAULT_LIMITS.max_file_bytes < (batch.output_dir / name).stat().st_size
    reference = parity.verify_outputs(manifest, batch, config, None)[0]
    assert reference.verified == 1
    assert not reference.issues
    assert reference.pixels_sha256 is not None


def test_outputs_above_the_bound_remain_invalid(tmp_path: Path) -> None:
    """Trailing bytes past the bound are rejected even though Pillow ignores them.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    for config in (TransformConfig(3, 2), RgbTransformConfig(3, 2)):
        batch = run_sequential(manifest, tmp_path / config.pipeline, config)
        name = batch.outcomes[0].output_name
        assert name is not None
        assert parity.verify_outputs(manifest, batch, config, None)[0].verified == 3
        output = batch.output_dir / name
        with output.open("ab") as handle:
            handle.write(bytes(config.max_output_bytes()))
        checked = parity.verify_outputs(manifest, batch, config, None)[0]
        assert checked.verified == 2
        assert [issue.code for issue in checked.issues] == ["invalid_output"]
