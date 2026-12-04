# Copyright (c) 2026 Hans Valerie
"""Resize + RGB pipeline identity, decoded pixels, receipts and compatibility."""

import json
import multiprocessing
import pickle
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, replace
from pathlib import Path
from time import sleep
from typing import cast
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from PIL import Image, ImageOps, PngImagePlugin
from pydantic import ValidationError

from tachyron.api import create_app
from tachyron.benchmarking import parity, runner
from tachyron.benchmarking.exports import experiment_document, read_experiment
from tachyron.benchmarking.models import BenchmarkError
from tachyron.execution import inspect_execution, run_adaptive, run_local
from tachyron.execution import runner as execution_runner
from tachyron.jobs.coordinator import Coordinator, Settings
from tachyron.jobs.models import Metrics, RunRequest
from tachyron.jobs.operations import OperationRequest
from tachyron.processing import (
    BatchResult,
    ProcessingError,
    RgbTransformConfig,
    TransformConfig,
    build_manifest,
    run_sequential,
    transform_config,
)
from tachyron.workers import run_parallel
from tests.benchmark_helpers import example_experiment, make_manifest, sequential_pool
from tests.job_helpers import BODY, local_client, terminal

RGB = "resize-rgb-v1"


def _single_output(result: BatchResult) -> Path:
    """Return the only published output of a one-image batch.

    Args:
        result: Completed batch with exactly one entry.
    """
    name = result.outcomes[0].output_name
    assert name is not None
    return result.output_dir / name


def _run_one(
    tmp_path: Path, save: Callable[[Path], None], config: TransformConfig
) -> Image.Image:
    """Process one generated input sequentially and open its decoded output.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        save: Writes the generated input into the dataset directory.
        config: Transform under test.

    Returns:
        The opened output image; the caller closes it.
    """
    dataset = tmp_path / "input"
    dataset.mkdir()
    save(dataset)
    result = run_sequential(build_manifest(dataset), tmp_path / "run", config)
    assert result.failed == 0
    return Image.open(_single_output(result))


def test_identity_and_serialized_shape_preserve_grayscale_contract() -> None:
    """Keep grayscale default and serialized transform shape; RGB differs by class."""
    gray, rgb = TransformConfig(3, 2), RgbTransformConfig(3, 2)
    assert TransformConfig().pipeline == "resize-grayscale-v1"
    assert (gray.pipeline, gray.output_mode) == ("resize-grayscale-v1", "L")
    assert (rgb.pipeline, rgb.output_mode, rgb.output_channels) == (RGB, "RGB", 3)
    assert (
        asdict(gray)
        == asdict(rgb)
        == {
            "width": 3,
            "height": 2,
            "output_format": "PNG",
        }
    )
    assert gray != rgb
    assert len({gray, rgb}) == 2
    assert pickle.loads(pickle.dumps(rgb)) == rgb  # noqa: S301 -- Own trusted bytes.
    assert transform_config(RGB, 3, 2) == rgb
    assert transform_config("resize-grayscale-v1", 3, 2) == gray
    for unknown in ("resize-rgb-v2", "RGB", ""):
        with pytest.raises(ValueError, match="Unsupported image pipeline"):
            transform_config(unknown, 3, 2)
    with pytest.raises(ValueError, match="between 1 and 4096"):
        RgbTransformConfig(4097, 1)


def test_rgb_preserves_known_colors_at_identity_size(tmp_path: Path) -> None:
    """Check independently chosen colors survive exactly when no resampling occurs.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    colors = [(255, 0, 0), (0, 255, 0), (0, 0, 255), (12, 34, 56)]

    def save(dataset: Path) -> None:
        with Image.new("RGB", (2, 2)) as source:
            for index, color in enumerate(colors):
                source.putpixel((index % 2, index // 2), color)
            source.save(dataset / "known.png")

    with _run_one(tmp_path, save, RgbTransformConfig(2, 2)) as actual:
        assert (actual.format, actual.mode, actual.size) == ("PNG", "RGB", (2, 2))
        assert actual.tobytes() == bytes(value for color in colors for value in color)
        assert not actual.info


def test_rgb_resize_keeps_a_uniform_field_exactly(tmp_path: Path) -> None:
    """Normalized Lanczos weights must keep a constant color constant, in RGB.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """

    def save(dataset: Path) -> None:
        with Image.new("RGB", (17, 9), (12, 200, 99)) as source:
            source.save(dataset / "field.png")

    with _run_one(tmp_path, save, RgbTransformConfig(5, 3)) as actual:
        assert (actual.mode, actual.size) == ("RGB", (5, 3))
        assert actual.tobytes() == bytes((12, 200, 99)) * 15


def test_rgb_matches_pillow_lanczos_on_a_color_pattern(tmp_path: Path) -> None:
    """Compare the approved Pillow resize of a saturated pattern, without luma.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    expected = b""

    def save(dataset: Path) -> None:
        nonlocal expected
        with Image.new("RGB", (4, 3)) as source:
            for index, color in enumerate(
                [(255, 0, 0), (0, 255, 0), (0, 0, 255), (0, 0, 0)] * 3
            ):
                source.putpixel((index % 4, index // 4), color)
            source.save(dataset / "pattern.png")
            with (
                # Pillow's optional NumPy alias is undefined; the tested tuple is typed.
                source.resize((3, 5), Image.Resampling.LANCZOS) as resized,  # pyright: ignore[reportUnknownMemberType]
            ):
                expected = resized.tobytes()

    with _run_one(tmp_path, save, RgbTransformConfig(3, 5)) as actual:
        assert actual.mode == "RGB"
        assert actual.tobytes() == expected
        red, green, blue = actual.split()
        with red, green, blue:
            assert red.tobytes() != green.tobytes() != blue.tobytes()


@pytest.mark.parametrize("mode", ["RGBA", "LA", "P"])
def test_rgb_composites_transparency_on_white(tmp_path: Path, mode: str) -> None:
    """Drop alpha after compositing on white; colored half-transparency stays tinted.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        mode: Transparent input mode.
    """

    def save(dataset: Path) -> None:
        with Image.new(mode, (2, 1)) as source:
            if mode == "RGBA":
                source.putpixel((0, 0), (0, 0, 0, 0))
                source.putpixel((1, 0), (255, 0, 0, 128))
            elif mode == "LA":
                source.putpixel((0, 0), (0, 0))
                source.putpixel((1, 0), (0, 128))
            else:
                source.putpalette([0, 0, 0, 255, 0, 0] + [0, 0, 0] * 254)
                source.putpixel((0, 0), 0)
                source.putpixel((1, 0), 1)
                source.info["transparency"] = bytes([0, 128])
            metadata = PngImagePlugin.PngInfo()
            metadata.add_text("private", "discard this")
            source.save(dataset / "alpha.png", pnginfo=metadata, icc_profile=b"ignored")

    # 255 * (255 - 128) / 255 = 127 for each channel that the source lacks.
    second = (127, 127, 127) if mode == "LA" else (255, 127, 127)
    with _run_one(tmp_path, save, RgbTransformConfig(2, 1)) as actual:
        assert actual.mode == "RGB"
        assert actual.tobytes() == bytes((255, 255, 255, *second))
        assert not actual.info


def test_rgb_applies_exif_orientation_before_resize(tmp_path: Path) -> None:
    """Rotate a red-over-blue JPEG before resizing; output stays colored.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    expected = b""

    def save(dataset: Path) -> None:
        nonlocal expected
        with Image.new("RGB", (16, 8), (255, 0, 0)) as source:
            source.paste((0, 0, 255), (0, 4, 16, 8))
            exif = Image.Exif()
            exif[274] = 6
            source.save(dataset / "oriented.jpg", exif=exif, quality=95)
        with (
            Image.open(dataset / "oriented.jpg") as decoded,
            ImageOps.exif_transpose(decoded) as oriented,
        ):
            assert oriented.size == (8, 16)
            expected = oriented.convert("RGB").tobytes()

    with _run_one(tmp_path, save, RgbTransformConfig(8, 16)) as actual:
        assert (actual.mode, actual.size) == ("RGB", (8, 16))
        assert actual.tobytes() == expected
        left = cast("tuple[int, int, int]", actual.getpixel((0, 8)))
        right = cast("tuple[int, int, int]", actual.getpixel((7, 8)))
        # Orientation 6 rotates clockwise: the original bottom (blue) becomes left.
        assert left[2] > 200 > left[0]
        assert right[0] > 200 > right[2]
        assert not actual.getexif()


def test_rgb_converts_cmyk_jpeg_with_pillow(tmp_path: Path) -> None:
    """Keep the existing CMYK acceptance and Pillow's encoded conversion.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    expected = b""

    def save(dataset: Path) -> None:
        nonlocal expected
        with Image.new("CMYK", (2, 2), (0, 255, 255, 0)) as source:
            source.save(dataset / "cmyk.jpg")
        with Image.open(dataset / "cmyk.jpg") as decoded, decoded.convert("RGB") as rgb:
            expected = rgb.tobytes()

    with _run_one(tmp_path, save, RgbTransformConfig(2, 2)) as actual:
        assert actual.mode == "RGB"
        assert actual.tobytes() == expected


def test_rgb_report_records_pipeline_and_failures_stay_explicit(
    tmp_path: Path,
) -> None:
    """Record the RGB identity beside the unchanged config; keep failure accounting.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input", corrupt=True)
    rgb = run_sequential(manifest, tmp_path / "rgb", RgbTransformConfig(3, 2))
    gray = run_sequential(manifest, tmp_path / "gray", TransformConfig(3, 2))
    assert (rgb.succeeded, rgb.failed) == (gray.succeeded, gray.failed) == (3, 1)
    assert [outcome.error_code for outcome in rgb.outcomes] == [
        None,
        None,
        None,
        "invalid_image",
    ]
    for result, pipeline, mode in (
        (rgb, RGB, "RGB"),
        (gray, "resize-grayscale-v1", "L"),
    ):
        report = json.loads((result.output_dir / "run.json").read_text("utf-8"))
        assert report["pipeline"] == pipeline
        assert report["config"] == {"width": 3, "height": 2, "output_format": "PNG"}
        for outcome in result.outcomes[:3]:
            assert outcome.output_name is not None
            with Image.open(result.output_dir / outcome.output_name) as image:
                assert (image.mode, image.size) == (mode, (3, 2))
    assert not (tmp_path / "rgb" / "bad.png").exists()


@pytest.mark.spawn
def test_rgb_spawn_pool_matches_sequential_pixels(tmp_path: Path) -> None:
    """Run the RGB transform in real spawn children and compare decoded pixels.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    config = RgbTransformConfig(3, 2)
    reference = run_sequential(manifest, tmp_path / "reference", config)
    before = {child.pid for child in multiprocessing.active_children()}
    pooled = run_parallel(manifest, tmp_path / "pooled", config, 2)
    assert pooled.succeeded == 3
    assert {child.pid for child in multiprocessing.active_children()} <= before
    for outcome in reference.outcomes:
        assert outcome.output_name is not None
        with (
            Image.open(reference.output_dir / outcome.output_name) as expected,
            Image.open(pooled.output_dir / outcome.output_name) as actual,
        ):
            assert actual.mode == "RGB"
            assert actual.tobytes() == expected.tobytes()
    report = json.loads((tmp_path / "pooled" / "run.json").read_text("utf-8"))
    assert report["pipeline"] == RGB


def test_benchmark_context_separates_pipelines_and_survives_export(
    tmp_path: Path,
) -> None:
    """Different pipelines never share a frozen context; RGB evidence round-trips.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    gray = example_experiment()
    rgb_context = replace(
        gray.context, transform=RgbTransformConfig(2, 2), pipeline=RGB
    )
    assert rgb_context.digest != gray.context.digest
    with pytest.raises(BenchmarkError, match="Unsupported comparison policy"):
        replace(gray.context, transform=RgbTransformConfig(2, 2))
    # Structural decoders rebuild only dimensions; the recorded pipeline decides.
    assert replace(gray.context, pipeline=RGB) == rgb_context
    with pytest.raises(BenchmarkError, match="Unsupported comparison policy"):
        replace(gray.context, pipeline="resize-rgb-v9")
    records = tuple(
        replace(record, context_id=rgb_context.digest) for record in gray.records
    )
    rgb = replace(gray, context=rgb_context, records=records)
    path = tmp_path / "runs.json"
    path.write_text(json.dumps(experiment_document(rgb)), encoding="utf-8")
    restored = read_experiment(path)
    assert restored == rgb
    assert type(restored.context.transform) is RgbTransformConfig
    persisted = Metrics.from_experiment(rgb)
    assert Metrics.model_validate_json(persisted.model_dump_json()) == persisted
    document = json.loads(path.read_text("utf-8"))
    document["context"]["pipeline"] = "resize-rgb-v9"
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(BenchmarkError):
        read_experiment(path)


def test_parity_rejects_outputs_in_the_wrong_pipeline_mode(tmp_path: Path) -> None:
    """A skipped color stage or accidental luma conversion is an invalid output.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    gray = run_sequential(manifest, tmp_path / "gray", TransformConfig(3, 2))
    rgb = run_sequential(manifest, tmp_path / "rgb", RgbTransformConfig(3, 2))
    rgb_reference = parity.verify_outputs(manifest, rgb, RgbTransformConfig(3, 2), None)
    assert rgb_reference[0].verified == 3
    assert not rgb_reference[0].issues
    with pytest.raises(BenchmarkError, match="frozen manifest and transform"):
        parity.verify_outputs(manifest, gray, RgbTransformConfig(3, 2), None)
    # Simulate grayscale files published under an RGB claim, and the reverse.
    claimed_rgb = replace(gray, config=RgbTransformConfig(3, 2))
    mixed = parity.verify_outputs(manifest, claimed_rgb, claimed_rgb.config, None)[0]
    assert mixed.verified == 0
    assert {issue.code for issue in mixed.issues} == {"invalid_output"}
    claimed_gray = replace(rgb, config=TransformConfig(3, 2))
    swapped = parity.verify_outputs(manifest, claimed_gray, claimed_gray.config, None)
    assert {issue.code for issue in swapped[0].issues} == {"invalid_output"}


def test_manual_receipt_records_rgb_and_rejects_forged_pipelines(
    tmp_path: Path,
) -> None:
    """Persist the RGB identity in the existing admission field and read it back.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    output = tmp_path / "output"
    result = run_local(manifest.root, output, RgbTransformConfig(3, 2), 1)
    assert result.state == "COMPLETED"
    assert inspect_execution(output) == result
    admission = json.loads((output / "admission.json").read_text("utf-8"))
    assert admission["pipeline"] == RGB
    assert admission["config"] == {"width": 3, "height": 2, "output_format": "PNG"}
    for item in result.items:
        assert item.outcome is not None
        assert item.outcome.output_name is not None
        with Image.open(output / item.outcome.output_name) as image:
            assert (image.mode, image.size) == ("RGB", (3, 2))
    admission["pipeline"] = "resize-rgb-v2"
    (output / "admission.json").write_text(json.dumps(admission), encoding="utf-8")
    with pytest.raises(ProcessingError):
        inspect_execution(output)


def test_manual_disk_headroom_scales_with_output_channels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Admit grayscale and reject RGB when free space sits between their estimates.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    manifest = make_manifest(tmp_path / "input")
    pixels = 64 * 64 * len(manifest.entries)
    free = 64 * 1024**2 + 2 * pixels * 2
    monkeypatch.setattr(
        execution_runner.shutil, "disk_usage", Mock(return_value=Mock(free=free))
    )
    output = tmp_path / "outputs"
    output.mkdir()
    execution_runner._admit(manifest, output / "gray", TransformConfig(64, 64))
    with pytest.raises(ProcessingError, match="disk headroom"):
        execution_runner._admit(manifest, output / "rgb", RgbTransformConfig(64, 64))
    assert not tuple(output.iterdir())


def test_adaptive_rejects_rgb_before_any_output(tmp_path: Path) -> None:
    """Adaptive receipts cannot record RGB yet, so it must not run as grayscale.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    manifest = make_manifest(tmp_path / "input")
    with pytest.raises(ValueError, match="only resize-grayscale-v1"):
        run_adaptive(manifest.root, tmp_path / "adaptive", RgbTransformConfig(2, 2))
    assert not (tmp_path / "adaptive").exists()


def test_request_models_select_rgb_and_reject_unsupported_modes() -> None:
    """Map the public operation field and keep adaptive and reuse grayscale only."""
    assert RunRequest(dataset_id="tiny").transform() == TransformConfig()
    request = RunRequest(dataset_id="tiny", operation=RGB, width=3, height=2)
    assert request.transform() == RgbTransformConfig(3, 2)
    assert json.loads(request.model_dump_json())["operation"] == RGB
    with pytest.raises(ValidationError):
        RunRequest.model_validate({"dataset_id": "tiny", "operation": "rgb"})
    manual = OperationRequest(
        dataset_id="tiny", mode="manual", workers=1, operation=RGB
    )
    assert manual.transform() == RgbTransformConfig()
    assert OperationRequest(dataset_id="tiny", mode="adaptive").transform() == (
        TransformConfig()
    )
    invalid: tuple[dict[str, object], ...] = (
        {"dataset_id": "tiny", "mode": "adaptive", "operation": RGB},
        {
            "dataset_id": "tiny",
            "mode": "reuse",
            "calibration_id": "00000000-0000-4000-8000-000000000001",
            "operation": "resize-grayscale-v1",
        },
        {"dataset_id": "tiny", "mode": "manual", "workers": 1, "operation": "x"},
    )
    for body in invalid:
        with pytest.raises(ValidationError):
            OperationRequest.model_validate(body)


def test_rgb_api_benchmark_history_survives_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Persist an RGB benchmark through the job API and re-read it after restart.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
        monkeypatch: Scoped fixture that restores changes after the test.
    """
    monkeypatch.setattr(runner, "run_parallel", sequential_pool)
    settings = Settings(
        {"tiny": make_manifest(tmp_path / "input").root}, tmp_path / "history"
    )
    with local_client(create_app(settings)) as client:
        assert (
            client.post(
                "/api/jobs", json={**BODY, "operation": "resize-rgb-v9"}
            ).status_code
            == 422
        )
        response = client.post("/api/jobs", json={**BODY, "operation": RGB})
        assert response.status_code == 202
        job = terminal(client, response.json()["id"])
        assert job.state == "COMPLETED"
        assert job.request.operation == RGB
        metrics = client.get(f"/api/jobs/{job.id}/metrics").json()
        assert metrics["experiment"]["context"]["pipeline"] == RGB
        assert metrics["experiment"]["context"]["transform"] == {
            "width": 2,
            "height": 2,
            "output_format": "PNG",
        }
        manager = cast("Coordinator", client.app_state["coordinator"])
        evidence = read_experiment(manager.directory / job.id / "experiment/runs.json")
        assert type(evidence.context.transform) is RgbTransformConfig
        gray = client.post("/api/jobs", json=BODY)
        assert gray.status_code == 202
        gray_job = terminal(client, gray.json()["id"])
        gray_metrics = client.get(f"/api/jobs/{gray_job.id}/metrics").json()
        assert gray_metrics["context_id"] != metrics["context_id"]
    with local_client(create_app(settings)) as restarted:
        assert restarted.get(f"/api/jobs/{job.id}/metrics").json() == metrics
        detail = restarted.get(f"/api/benchmarks/{job.id}").json()
        assert detail["job"]["request"]["operation"] == RGB


def test_rgb_manual_operation_api_publishes_rgb_receipt(tmp_path: Path) -> None:
    """Run a Manual RGB operation through the operational API.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    settings = Settings(
        {"tiny": make_manifest(tmp_path / "input").root}, tmp_path / "history"
    )
    with local_client(create_app(settings)) as client:
        body: dict[str, object] = {
            "dataset_id": "tiny",
            "mode": "manual",
            "workers": 1,
            "width": 2,
            "height": 2,
        }
        rejected = client.post(
            "/api/operations",
            json={"dataset_id": "tiny", "mode": "adaptive", "operation": RGB},
        )
        assert rejected.status_code == 422
        assert rejected.json() == {"detail": "invalid_request"}
        response = client.post("/api/operations", json={**body, "operation": RGB})
        assert response.status_code == 202, response.text
        identifier = response.json()["run_id"]
        _await_operation(client, identifier)
        manager = cast("Coordinator", client.app_state["coordinator"])
        directory = manager.directory / "operations" / identifier
        admission = json.loads((directory / "admission.json").read_text("utf-8"))
        assert admission["pipeline"] == RGB
        assert inspect_execution(directory).state == "COMPLETED"


def _await_operation(client: TestClient, identifier: str) -> None:
    """Poll one operation until it reaches a terminal state.

    Args:
        client: Test client used to send requests without an external server.
        identifier: Operation run identifier.
    """
    for _ in range(600):
        snapshot = client.get(f"/api/operations/{identifier}").json()
        if snapshot["state"] in {"COMPLETED", "FAILED", "CANCELLED", "UNCONFIRMED"}:
            assert snapshot["state"] == "COMPLETED", snapshot
            return
        sleep(0.05)
    pytest.fail("operation did not finish")


def test_cli_operation_flag_selects_rgb_and_rejects_unknown(tmp_path: Path) -> None:
    """Exercise the installed sequential CLI with the public operation option.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    dataset = make_manifest(tmp_path / "input").root
    command = [sys.executable, "-I", "-m", "tachyron.cli", str(dataset)]
    completed = subprocess.run(  # noqa: S603 -- Fixed module with generated paths, no shell.
        [*command, "--output", str(tmp_path / "rgb"), "--operation", RGB],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["pipeline"] == RGB
    rejected = subprocess.run(  # noqa: S603 -- Fixed module with generated paths, no shell.
        [*command, "--output", str(tmp_path / "bad"), "--operation", "rgb"],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert rejected.returncode == 2
    assert not (tmp_path / "bad").exists()


@pytest.mark.spawn
def test_benchmark_cli_verifies_rgb_parity_in_real_spawn_pools(
    tmp_path: Path,
) -> None:
    """Run a v3 RGB comparison end to end and re-read it with compare.

    Args:
        tmp_path: Pytest-managed temporary workspace for the case.
    """
    dataset = make_manifest(tmp_path / "input").root
    command = [sys.executable, "-I", "-m", "tachyron.benchmark_cli"]
    run = subprocess.run(  # noqa: S603 -- Fixed installed module with generated paths, no shell.
        [
            *command,
            "run",
            str(dataset),
            "--output",
            str(tmp_path / "experiment"),
            "--operation",
            RGB,
            "--tiny",
            "--include-sequential",
            "--worker-counts",
            "1",
            "2",
            "--width",
            "3",
            "--height",
            "2",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert run.returncode == 0, run.stderr
    experiment = read_experiment(tmp_path / "experiment/runs.json")
    assert experiment.status == "success"
    assert experiment.context.pipeline == RGB
    assert type(experiment.context.transform) is RgbTransformConfig
    checks = [record.parity for record in experiment.records]
    assert checks
    assert all(
        check is not None and check.verified == 3 and not check.issues
        for check in checks
    )
    assert len({check.pixels_sha256 for check in checks if check is not None}) == 1
    compared = subprocess.run(  # noqa: S603 -- Same trusted module and owned input/output paths.
        [
            *command,
            "compare",
            str(tmp_path / "experiment/runs.json"),
            "--output",
            str(tmp_path / "comparison"),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert compared.returncode == 0, compared.stderr
