# Copyright (c) 2026 Hans Valerie
"""Smoke a built distribution with isolated Python, outside the repository.

Run directly, without pytest or the dev extra. CI installs the wheel and sdist
into separate environments, checks each base install, then adds its API extra.
"""

import asyncio
import importlib.util
import json
import subprocess
import sys
import sysconfig
from importlib.metadata import distribution
from pathlib import Path
from tempfile import TemporaryDirectory

from PIL import Image

import tachyron
from tachyron.benchmarking.exports import read_experiment
from tachyron.benchmarking.stats import summarize
from tachyron.execution.storage import _array

assert sys.flags.isolated
assert tachyron.__file__ is not None
assert Path(tachyron.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
package = distribution("tachyron")
assert package.metadata["License-Expression"] == "MIT"
assert package.metadata["License-File"] == "LICENSE"
expected_license = (Path(__file__).parents[3] / "LICENSE").read_bytes()
assert any(
    file.name == "LICENSE"
    and file.parent.name == "licenses"
    and Path(file.locate()).read_bytes() == expected_license
    for file in package.files or ()
)

if sys.argv[1:] == ["--api"]:
    from tachyron.api import create_app, health
    from tachyron.jobs.coordinator import Settings as LegacySettings
    from tachyron.settings import Settings

    assert Settings is LegacySettings
    assert asyncio.run(health()) == {"status": "ok"}
    assert "/api/jobs" in create_app(Settings()).openapi()["paths"]
    assert "/api/dataset-imports" in create_app().openapi()["paths"]
    assert "/api/operations/{run_id}" in create_app().openapi()["paths"]
    raise SystemExit(0)


def command(name: str, *arguments: str, cwd: Path) -> dict[str, object]:
    """Exercise the installed console entry point with bounded execution.

    Args:
        name: Filename or key used at this boundary.
        cwd: Cwd supplied by the current test fixture.
        *arguments: Parsed benchmark CLI options.
    """
    suffix = ".exe" if sys.platform == "win32" else ""
    executable = Path(sysconfig.get_path("scripts")) / (name + suffix)
    result = subprocess.run(  # noqa: S603 -- Installed entry point, fixed arguments, no shell.
        [str(executable), *arguments],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    document: dict[str, object] = json.loads(result.stdout)
    return document


def check_telemetry(root: Path, dataset: Path) -> None:
    """Verify installed fixed-run telemetry and its receipt association.

    Args:
        root: Root directory containing the applicable input or owned files.
        dataset: Dataset supplied by the current test fixture.
    """
    output = root / "telemetry"
    result = command(
        "tachyron-execute",
        "run",
        str(dataset),
        "--output",
        str(output),
        "--workers",
        "2",
        "--width",
        "2",
        "--height",
        "2",
        "--telemetry",
        cwd=root,
    )
    snapshot = command("tachyron-execute", "inspect-telemetry", str(output), cwd=root)
    assert snapshot["run_id"] == result["execution_id"]
    assert snapshot["counts"] == result["counts"]
    assert len(_array(snapshot["observed_workers"])) == 1
    assert snapshot["requested_worker_cap"] == 2


def check_base(root: Path) -> None:
    """Verify optional isolation, real spawn, and deterministic installed exports.

    Args:
        root: Root directory containing the applicable input or owned files.
    """
    for name in ("fastapi", "pydantic", "uvicorn", "python_multipart"):
        assert importlib.util.find_spec(name) is None, name
    dataset = root / "input"
    dataset.mkdir()
    with Image.new("RGB", (3, 2), "red") as image:
        image.save(dataset / "image.png")
    reports: list[dict[str, object]] = []
    for mode, arguments in (("sequential", ()), ("parallel", ("--workers", "2"))):
        output = root / mode
        report = command(
            "tachyron-process",
            str(dataset),
            "--output",
            str(output),
            "--width",
            "2",
            "--height",
            "2",
            *arguments,
            cwd=root,
        )
        assert (report["succeeded"], report["failed"]) == (1, 0)
        reports.append(report)
        with Image.open(next(output.glob("*.png"))) as processed:
            assert processed.size == (2, 2)
            assert processed.mode == "L"
    reports[1].pop("execution")
    assert reports[0] == reports[1]
    colored = root / "rgb"
    report = command(
        "tachyron-process",
        str(dataset),
        "--output",
        str(colored),
        "--width",
        "2",
        "--height",
        "2",
        "--operation",
        "resize-rgb-v1",
        "--workers",
        "2",
        cwd=root,
    )
    assert report["pipeline"] == "resize-rgb-v1"
    with Image.open(next(colored.glob("*.png"))) as processed:
        assert (processed.mode, processed.size) == ("RGB", (2, 2))
        assert processed.tobytes() == bytes((255, 0, 0)) * 4
    output = root / "operational"
    executed = command(
        "tachyron-execute",
        "run",
        str(dataset),
        "--output",
        str(output),
        "--workers",
        "2",
        "--width",
        "2",
        "--height",
        "2",
        cwd=root,
    )
    assert executed["mode"] == "local-execution-v1"
    assert executed["state"] == "COMPLETED"
    assert executed["counts"] == {
        "succeeded": 1,
        "failed": 0,
        "unknown": 0,
        "not_started": 0,
    }
    assert command("tachyron-execute", "inspect", str(output), cwd=root) == executed
    assert (
        next(output.glob("*.png")).read_bytes()
        == next((root / "sequential").glob("*.png")).read_bytes()
    )
    check_telemetry(root, dataset)
    adaptive = root / "adaptive"
    automatic = command(
        "tachyron-execute",
        "adaptive",
        str(dataset),
        "--output",
        str(adaptive),
        "--width",
        "2",
        "--height",
        "2",
        cwd=root,
    )
    assert automatic["state"] == "COMPLETED"
    assert automatic["mode"] == "adaptive-calibration-v6"
    assert (
        command("tachyron-execute", "inspect-adaptive", str(adaptive), cwd=root)[
            "state"
        ]
        == "COMPLETED"
    )
    experiment = root / "experiment"
    measured = command(
        "tachyron-benchmark",
        "run",
        str(dataset),
        "--output",
        str(experiment),
        "--tiny",
        "--width",
        "2",
        "--height",
        "2",
        cwd=root,
    )
    assert measured["status"] == "success"
    evidence = read_experiment(experiment / "runs.json")
    assert len(evidence.records) == 8
    assert [row.workers for row in summarize(evidence)] == [1, 2, 4, 8]
    comparison = root / "comparison"
    recomputed = command(
        "tachyron-benchmark",
        "compare",
        str(experiment / "runs.json"),
        "--output",
        str(comparison),
        cwd=root,
    )
    assert measured == recomputed
    for name in ("runs.json", "runs.csv", "workers.csv", "experiment.json"):
        assert (experiment / name).read_bytes() == (comparison / name).read_bytes()


def main() -> None:
    """Fail if imports escape the install or a built-package contract breaks."""
    assert not sys.argv[1:]
    with TemporaryDirectory(prefix="tachyron-installed-") as directory:
        root = Path(directory)
        assert not root.is_relative_to(Path(__file__).resolve().parents[3])
        check_base(root)


if __name__ == "__main__":
    main()
