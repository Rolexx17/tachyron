# Copyright (c) 2026 Hans Valerie
"""Trusted local execution/inspection CLI; no HTTP path admission or API dependency."""

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path

from tachyron.benchmarking.models import BenchmarkError
from tachyron.execution import (
    CalibrationPolicy,
    ExecutionResult,
    inspect_adaptive,
    inspect_execution,
    run_adaptive,
    run_local,
    run_reusing_calibration,
)
from tachyron.execution.calibration import DEFAULT_CALIBRATION_POLICY
from tachyron.execution.diagnostics import diagnose_execution
from tachyron.execution.reuse import CalibrationReuseError
from tachyron.execution.telemetry_storage import inspect_telemetry
from tachyron.processing import ProcessingError, TransformConfig, transform_config
from tachyron.processing.dataset import dataset_root, validate_relative
from tachyron.processing.models import DEFAULT_TRANSFORM, PIPELINES
from tachyron.processing.processor import publish_bytes
from tachyron.workers import WorkerExecutionError


def _adaptive_policy(args: argparse.Namespace) -> CalibrationPolicy | None:
    """Preserve an explicit sample size or tuning choice from the CLI.

    Args:
        args: Parsed options for the selected command.

    Returns:
        The matching result, or None when evidence is unavailable.
    """
    defaults = DEFAULT_CALIBRATION_POLICY
    policy = CalibrationPolicy(
        defaults.sample_files if args.sample_files is None else args.sample_files,
        args.repetitions,
        args.budget_seconds,
        args.seed,
        args.fallback_workers,
        args.budget_images,
    )
    if args.sample_files is None and policy == defaults:
        return None
    return policy


def _export_diagnostics(args: argparse.Namespace) -> int:
    """Emit a shareable diagnostic summary to stdout or a new explicitly chosen file.

    Args:
        args: Parsed options for the selected command.

    Returns:
        Process exit status for the requested command.
    """
    try:
        summary = diagnose_execution(
            args.directory, controller_exited=args.controller_exited
        )
    except (OSError, ProcessingError):
        sys.stderr.write("error: execution receipts are invalid or unavailable\n")
        return 2
    content = (
        json.dumps(asdict(summary), sort_keys=True, indent=2, allow_nan=False) + "\n"
    )
    if args.output is None:
        sys.stdout.write(content)
        return 0
    try:
        validate_relative(args.output.name)
        parent = dataset_root(args.output.parent)
        if parent.is_relative_to(args.directory.resolve(strict=True)):
            raise ValueError("Export path overlaps the execution directory")
        publish_bytes(parent, args.output.name, content.encode("utf-8"))
    except (OSError, ValueError):
        sys.stderr.write("error: could not write a new diagnostics file\n")
        return 2
    return 0


def _parser() -> argparse.ArgumentParser:
    """Build the console parser without running any workloads or opening receipts."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser(
        "run", help="Explicitly authorize and process a local PNG/JPEG root once"
    )
    adaptive = commands.add_parser(
        "adaptive", help="Calibrate bounded local samples, then execute once"
    )
    reuse = commands.add_parser(
        "reuse", help="Execute once using an existing measured adaptive selection"
    )
    reuse.add_argument("--calibration", type=Path, required=True)
    reuse.add_argument(
        "--telemetry", action="store_true", help="Write bounded worker telemetry"
    )
    for operation in (run, adaptive, reuse):
        operation.add_argument("dataset", type=Path)
        operation.add_argument("--output", type=Path, required=True)
    for operation in (run, adaptive):
        operation.add_argument("--width", type=int, default=DEFAULT_TRANSFORM.width)
        operation.add_argument("--height", type=int, default=DEFAULT_TRANSFORM.height)
    run.add_argument(
        "--operation",
        choices=PIPELINES,
        default=DEFAULT_TRANSFORM.pipeline,
        help="Versioned image pipeline (default: resize-grayscale-v1); "
        "adaptive and reuse support only resize-grayscale-v1",
    )
    run.add_argument("--workers", type=int, choices=(1, 2, 4, 8), required=True)
    run.add_argument(
        "--telemetry",
        action="store_true",
        help="Write bounded worker and task observations to telemetry.json",
    )
    adaptive.add_argument(
        "--telemetry",
        action="store_true",
        help="Write bounded adaptive workflow telemetry",
    )
    adaptive.add_argument(
        "--fallback-workers", type=int, choices=(1, 2, 4, 8), default=1
    )
    adaptive.add_argument(
        "--sample-files", type=int, help="Explicit sample size (even, 16-64)"
    )
    adaptive.add_argument("--repetitions", type=int, default=3)
    adaptive.add_argument("--budget-seconds", type=float, default=60)
    adaptive.add_argument("--seed", type=int, default=2026)
    adaptive.add_argument("--budget-images", type=int, default=576)
    inspect = commands.add_parser(
        "inspect", help="Read committed evidence; never resume or infer from PNGs"
    )
    inspect.add_argument("directory", type=Path)
    for operation in (run, reuse, inspect):
        operation.add_argument(
            "--show-failures",
            action="store_true",
            help="Include local failed input paths and error codes in JSON",
        )
    commands.add_parser(
        "inspect-telemetry",
        help="Validate and read the telemetry artifact for a local run",
    ).add_argument("directory", type=Path)
    commands.add_parser(
        "inspect-adaptive", help="Validate adaptive and linked execution receipts"
    ).add_argument("directory", type=Path)
    diagnose = commands.add_parser(
        "diagnose", help="Export a shareable summary of one local execution"
    )
    diagnose.add_argument("directory", type=Path)
    diagnose.add_argument(
        "--output",
        type=Path,
        help="Write a new JSON file instead of printing to stdout",
    )
    diagnose.add_argument(
        "--controller-exited",
        action="store_true",
        help="Record controller termination witnessed by the operator",
    )
    return parser


def _command_summary(args: argparse.Namespace) -> tuple[dict[str, object], object]:
    """Dispatch an execution or inspection and select its public summary and state.

    Args:
        args: Parsed options for the selected command.
    """
    if args.command == "inspect-adaptive":
        summary = inspect_adaptive(args.directory)
        return summary, summary["state"]
    if args.command == "inspect-telemetry":
        summary = inspect_telemetry(args.directory)
        return summary, summary["run_state"]
    if args.command == "inspect":
        result = inspect_execution(args.directory)
    elif args.command == "adaptive":
        result = run_adaptive(
            args.dataset,
            args.output,
            TransformConfig(args.width, args.height),
            policy=_adaptive_policy(args),
            telemetry=args.telemetry,
        )
    elif args.command == "reuse":
        result = run_reusing_calibration(
            args.dataset,
            args.output,
            args.calibration,
            telemetry=args.telemetry,
        )
    else:
        result = run_local(
            args.dataset,
            args.output,
            transform_config(args.operation, args.width, args.height),
            args.workers,
            telemetry=args.telemetry,
        )
    summary = result.to_dict()
    summary.pop("items", None)
    if isinstance(result, ExecutionResult) and args.show_failures:
        summary["failed_items"] = [
            {"relative_path": item.relative_path, "error_code": item.outcome.error_code}
            for item in result.items
            if item.state == "FAILED" and item.outcome is not None
        ]
    if args.command == "reuse":
        summary["worker_selection"] = "reused_calibration"
    return summary, result.state


def main(argv: Sequence[str] | None = None) -> int:
    """Run once or inspect receipts; return 0/1/2/130 for success/failure/setup/cancel.

    Args:
        argv: Command-line arguments without the executable name. None reads process
            arguments.

    Returns:
        Process exit status for the requested command.
    """
    args = _parser().parse_args(argv)
    try:
        if args.command == "diagnose":
            return _export_diagnostics(args)
        summary, state = _command_summary(args)
    except KeyboardInterrupt:
        sys.stderr.write(
            "error: interrupted; no terminal completion is confirmed; inspect retained receipts\n"
        )
        return 130
    except (ProcessingError, CalibrationReuseError) as error:
        sys.stderr.write(f"error: {error.code}: {error}\n")
        return 2
    except BenchmarkError:
        sys.stderr.write(
            "error: workload_busy; another cooperating workload owns the host lock\n"
        )
        return 2
    except (ValueError, OSError, WorkerExecutionError):
        sys.stderr.write(
            "error: execution_unconfirmed; inspect retained receipts; no completion is promised\n"
        )
        return 2
    sys.stdout.write(json.dumps(summary, sort_keys=True, allow_nan=False) + "\n")
    if state == "CANCELLED":
        return 130
    return 0 if state == "COMPLETED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
