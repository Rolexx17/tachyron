# Copyright (c) 2026 Hans Valerie
"""Small benchmark run/compare adapter; existing processing commands are unchanged."""

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path

import psutil

from tachyron.benchmarking.exports import (
    baseline_document,
    publish_exports,
    read_experiment,
)
from tachyron.benchmarking.models import (
    DEFAULT_CONFIG,
    WORKERS,
    BenchmarkCapacityError,
    BenchmarkConfig,
    BenchmarkSchedule,
    CustomBenchmarkConfig,
    Experiment,
    ParityBenchmarkConfig,
)
from tachyron.benchmarking.runner import run_experiment
from tachyron.benchmarking.stats import summarize
from tachyron.processing import build_manifest, transform_config
from tachyron.processing.models import DEFAULT_TRANSFORM, PIPELINES
from tachyron.workers import WorkerExecutionError


class Arguments(argparse.Namespace):
    """Typed adapter boundary for argparse's two focused commands."""

    command: str
    dataset: Path
    input: Path
    output: Path
    operation: str
    width: int
    height: int
    repetitions: int | None
    seed: int
    sampling_interval: float
    tiny: bool
    worker_counts: list[int] | None
    include_sequential: bool


def _arguments(argv: Sequence[str] | None) -> Arguments:
    """Parse benchmark commands and reject incompatible schedule options before
    touching the workload.

    Args:
        argv: Command-line arguments without the executable name. None reads process
            arguments.
    """
    parser = argparse.ArgumentParser(
        description="Measure reproducible spawn-pool batch scaling; no HTTP server required."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser(
        "run", help="Run one warm-up and five measured repetitions per worker count"
    )
    run.add_argument("dataset", type=Path)
    run.add_argument(
        "--output",
        required=True,
        type=Path,
        help="New experiment directory outside the dataset",
    )
    run.add_argument(
        "--operation",
        choices=PIPELINES,
        default=DEFAULT_TRANSFORM.pipeline,
        help="Versioned image pipeline (default: resize-grayscale-v1)",
    )
    run.add_argument("--width", type=int, default=DEFAULT_TRANSFORM.width)
    run.add_argument("--height", type=int, default=DEFAULT_TRANSFORM.height)
    run.add_argument("--repetitions", type=int, help="5-20 normally; 1-20 with --tiny")
    run.add_argument(
        "--worker-counts",
        nargs="+",
        type=int,
        help="Custom matrix of 1-10 distinct counts from 1-16",
    )
    run.add_argument(
        "--include-sequential",
        action="store_true",
        help="Use a direct sequential speedup baseline and verify decoded output parity",
    )
    run.add_argument("--seed", type=int, default=DEFAULT_CONFIG.seed)
    run.add_argument(
        "--sampling-interval", type=float, default=DEFAULT_CONFIG.sampling_interval
    )
    run.add_argument(
        "--tiny",
        action="store_true",
        help="Explicitly labeled tiny test workload; default one measured repetition",
    )
    compare = commands.add_parser(
        "compare", help="Validate raw runs.json and recompute a complete comparison"
    )
    compare.add_argument("input", type=Path)
    compare.add_argument(
        "--output",
        required=True,
        type=Path,
        help="New comparison export directory; parent must exist",
    )
    arguments = Arguments()
    parser.parse_args(argv, namespace=arguments)
    return arguments


def _run(arguments: Arguments) -> Experiment:
    """Build the selected schedule, freeze the input manifest, and execute the
    comparison.

    Args:
        arguments: Parsed benchmark CLI options.

    Returns:
        The experiment context, plan, and available retained run records.
    """
    repetitions = arguments.repetitions
    if repetitions is None:
        repetitions = 1 if arguments.tiny else DEFAULT_CONFIG.repetitions
    config = BenchmarkConfig(
        repetitions=repetitions,
        seed=arguments.seed,
        sampling_interval=arguments.sampling_interval,
        tiny=arguments.tiny,
    )
    schedule: BenchmarkSchedule = config
    if arguments.include_sequential:
        schedule = ParityBenchmarkConfig(
            worker_counts=WORKERS
            if arguments.worker_counts is None
            else tuple(sorted(arguments.worker_counts)),
            repetitions=config.repetitions,
            seed=config.seed,
            sampling_interval=config.sampling_interval,
            tiny=config.tiny,
            include_sequential=True,
        )
    elif arguments.worker_counts is not None:
        schedule = CustomBenchmarkConfig(
            worker_counts=tuple(sorted(arguments.worker_counts)),
            repetitions=config.repetitions,
            seed=config.seed,
            sampling_interval=config.sampling_interval,
            tiny=config.tiny,
        )
    transform = transform_config(arguments.operation, arguments.width, arguments.height)
    manifest = build_manifest(arguments.dataset)
    return run_experiment(manifest, arguments.output, transform, schedule)


def _compare(arguments: Arguments) -> Experiment:
    """Validate a saved experiment and recompute its exports into a new owned
    directory.

    Args:
        arguments: Parsed benchmark CLI options.

    Returns:
        The experiment context, plan, and available retained run records.
    """
    experiment = read_experiment(arguments.input)
    summarize(experiment)
    parent = arguments.output.parent.resolve(strict=True)
    destination = parent / arguments.output.name
    destination.mkdir(mode=0o700)
    publish_exports(experiment, destination)
    return experiment


def main(argv: Sequence[str] | None = None) -> int:
    """Run benchmark workflows, writing machine-readable status and truthful exits.

    Args:
        argv: Arguments, or process arguments when omitted.

    Returns:
        0 for a complete comparison, 1 for image or output verification failures,
        2 for setup/execution/export failure, and 130 for interruption. Argparse
        syntax errors exit 2.
    """
    arguments = _arguments(argv)
    try:
        experiment = (
            _run(arguments) if arguments.command == "run" else _compare(arguments)
        )
        response: dict[str, object] = {
            "schema_version": experiment.config.schema_version,
            "experiment_id": experiment.experiment_id,
            "context_id": experiment.context.digest,
            "status": experiment.status,
            "tiny": experiment.config.tiny,
            **baseline_document(experiment.config),
            "summaries": [
                asdict(row) for row in summarize(experiment, require_complete=False)
            ],
        }
        sys.stdout.write(json.dumps(response, sort_keys=True, allow_nan=False) + "\n")
    except KeyboardInterrupt:
        sys.stderr.write(
            "error: benchmark interrupted; retained evidence is incomplete\n"
        )
        return 130
    except BenchmarkCapacityError:
        sys.stderr.write(
            "error: worker_capacity_unavailable: requested comparison exceeds observed host capacity\n"
        )
        return 2
    except (ValueError, WorkerExecutionError, OSError, psutil.Error):
        sys.stderr.write(
            "error: benchmark setup, execution, comparison or export failed; retained evidence may be incomplete\n"
        )
        return 2
    return 0 if experiment.status == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
