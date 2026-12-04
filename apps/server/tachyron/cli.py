# Copyright (c) 2026 Hans Valerie
"""Processing CLI with explicit sequential/pool selection and no HTTP dependency."""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from tachyron.processing import (
    ProcessingError,
    build_manifest,
    run_sequential,
    transform_config,
)
from tachyron.processing.models import DEFAULT_TRANSFORM, PIPELINES
from tachyron.workers import WorkerExecutionError, run_parallel


def main(argv: Sequence[str] | None = None) -> int:
    """Run real processing; return 0 for success, 1 for image failures, 2 for setup.

    Args:
        argv: CLI arguments, or the process arguments when omitted.

    Returns:
        An exit status reflecting the complete batch outcome. Interruptions return
        130 and preserve completed outputs; argument syntax errors exit with 2.
    """
    parser = argparse.ArgumentParser(
        description=(
            "Resize PNG/JPEG images to grayscale (default) or RGB PNGs; "
            "default execution is sequential."
        )
    )
    parser.add_argument("dataset", type=Path, help="Explicit input dataset directory")
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="New output directory outside the dataset (parent must exist)",
    )
    parser.add_argument(
        "--operation",
        choices=PIPELINES,
        default=DEFAULT_TRANSFORM.pipeline,
        help="Versioned image pipeline (default: resize-grayscale-v1)",
    )
    parser.add_argument("--width", type=int, default=DEFAULT_TRANSFORM.width)
    parser.add_argument("--height", type=int, default=DEFAULT_TRANSFORM.height)
    parser.add_argument(
        "--workers",
        type=int,
        choices=(1, 2, 4, 8),
        help="Explicitly select a spawn-process pool; omit for sequential execution",
    )
    args = parser.parse_args(argv)
    try:
        config = transform_config(args.operation, args.width, args.height)
        manifest = build_manifest(args.dataset)
        result = (
            run_sequential(manifest, args.output, config)
            if args.workers is None
            else run_parallel(manifest, args.output, config, args.workers)
        )
        sys.stdout.write(json.dumps(result.to_dict(), sort_keys=True) + "\n")
    except WorkerExecutionError:
        sys.stderr.write(
            "error: Parallel execution failed; completed outputs retained; no complete run report\n"
        )
        return 2
    except ProcessingError as error:
        sys.stderr.write(f"error: {error.code}: {error}\n")
        return 2
    except ValueError as error:
        sys.stderr.write(f"error: {error}\n")
        return 2
    except KeyboardInterrupt:
        sys.stderr.write("error: interrupted; completed outputs have been retained\n")
        return 130
    except OSError:
        sys.stderr.write(
            "error: report output cannot be written; completed outputs have been retained\n"
        )
        return 2
    return 1 if result.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
