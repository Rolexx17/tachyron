# Copyright (c) 2026 Hans Valerie
"""Versioned, exclusive portable exports and strict bounded JSON re-comparison."""

import csv
import hashlib
import io
import json
import math
from dataclasses import asdict, fields
from pathlib import Path
from typing import cast

from tachyron.benchmarking.evidence import (
    _boolean,
    _exact,
    _integer,
    _list,
    _number,
    _object,
    _string,
    parse_environment,
    parse_telemetry,
)
from tachyron.benchmarking.models import (
    BenchmarkConfig,
    BenchmarkError,
    BenchmarkSchedule,
    Context,
    CustomBenchmarkConfig,
    Experiment,
    OutputIssue,
    OutputIssueCode,
    OutputParity,
    ParityBenchmarkConfig,
    RunRecord,
    Step,
    Telemetry,
)
from tachyron.benchmarking.stats import WorkerSummary, summarize, throughput, validate
from tachyron.processing import ResourceLimits, TransformConfig, transform_config
from tachyron.processing.dataset import read_input
from tachyron.processing.models import PIPELINES
from tachyron.processing.processor import publish_bytes


def encode_document(value: object) -> bytes:
    """Encode stable UTF-8 JSON, rejecting nonfinite numbers instead of emitting NaN.

    Args:
        value: Untrusted decoded value or candidate to validate.

    Returns:
        Encoded bytes ready for the caller to write or send.
    """
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode(
        "utf-8"
    )


def baseline_document(config: BenchmarkSchedule) -> dict[str, str]:
    """Identify the new baseline without changing the historical wire shapes.

    Args:
        config: Versioned schedule and sampling configuration.
    """
    return {"speedup_baseline": "sequential"} if config.schema_version == 3 else {}


def record_document(
    record: RunRecord, *, include_parity: bool = False
) -> dict[str, object]:
    """Include independently checkable throughput beside raw counts and duration.

    Args:
        record: Benchmark record associated with the planned step.
        include_parity: Whether the selected version includes output parity fields.
    """
    raw = asdict(record)
    if not include_parity:
        del raw["parity"]
    return {
        **raw,
        "throughput_images_per_second": throughput(
            record.succeeded, record.elapsed_seconds
        )
        if record.succeeded is not None
        else None,
    }


def experiment_document(experiment: Experiment) -> dict[str, object]:
    """Serialize one fixed context with all raw repetitions, including warm-ups.

    Args:
        experiment: Comparison context, frozen plan, and retained run records.
    """
    return {
        **asdict(experiment),
        "schema_version": experiment.config.schema_version,
        "context_id": experiment.context.digest,
        **baseline_document(experiment.config),
        "records": [
            record_document(
                record, include_parity=experiment.config.schema_version == 3
            )
            for record in experiment.records
        ],
    }


def _csv(rows: list[dict[str, object]], *, columns: list[str] | None = None) -> bytes:
    """Encode flattened evidence as UTF-8 CSV, preserving an explicitly supplied column
    order.

    Args:
        rows: Flattened CSV observations, in output order.
        columns: Explicit ordered CSV header. None derives the header from the rows.

    Returns:
        Encoded bytes ready for the caller to write or send.
    """
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(
        stream,
        fieldnames=columns if columns is not None else list(rows[0]),
        lineterminator="\n",
    )
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def _run_row(experiment: Experiment, record: RunRecord) -> dict[str, object]:
    """Flatten one raw run alongside the context needed to interpret it independently.

    Args:
        experiment: Comparison context, frozen plan, and retained run records.
        record: Benchmark record associated with the planned step.
    """
    document = record_document(
        record, include_parity=experiment.config.schema_version == 3
    )
    document.pop("step")
    document.pop("telemetry")
    if document.get("parity") is not None:
        document["parity"] = json.dumps(document["parity"], sort_keys=True)
    return {
        "schema_version": experiment.config.schema_version,
        "experiment_id": experiment.experiment_id,
        "context_json": json.dumps(
            asdict(experiment.context), sort_keys=True, allow_nan=False
        ),
        **asdict(record.step),
        **document,
        **asdict(record.telemetry),
    }


def _summary_row(experiment: Experiment, summary: WorkerSummary) -> dict[str, object]:
    """Flatten a worker summary while retaining the context identity and statistical
    units.

    Args:
        experiment: Comparison context, frozen plan, and retained run records.
        summary: Computed metrics for one worker configuration.
    """
    document = asdict(summary)
    document.pop("elapsed")
    elapsed = summary.elapsed
    return {
        "schema_version": experiment.config.schema_version,
        "experiment_id": experiment.experiment_id,
        "context_id": experiment.context.digest,
        "context_json": json.dumps(
            asdict(experiment.context), sort_keys=True, allow_nan=False
        ),
        **baseline_document(experiment.config),
        **document,
        "elapsed_mean_seconds": elapsed.mean if elapsed else None,
        "elapsed_median_seconds": elapsed.median if elapsed else None,
        "elapsed_minimum_seconds": elapsed.minimum if elapsed else None,
        "elapsed_maximum_seconds": elapsed.maximum if elapsed else None,
        "elapsed_sample_stddev_seconds": elapsed.sample_stddev if elapsed else None,
    }


def publish_exports(
    experiment: Experiment, directory: Path
) -> None:  # Review LATER : Function doing too much, consider splitting into smaller/helper functions
    """Exclusively publish raw/summary JSON/CSV, then the final completion manifest.

    Args:
        experiment: Valid evidence; failed comparisons yield null summary metrics.
        directory: Existing exclusively owned experiment or comparison directory.

    Raises:
        BenchmarkError: Evidence is incompatible or dishonest.
        OSError: Publication failed or an existing pathname would be overwritten.
    """
    validate(experiment)
    summaries = summarize(experiment, require_complete=False)
    exports = {
        "runs.json": encode_document(experiment_document(experiment)),
        "runs.csv": _csv(
            [_run_row(experiment, record) for record in experiment.records],
            columns=[
                "schema_version",
                "experiment_id",
                "context_json",
                *(field.name for field in fields(Step)),
                *(
                    field.name
                    for field in fields(RunRecord)
                    if field.name not in ("step", "telemetry")
                    and (
                        field.name != "parity" or experiment.config.schema_version == 3
                    )
                ),
                "throughput_images_per_second",
                *(field.name for field in fields(Telemetry)),
            ],
        ),
        "workers.json": encode_document(
            {
                "schema_version": experiment.config.schema_version,
                "experiment_id": experiment.experiment_id,
                "context_id": experiment.context.digest,
                "context": asdict(experiment.context),
                "status": experiment.status,
                **baseline_document(experiment.config),
                "summaries": [asdict(summary) for summary in summaries],
                "units": {
                    "elapsed": "seconds",
                    "mean_throughput": "successful_images_per_second",
                    "cpu_mean_core_percent": "logical_core_percent",
                    "rss_peak_mib": "MiB",
                    "efficiency_percent": "percent",
                    "speedup": "ratio",
                },
            }
        ),
        "workers.csv": _csv(
            [_summary_row(experiment, summary) for summary in summaries]
        ),
    }
    for name, content in exports.items():
        publish_bytes(directory, name, content)
    publish_bytes(
        directory,
        "experiment.json",
        encode_document(
            {
                "schema_version": experiment.config.schema_version,
                "experiment_id": experiment.experiment_id,
                "status": experiment.status,
                "planned_runs": len(experiment.plan),
                "recorded_runs": len(experiment.records),
                "exports_sha256": {
                    name: hashlib.sha256(content).hexdigest()
                    for name, content in exports.items()
                },
            }
        ),
    )


def _context(value: object) -> Context:
    """Decode a comparison context and enforce the supported image transformation.

    Args:
        value: Untrusted decoded value or candidate to validate.

    Raises:
        BenchmarkError: Unsupported image transform.
    """
    data = _exact(value, {field.name for field in fields(Context)})
    transform = _exact(
        data["transform"], {field.name for field in fields(TransformConfig)}
    )
    pipeline = _string(data["pipeline"])
    if transform["output_format"] != "PNG" or pipeline not in PIPELINES:
        raise BenchmarkError("Unsupported image transform")
    limits = _exact(data["limits"], {field.name for field in fields(ResourceLimits)})
    return Context(
        _string(data["manifest_sha256"]),
        _integer(data["input_count"]),
        _integer(data["input_bytes"]),
        transform_config(
            pipeline, _integer(transform["width"]), _integer(transform["height"])
        ),
        ResourceLimits(**{key: _integer(value) for key, value in limits.items()}),
        parse_environment(data["environment"]),
        _boolean(data["tiny"]),
        _number(data["sampling_interval"]),
        pipeline=pipeline,
        execution_mode=_string(data["execution_mode"]),
        timing_policy=_string(data["timing_policy"]),
        cpu_policy=_string(data["cpu_policy"]),
        cache_policy=_string(data["cache_policy"]),
    )


def _step(value: object) -> Step:
    """Decode one planned step, preserving its retained identifier and order.

    Args:
        value: Untrusted decoded value or candidate to validate.
    """
    data = _exact(value, {field.name for field in fields(Step)})
    return Step(
        _string(data["run_id"]),
        _integer(data["workers"]),
        _boolean(data["warmup"]),
        _integer(data["repetition"]),
        _integer(data["order"]),
    )


def _output_issue(value: object) -> OutputIssue:
    """Read one indexed output issue and validate its supported code.

    Args:
        value: Untrusted decoded value or candidate to validate.
    """
    data = _exact(value, {"index", "code"})
    return OutputIssue(
        _integer(data["index"]), cast("OutputIssueCode", _string(data["code"]))
    )


def _parity(value: object) -> OutputParity:
    """Decode the coverage ledger and unexpected-output flag for one run.

    Args:
        value: Untrusted decoded value or candidate to validate.
    """
    data = _exact(value, {field.name for field in fields(OutputParity)})
    pixel_digest = data["pixels_sha256"]
    return OutputParity(
        verified=_integer(data["verified"]),
        issues=tuple(_output_issue(issue) for issue in _list(data["issues"])),
        unexpected_output=_boolean(data["unexpected_output"]),
        pixels_sha256=None if pixel_digest is None else _string(pixel_digest),
    )


def _record(value: object, *, include_parity: bool) -> RunRecord:
    """Reconstruct a versioned record and check its exported rate against its raw
    evidence.

    Args:
        value: Untrusted decoded value or candidate to validate.
        include_parity: Whether the selected version includes output parity fields.

    Returns:
        Run evidence associated with the retained context and planned step.

    Raises:
        BenchmarkError: Exported throughput contradicts raw counts/duration.
    """
    names = {field.name for field in fields(RunRecord)} | {
        "throughput_images_per_second"
    }
    if not include_parity:
        names.remove("parity")
    data = _exact(value, names)
    record = RunRecord(
        step=_step(data["step"]),
        context_id=_string(data["context_id"]),
        started_at=_string(data["started_at"]),
        ended_at=_string(data["ended_at"]),
        elapsed_seconds=None
        if data["elapsed_seconds"] is None
        else _number(data["elapsed_seconds"]),
        succeeded=None if data["succeeded"] is None else _integer(data["succeeded"]),
        failed=None if data["failed"] is None else _integer(data["failed"]),
        status=_string(data["status"]),
        error_code=None if data["error_code"] is None else _string(data["error_code"]),
        telemetry=parse_telemetry(data["telemetry"]),
        actual_workers=None
        if data["actual_workers"] is None
        else _integer(data["actual_workers"]),
        parity=None if data.get("parity") is None else _parity(data["parity"]),
    )
    expected = (
        throughput(record.succeeded, record.elapsed_seconds)
        if record.succeeded is not None
        else None
    )
    reported = data["throughput_images_per_second"]
    if (expected is None) != (reported is None) or (
        expected is not None
        and not math.isclose(expected, _number(reported), rel_tol=0, abs_tol=0)
    ):
        raise BenchmarkError("Exported throughput contradicts raw counts/duration")
    return record


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Build a JSON object while rejecting duplicate keys that would obscure its
    evidence.

    Args:
        pairs: Ordered JSON member pairs before duplicate-key validation.

    Raises:
        BenchmarkError: Duplicate JSON object field.
    """
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise BenchmarkError("Duplicate JSON object field")
        result[key] = value
    return result


def _config(value: object, version: int) -> BenchmarkSchedule:
    """Reconstruct the schedule represented by the export version and its exact fields.

    Args:
        value: Untrusted decoded value or candidate to validate.
        version: Supported schema version that determines the accepted evidence
            fields.

    Returns:
        Schedule with its versioned comparison policy.

    Raises:
        BenchmarkError: Expected explicit sequential comparison policy.
    """
    config_types: dict[int, type[BenchmarkSchedule]] = {
        1: BenchmarkConfig,
        2: CustomBenchmarkConfig,
        3: ParityBenchmarkConfig,
    }
    config_type = config_types[version]
    data = _exact(value, {field.name for field in fields(config_type)})
    default = BenchmarkConfig(
        _integer(data["repetitions"]),
        _integer(data["seed"]),
        _number(data["sampling_interval"]),
        _boolean(data["tiny"]),
    )
    if version == 1:
        return default
    counts = tuple(_integer(count) for count in _list(data["worker_counts"]))
    if config_type is ParityBenchmarkConfig:
        if data["include_sequential"] is not True:
            raise BenchmarkError("Expected explicit sequential comparison policy")
        return ParityBenchmarkConfig(
            worker_counts=counts,
            repetitions=default.repetitions,
            seed=default.seed,
            sampling_interval=default.sampling_interval,
            tiny=default.tiny,
            include_sequential=True,
        )
    return CustomBenchmarkConfig(
        worker_counts=counts,
        repetitions=default.repetitions,
        seed=default.seed,
        sampling_interval=default.sampling_interval,
        tiny=default.tiny,
    )


def read_experiment(path: Path) -> Experiment:
    """Load bounded regular-file JSON and reject mixed/inconsistent evidence.

    Args:
        path: A portable runs.json produced by this schema version.

    Returns:
        Valid immutable raw evidence; unsuccessful evidence stays unsuccessful.

    Raises:
        BenchmarkError: Malformed, excessive, incompatible or inconsistent input.
    """
    try:
        raw: object = json.loads(
            read_input(
                path.parent, path.name, ResourceLimits(max_file_bytes=4 * 1024**2)
            ),
            object_pairs_hook=_unique,
        )
        version = _integer(_object(raw)["schema_version"])
        config = _config(_object(raw)["config"], version)
        baseline = baseline_document(config)
        data = _exact(
            raw,
            {field.name for field in fields(Experiment)}
            | {"schema_version", "context_id"}
            | baseline.keys(),
        )
        if baseline and data["speedup_baseline"] != baseline["speedup_baseline"]:
            raise BenchmarkError("Comparison speedup baseline is inconsistent")
        experiment = Experiment(
            _string(data["experiment_id"]),
            _context(data["context"]),
            config,
            tuple(_step(value) for value in _list(data["plan"])),
            tuple(
                _record(value, include_parity=version == 3)
                for value in _list(data["records"])
            ),
            _string(data["status"]),
        )
        if experiment.context.digest != data["context_id"]:
            raise BenchmarkError("Comparison context digest is inconsistent")
        validate(experiment)
        return experiment
    except (
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        OSError,
        RecursionError,
    ) as error:
        raise BenchmarkError("Invalid benchmark export") from error
