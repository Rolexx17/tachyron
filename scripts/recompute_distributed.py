# Copyright (c) 2026 Hans Valerie
"""Independently verify a browser-exported Tachyron distributed evidence JSON."""

import argparse
import json
import os
import re
import stat
import sys
from collections import Counter
from hashlib import sha256
from itertools import pairwise
from math import isclose
from pathlib import Path
from typing import NotRequired, TypedDict, cast
from uuid import UUID

if __package__:
    from .verify_cassandra_evidence import verify_cassandra
    from .verify_performance_evidence import verify_performance
    from .verify_recovery_evidence import verify_recovery
    from .verify_stream_evidence import verify_stream
    from .verify_topology_evidence import verify_topology
else:
    from verify_cassandra_evidence import verify_cassandra
    from verify_performance_evidence import verify_performance
    from verify_recovery_evidence import verify_recovery
    from verify_stream_evidence import verify_stream
    from verify_topology_evidence import verify_topology

_LEDGER_STALE_SECONDS = 12
# Match the distributed transfer limit without importing runtime dependencies.
_MAX_RESULT_BYTES = 32 * 1024 * 1024
_SOURCE_IDENTITIES = {
    "configuration": ("configuration", "operator_preview_config"),
    "ledger": ("runtime", "cassandra_task_ledger"),
    "workers": ("runtime", "authenticated_worker_sessions"),
    "broker": ("runtime", "jetstream_consumer_and_stream"),
    "logical_backlog": ("historical", "paused_backlog_audit"),
    "node_resources": ("runtime", "container_cgroup_v2"),
}


class Task(TypedDict):
    state: str
    attempt: int
    workload: NotRequired[str]
    ordinal: NotRequired[int]
    revision: NotRequired[int]
    size_bytes: NotRequired[int | None]
    digest: NotRequired[str | None]


class Point(TypedDict):
    elapsed_seconds: float
    committed_successes: int | None


class Boundary(TypedDict):
    kind: str
    clock_scope: str
    started_seconds: float | None
    ended_seconds: float | None


class Gauge(TypedDict):
    boot: str
    start_ticks: int
    usage_us: int
    uptime_us: int
    container: NotRequired[str | None]


class Node(TypedDict):
    cpu_core_percent: NotRequired[float | None]
    current: NotRequired[Gauge]
    previous: NotRequired[Gauge]


class Distribution(TypedDict):
    observations: int
    samples: int
    censored: int
    p50: float | None
    p95: float | None
    p99: float | None


class Backlog(TypedDict):
    status: str
    logical_backlog: int | None
    distinct_ids: NotRequired[int]
    known_pending: NotRequired[int]
    unknown: NotRequired[int]
    conflicts: NotRequired[int]
    records: NotRequired[dict[str, str]]
    variant_counts: NotRequired[dict[str, int]]
    observed_at_unix_seconds: NotRequired[float]


class Worker(TypedDict):
    incarnation: str | None


class Provenance(TypedDict):
    deployment_id: str | None
    profile: str
    observer_scope: str
    captured_at_unix_seconds: float
    sources: dict[str, dict[str, object]]


class Evidence(TypedDict):
    version: int
    clock_scope: str
    mode: NotRequired[str]
    state: NotRequired[str]
    provenance: NotRequired[object]
    observed_at_unix_seconds: NotRequired[float]
    ledger_status: NotRequired[str]
    ledger_age_seconds: NotRequired[float | None]
    ledger_coverage: NotRequired[str]
    workers: NotRequired[list[Worker]]
    broker_status: NotRequired[str]
    broker: NotRequired[dict[str, int | None] | None]
    rows: list[Task]
    samples: list[Point]
    states: dict[str, int] | None
    attempts: int | None
    retries: int | None
    logical_backlog: Backlog | None
    latency_intervals: list[Boundary]
    latencies: dict[str, Distribution]
    node_resources: list[Node]


def _quantile(values: list[float], numerator: int, minimum: int) -> float | None:
    if len(values) < minimum:
        return None
    return values[(len(values) * numerator + 99) // 100 - 1]


def _equal(actual: object, expected: object) -> None:
    if actual != expected:
        raise ValueError(f"Evidence mismatch: {actual!r} != {expected!r}")


def _verify_backlog(backlog: Backlog | None) -> None:
    if backlog is None or "records" not in backlog:
        return
    counts = Counter(backlog["records"].values())
    _equal(len(backlog["records"]), backlog.get("distinct_ids"))
    _equal(counts["pending"], backlog.get("known_pending"))
    _equal(counts["unknown"], backlog.get("unknown"))
    variants = backlog.get("variant_counts", {})
    conflicts = sum(
        variants.get(key, 1) > 1 or state == "conflict"
        for key, state in backlog["records"].items()
    )
    _equal(conflicts, backlog.get("conflicts"))
    _equal(
        backlog["logical_backlog"],
        counts["pending"] if backlog["status"] == "verified" else None,
    )


def _verify_latencies(data: Evidence) -> None:
    for kind, reported in data["latencies"].items():
        intervals = [
            row
            for row in data["latency_intervals"]
            if row["kind"] == kind and row["clock_scope"] == data["clock_scope"]
        ]
        values = sorted(
            row["ended_seconds"] - row["started_seconds"]
            for row in intervals
            if row["started_seconds"] is not None
            and row["ended_seconds"] is not None
            and row["ended_seconds"] >= row["started_seconds"]
        )
        _equal(reported["observations"], len(intervals))
        _equal(reported["samples"], len(values))
        _equal(reported["censored"], len(intervals) - len(values))
        _equal(reported["p50"], _quantile(values, 50, 1))
        _equal(reported["p95"], _quantile(values, 95, 20))
        _equal(reported["p99"], _quantile(values, 99, 100))


def _verify_node(node: Node) -> None:
    measure = node.get("cpu_core_percent")
    if measure is None:
        return
    previous, current = node.get("previous"), node.get("current")
    if previous is None or current is None:
        raise ValueError("CPU reading is missing its raw samples")
    _equal(current["boot"], previous["boot"])
    _equal(current["start_ticks"], previous["start_ticks"])
    _equal(current.get("container"), previous.get("container"))
    used = current["usage_us"] - previous["usage_us"]
    elapsed = current["uptime_us"] - previous["uptime_us"]
    if not 0 < elapsed <= 90_000_000 or used < 0:
        raise ValueError("CPU rate crosses an invalid sampling interval")
    if not isclose(measure, used / elapsed * 100):
        raise ValueError("CPU rate differs from raw cgroup counters")


def _output_rates(samples: list[Point]) -> list[float]:
    rates: list[float] = []
    for old, new in pairwise(samples):
        elapsed = new["elapsed_seconds"] - old["elapsed_seconds"]
        a, b = old["committed_successes"], new["committed_successes"]
        if 0 < elapsed <= 5 and a is not None and b is not None and b >= a:
            rates.append((b - a) / elapsed)
    return rates


def recompute(data: Evidence) -> dict[str, object]:
    """Check exported claims using only raw rows, clocks, and counters."""
    _equal(data["version"], 1)
    rows = data.get("rows", [])
    _equal(
        data["states"], dict(Counter(row["state"] for row in rows)) if rows else None
    )
    _equal(data["attempts"], sum(row["attempt"] for row in rows) if rows else None)
    _equal(
        data["retries"],
        sum(max(0, row["attempt"] - 1) for row in rows) if rows else None,
    )
    _verify_backlog(data.get("logical_backlog"))
    _verify_latencies(data)
    for node in data["node_resources"]:
        _verify_node(node)
    return {
        "task_rows": len(rows),
        "output_rates_per_second": _output_rates(data["samples"]),
        "verified": True,
    }


def _scope_id(value: object) -> str:
    if not isinstance(value, str) or len(value) != 32 or UUID(value).hex != value:
        raise ValueError("Invalid provenance identity")
    return value


def _timestamp(value: object) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not 0 <= value < 2**53
    ):
        raise ValueError("Invalid provenance timestamp")


def _verify_source(value: object, name: str, *, bound: bool) -> None:
    if not isinstance(value, dict):
        raise TypeError("Invalid evidence source")
    source = cast("dict[str, object]", value)
    _verify_source_identity(source, name)
    _verify_source_status(source, bound=bound)
    _verify_source_sample(source)


def _verify_source_identity(source: dict[str, object], name: str) -> None:
    kind = source.get("kind")
    authority = source.get("authority")
    identity = _SOURCE_IDENTITIES.get(name)
    if not isinstance(authority, str) or (
        identity is not None and (kind, authority) != identity
    ):
        raise ValueError("Invalid evidence source kind or authority")
    if kind not in ("runtime", "configuration", "historical"):
        raise ValueError("Invalid evidence source kind")


def _verify_source_status(source: dict[str, object], *, bound: bool) -> None:
    kind, status, freshness = (
        source.get(name) for name in ("kind", "status", "freshness")
    )
    if status not in ("available", "unavailable", "indeterminate"):
        raise ValueError("Invalid evidence source status")
    allowed = ("not_applicable",)
    if kind == "runtime":
        allowed = ("fresh", "stale") if status == "available" else ("unknown",)
    if freshness not in allowed:
        raise ValueError("Invalid evidence source freshness or authority")
    if kind == "runtime" and not bound and status != "unavailable":
        raise ValueError("Runtime evidence requires a deployment identity")


def _verify_source_sample(source: dict[str, object]) -> None:
    kind, status = source["kind"], source["status"]
    observed = source["observed_at_unix_seconds"]
    if kind == "configuration" or status == "unavailable":
        _equal(observed, None)
    elif status == "available" or observed is not None:
        _timestamp(observed)
    coverage, reason = source.get("coverage"), source.get("reason")
    if status == "available":
        if not isinstance(coverage, str) or reason is not None:
            raise ValueError("Invalid available evidence metadata")
        return
    if coverage is not None or not isinstance(reason, str):
        raise ValueError("Invalid unavailable or indeterminate evidence metadata")


def _read_provenance(value: object) -> Provenance:
    if not isinstance(value, dict):
        raise TypeError("Missing or malformed evidence provenance")
    data = cast("dict[str, object]", value)
    version = data.get("schema_version")
    if not isinstance(version, int) or isinstance(version, bool) or version != 1:
        raise ValueError("Unsupported evidence provenance version")
    profile = data.get("profile")
    if not isinstance(profile, str) or profile not in ("batch", "stream"):
        raise ValueError("Invalid evidence profile")
    _timestamp(data.get("captured_at_unix_seconds"))
    raw_sources = data.get("sources")
    if not isinstance(raw_sources, dict):
        raise TypeError("Missing evidence sources")
    sources = cast("dict[str, object]", raw_sources)
    if not _SOURCE_IDENTITIES.keys() <= sources.keys():
        raise ValueError("Missing evidence sources")
    deployment = data["deployment_id"]
    if deployment is not None:
        _scope_id(deployment)
    _scope_id(data.get("observer_scope"))
    for name, source in sources.items():
        _verify_source(source, name, bound=deployment is not None)
    provenance = cast("Provenance", data)
    _check_source_state(
        provenance["sources"]["configuration"],
        "available",
        "not_applicable",
        "configured",
        None,
    )
    _check_source_state(
        provenance["sources"]["node_resources"],
        "unavailable",
        "unknown",
        None,
        "service_lifetime_unbound",
    )
    return provenance


def _check_source_state(
    source: dict[str, object],
    status: str,
    freshness: str,
    coverage: str | None,
    reason: str | None,
) -> None:
    _equal(
        tuple(
            source.get(field) for field in ("status", "freshness", "coverage", "reason")
        ),
        (status, freshness, coverage, reason),
    )


def _match_runtime(
    source: dict[str, object],
    observation_status: str | None,
    coverage: str,
    *,
    observed: bool,
    bound: bool,
) -> None:
    if not bound:
        _check_source_state(
            source, "unavailable", "unknown", None, "deployment_identity_unavailable"
        )
    elif observation_status == "indeterminate":
        _check_source_state(
            source, "indeterminate", "unknown", None, "unconfirmed_read"
        )
        _equal(source["observed_at_unix_seconds"] is not None, observed)
    elif not observed:
        _check_source_state(
            source, "unavailable", "unknown", None, "observation_missing"
        )
    else:
        freshness = "stale" if observation_status == "stale" else "fresh"
        _check_source_state(source, "available", freshness, coverage, None)


def _match_audit(source: dict[str, object], backlog: Backlog | None) -> None:
    audit_status = None if backlog is None else backlog["status"]
    captured = None if backlog is None else backlog.get("observed_at_unix_seconds")
    if audit_status in ("verified", "partial"):
        _timestamp(captured)
        coverage = "audited_watermark" if audit_status == "verified" else "partial"
        _check_source_state(source, "available", "not_applicable", coverage, None)
    elif audit_status == "indeterminate":
        _check_source_state(
            source, "indeterminate", "not_applicable", None, "unconfirmed_read"
        )
    else:
        _equal(audit_status in (None, "running"), True)
        _check_source_state(
            source, "unavailable", "not_applicable", None, "observation_missing"
        )
    if audit_status not in ("verified", "partial"):
        _equal(captured, None)
    _equal(source["observed_at_unix_seconds"], captured)


def _ledger_observed(evidence: Evidence) -> bool:
    status = evidence.get("ledger_status")
    if status not in ("observed", "stale", "indeterminate", "unavailable"):
        raise ValueError("Invalid D5 ledger status")
    age = evidence.get("ledger_age_seconds")
    if age is not None:
        _timestamp(age)
    if status == "indeterminate":
        return age is not None
    if age is None:
        _equal(status, "unavailable")
    else:
        expected = (
            "stale"
            if age >= _LEDGER_STALE_SECONDS or evidence.get("state") == "unavailable"
            else "observed"
        )
        _equal(status, expected)
    return age is not None


def _match_observations(provenance: Provenance, evidence: Evidence) -> None:
    """Check claims with a corresponding observation in this D5 export."""
    sources = provenance["sources"]
    bound = provenance["deployment_id"] is not None
    _equal(
        provenance["captured_at_unix_seconds"], evidence.get("observed_at_unix_seconds")
    )
    ledger_status = evidence.get("ledger_status")
    ledger_observed = _ledger_observed(evidence)
    coverage = "partial" if provenance["profile"] == "stream" else "bounded_roster"
    _equal(evidence.get("ledger_coverage"), coverage)
    workers = evidence.get("workers")
    if not isinstance(workers, list):
        raise TypeError("Invalid D5 worker observations")
    workers_observed = any(worker["incarnation"] is not None for worker in workers)
    _match_runtime(
        sources["ledger"],
        ledger_status,
        coverage,
        observed=ledger_observed,
        bound=bound,
    )
    _match_runtime(
        sources["workers"],
        ledger_status,
        "bounded_sessions",
        observed=workers_observed,
        bound=bound,
    )
    if workers_observed:
        _equal(ledger_observed, True)
        _equal(
            sources["workers"]["observed_at_unix_seconds"],
            sources["ledger"]["observed_at_unix_seconds"],
        )
    broker_status = evidence.get("broker_status")
    _equal(broker_status in ("observed", "stale", "unavailable"), True)
    broker = evidence.get("broker")
    if broker is not None and not isinstance(broker, dict):
        raise TypeError("Invalid D5 broker observation")
    broker_observed = broker is not None
    _equal(broker_observed, broker_status != "unavailable")
    if provenance["profile"] == "batch":
        _equal((broker_observed, evidence.get("logical_backlog")), (False, None))
    _match_runtime(
        sources["broker"],
        broker_status,
        "transport_counters",
        observed=broker_observed,
        bound=bound,
    )
    _match_audit(sources["logical_backlog"], evidence.get("logical_backlog"))


def _scope(provenance: Provenance) -> tuple[str | None, str, str]:
    return (
        provenance["deployment_id"],
        provenance["profile"],
        provenance["observer_scope"],
    )


def _verify_scope(evidence: Evidence, reference: Path | None) -> Provenance | None:
    if "provenance" not in evidence and reference is None:
        return None
    provenance = _read_provenance(evidence.get("provenance"))
    deployment, profile, observer = _scope(provenance)
    _equal((profile, observer), (evidence.get("mode"), evidence["clock_scope"]))
    _match_observations(provenance, evidence)
    if reference is not None:
        with reference.open("rb") as stream:
            raw = stream.read(262145)
        if len(raw) > 262144:
            raise ValueError("Diagnostics reference exceeds its byte limit")
        other = _read_provenance(json.loads(raw))
        if deployment is None or _scope(other) != _scope(provenance):
            raise ValueError(
                "Evidence scope does not match the supplied diagnostics reference"
            )
    return provenance


def _verify_result_file(path: Path, size: int, digest: str) -> None:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise ValueError("Saved result must be a regular file")
        with os.fdopen(os.open(path, flags), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("Saved result must be a regular file")
            if info.st_size != size:
                raise ValueError("Saved result size does not match the exported task")
            data = stream.read(size + 1)
    except OSError as error:
        raise ValueError("Saved result file could not be read") from error
    if len(data) != size:
        raise ValueError("Saved result size does not match the exported task")
    if sha256(data).hexdigest() != digest:
        raise ValueError("Saved result SHA-256 does not match the exported task")


def _verify_saved_result(
    evidence: Evidence, provenance: Provenance | None, selection: list[str]
) -> dict[str, object]:
    if provenance is None or provenance["deployment_id"] is None:
        raise ValueError("Saved result verification requires deployment-bound evidence")
    if type(evidence["version"]) is not int:
        raise ValueError("Invalid evidence version for saved result verification")
    workload, ordinal_text, filename = selection
    workload = UUID(workload).hex
    ordinal = int(ordinal_text)
    if not 0 <= ordinal < 1000:
        raise ValueError("Result ordinal must be between 0 and 999")
    workload_rows = [row for row in evidence["rows"] if row.get("workload") == workload]
    if any(type(row.get("ordinal")) is not int for row in workload_rows):
        raise ValueError("Invalid task ordinal in the exported workload")
    matches = [row for row in workload_rows if row.get("ordinal") == ordinal]
    if len(matches) != 1:
        raise ValueError("Expected exactly one exported row for the requested task")
    row = matches[0]
    if row["state"] != "succeeded":
        raise ValueError("The requested task did not succeed in the export")
    revision = row.get("revision")
    if type(revision) is not int or not 1 <= revision <= 2**53 - 1:
        raise ValueError("Invalid revision in the exported result row")
    size = row.get("size_bytes")
    if type(size) is not int or not 1 <= size <= _MAX_RESULT_BYTES:
        raise ValueError("Invalid byte size in the exported result row")
    digest = row.get("digest")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise ValueError("Invalid SHA-256 in the exported result row")
    _verify_result_file(Path(filename), size, digest)
    return {
        "scope": "historical",
        "saved_bytes_match": True,
        "deployment_id": provenance["deployment_id"],
        "profile": provenance["profile"],
        "observer_scope": provenance["observer_scope"],
        "workload": workload,
        "ordinal": ordinal,
        "revision": revision,
        "size_bytes": size,
        "digest": digest,
    }


def main() -> None:
    """Print a reproducible verification result for one evidence export."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument(
        "--result",
        nargs=3,
        metavar=("WORKLOAD", "ORDINAL", "FILE"),
        help="check a saved result against the selected successful task row",
    )
    parser.add_argument(
        "--reference", type=Path, help="compare identity with saved diagnostics"
    )
    parser.add_argument(
        "--topology-snapshot",
        type=Path,
        help="compare topology with the retained operator snapshot",
    )
    parser.add_argument(
        "--recovery-reference",
        type=Path,
        help="compare with saved independent serial and RPC observations",
    )
    parser.add_argument(
        "--previous-recovery",
        type=Path,
        help="join an earlier observer export by task revision",
    )
    parser.add_argument(
        "--stream-reference",
        type=Path,
        help="compare independent broker, ingress and serial observations",
    )
    parser.add_argument(
        "--cassandra-snapshot",
        type=Path,
        help="compare the bounded operator Cassandra capture",
    )
    parser.add_argument(
        "--cassandra-history-directory",
        type=Path,
        help="check historical artifact digests and exact-key placement",
    )
    parser.add_argument(
        "--performance-artifacts", type=Path, help="check raw matched trial file hashes"
    )
    parser.add_argument(
        "--performance-view", type=Path, help="compare a saved dashboard projection"
    )
    args = parser.parse_args()
    try:
        with args.evidence.open(encoding="utf-8-sig") as evidence:
            parsed: object = json.load(evidence)
        if not isinstance(parsed, dict):
            raise TypeError("Evidence must be a JSON object")
        raw = cast("Evidence", parsed)
        provenance = _verify_scope(raw, args.reference)
        result = recompute(raw)
        topology = verify_topology(raw, args.topology_snapshot)
        recovery = verify_recovery(raw, args.recovery_reference, args.previous_recovery)
        stream = verify_stream(raw, args.stream_reference)
        cassandra = verify_cassandra(
            raw, args.cassandra_snapshot, args.cassandra_history_directory
        )
        performance = verify_performance(
            cast("dict[str, object]", parsed),
            args.performance_artifacts,
            args.performance_view,
        )
        if any(
            section is not None
            for section in (topology, recovery, stream, cassandra, performance)
        ):
            result["d5_measurements_verified"] = result.pop("verified")
        if topology is not None:
            result["topology_verification"] = topology
        if recovery is not None:
            result["recovery_verification"] = recovery
        if stream is not None:
            result["stream_verification"] = stream
        if cassandra is not None:
            result["cassandra_verification"] = cassandra
        if performance is not None:
            result["matched_performance_verification"] = performance
        selection = cast("list[str] | None", args.result)
        if selection is not None:
            result["result_verification"] = _verify_saved_result(
                raw, provenance, selection
            )
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.error(str(error))
    sys.stdout.write(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
