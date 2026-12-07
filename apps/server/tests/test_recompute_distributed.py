# Copyright (c) 2026 Hans Valerie
"""Exercise the offline verifier independently of the observation producer."""

import json
from hashlib import sha256
from pathlib import Path
from typing import cast

import pytest

from scripts.recompute_distributed import main

_WORKLOAD = "d" * 32
_RESULT_BYTES = b"synthetic committed result"
_RESULT_DIGEST = sha256(_RESULT_BYTES).hexdigest()


def _source(
    kind: str,
    authority: str,
    *,
    coverage: str | None = None,
    observed: float | None = None,
    reason: str | None = None,
) -> dict[str, object]:
    return {
        "kind": kind,
        "authority": authority,
        "status": "available" if reason is None else "unavailable",
        "freshness": "not_applicable"
        if kind != "runtime"
        else "fresh"
        if reason is None
        else "unknown",
        "observed_at_unix_seconds": observed,
        "coverage": coverage,
        "reason": reason,
    }


@pytest.fixture
def evidence() -> dict[str, object]:
    observer = "a" * 32
    return {
        "version": 1,
        "mode": "stream",
        "clock_scope": observer,
        "observed_at_unix_seconds": 100.0,
        "ledger_status": "observed",
        "ledger_age_seconds": 2.0,
        "ledger_coverage": "partial",
        "broker_status": "observed",
        "broker": {"pending": 0},
        "workers": [{"incarnation": "c" * 32}],
        "logical_backlog": {"status": "verified", "observed_at_unix_seconds": 90.0},
        "rows": [],
        "states": None,
        "attempts": None,
        "retries": None,
        "samples": [],
        "latency_intervals": [],
        "latencies": {},
        "node_resources": [],
        "provenance": {
            "schema_version": 1,
            "profile": "stream",
            "observer_scope": observer,
            "deployment_id": "b" * 32,
            "captured_at_unix_seconds": 100.0,
            "sources": {
                "configuration": _source(
                    "configuration", "operator_preview_config", coverage="configured"
                ),
                "ledger": _source(
                    "runtime",
                    "cassandra_task_ledger",
                    coverage="partial",
                    observed=98.0,
                ),
                "workers": _source(
                    "runtime",
                    "authenticated_worker_sessions",
                    coverage="bounded_sessions",
                    observed=98.0,
                ),
                "broker": _source(
                    "runtime",
                    "jetstream_consumer_and_stream",
                    coverage="transport_counters",
                    observed=99.0,
                ),
                "logical_backlog": _source(
                    "historical",
                    "paused_backlog_audit",
                    coverage="audited_watermark",
                    observed=90.0,
                ),
                "node_resources": _source(
                    "runtime", "container_cgroup_v2", reason="service_lifetime_unbound"
                ),
            },
        },
    }


def _run(
    evidence: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *arguments: str,
) -> None:
    path = tmp_path / "export.json"
    path.write_text(json.dumps(evidence), encoding="utf-8")
    monkeypatch.setattr("sys.argv", ["recompute_distributed.py", str(path), *arguments])
    main()


def _unbind_deployment(provenance: dict[str, object]) -> None:
    provenance["deployment_id"] = None
    sources = cast("dict[str, dict[str, object]]", provenance["sources"])
    for name in ("ledger", "workers", "broker"):
        sources[name].update(
            status="unavailable",
            freshness="unknown",
            coverage=None,
            observed_at_unix_seconds=None,
            reason="deployment_identity_unavailable",
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("provenance.deployment_id", None, "requires a deployment identity"),
        (
            "provenance.sources.ledger.authority",
            "container_cgroup_v2",
            "kind or authority",
        ),
        ("provenance.sources.workers.freshness", "stale", "Evidence mismatch"),
        (
            "provenance.sources.workers.observed_at_unix_seconds",
            97.0,
            "Evidence mismatch",
        ),
        (
            "provenance.sources.logical_backlog.observed_at_unix_seconds",
            91.0,
            "Evidence mismatch",
        ),
        ("provenance.sources.broker.coverage", "bounded_sessions", "Evidence mismatch"),
        ("provenance.captured_at_unix_seconds", 101.0, "Evidence mismatch"),
        ("ledger_age_seconds", 12.0, "Evidence mismatch"),
        ("workers", [], "Evidence mismatch"),
        ("broker", None, "Evidence mismatch"),
        ("logical_backlog", None, "Evidence mismatch"),
    ],
)
def test_contradictory_provenance_is_rejected_without_reference(
    evidence: dict[str, object],
    field: str,
    value: object,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    *parents, leaf = field.split(".")
    target = evidence
    for parent in parents:
        target = cast("dict[str, object]", target[parent])
    target[leaf] = value
    with pytest.raises(SystemExit) as rejected:
        _run(evidence, tmp_path, monkeypatch)
    assert rejected.value.code == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    "case", ["fresh", "stale", "unbound", "indeterminate", "legacy"]
)
def test_consistent_provenance_and_legacy_exports_are_accepted(
    evidence: dict[str, object],
    case: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    provenance = cast("dict[str, object]", evidence["provenance"])
    sources = cast("dict[str, dict[str, object]]", provenance["sources"])
    if case == "stale":
        evidence.update(
            ledger_status="stale", ledger_age_seconds=12.0, broker_status="stale"
        )
        for name in ("ledger", "workers", "broker"):
            sources[name]["freshness"] = "stale"
    elif case == "unbound":
        _unbind_deployment(provenance)
    elif case == "indeterminate":
        evidence.update(
            ledger_status="indeterminate",
            workers=[],
            broker_status="unavailable",
            broker=None,
            logical_backlog={"status": "indeterminate"},
        )
        for name, observed in (
            ("ledger", 98.0),
            ("workers", None),
            ("logical_backlog", None),
        ):
            sources[name].update(
                status="indeterminate",
                coverage=None,
                observed_at_unix_seconds=observed,
                reason="unconfirmed_read",
                freshness="not_applicable" if name == "logical_backlog" else "unknown",
            )
        sources["broker"] = _source(
            "runtime", "jetstream_consumer_and_stream", reason="observation_missing"
        )
    elif case == "legacy":
        del evidence["provenance"]
    _run(evidence, tmp_path, monkeypatch)
    assert json.loads(capsys.readouterr().out) == {
        "task_rows": 0,
        "output_rates_per_second": [],
        "verified": True,
    }


def test_cli_separates_d5_from_uncorroborated_topology(
    evidence: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    workers = cast("list[dict[str, object]]", evidence["workers"])
    workers[0]["identity"] = "worker1"
    evidence["topology"] = {
        "version": 1,
        "source": "docker_inspect",
        "status": "observed",
        "deployment_id": "b" * 32,
        "observer_scope": evidence["clock_scope"],
        "project": "fixture",
        "captured_at": 99.0,
        "evaluated_at": 100.0,
        "services": [
            {"role": role, "container": None, "status": "missing"}
            for role in (
                "worker1",
                "worker2",
                "dashboard",
                "consumer",
                "broker",
                "stream-init",
            )
        ],
        "participation": [
            {
                "worker": "worker1",
                "successful_rows": 0,
                "matching_service": "unavailable",
            }
        ],
        "resources": [],
    }
    _run(evidence, tmp_path, monkeypatch)
    output = capsys.readouterr().out
    assert '"d5_measurements_verified": true' in output
    assert '"operator_snapshot": "reference_required"' in output
    assert '"verified":' not in output


@pytest.fixture
def result_row(evidence: dict[str, object]) -> dict[str, object]:
    row: dict[str, object] = {
        "workload": _WORKLOAD,
        "ordinal": 0,
        "revision": 2,
        "attempt": 1,
        "state": "succeeded",
        "size_bytes": len(_RESULT_BYTES),
        "digest": _RESULT_DIGEST,
    }
    evidence.update(rows=[row], states={"succeeded": 1}, attempts=1, retries=0)
    return row


@pytest.mark.parametrize("profile", ["batch", "stream"])
def test_cli_verifies_saved_result_with_diagnostics_reference(
    evidence: dict[str, object],
    result_row: dict[str, object],
    profile: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    provenance = cast("dict[str, object]", evidence["provenance"])
    if profile == "batch":
        provenance["profile"] = "batch"
        evidence.update(
            mode="batch",
            ledger_coverage="bounded_roster",
            broker_status="unavailable",
            broker=None,
            logical_backlog=None,
        )
        sources = cast("dict[str, dict[str, object]]", provenance["sources"])
        sources["ledger"]["coverage"] = "bounded_roster"
        sources["broker"] = _source(
            "runtime", "jetstream_consumer_and_stream", reason="observation_missing"
        )
        sources["logical_backlog"] = _source(
            "historical", "paused_backlog_audit", reason="observation_missing"
        )
    saved = tmp_path / "operator-renamed.png"
    saved.write_bytes(_RESULT_BYTES)
    reference = tmp_path / "diagnostics.json"
    reference.write_text(json.dumps(provenance), encoding="utf-8")

    _run(evidence, tmp_path, monkeypatch, "--reference", str(reference))
    baseline = json.loads(capsys.readouterr().out)
    _run(
        evidence,
        tmp_path,
        monkeypatch,
        "--reference",
        str(reference),
        "--result",
        _WORKLOAD,
        "0",
        str(saved),
    )
    output = json.loads(capsys.readouterr().out)
    assert output.pop("result_verification") == {
        "scope": "historical",
        "saved_bytes_match": True,
        "deployment_id": "b" * 32,
        "profile": profile,
        "observer_scope": "a" * 32,
        "workload": result_row["workload"],
        "ordinal": 0,
        "revision": 2,
        "size_bytes": len(_RESULT_BYTES),
        "digest": _RESULT_DIGEST,
    }
    assert (
        output
        == baseline
        == {
            "task_rows": 1,
            "output_rates_per_second": [],
            "verified": True,
        }
    )
    assert saved.read_bytes() == _RESULT_BYTES

    reference.write_text(json.dumps({**provenance, "deployment_id": "f" * 32}))
    with pytest.raises(SystemExit) as rejected:
        _run(
            evidence,
            tmp_path,
            monkeypatch,
            "--result",
            _WORKLOAD,
            "0",
            str(saved),
            "--reference",
            str(reference),
        )
    assert rejected.value.code == 2
    error = capsys.readouterr()
    assert not error.out
    assert "does not match the supplied diagnostics reference" in error.err


def test_cli_selects_by_task_identity_when_two_tasks_have_identical_bytes(
    evidence: dict[str, object],
    result_row: dict[str, object],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    other = "e" * 32
    other_row: dict[str, object] = {**result_row, "workload": other, "revision": 3}
    evidence.update(
        rows=[result_row, other_row],
        states={"succeeded": 2},
        attempts=2,
    )
    saved = tmp_path / f"{_WORKLOAD}-0.png"
    saved.write_bytes(_RESULT_BYTES)
    _run(evidence, tmp_path, monkeypatch, "--result", other, "0", str(saved))
    verification = json.loads(capsys.readouterr().out)["result_verification"]
    assert verification["workload"] == other
    assert verification["revision"] == 3
    assert verification["saved_bytes_match"] is True


@pytest.mark.parametrize(
    ("change", "requested_ordinal", "message"),
    [
        ({"workload": "e" * 32}, "0", "exactly one exported row"),
        ({}, "1", "exactly one exported row"),
        ({}, "1000", "ordinal must be between"),
        ({"ordinal": False}, "0", "Invalid task ordinal"),
        ({"ordinal": "0"}, "0", "Invalid task ordinal"),
        ({"revision": False}, "0", "Invalid revision"),
        ({"state": "failed"}, "0", "did not succeed"),
        ({"size_bytes": True}, "0", "Invalid byte size"),
        ({"size_bytes": 0}, "0", "Invalid byte size"),
        ({"size_bytes": 32 * 1024 * 1024 + 1}, "0", "Invalid byte size"),
        ({"digest": None}, "0", "Invalid SHA-256"),
        ({"digest": "g" * 64}, "0", "Invalid SHA-256"),
    ],
)
def test_cli_rejects_unusable_exported_result_row(
    evidence: dict[str, object],
    result_row: dict[str, object],
    change: dict[str, object],
    requested_ordinal: str,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    result_row.update(change)
    evidence["states"] = {cast("str", result_row["state"]): 1}
    saved = tmp_path / "saved.png"
    saved.write_bytes(_RESULT_BYTES)
    with pytest.raises(SystemExit) as rejected:
        _run(
            evidence,
            tmp_path,
            monkeypatch,
            "--result",
            _WORKLOAD,
            requested_ordinal,
            str(saved),
        )
    assert rejected.value.code == 2
    error = capsys.readouterr()
    assert not error.out
    assert message in error.err


@pytest.mark.parametrize("state", ["succeeded", "failed"])
def test_cli_refuses_duplicate_rows_for_selected_task(
    evidence: dict[str, object],
    result_row: dict[str, object],
    state: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    duplicate: dict[str, object] = {**result_row, "state": state}
    evidence.update(
        rows=[result_row, duplicate],
        states={"succeeded": 2} if state == "succeeded" else {"succeeded": 1, state: 1},
        attempts=2,
    )
    saved = tmp_path / "saved.png"
    saved.write_bytes(_RESULT_BYTES)
    with pytest.raises(SystemExit) as rejected:
        _run(evidence, tmp_path, monkeypatch, "--result", _WORKLOAD, "0", str(saved))
    assert rejected.value.code == 2
    assert "exactly one exported row" in capsys.readouterr().err


@pytest.mark.usefixtures("result_row")
@pytest.mark.parametrize("binding", ["missing", "unbound"])
def test_cli_requires_deployment_provenance_for_saved_result(
    evidence: dict[str, object],
    binding: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if binding == "missing":
        del evidence["provenance"]
    else:
        _unbind_deployment(cast("dict[str, object]", evidence["provenance"]))
    saved = tmp_path / "saved.png"
    saved.write_bytes(_RESULT_BYTES)
    with pytest.raises(SystemExit) as rejected:
        _run(evidence, tmp_path, monkeypatch, "--result", _WORKLOAD, "0", str(saved))
    assert rejected.value.code == 2
    assert "requires deployment-bound evidence" in capsys.readouterr().err


@pytest.mark.usefixtures("result_row")
@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("missing", "could not be read"),
        ("directory", "must be a regular file"),
        ("modified", "SHA-256 does not match"),
        ("short", "size does not match"),
        ("long", "size does not match"),
    ],
)
def test_cli_refuses_unusable_saved_result_file(
    evidence: dict[str, object],
    case: str,
    message: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    saved = tmp_path / "private-result.png"
    if case == "directory":
        saved.mkdir()
    elif case == "modified":
        saved.write_bytes(b"!" + _RESULT_BYTES[1:])
    elif case == "short":
        saved.write_bytes(_RESULT_BYTES[:-1])
    elif case == "long":
        saved.write_bytes(_RESULT_BYTES + b"!")
    with pytest.raises(SystemExit) as rejected:
        _run(evidence, tmp_path, monkeypatch, "--result", _WORKLOAD, "0", str(saved))
    assert rejected.value.code == 2
    error = capsys.readouterr()
    assert not error.out
    assert message in error.err
    assert saved.name not in error.err
