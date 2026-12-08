# Bounded retention for distributed telemetry

**Status: proposed.** This document defines what the distributed observer should
retain across process restarts, for how long, and within which storage bounds.
It changes no code. Increments that implement and demonstrate it come later,
under separate review.

## Current behavior

The distributed observer keeps bounded, process-scoped windows in memory:

| Window                                        | Bound                           | Lost on restart         |
| --------------------------------------------- | ------------------------------- | ----------------------- |
| Counter samples (`samples`)                   | 60, at most one per second      | Yes                     |
| Worker session samples                        | 60, paired with counter samples | Yes                     |
| Confirmed ledger transitions                  | 256, with an omitted count      | Yes                     |
| Stale-owner upload refusals                   | 48, with an omitted count       | Yes                     |
| Dispatch releases                             | 256                             | Yes                     |
| Latency intervals                             | 256                             | Yes                     |
| Stream offers and deliveries (`StreamWindow`) | 128 records                     | Yes                     |
| Ledger rows and result references             | Current workload                | Rebuilt from the ledger |

Each window belongs to one observer clock scope, a random `boot` identifier per
process. Elapsed offsets are monotonic only within that scope, and UTC labels
carry wall-clock uncertainty ([evidence contract](distributed-evidence.md)).
Operators can export the current windows. Optional Prometheus scraping exposes
instantaneous gauges only. Neither provides application-managed history.

## Goals and non-goals

- Keep a bounded, durable, operator-owned timeline per deployment that survives
  observer restarts and states its own gaps.
- Preserve deployment identity, observer scope and clock semantics exactly as the
  live evidence contract defines them.
- Never let retention block observation, change ledger ownership or promote
  historical data to a current observation.
- Not a replacement for Cassandra, JetStream or result storage: authoritative
  state stays there. Not a metrics database: dashboard and vendor choice stay
  separate.

## Retained signals

| Signal                                  | Retained form                                                                   | Why it is the minimum useful                                                             |
| --------------------------------------- | ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Counter samples                         | Last sample in each 10-second bucket of the scope                               | Counters are cumulative, so bucket boundaries keep exact deltas for throughput over time |
| Source status changes                   | One record per change of ledger, worker, broker or backlog status and freshness | Shows when each source was unavailable, stale or indeterminate                           |
| Worker summaries                        | Per worker every 10 seconds: status, busy, contact age, RSS, CPU, capacity      | Participation and resource history without raw RPC samples                               |
| Confirmed ledger transitions            | Every transition                                                                | Ownership, retry and commit history for recovery analysis                                |
| Stale-owner upload refusals             | Every refusal                                                                   | Fencing evidence                                                                         |
| Dispatch releases and run-state changes | Every event                                                                     | Bounds of each workload run                                                              |
| Latency distributions                   | Per-scope summary each minute (count, quantiles)                                | Latency trend without per-task intervals                                                 |
| Stream offers, deliveries and audits    | Counts each 10 seconds, plus each completed backlog audit summary               | Delivery and backlog history at the existing coverage                                    |
| Scope and gap markers                   | See below                                                                       | Makes every missing interval explicit                                                    |

Not retained: full ledger row snapshots, result bytes or paths, raw RPC and
execution samples, backlog inventories, request bodies, credentials and token
digests. The first two are authoritative elsewhere. The rest is too large or
sensitive for the benefit it would add.

## Records and identity

The store lives under the API service's existing writable `dashboard-data`
volume, in an operator-owned directory with owner-only permissions. Each store
belongs to exactly one deployment.

- A manifest binds the store to `deployment_id`, profile, enrolled workers, the
  observer configuration fingerprint and the record schema version. The observer
  refuses to append to a store whose binding differs and reports retention as
  `unavailable` with reason `foreign_store`. It never adopts or rewrites it.
- Every record carries `schema_version`, a store-wide monotonically increasing
  `sequence`, `type`, `clock_scope`, `elapsed_seconds` within that scope and
  `observed_at_unix_seconds`.
- Records use the existing field names and meanings. A transition keeps `boot`,
  `previous_owner_boot` and `owner_boot` distinct from the enclosing observer
  `clock_scope`.

## Clock semantics across restart

- Each observer start appends `scope_started` with the new `clock_scope`, the
  previous scope and the last sequence it ended at, if known.
- A clean shutdown appends `scope_ended`. Without one, the previous scope is
  marked `ended_unconfirmed` when the next scope starts.
- Durations are computed only within one scope. Between scopes the store records
  a gap with UTC bounds labeled as wall-clock estimates. Readers must not
  subtract elapsed offsets across scopes, matching the live contract.
- Confirmed revisions are ordered by workload, ordinal and revision, not by time.

## Recording what was unavailable or dropped

- **Observer not running**: the gap between scopes, as above.
- **Source unavailable or stale**: status change records with the existing
  `Source` status, freshness, coverage and reason values.
- **Write backpressure**: observation hands records to a bounded writer queue and
  never blocks. When the queue is full, the observer counts drops per record type
  and writes a `dropped` record with the counts and the affected scope range at
  the next successful write.
- **Storage failure** (full disk, permission or I/O error): retention becomes
  `unavailable` in diagnostics with a stable reason. The observer keeps working
  in memory. The next successful write records the failure interval.
- **Downsampling**: the manifest states each signal's cadence, so missing
  intermediate samples are a documented property, not a gap.
- **Deletion**: every deletion is recorded (see below).

## Retention policy and storage bounds

| Parameter                                     | Default            | Allowed range |
| --------------------------------------------- | ------------------ | ------------- |
| Maximum age                                   | 14 days            | 1–90 days     |
| Maximum total size (compressed, all segments) | 128 MiB            | 16 MiB–1 GiB  |
| Segment size before sealing                   | 4 MiB uncompressed | Fixed         |
| Writer queue                                  | 4,096 records      | Fixed         |

- Records append to an open JSON Lines segment. A full segment is sealed:
  compressed with gzip, its SHA-256 recorded in the manifest, and the next
  segment's first record names the previous segment digest. The chain detects
  accidental damage. Like other saved files, it does not authenticate them.
- Deletion removes whole sealed segments, oldest first, when either bound is
  exceeded. The open segment is never deleted. The manifest records the deleted
  sequence range, reason (`age`, `size` or `operator`) and time.
- Operators can delete a deployment's history only through a local command on
  the host, never over HTTP.

Sizing basis, measured by serializing the current dataclasses: one day of
10-second counter samples is about 3.0 MB raw and 0.31 MB compressed, and
transitions for 10,000 tasks are about 12.2 MB raw and 0.68 MB compressed.
Worker summaries will be measured in the demonstration. For example, 100,000
tasks per day fit the 14-day default under 128 MiB with room for worker data.
The size bound applies regardless of the estimate.

## Reading retained history

- A new operator-authorized, read-only route exports a bounded, versioned range
  by sequence. Every record is labeled `historical` and never enters live
  summaries, diagnostics or `/metrics`.
- The existing verifier can be extended to check manifest binding, sequence
  continuity, the segment digest chain and recorded gaps.
- Existing exports, routes and schemas stay unchanged.

## Demonstration plan

The implementation increment must report, on a bounded workload:

1. **Retention**: run a batch of at least 1,000 tasks and a short stream run with
   two workers. Show the expected signals, scope markers and sequence continuity.
2. **Restart**: restart the observer during the batch. Show a new scope, a
   recorded gap, and no cross-scope durations.
3. **Deletion**: rerun with small bounds (for example 16 MiB and a short maximum
   age, or a test clock). Show oldest-first deletion of sealed segments and the
   recorded deletion ranges.
4. **Failure**: inject a full writer queue and an unwritable directory. Show
   drop counts, the `unavailable` status and an unchanged live dashboard.
5. **Overhead**, with and without retention on the same workload:
   - bytes written and final store size;
   - writer CPU time;
   - API process RSS difference;
   - p95 append latency;
   - any change in task throughput.

## Implementation increments

1. Store, manifest, segments, bounds and deletion as a standalone module with
   unit tests, including restart, foreign stores and failure cases.
2. Observer integration behind an explicit configuration field, disabled by
   default, plus retention status in diagnostics.
3. Read-only historical export and verifier support.
4. The demonstration above, with reported overhead.

## Open decisions

- Default maximum age and size.
- Whether retention should become enabled by default once the overhead is
  measured.
- Whether worker summaries should use a 30-second cadence to save space.
