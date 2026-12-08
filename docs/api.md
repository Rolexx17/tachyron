# Local HTTP API and benchmark history

The local API serves three workflows over registered datasets. Use
`/api/jobs` and `/api/benchmarks` for measured comparisons and durable benchmark
history, `/api/operations` for manual execution, calibration, or Reuse with live
telemetry, and `/api/dataset-imports` for local folder registration.
[Operational API](operational-telemetry.md) · [Dataset imports](dataset-imports.md)

Benchmark jobs use the same transform, scheduling, timing, and statistics as
`tachyron-benchmark run`. The default matrix is 1/2/4/8. Explicit bounded custom
comparisons use the same measurement procedure. [Benchmark methodology](benchmarking.md)

## Configure and run

From the repository root, register explicit dataset roots with operator-owned
environment variables. Use the tiny generated dataset in
[processing](processing.md#reproducible-example), or your own PNG/JPEG dataset.
Clients supply identifiers, never input/output paths.

Embedded applications can import `Settings` from `tachyron.settings` and pass it
to `create_app(Settings(...))`. The previous `tachyron.jobs.coordinator.Settings`
import remains compatible. Settings owns operator configuration; benchmark defaults
remain in `benchmarking.models`, and processing/import policies remain in their
respective domains. Keep defaults beside their owning domain, validate request
data at the server boundary, and treat browser bounds as user guidance. Equal
values in different policies can serve different purposes, such as a receive
inactivity deadline and a request's response timeout.

```powershell
uv sync --locked --project apps/server --no-dev --extra api
$env:TACHYRON_DATASETS = '{"example":"datasets/example"}'
$env:TACHYRON_DATA_DIR = 'results/api'
uv run --locked --project apps/server --no-dev --extra api uvicorn tachyron.api:app --host 127.0.0.1 --port 8000
```

The default history directory is `results/api`; an unset dataset registry is
empty. At most 32 identifiers matching `[a-z0-9][a-z0-9-]{0,63}` are accepted.
Each registered root is discovered once at startup, using existing file, byte,
entry and depth limits. Discovery returns manifest hash, file count and compressed
bytes; unavailable roots have `dataset_unavailable` and null metadata. Discovery
does not claim that all files decode successfully. Existing per-image safeguards
and hash revalidation still apply during execution. Restart to refresh manifests.
Output storage and registered datasets must be disjoint. Clients receive dataset
IDs and metadata. Keep the API on loopback. It trusts the local operator's OS
account and offers neither account authentication nor cross-origin sharing.

Interactive schemas are served at `/docs`, with machine-readable OpenAPI at
`/openapi.json`. The typed request forbids extra fields and coerced integer/boolean
values. Example submission, explicitly labeled as a tiny functional test:

```powershell
$body = '{"dataset_id":"example","width":4,"height":3,"tiny":true,"repetitions":1}'
$job = Invoke-RestMethod http://127.0.0.1:8000/api/jobs -Method Post -ContentType 'application/json' -Headers @{'Idempotency-Key'='example-1';'X-Tachyron-Request'='1'} -Body $body
Invoke-RestMethod "http://127.0.0.1:8000/api/jobs/$($job.id)"
Invoke-RestMethod "http://127.0.0.1:8000/api/jobs/$($job.id)/metrics"
```

The last request returns `409` until the job completes successfully. A tiny test
is not representative performance evidence. Omit `tiny` and `repetitions` for
the normal one warm-up plus five measured repetitions per configuration.
The API defaults to five measured repetitions even with `tiny: true`. The CLI's
`--tiny` option defaults to one measured repetition when `--repetitions` is omitted.

## Local request boundary

Send `X-Tachyron-Request: 1` on state-changing API requests and on operational
snapshot reads. Native local scripts may omit Origin and Fetch Metadata.
They still need a permitted Host and the header on protected routes.

Requests accept Host names `127.0.0.1`, `localhost`, and `[::1]`, with valid optional
ports. Protected browser requests need an exact allowed Origin if Origin is present
and must not declare `Sec-Fetch-Site: cross-site`. Defaults are
`http://127.0.0.1:5173`, `http://localhost:5173`,
`http://127.0.0.1:8000`, `http://127.0.0.1:4173`, and
`http://127.0.0.1:4174`. Programmatic Settings can explicitly configure allowed
hosts/origins for a trusted local deployment. Unlisted origins, malformed hosts,
missing protected-route headers and cross-site requests return sanitized `403` responses
before consuming a body. No permissive CORS response is enabled. Interactive
OpenAPI mutations also require the header, for example through its documented
request contract or a native client.

These checks mitigate browser-driven local writes and DNS rebinding. The custom
header is not a secret or authentication. Loopback access by native programs and
the local OS account remains trusted. Do not bind to a public network or treat
this boundary as authorization for remote clients. The proposed
[shared access security model](shared-access-security.md) defines what must
exist before any listener accepts other clients.

## HTTP contract

Browser folder imports are described in [dataset imports](dataset-imports.md),
including their exact multipart contract, durable catalog and recovery rules.
`GET /api/datasets` combines environment snapshots with committed managed
registrations. Imported datasets extend entries with optional display/source and
explicit-selection provenance; existing job requests still use `dataset_id`.

| Endpoint                     | Behavior                                                  |
| ---------------------------- | --------------------------------------------------------- |
| `GET /health`                | Lightweight process liveness, `{"status":"ok"}`           |
| `GET /api/datasets`          | Frozen allowlisted workload metadata and discovery errors |
| `POST /api/jobs`             | Durable bounded admission, `202`, job and `Location`      |
| `GET /api/jobs/{id}`         | State, configuration, timestamps and batch accounting     |
| `POST /api/jobs/{id}/cancel` | Cooperative request, `202`, current job snapshot          |
| `GET /api/jobs/{id}/metrics` | Complete successful evidence/statistics; otherwise `409`  |
| `GET /api/benchmarks`        | Terminal jobs and available summaries, newest first       |
| `GET /api/benchmarks/{id}`   | Terminal job and raw result, including partial evidence   |

History accepts `limit` (1–50, default 20) and `offset` (0–100000, default 0).
Invalid requests return `422`; unknown identifiers return `404`. Error bodies are
`{"detail":"stable_code"}` without reflected input, exception messages or local
paths. `429 queue_full` and `503` storage/coordinator failures include
`Retry-After: 1`. `/health` remains liveness even if job coordination is unavailable.
Malformed stored model documents return `503 history_unavailable` rather than
serving invented or inconsistent results.

Requests select an `operation` of `resize-grayscale-v1` (default),
`resize-rgb-v1`, `resize-gaussian-blur-v1`, or `resize-edge-detection-v1`,
width/height 1–4096, repetitions 5–20
(1–20 with explicit `tiny: true`), seed 0–2³²−1, and sampling interval 0.01–10 s.
The existing aggregate output-pixel limit is also enforced before admission.
Unknown operations return `422`. Job history keeps the selected `operation`, and
metrics contexts record it as `pipeline`. Jobs with different operations never
share a context ID, so their results are never compared as one experiment. For
example, `{"dataset_id":"example","operation":"resize-rgb-v1","tiny":true,"repetitions":1}`
benchmarks color-preserving output.

Set `"include_sequential": true` to run schema v3 with the same default or
custom pool sizes plus direct sequential execution. Job requests with the
option enabled retain it in history. V3 metrics identify
`speedup_baseline: "sequential"`, use worker count zero for the direct
configuration, and include each run's `parity` evidence. An output mismatch
fails the job with `output_verification_failure`. View partial verification in
`GET /api/benchmarks/{id}`. [Verification contract](benchmarking.md#sequential-comparison-v3)

Omit both options to use the legacy 1/2/4/8 schedule and unchanged v1 job and
metrics formats. An optional `worker_counts` array, such as `[1, 3, 9]`, selects
a custom schedule of 1–10 distinct integers from 1 to 16. Accepted custom requests
store the counts in ascending order and return schema v2 metrics. Static custom
schedule or workload overages return `422`. Custom schedules, Gaussian Blur,
and Edge Detection check worker capacity before beginning batches. When a queued job exceeds host capacity
at execution time, it becomes `FAILED` with `worker_capacity_unavailable` and no
batches are started. A successful request with `worker_counts: [3, 9]` returns
v2 summaries for 3 and 9 workers with `speedup` and `efficiency_percent` set to
`null`. Include `1` to measure the baseline. See [custom comparison limits](benchmarking.md#custom-worker-comparisons).

An optional `Idempotency-Key` contains 1–64 ASCII letters, digits, dots, underscores
or hyphens. The same key and normalized request return the original job, including
after restart or completion. Reusing a key for a different request returns
`409 idempotency_conflict`. Keys have no automatic expiry. Without a key each POST
is a new experiment; retrying after a lost response can submit another job.

## Scheduling, cancellation and measurements

One consumer executes one benchmark at a time. The default waiting queue holds
**two** jobs in addition to the active job. Programmatic `Settings.queue_capacity`
may select 1–16 waiting jobs; there is no unbounded executor submission queue.
Admission is serialized, queued in memory and committed to SQLite before `202`.
Failed persistence rolls back the in-memory admission. No worker pool is created
at module import or while a job waits.

The consumer is a lifespan-owned thread; CPU-intensive image work uses the existing
bounded spawn process pool. Status/history routes run in FastAPI's thread pool;
the liveness route stays asynchronous. Startup discovery completes before serving.
Batch completion notifications and SQLite writes occur **outside** the measured
batch interval. API traffic and SQLite activity can still affect machine load and
subsequent cache conditions. Use the CLI with controlled background load for formal
experiments. See [benchmark methodology](benchmarking.md) for all unchanged timing,
CPU/RSS, throughput, scaling, numerical and missing-measurement policies.

Transitions are `QUEUED -> RUNNING -> COMPLETED | FAILED | CANCELLED`, with direct
`QUEUED -> CANCELLED` when work has not started. Cancel is idempotent for terminal
jobs. Running cancellation first records `cancel_requested: true`; it does **not**
claim completion until the current pool batch drains. Cancellation is checked before
the next batch. A failed batch remains `FAILED`; completing the entire experiment
before the next cancellation boundary remains `COMPLETED`.

`completed_batches/total_batches` is progress at batch boundaries. Image counters
sum known attempts **including warm-ups and repeated images**, not distinct images.
`unknown_batches` counts retained attempts whose counts could not be established.
For custom jobs, totals reflect the admitted schedule. These counters never imply
a partial comparison is scientifically valid. A crash
can lose the in-flight batch's counts; `server_interrupted` explicitly marks this
uncertainty. Successful metrics require a fully completed experiment. Failed or
cancelled history may contain raw evidence. The v1 incomplete summaries retain
null statistics. Custom history can include successful measured rounds with no
scaling ratios. Absent evidence is null. Speedup divides mean baseline time by
mean configuration time. V1 and v2 use the one-worker pool when its baseline
is complete, and v3 uses direct sequential execution. Pool efficiency is a
percentage. Direct sequential efficiency is null. Actual worker utilization
stays null where the sampler cannot establish it.

## Storage, restart and autoreload

`history.sqlite3` stores requests, manifest identity, state, timestamps, committed
progress and terminal raw results/statistics. Job state and terminal result commit
in one transaction. Stored summaries are checked against raw evidence on read.
Each job exclusively claims an internally generated UUID directory below history.
New core artifacts live in `<history>/<job-id>/experiment/`; the core retains its
independent experiment/run identifiers and JSON/CSV artifacts. A pre-existing job
directory is rejected without importing or changing its contents. Failure recovery
reads only the current attempt's owned namespace and checks workload/configuration
identity before attaching evidence. Existing history and exports are not relocated.
History polling reads SQLite and does not depend on retained export files.

Schema v1 is a deterministic transactional upgrade from an empty v0 database,
tracked by SQLite `user_version`. Existing v1 data is preserved. Unknown/nonempty
v0 databases, incompatible schemas and future versions fail startup explicitly.
Future changes must add an ordered migration; deleting history or resetting its
version is not an upgrade strategy. No SQL migration framework or ORM is needed
for this first schema. Back up the directory while the server is stopped.

The store uses one serialized connection with
[SQLite exclusive locking](https://www.sqlite.org/pragma.html#pragma_locking_mode).
A second app using the same history fails startup before recovering live jobs.
This also prevents duplicate consumers under multiple server workers. Run one
Uvicorn worker. The existing account-wide benchmark lock additionally rejects
overlap with cooperating CLI experiments or APIs using another history directory.
External SQLite readers must wait until shutdown; use the history API while running.

FastAPI lifespan owns initialization and cleanup, following the
[lifespan contract](https://fastapi.tiangolo.com/advanced/events/). Graceful shutdown
stops admission, cancels waiting jobs, requests active cancellation, drains the
current pool, joins the consumer and closes SQLite. Shutdown task cancellation
waits for cleanup. Startup failures use the same cleanup path, including errors or
interruptions after the real consumer starts. Main-thread startup defers Ctrl+C
through thread registration. Development `--reload` uses the same lifecycle; module imports
create neither SQLite connections nor background workers. Allow shutdown to finish.
Native work has no new hard deadline or instantaneous termination guarantee.

On abrupt owner death, OS database locks are released. Next startup changes all
stored `QUEUED`/`RUNNING` jobs to `FAILED server_interrupted`, retaining their last
committed progress. It **never requeues or reruns** interrupted work and never
promotes leftover artifacts to a successful result. Completed history survives
restart. Retained files are not deleted implicitly. An abrupt OS/process kill can
leave child/native work briefly alive; stop it or let it finish before collecting
another controlled benchmark. Graceful reload/shutdown is the supported cleanup path.

## Integrating another client

Poll a benchmark using its returned job ID. Reuse the same idempotency key and
normalized body when reconciling a lost acceptance response. A new key starts
a separate attempt. Poll an operation using the returned run ID and snapshot
sequence. Operational snapshots are bounded and expire. Inspect persisted
operational receipts after eviction or restart.
[Polling and cancellation](operational-telemetry.md)

For ownership across the HTTP and execution layers, see the
[architecture map](architecture.md). Use the [quality guide](quality.md#local-commands)
for backend and integration checks.
