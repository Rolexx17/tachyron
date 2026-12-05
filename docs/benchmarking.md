# Benchmark methodology and export contract

Tachyron compares real executions of one immutable image manifest and transform
using 1, 2, 4, and 8 spawn workers by default. These measurements describe this workload on
this machine. A tiny generated workload is a functional test, not representative
performance evidence. More workers need not be faster.

## Timing and experiment schedule

Benchmark v1 and v2 use **one worker in a process pool** as their baseline
when that count is present. [Sequential comparison v3](#sequential-comparison-v3)
uses direct sequential execution as its baseline.
`time.perf_counter()` brackets each complete processing call, using `run_parallel()` for a pool or
`run_sequential()` for direct execution. Both include validation, output directory
creation, reads, decoding, orientation, compositing, resizing, grayscale conversion,
PNG writes, and per-batch report writing. Pool timing also includes startup, shutdown
and worker temporary-file cleanup. Discovery, experiment planning,
provenance, monitor setup/teardown, benchmark export and image retention cleanup
are outside the timed boundary. Sampling itself overlaps execution and adds
overhead; the parent process CPU measurement includes that overhead.

Each configuration gets exactly one recorded warm-up followed by five measured
repetitions by default. All warm-ups precede measurements. A deterministic seeded
permutation orders the declared configurations separately in every round, sorting
SHA-256 digests of `seed:round:workers`; actual execution order is exported.
Warm-ups never enter statistics. Production repeat
counts are 5–20. An explicit `--tiny` test workload permits one measured repetition
per configuration; it is labeled in every export and has no sample standard
deviation. It changes no image correctness checks or worker policies.

The runner neither flushes OS caches nor claims cold-cache measurements. Warm-ups,
interleaving and a fixed manifest cannot remove cache, disk, thermal, background
load, affinity or scheduler effects. Use an otherwise idle machine. A cooperative
OS file lock coordinates participating benchmark, operational, and import work
within the same OS account and local temporary directory. The standalone
processing CLI and unrelated programs run independently. The OS releases the
lock on process exit. The retained lock file gives every participant the same
file identity to lock.

## Custom worker comparisons

Give `--worker-counts 1 3 5 9` to the CLI, or set the optional `worker_counts`
array on a job request. Counts may be odd or exceed 8. Use 1–10 distinct integers
from 1 to 16. The schedule orders counts numerically and runs at most 120 batches
and 1,024 requested process starts, including warm-ups. Custom work also has
cumulative limits of 120,000 image attempts and 8 billion output pixels. Existing
per-batch dataset and output bounds still apply.

Custom comparisons check available CPU capacity and estimated memory headroom
before starting any pool. The largest sampled source dimensions, largest input file,
and output transform inform the estimate. Incomplete input profiling uses the
configured maximum image size as a conservative bound. Capacity can change during
execution and the estimate reserves no memory. The requested schedule is rejected
as a whole if it exceeds capacity. The fixed default schedule keeps its existing
admission policy.

Include worker count `1` to measure the process-pool baseline. A schedule such
as `--worker-counts 3 9` is valid when admitted. It reports elapsed time,
throughput and available resource measurements for 3 and 9 workers. Speedup and
efficiency export as JSON `null` and empty CSV cells without a complete
one-worker baseline. No other worker count supplies those metrics. A partial custom
comparison retains statistics from successful measured rounds, with partial labels
and no scaling ratios. Benchmark controls and artifacts report requested counts;
the existing sampler does not establish how many workers executed tasks.

## Sequential comparison v3

Use `tachyron-benchmark run --include-sequential`, set
`"include_sequential": true` in a benchmark job, or select **Compare with
sequential execution and verify outputs** in Benchmark settings. Set optional
worker counts as usual. The default pool matrix is 1/2/4/8. The direct
configuration has `workers: 0` in artifacts and runs on the calling process
through `run_sequential`. It uses the same manifest, transform, output layout
and processing safeguards as the spawned pools. The custom comparison
admission policy applies, with the sequential batches included in schedule,
image-attempt and output-pixel limits. Only pool batches start worker processes.

The sequential warm-up runs first and establishes an ordered reference of
decoded 8-bit grayscale pixels at the requested dimensions. Other warm-ups
and measured rounds use the seeded ordering. Each complete batch is checked
after its processing timer and resource sampler stop. Verification checks the
expected filename mapping, PNG mode and dimensions, decoded pixels, failed
input results, missing results or files, and unexpected PNG outputs. PNG
compression and metadata are outside decoded-pixel equality. A successful
check covers every manifest entry. The sequential warm-up establishes the
reference and later batches compare against it, including later sequential
repetitions.

Each v3 `runs.json` record and standalone batch record includes a `parity`
field. Null means verification evidence is unavailable. Otherwise
`verified` counts reference outputs checked or outputs matching the reference.
`issues` identifies nonverified entries by zero-based manifest index, with
`missing_result`, `missing_output`, `invalid_output`, `pixel_mismatch`,
or `image_failure`. Use each batch's `run.json` and the ordered manifest
for paths. `unexpected_output` reports extra output or invalid coverage.
Each output is read under a bound derived from its transform, about 16 MiB for a
4096×4096 grayscale PNG and 48 MiB for RGB, rather than the 32 MiB compressed
input cap, so valid large RGB outputs verify.
For a fully verified batch, `pixels_sha256` hashes the concatenated
lowercase SHA-256 hex digests of decoded pixel bytes in manifest order.
Encoding details are excluded. Inspection checks reported coverage and
digests for consistency using retained evidence. Successful PNGs are removed
after verification. Failed batches retain their outputs and end the experiment
with no speedup ratios. Verification compares against the on-host sequential
implementation, so it does not establish independent correctness of shared
Pillow code or cross-version pixel equivalence.

V3 reports `speedup_baseline: "sequential"` in the comparison outputs.
Speedup is the mean measured sequential time divided by the mean measured
configuration time. Sequential speedup is 1× and its efficiency is unavailable.
Pooled efficiency remains speedup divided by the requested worker count.
Verification adds untimed workflow cost and reads outputs between repetitions,
which can affect the OS cache. The recorded processing time includes the same
start-to-finish batch boundary for both execution modes. Corresponding v1/v2
exports and saved jobs retain their original shapes and interpretation.

```powershell
uv run --locked --project apps/server --no-dev tachyron-benchmark run datasets/example --include-sequential --worker-counts 1 2 --tiny --output results/verified-example
```

## CPU and memory observations

Only `psutil` is added for portable resource observations; its typing stubs are a
development dependency. The sampler uses a dedicated thread and nonblocking CPU
counter reads. It observes the benchmark parent and newly discovered descendants,
excluding descendants already present when that run's sampler starts. Use a
dedicated process for the Python runner so unrelated new children do not pollute
this scope. Descendants may include multiprocessing support processes. Therefore
requested pool size is recorded, but actual worker count is null: observing child
processes cannot establish how many workers performed tasks.

CPU is **logical-core-equivalent percent**: 100% means one fully occupied logical
CPU; multicore observations can exceed 100%. For each stable observed process set,
sum user/system CPU-time deltas and divide by the wall interval. First observations
prime counters. Births, exits, PID reuse or inaccessible counters invalidate that
CPU interval rather than fabricate zero for missing activity. The reported mean
is weighted by valid interval duration, with valid sample count and observed
seconds. CPU from processes which start and exit between polls is unobserved.
Worker-summary CPU means weight those same available intervals across measured
repetitions. Summary RSS is the maximum observed measured-run peak; availability
counts disclose how many repetitions contributed resource observations.

Memory is the maximum sampled sum of process-tree RSS divided by 1,048,576
bytes, in MiB. Shared pages can be counted repeatedly; RSS is neither unique
physical occupancy nor a memory quota. Sampling can miss short peaks. An
incomplete memory snapshot is unavailable, not a partial-tree total labeled as a
complete one. Missing metrics are JSON null / CSV empty cells; genuine observed
zero remains numeric zero.

The default interval is 0.1 seconds (permitted range 0.01–10). Observations carry
monotonic timestamps, and only observations inside the timed execution contribute
to its summary. Sampling storage is capped at 10,000 observations per run; the
export explicitly reports truncation. Thread/setup/read failures leave resource
metrics unavailable with a sanitized reason. Monitoring availability does not
invent or invalidate otherwise real elapsed time and image counts.

## Failures, ownership and bounded storage

One invocation exclusively creates a new experiment directory outside the dataset.
Existing directories and exports are never overwritten. Every run gets a unique
directory. Completed raw records are published independently before proceeding.
Successful runs delete only their known generated PNG outputs after timing;
their batch reports remain. Unknown files and failed/interrupted batch outputs
are retained. No recursive deletion or automatic history pruning occurs. Repeat
and dataset/output limits bound retained records, and at most one failed batch is
retained because the experiment stops at its first unsuccessful run.

Any image failure, catastrophic executor error, interruption, invalid timing,
provenance change or cleanup failure stops the experiment. Completed raw evidence
is retained. The whole comparison is incomplete; no successful subset is silently
presented as a complete experiment. Catastrophic exceptions and interrupts retain
their Python exception semantics after best-effort failure export. A missing final
experiment manifest means publication did not complete. Already-running native
operations still follow the worker runner's wait-and-drain limitation.

## Statistics and provenance

For a complete compatible experiment, each worker summary contains measured count,
mean, median, minimum, maximum, sample standard deviation (`ddof=1`, null for a
single observation), and arithmetic mean of per-run throughput. Each throughput
is successful images divided by its elapsed seconds. Speedup divides the mean
baseline duration by the mean configuration duration. A complete v1 or v2 baseline
is the one-worker pool and has 1.0× speedup and 100% efficiency. The complete v3
baseline is direct sequential execution and has 1.0× speedup with efficiency
unavailable. For pools, efficiency is speedup divided by the requested worker
count, expressed as a percentage. Invalid/nonfinite durations and undefined
ratios remain unavailable or fail validation.

Exports carry a schema version, experiment/run IDs, fixed context digest, manifest
digest/count/bytes, transform and resource policy, timing/CPU/cache policies,
warm-up flag, repetition index, execution order, UTC timestamps, status/counts,
elapsed/throughput, sampling availability, and units. Context includes Python,
Pillow, psutil and Tachyron versions; source hash; Git commit/dirty state when
reliably associated with the loaded source; OS, CPU description/counts/affinity,
memory and a hashed host identity. Installed wheels report their loaded source
hash and do not borrow a Git commit from the caller's current directory.

Raw JSON and CSV preserve each run, including warm-ups. Summary JSON and CSV derive
from those same records. JSON is authoritative for round trips; CSV includes
portable context metadata. Re-comparison validates schema, context identity,
record identities, planned order, accounting and completeness before aggregation.
Mixed manifests, transforms, environments, modes or test/production policies are
rejected. Portable exports omit absolute input/output paths and hostnames. Schema
validation checks consistency, not the authenticity of third-party measurements.

## CLI and Python usage

The [standalone CLI install](../README.md#cli-users) includes `tachyron-benchmark`
and resolves dependencies within the package’s declared ranges. For reproducible
comparisons, check out the same Tachyron commit, use the same Python version, and
run the locked commands from the checkout root. `--locked` uses
`apps/server/uv.lock` and fails if the lock needs updating.

Generate the tiny dataset from the [processing example](processing.md#reproducible-example).
Its `results/` parent must exist. Each invocation requires a fresh output directory:

```powershell
uv sync --locked --project apps/server --no-dev
uv run --locked --project apps/server --no-dev tachyron-benchmark run datasets/example --output results/benchmark --width 4 --height 3
uv run --locked --project apps/server --no-dev tachyron-benchmark compare results/benchmark/runs.json --output results/recomputed
uv run --locked --project apps/server --no-dev tachyron-benchmark run datasets/example --output results/tiny-benchmark --width 4 --height 3 --tiny
uv run --locked --project apps/server --no-dev tachyron-benchmark run datasets/example --output results/custom-benchmark --tiny --worker-counts 1 3 9
uv run --locked --project apps/server --no-dev tachyron-benchmark run datasets/example --output results/rgb-benchmark --width 4 --height 3 --tiny --operation resize-rgb-v1
```

`--operation` selects the [image pipeline](processing.md#image-contract); the
default is `resize-grayscale-v1`. The context records it as `pipeline`, so runs
with different operations have different context IDs and are never summarized as
one scaling experiment. Sequential parity checks decoded pixels in the pipeline's
output mode.

The default run uses four warm-ups plus twenty measured executions. The fixed
`--tiny` example uses four warm-ups plus four measured executions. The custom
example requires capacity for nine workers and runs six batches. Both tiny runs
label their evidence `tiny`.
`--repetitions`, `--seed`, and `--sampling-interval` override their validated
defaults. All commands emit JSON on stdout. Exit codes are 0 for a complete
comparison, 1 for image failures, 2 for invalid setup/comparison or catastrophic
execution/export failure, and 130 for interruption. Error messages omit local
paths and exception details. `compare` accepts one complete `runs.json`, validates
it, and recomputes all statistics; it never joins unrelated experiments or trusts
precomputed summary values. A failed comparison creates no output directory.

The base package declares Pillow and psutil as dependencies. The benchmark CLI
runs without the API extra, server, or frontend.

```python
from pathlib import Path

from tachyron.benchmarking.models import BenchmarkConfig
from tachyron.benchmarking.runner import run_experiment
from tachyron.processing import TransformConfig, build_manifest

if __name__ == "__main__":
    experiment = run_experiment(
        build_manifest(Path("datasets/example")),
        Path("results/python-benchmark"),
        TransformConfig(4, 3),
        BenchmarkConfig(),
    )
    assert experiment.status == "success"
```

## Schema versions and file lifecycle

Fixed-schedule exports retain schema v1, the existing fields, and four summary
rows. A custom pool comparison uses v2 and includes `worker_counts` in its
config. An explicitly enabled sequential comparison uses v3 and adds the
baseline and per-run verification evidence above.
The timing, seed ordering, provenance, record accounting and units are shared.
`compare` reads either version and recomputes only the recorded schedule.

| File                        | Contract                                                                                                                                   |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `plan.json`                 | Fixed context/configuration and complete seeded schedule; `running` is not a completion claim.                                             |
| `records/<run_id>.json`     | One independently published raw attempt, with schedule slot, status, image counts, timing and telemetry.                                   |
| `batches/<run_id>/run.json` | Existing processing accounting, when batch execution completed.                                                                            |
| `runs.json`                 | Authoritative immutable experiment evidence: schema/version, context and digest, configuration, plan, ordered records and explicit status. |
| `runs.csv`                  | The same raw records flattened with step/telemetry fields and `context_json`; no data rows when no run was recorded.                       |
| `workers.json`              | Context, status, recomputed summaries and explicit units. V1 incomplete comparisons keep null statistics.                                  |
| `workers.csv`               | Flattened summaries with elapsed fields suffixed `_seconds` and resource/throughput fields as documented above.                            |
| `experiment.json`           | Published last, with status, planned/recorded counts and SHA-256 of all four exports. Absence means export publication did not finish.     |

`Step` fields are `run_id`, `workers`, `warmup`, `repetition` (zero for warm-up,
one-based for measurements), and zero-based `order`. Each raw record references
the full `context_id`; changing its manifest, transform, resource limits, policies
or environment without updating compatible raw evidence is rejected. Run counts
are null when catastrophic execution leaves the completed image count unknown.
They remain known after a completed batch even when subsequent cleanup fails.
`actual_workers` is deliberately null; `observed_descendants_peak` includes any
observed support processes and is not a worker-utilization claim.

Durations use `elapsed_seconds`; throughput uses
`throughput_images_per_second` in raw records and `mean_throughput` in summaries.
Resource fields explicitly use `core_percent`, `seconds`, and `mib`. Zero is valid
only when observed/calculated. Sample standard deviation is null for a single
measurement. Readers reject unknown schemas, duplicate JSON keys, nonfinite data,
invalid types, contradictory accounting, inconsistent throughput, and files above
4 MiB, reusing the existing regular-file/link/race checks. CSV is for analysis;
JSON preserves structure and types for re-comparison.

The `spawn` CI group includes real 1/2/4/8-worker benchmark parity, cross-process
exclusion and guarded CLI execution. Ordinary tests cover formulas, warm-up and
schedule accounting, unavailable/churning process observations, failure exports,
output ownership and compatibility rejection. No hardware performance threshold
is a passing criterion.

## Interpret a saved comparison

Open `workers.json` or the dashboard's **View all worker results** page to
compare mean batch wall time, throughput, resource observations and spread.
Check the context ID and raw runs in `runs.json` before comparing with
a different experiment. Use one saved context for each scaling curve.

The [processing example](processing.md#reproducible-example) provides a tiny
generated dataset. Run the `--tiny` and `compare` commands above to exercise
export and re-comparison without treating the timings as representative.
Inspect the `tiny` flag and confirm the actual schedule, run count and
measurement availability in the exported records. For a real workload,
use all measured repetitions, preserve the complete raw data, and report
the dataset, output configuration, measurement policy and environment.

The [cross-device benchmark results](evidence/cross-device-benchmark/README.md)
apply this method to one fixed v3 workload on five Windows devices. The report
includes anonymized per-batch observations, recorded output parity and limitations.

For end-to-end time including discovery and optional calibration, time a
single operational run separately. [Local receipts](local-execution.md#receipt-ownership-and-compatibility)
