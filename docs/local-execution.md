# Local image execution

`tachyron-execute` processes one explicitly selected local dataset with a fixed
1/2/4/8-process spawn pool. It supports admission of up to 10,000 files through a
separate `local-execution-v1` contract. The separate
[adaptive workflow](adaptive-execution.md) adds bounded worker calibration.
Fixed-worker runs can opt into [worker telemetry](#worker-telemetry).
The [operational API](operational-telemetry.md) supports Manual, Adaptive, and
Reuse runs against registered datasets.

## Run and inspect

After [installing the CLI](../README.md#cli-users), run these commands from
any directory containing an `images/` folder with PNG or JPEG files and an
existing `results/` folder.

```sh
tachyron-execute run ./images --output ./results/batch-1 --workers 4
tachyron-execute inspect ./results/batch-1
```

Choose a fresh output directory. The default output is 256 by 256 grayscale PNG.
Use `--width` and `--height` to set the dimensions. Add
`--operation resize-rgb-v1` to `run` for 8-bit RGB PNG output; `admission.json`
then records `"pipeline": "resize-rgb-v1"`. `adaptive` and `reuse` support only
`resize-grayscale-v1`. Existing output directories are never reused or
overwritten.
Console JSON contains counts, identity, duration and state; individual outcomes
are in `execution.json`. Exit codes are 0 for completed, 1 for failed/unconfirmed,
2 for admission/publication/shutdown errors and 130 for cancelled/interrupted.

Use `--show-failures` on `run`, `reuse`, or `inspect` to include a `failed_items`
list with each confirmed failure's dataset-relative path and error code.
To inspect an Adaptive run, pass its final `execution/` directory to `inspect`.
Unknown and not-started items remain in the summary counts. Use
[`diagnose`](#shareable-failure-diagnostics) when sharing results externally.

For Python imports, use the checkout’s [locked project environment](benchmarking.md#cli-and-python-usage)
or install the package into your own virtual environment. Spawn requires an
entry-point guard:

```python
from pathlib import Path

from tachyron.execution import inspect_execution, run_local
from tachyron.processing import TransformConfig

if __name__ == "__main__":
    result = run_local(
        Path("images"),
        Path("results/python-run"),
        TransformConfig(256, 256),
        workers=4,
    )
    assert inspect_execution(Path("results/python-run")) == result
```

`run_local` accepts an optional `cancelled` callback and a narrowed `ResourceLimits`
policy. Every limit must be no larger than `LOCAL_LIMITS`; arbitrary pool sizes
and expanded policies are rejected. Run it from the main thread when relying on
Ctrl+C handling. There is no background service or automatic resumption.

## Worker telemetry

`--telemetry` writes one versioned `telemetry.json` alongside the terminal receipt.
Use `inspect-telemetry` to validate the artifact against the receipt and print it
as JSON. Inspection uses the same exit codes as `inspect`. An unavailable or
invalid artifact returns exit code 2 with a diagnostic. The run still uses the
execution receipt to determine its exit status if optional telemetry fails.

```sh
tachyron-execute run ./images --output ./results/traced --workers 4 --telemetry
tachyron-execute inspect-telemetry ./results/traced
```

- The snapshot identifies the execution and manifest and includes final receipt
  counts, the requested worker cap, and observed worker instances. Each task
  attempt is identified by execution UUID and zero-based manifest index. Use that
  index to look up the original input in the local receipt.
- A child reports `worker_started`, `worker_ready` and `task_started` from the
  spawned process. The owner records submission, acknowledged task outcomes,
  cancellation requests and final execution status. A process exit is attributed
  to its owned process handle. A pool failure leaves unconfirmed attempts
  `task_unknown` without worker attribution.
- The `sequence` and `received_monotonic_ns` fields order observations in the
  parent. Child events also carry `worker_monotonic_ns` for within-process timing.
  Delivery delay can reorder observations relative to their occurrence. Use the
  UTC snapshot time for wall-clock reference and each monotonic clock within its
  own process.
- The channel holds up to 512 child observations and the artifact retains the
  latest 256 sequenced events. Coverage reports window evictions and a lower
  bound on transport drops. A full buffer counts the dropped observation. A
  producer skips the observation when the shared lock is busy and flags
  uncounted loss, even if a later observation is delivered. This can happen
  during successful runs. A worker that dies holding the lock can strand
  unread observations and also set the flag. Receipt counts remain authoritative
  when events are missing.
- Telemetry publication follows terminal receipt publication. If a terminal
  receipt cannot be confirmed, inspect the partial execution receipts. If
  telemetry setup or publication fails, the CLI logs that the artifact is
  unavailable. Telemetry is operator-local and opt-in.

## Shareable failure diagnostics

Use `diagnose` with the directory containing `admission.json`. The command
prints `worker-failure-diagnostics-v1` JSON to stdout or uses `--output` to
write a new file outside the execution directory. Export succeeds with exit
code 0 regardless of the diagnosed state. Invalid receipts and export errors
return 2.

```sh
tachyron-execute diagnose ./results/traced --output ./results/worker-diagnostics.json
```

The summary includes work counts, stable error codes, and counts of workers
observed exiting with each code. It omits paths, filenames, manifest hashes,
run and worker identifiers, and raw events. Acknowledged work includes
successful and failed items backed by receipt evidence. Failed images can
include input, output, or I/O errors. Unknown work may have run, while
`not_started` requires evidence that it did not. Exit observations give a
process exit status without assigning a root cause.

If the terminal receipt is absent, cancellation and the final outcome are
unconfirmed. Use `--controller-exited` only when you witnessed the controller
stop. It records an operator report independently of the outcome and does
not establish why the controller stopped. Missing, invalid, or incomplete
telemetry does not change the receipt counts. Existing receipts work without
telemetry. For Adaptive mode, point `diagnose` at the final `execution/`
directory or a particular trial's receipt directory. Use `inspect-adaptive`
for the full workflow receipt.

## Admission and filesystem boundaries

The local operator authorizes the root by invoking the CLI/Python function with
that path. This trusted local interface uses the operator's OS permissions.
The [operational API](operational-telemetry.md) resolves registered dataset IDs
server-side.

| Limit                                |         Local execution maximum |
| ------------------------------------ | ------------------------------: |
| Regular input files                  |                          10,000 |
| Total compressed input bytes         |                           8 GiB |
| Compressed bytes per input           |                          32 MiB |
| Decoded pixels per input             |                      16,777,216 |
| Input dimension                      |                          16,384 |
| Aggregate grayscale output pixels    |                   1,073,741,824 |
| Output dimension                     |                           4,096 |
| Discovered entries / directory depth |                     50,000 / 32 |
| Relative path UTF-8 bytes            |                           1,024 |
| Uncollected futures                  | twice the selected worker count |

The separate totals permit 10,000 default-size outputs. Existing browser imports,
registered benchmark datasets, scientific benchmarks and `tachyron-process` keep
their original limits. File count, compressed bytes, traversal, output pixel budget
and observed disk headroom are checked before creating the output directory.
Each file is then revalidated and decoded under the existing processing policy;
corrupt, unsupported, changed or over-pixel-budget inputs become individual errors.
Admission does not promise that all discovered files are valid images.

Existing processing checks reject links, Windows reparse points, nonregular files,
traversal and detected input replacement. Manifest hashes are checked again by
workers. Additional portable-name checks reject control characters and Unicode
normalization/case collisions. Inputs and outputs remain separate. Output names
are SHA-256 hashes of relative input paths. The existing exclusive, atomic hard-link
publication primitive protects existing destination files; the filesystem must
support hard links. These checks are not an OS sandbox against a hostile local
user changing the filesystem concurrently.

Disk admission requires observed free space of twice the requested output pixel
count plus 64 MiB. This is conservative headroom, **not a reservation or a hard
encoded-byte quota**. The queue is bounded, while manifest/outcome bookkeeping
grows with admitted file count. Pixel limits bound each decode, but multiple
Pillow buffers and workers can still exhaust memory. The run records available
memory in provenance and uses the requested worker cap. Runtime disk exhaustion
produces explicit image or receipt failures.

The existing cooperative experiment lock covers admission, execution and terminal
publication. Other cooperating local executions, scientific experiments and import
validation cannot run concurrently in that account/temp lock namespace. Unrelated
programs and different account/temp namespaces can still contend for resources.

## Outcomes and interruption

Every manifest input has exactly one terminal accounting category:

| Item state    | Evidence                                                                   |
| ------------- | -------------------------------------------------------------------------- |
| `SUCCEEDED`   | Parent received a successful output acknowledgement.                       |
| `FAILED`      | Parent received a sanitized per-image error.                               |
| `NOT_STARTED` | Never submitted, or its future was successfully cancelled before dispatch. |
| `UNKNOWN`     | Attempted submission without a confirmed outcome.                          |

Submission does not establish task startup, worker readiness or PID ownership.
An exception or abrupt worker exit is an execution-level `worker_failure`;
unacknowledged dispatched tasks remain unknown. It is not evidence that a
particular image caused the crash. Pools are shut down and children reaped using
the existing worker lifecycle helpers; no replacement/retry policy is added.

`COMPLETED` requires all inputs to succeed. Any image, worker or receipt failure
produces `FAILED`, with failure taking precedence over cancellation. A cancellation
request stops refilling the bounded queue, cancels cancellable futures and drains
dispatched work. The result is `CANCELLED` when work remains without another
failure. If everything finishes successfully before cancellation takes effect,
the result can be `COMPLETED` with `cancel_requested=true`.

There is no hard deadline for a running decode or pool shutdown. Ctrl+C during
pool execution requests this cooperative cancellation. An interruption before
admission, during final publication or an unconfirmed shutdown may leave no
terminal receipt. A second process can inspect retained evidence, but cannot
conclude from missing terminal evidence that the owner has stopped running.

Worker pools use operating-system-specific [controller-death protection](workers.md).
Verify that the processes belonging to an interrupted run have exited before
cleaning its output directory. Use retained receipts to distinguish acknowledged
results from unknown outcomes.

## Receipt ownership and compatibility

The new output directory owns immutable files published without replacement:

- `admission.json`: execution UUID, UTC creation time, fixed worker cap, transform,
  local policy, portable hashed manifest and existing hardware/runtime provenance.
- `records/00000.json`, etc.: one bounded acknowledgement per received result,
  associated with the execution UUID and manifest index.
- `execution.json`: terminal state, all item outcomes, exact counts and operational
  processing duration, written only after confirmed pool shutdown.

Inspection validates consumed fields, manifest integrity, receipt ownership,
output mappings, policy and count consistency. A malformed terminal file is an
error; it does not fall back to partial success. Without a terminal file,
inspection returns `UNCONFIRMED`, recovering only valid acknowledgements and
classifying every other input as unknown. Cancellation and duration are unavailable
in this case. PNG existence never promotes an unknown input to success.

Receipts are bounded (64 MiB for admission/terminal and 4 KiB per acknowledgement).
Publication is atomic at the pathname level, with no fsync/power-loss guarantee,
authentication or protection against deliberate edits by the owning local user.
Inspection does not rehash output PNGs, resume work or promise exactly-once execution.
Keep both inputs and output evidence until they are no longer needed; cleanup is
an explicit operator action. Admission failure after directory creation may leave
an incomplete directory which cannot be inspected as an admitted execution.

`processing_seconds` includes pool startup/shutdown, image I/O, acknowledgement
publication and worker temporary-file cleanup. It excludes discovery/hashing,
provenance/admission publication and final receipt serialization. Measure the
whole `run_local` call separately for end-to-end operational cost. These durations
are not scientific benchmark samples and cannot be imported as benchmark-v1.

For measured comparisons, use the [benchmark workflow](benchmarking.md). For
automatic worker selection, use [adaptive execution](adaptive-execution.md).
Adaptive execution holds the cooperative lock across calibration and final work.
The [operational API](operational-telemetry.md) accepts registered dataset IDs
and offers bounded polling with receipt-backed reconciliation.
