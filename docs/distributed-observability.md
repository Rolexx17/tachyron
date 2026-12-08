# Distributed observability

The workspace also supports [matched performance evidence](matched-performance.md)
from operator-verified historical experiments.

## Version 1 HTTP contract

An operator enables one distributed workload mode on the local API. Clients
send `X-Tachyron-Request: 1` under the same Host and Origin policy as local
operations. Every distributed route also requires the configured bearer token.
The dashboard holds it in memory until the workspace is locked or closed.
The token authorizes control and reads for this local single-operator preview.
The standalone API and history keep their existing schemas.
Observations are process-scoped windows. The proposed
[bounded retention design](distributed-telemetry-retention.md) describes durable
history across observer restarts.

| Method | Route under `/api/distributed/v1` | Purpose                                                                        |
| ------ | --------------------------------- | ------------------------------------------------------------------------------ |
| GET    | `/summary`                        | Report capabilities, topology, and the latest observations                     |
| POST   | `/start`                          | Start or resume the operator-configured workload                               |
| POST   | `/stop`                           | Request durable batch cancellation or pause the stream consumer                |
| POST   | `/publish`                        | Stage and offer an approved stream input or replay its outbox entry            |
| POST   | `/backlog-audit`                  | Reconcile the full retained logical roster while the consumer is paused        |
| GET    | `/results/{workload}/{ordinal}`   | Verify and return a committed grayscale result                                 |
| GET    | `/evidence`                       | Export the bounded raw observation window as versioned JSON                    |
| GET    | `/diagnostics`                    | Describe evidence provenance and the active observer scope                     |
| GET    | `/recovery`                       | Read the bounded [task ownership and recovery](distributed-recovery.md) window |
| GET    | `/metrics`                        | Optional Prometheus exposition                                                 |

The API accepts no paths or connection URLs from clients. Workload start
acceptance and broker acceptance each have their own receipts. Neither receipt
is a processing outcome. Stream stop pauses deliveries, preserving accepted
records. Batch stop requests cancellation under the existing fenced owner.
Multiple starts compete for one configured workload slot.

## Measurement contract

- A task is identified by workload and ordinal. Cassandra provides admitted
  task revisions, attempt numbers and terminal outcomes. A committed success
  is distinct from a result whose bytes were rechecked. JetStream message
  counts describe broker records and delivery backlog. ACK floors are never
  used to calculate logical success or unresolved logical backlog.
- Worker identity and incarnation come from the authenticated coordinator
  session. Freshness uses the receiving coordinator's monotonic clock.
  Capacity is the offered slot limit. Until observed, worker availability and
  observed capacity are unavailable. Age beyond the lease window is stale.
- Timing samples carry their own clock scope. Rates use two observations from
  the same scope and explicit elapsed seconds. Counter resets or gaps break
  the series. CPU uses one core as 100%. Process-tree RSS is measured in bytes.
  Transfer goodput uses compressed application bytes divided by measured
  elapsed seconds. RPC duration includes remote processing and protocol time.
- UTC aligns displays and supports freshness, but no duration crosses process
  clocks. Evidence exposes units, sources, coverage, and raw numeric samples
  for independent recomputation. Missing values are null. A partial observation
  window cannot be used as a complete ledger or experiment.

The distributed workspace exposes the configured grayscale pipeline. The
standalone operation selector, benchmark screens and Quick Start use their own
state and APIs.

## Enable the workspace

For a fresh local project, the [deployment launcher](deployment-launcher.md)
can prepare the private configuration and start the dashboard profile.

Use the existing private [batch](distributed-batch.md) or
[stream](distributed-stream.md) configuration first. The dashboard listens on
`127.0.0.1:8000`. Stop another local dashboard using that port before starting
an observability profile. Both overlays keep Cassandra, NATS and the gRPC
listener on private networks. The dashboard forwards requests to the local
single-operator API. Keep the host binding on loopback.

Set `TACHYRON_OBSERVABILITY_CONFIG` to a private JSON file readable by
container UID 10001. Set `TACHYRON_OBSERVABILITY_TOKEN` to a private file
containing a random 32–128-character ASCII token without spaces. Do not reuse
the broker password. A finite batch uses the same mounted dataset, TLS
directory, state volume and stable ID as the batch command.

```json
{
  "mode": "batch",
  "state": "/state",
  "cassandra": ["db1", "db2", "db3"],
  "tls": "/tls",
  "operator_token_file": "/run/operator-token",
  "listen": "0.0.0.0:5443",
  "batch_id": "603fdd8e-4500-4fb7-8b6a-3ad15c4f557e",
  "dataset": "/inputs",
  "timeout": 330
}
```

For a stream deployment use the following configuration. The existing consumer
also needs permission to publish
`$JS.API.STREAM.INFO.TACHYRON_STREAM_ALERTS_V1` to sample the advisory count and
`$JS.API.STREAM.MSG.GET.TACHYRON_INGRESS_V1` to read the retained records during an audit.
The producer still has access to its own subject and reply inbox.

```json
{
  "mode": "stream",
  "state": "/state",
  "cassandra": ["db1", "db2", "db3"],
  "tls": "/tls",
  "operator_token_file": "/run/operator-token",
  "listen": "0.0.0.0:5443",
  "broker": {
    "server": "nats://broker:4222",
    "consumer_password": "/run/consumer-password",
    "producer": "producer1",
    "producer_password": "/producer/password",
    "outbox": "/outbox",
    "inputs": { "fixture": "/producer/input.png" }
  }
}
```

Start the corresponding profile and choose **Distributed** in the dashboard.
Starts and restarts are explicit operator actions. Keep the existing named
volumes for recovery.

```sh
docker compose -f compose.distributed.yaml -f compose.observability.batch.yaml --profile distributed up -d --build
docker compose -f compose.stream.yaml -f compose.observability.stream.yaml --profile stream up -d --build
```

## Evidence and operational limits

The [evidence identity contract](distributed-evidence.md) defines deployment and
observer scope for `/diagnostics` and the additive `provenance` export field.
The [observed topology overlay](distributed-topology.md) can bind infrastructure
and cgroup observations to that scope.
The [JetStream diagnostics](jetstream-diagnostics.md) describe the separate
transport, activity and paused backlog views and their reference format.

The evidence export retains up to 60 sampled observations and 256 applied
task transitions. Each transition carries observer elapsed seconds, the
coordinator boot and the previous task owner boot. It retains revisions and
attempts without session secrets. Dispatch releases provide a matching
same-boot baseline for time to first durable claim. API ingress counts advance
on the first durable confirmation for an outbox entry. Saved receipts and
deliberate replays do not count as newly confirmed logical ingress. The stream
roster consists of events observed
by this API process, so its coverage is partial, especially after restart.
The broker view and result links have their own verification and freshness.

Pause the consumer and select **Audit retained backlog** for a global
observation of this supported single stream. The audit holds the coordinator
namespace lock and checks the full bounded broker horizon with serial
Cassandra reads. It groups by logical ID, including pending work outside the
API process and before restart. A changed horizon, missing authority or audit
deadline yields a partial or indeterminate result. Malformed records and
identity conflicts remain separately accounted for. The verified value is
historical at its stated watermark. Pause other producers if they keep the
horizon changing. The consumer can resume once the audit thread exits.

Latency distributions use nearest rank. The current bounded window and
censored intervals are exported. p95 is withheld below 20 eligible samples
and p99 below 100. First-claim and retry-claim intervals require the matching
release or requeue in the same coordinator boot. API offer intervals begin
before outbox staging and end at first broker confirmation or a confirmed
terminal result. API batch intervals include server-side admission and
processing. These intervals exclude time before the API handler and client
downloads. The portable JSON retains these boundaries and raw sample pairs.
Run `python scripts/recompute_distributed.py <export.json>` independently.

Cassandra and JetStream container samples are captured during their existing
health checks and mounted read-only at the API. The reported memory includes
cache. CPU uses consecutive same-container cgroup v2 counter readings with
100% representing one logical core. A counter reset, container replacement,
or stale sample leaves the corresponding rate unavailable.

Worker counters are scoped to an incarnation and may reset when the stream
opens a new listener. CPU uses stable process-tree counters and omits an
interval spanning an unobserved process birth, exit, or counter reset.
Memory is sampled process-tree RSS. CPU and memory limits are reported when
readable from the worker's container cgroup. Worker samples include control
RPC attempt count and elapsed microseconds by method and observed transport
result. Image transfer samples include
payload bytes and first-to-last frame elapsed microseconds per direction.
Single-frame sequences can supply bytes with an elapsed time of zero, so
their goodput is unavailable. These are operational samples, separate from
the historical repeated-run benchmark and its denominators.

Set `"prometheus": true` in the private configuration to enable the scrape
endpoint. A Prometheus instance on the trusted local host can scrape it with
the same request header as the dashboard:

```yaml
scrape_configs:
  - job_name: tachyron-distributed
    scrape_interval: 5s
    metrics_path: /api/distributed/v1/metrics
    authorization:
      type: Bearer
      credentials_file: /run/operator-token
    http_headers:
      X-Tachyron-Request:
        values: ['1']
    static_configs:
      - targets: ['127.0.0.1:8000']
```

The endpoint exposes observed task/success gauges and the broker pending
gauge when fresh. It has no workload, filename, digest or attempt labels.
The dashboard and evidence export do not depend on the scraper.
