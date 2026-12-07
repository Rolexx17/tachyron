# Start and manage a local Compose deployment

The launcher prepares private configuration and starts a fresh local Tachyron
project, and can stop or resume projects it owns. Run it from the checkout with the supported local Docker context
selected. Use the [deployment preflight guide](deployment-preflight.md) for
platform requirements, resource limits, and an independent read-only check.

## Choose a deployment

| Mode       | Supported selections                                                | Workload control                                                                     |
| ---------- | ------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Standalone | Default mode, optional explicit project and `--env-file`            | Local dashboard                                                                      |
| Batch      | Observability enabled, optional `--topology` and `--storage-fourth` | Distributed dashboard starts or resumes the configured batch                         |
| Stream     | Observability enabled, optional `--topology`                        | Distributed dashboard starts or pauses the consumer and publishes the approved input |

Raw distributed execution remains available through the
[batch](distributed-batch.md#start-a-batch) and [stream](distributed-stream.md#deployment)
Compose entry points. The launcher starts the dashboard-enabled profiles and
leaves all workload actions to the operator.

### Standalone

The default project is `tachyron`. Standalone requires only Python, Docker and
Compose on the host. The launcher uses the checkout's `.env` when present,
or the file explicitly selected with `--env-file`.

```sh
python -m scripts.compose_launch start
```

### Batch and stream

Use an owner-controlled parent directory outside the checkout and choose a new
child directory for each deployment. The distributed command uses
`cryptography` from the existing locked development environment. On Linux,
install your OS's `setfacl` utility if the host user differs from container UID 10001. On Windows the command uses Windows PowerShell and the native filesystem
access-control API.

For batch, pass the dataset directory. Ensure container UID 10001 can read the
dataset and traverse its directories. The launcher uses the dataset in place.
Choose separate dataset and private configuration directories. Neither may
contain the other after resolving filesystem aliases. Startup checks the
effective dataset mount even for a previously prepared bundle.
For stream, pass a single image of at most 1 MiB. Preparation copies it into
the producer's private directory and exposes it to the dashboard as `input`.

```powershell
$private = 'C:/private/tachyron/batch-a'
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch prepare --mode batch --project batch-a --config-dir $private --input C:/data/images --topology
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch start --mode batch --project batch-a --config-dir $private --topology
```

```powershell
$private = 'C:/private/tachyron/stream-a'
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch prepare --mode stream --project stream-a --config-dir $private --input C:/data/fixture.png
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch start --mode stream --project stream-a --config-dir $private
```

Use the same mode, project, and overlay flags for preparation and startup.
Preparation writes `compose.env` plus a completion marker in the private
directory. Existing directories, incomplete preparation, and mismatched
selections are refused. Keep the original settings and volumes for operator-led
recovery. Startup only accepts fresh Compose projects.

## Credentials and permissions

Preparation generates a private certificate authority and separate
coordinator and worker credentials. It discards the CA signing key after
issuing the leaves. The coordinator's DNS identity matches the selected mode.
Worker leaf pins are stored in the coordinator's private allowlist. Startup
checks the encoded public-key identities as well as the certificate matching
and mutual trust checks already in preflight. Generated leaves are valid for
90 days. Preparation and startup never rotate existing credentials.

The dashboard operator token is written to `operator.token` in the private
directory. Read it locally and paste it into the Distributed workspace. The
dashboard keeps this value in memory. For stream, broker credentials are
separate from the dashboard token and scope each identity to its own reply
inbox and the broker subjects it needs.

Windows preparation applies an owner-only ACL before creating credentials.
Linux preparation restricts the bundle root to the owner and grants UID 10001
read or traverse access to the generated bind sources it needs. Keep the
parent directory under operator control. The Compose daemon and local
administrator are trusted operators. On startup, the launcher verifies
required mounts in the running containers. Docker Desktop file sharing,
filesystem ACL support, and user namespace mappings can affect access.

## Interpret startup

- **Prepared** means the private configuration exists for the requested
  deployment. A prepare command creates no containers.
- **Preflight** means the Compose selection and fresh-start prerequisites
  passed. The launcher uses the same interpolation and verified context for the
  startup command. Project and port observations are point-in-time.
- **Containers and dashboard health** mean Compose confirmed its startup
  conditions and `/health` responded at `127.0.0.1:8000`.
- **Operator access** confirms the API refused a request without the capability
  and accepted the mounted token. The host launcher sends no bearer token to a
  potentially unrelated listener.
- **Runtime readiness** is observed in Distributed diagnostics and
  Infrastructure. Check dependency availability, authenticated worker sessions,
  participation after an explicit workload start, and verified committed
  results there.

For project or port conflicts, inspect the existing resources before choosing
another project or startup time. For failed UID access, check the selected
bind paths, container UID, and Docker Desktop file sharing. For an incomplete
startup, inspect the exact Compose project's containers and service logs.
Timeouts and interrupts can leave partial resources. Keep them for inspection
and use the appropriate operator recovery command. If Docker reports exhausted
network address pools, review the daemon's network capacity with its operator.
An empty `operation.lock` directory can remain in the ownership directory
after a forced process exit. Check for an active launcher and inspect the
affected project before clearing a stale lock. Avoid concurrent manual Compose
operations on the selected project.

## Inspect, stop, resume, and restart

For the default standalone project, run:

```sh
python -m scripts.compose_launch status
python -m scripts.compose_launch stop
python -m scripts.compose_launch resume
python -m scripts.compose_launch restart
```

For a managed batch project, reuse the private directory and overlay selection
used at startup:

```powershell
$private = 'C:/private/tachyron/batch-a'
$selection = @('--mode', 'batch', '--project', 'batch-a', '--config-dir', $private, '--topology')
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch status @selection
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch stop @selection
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch resume @selection
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch restart @selection
```

For stream, set the selection to the original stream project, private directory
and topology flag. For a customized standalone project, repeat its original
`--project` and `--env-file` flags. Use the same local engine and checkout.

| Command   | Effect                                                                                      |
| --------- | ------------------------------------------------------------------------------------------- |
| `status`  | Inspect retained resources and process state. Label-only observations carry no ownership.   |
| `stop`    | Stop the existing services in Compose dependency order with their configured grace periods. |
| `resume`  | Start existing stopped or partially running services, then verify health and access.        |
| `restart` | Check resume prerequisites, stop gracefully, then resume the same services.                 |

The launcher saves a pending receipt under `~/.tachyron-deployments/` before
fresh startup. It completes the receipt after observing the expected resource
set. The owner-only directory contains digests of the engine, checkout,
Compose selection, configuration and retained container, network and volume
identities. Keep it with the deployment's records. Corrected or replaced
resources require operator review. The directory holds no private material in
plaintext. It is a local ownership record and provides no protection against
another Docker administrator or a direct Compose command racing the launcher.

Use `status --mode batch --project batch-a` for label-scoped counts when the
bundle is unavailable. Projects started by older launchers or direct Compose
commands remain inspectable. A missing or incomplete receipt, mismatched
configuration, missing services or a replaced resource blocks launcher
transitions. Preserve the receipt and Docker resources for investigation.
Before changing process state, the launcher checks actual named-volume mounts
across running and stopped containers. An unexpected attachment or an
incomplete inspection blocks the transition.
When an owned stop or resume is interrupted, run `status` before repeating the
desired command. For a failed initial startup without a completed receipt,
review the scoped resources with the engine operator before any manual action.

Stop retains containers, networks, named volumes, and private credentials.
It uses the service shutdown behavior. The dashboard batch shutdown releases
the workload owner and leaves nonterminal work eligible for explicit recovery.
The dashboard's batch cancel action writes a cancellation intent. Stream
deployment stop releases its consumer and preserves unacknowledged work for
broker redelivery. Dashboard pause applies to the consumer while its deployment
keeps running. Standalone shutdown drains or cancels its local API jobs.
An exited container establishes process state. Use application records to
verify clean shutdown and reconcile data before taking a backup.

Resume and restart launch processes. For batch recovery, explicitly select
start or resume in the Distributed dashboard and check the original batch
identity, Cassandra ledger and committed results. For stream, explicitly start
the consumer and reconcile the broker sequence, retained receipts and verified
result bytes. Startup probes show process health and authenticated access.
Dependency availability, worker participation and committed outcomes require
their own checks.

Resume uses Compose's existing-container start operation. The launcher checks
the recorded resource identities and service readiness for up to 420 seconds
after Compose returns. A failed service or changed resource stops that check.
The stream initializer is ready when it has exited successfully.

Expired or invalid TLS prevents resume and restart. Stop can still work if the
original configuration bytes and resource identities match the receipt.
Preserve volumes and the original private bundle. Safe renewal requires
coordinated replacement of the service certificates, matching keys and worker
pins, followed by authenticated verification and a reviewed ownership
transition.

### Docker network capacity

Stopped containers and named networks remain attached to the project and can
retain subnets. Compose labels help inventory resources but cannot establish
that a network or volume is safe to remove. The launcher retains these
resources and uses the recorded container and network identities for resume.
Removing the containers would discard part of that ownership evidence. Docker
named volumes have no immutable ID exposed by volume inspection.
If the default pools are exhausted, inspect the selected engine's network
inventory and coordinate capacity with the engine operator. For a fresh
deployment use a separate supported engine with free default pools and a free
loopback dashboard port. Keep retained projects intact until their owner
reviews their data retention and recovery needs.

With the intended local context selected, inspect the bridge allocations and
the project's containers before drawing conclusions from an empty network:

```sh
docker network ls --filter driver=bridge
docker network inspect NETWORK_NAME --format '{{json .IPAM.Config}}'
docker ps --all --filter label=com.docker.compose.project=PROJECT_NAME
```

### Backup consistency boundary

Capture a quiesced deployment as one consistency set. Stop writers, record the
exact Compose selection, and verify that the authoritative stores and output
files agree before copying. Keep private settings and credentials under
separate access control. Avoid concurrent ownership of the original and a copy.

| Deployment | Required consistency set                                                                                        |
| ---------- | --------------------------------------------------------------------------------------------------------------- |
| Standalone | The `state` volume with SQLite catalogs and history, dataset and output files, and retained execution receipts. |
| Batch      | Original batch UUID, sealed dataset/manifest, coordinator state and result blobs, and Cassandra replica data.   |
| Stream     | JetStream state and durable consumer, Cassandra ledger, coordinator result blobs, and producer outbox receipts. |

Include the original project configuration and any retained dashboard data in
each set. Batch checkpoints must reconcile the committed roster with result
bytes. Stream checkpoints must reconcile broker sequences and acknowledgements
with the ledger, results, and any indeterminate publish receipts. Observation
and topology samples provide context for diagnosis. They do not establish
backup consistency.
