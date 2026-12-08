# Start and manage a local Compose deployment

The launcher prepares private configuration and starts a fresh local Tachyron
project, and can stop or resume projects it owns. Run it from the checkout with the supported local Docker context
selected. Use the [deployment preflight guide](deployment-preflight.md) for
platform requirements, resource limits, and an independent read-only check.
See [deployment acceptance](deployment-acceptance.md) for the exact live-tested
configurations and remaining platform and interruption coverage.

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

## Renew managed batch and stream TLS

Stop the owned project with its original selection. Pause the stream consumer
and reconcile retained receipts before stopping if you have outstanding work.
Run the launcher with the same mode, project, config directory and overlay
flags, changing only the action:

```text
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch renew-certificates @selection
```

The command works on a stopped project with the two managed worker pins. It
checks the original ownership receipt, resource attachments and actual read-only
container binds. A new CA, three leaf/key pairs and matching pins are issued
together. The CA signing key stays in memory. The original certificate files
must match the receipt even if they have expired. The command retains the
project, workload and volumes and leaves the services stopped. Use the usual
`resume` and explicitly admit or resume any workload. Check the worker sessions
and retained results separately from the launcher HTTP health checks.

On Linux, install the `acl` tools (`getfacl` and, for a separate container UID,
`setfacl`). The transaction directory is owner-only on the same filesystem
as the TLS tree. Recognized TLS bind sources grant only the existing service UID
access. Sources mounted in the containers retain their original paths. On
Windows, the launcher verifies the owner-only ACL on the files and directories
used by renewal. Unrecognized or redirected paths and foreign attachments block
the transition. Diagnostics identify the failure category without emitting
credential bytes or raw Docker errors.

For suspected TLS credential compromise, use `renew-certificates --compromised`.
This records that the old credentials cannot be restored. After an interruption,
`status` reports a pending renewal and other launcher mutations refuse it.
Run `recover-certificates` with the original selection to finish the operation.
For an uncommitted routine renewal, `recover-certificates --rollback` restores
the original tree only if its complete TLS generation still validates.
`recover-certificates --compromised` is an explicit fix-forward choice if
compromise is discovered during a pending routine renewal. It also allows
fix-forward after an interrupted rollback whose original certificates have
since expired. Recovery completes missing Linux service ACLs only on a staged
generation that matches the journal and has no unexpected grants. If the
uncommitted replacement expires, `recover-certificates` issues a fresh generation
under the same intent and retains the original receipt until the new commit.

The new receipt is the commit point. Recovery after that point verifies the
exact committed generation and finalizes the journal while leaving the project
stopped. If those certificates have expired, run `renew-certificates` again
before `resume`. Resume continues to check certificate validity, and recovery
never restores a superseded CA after commit.

A hard kill may leave the empty `operation.lock` directory in the private
ownership directory. Confirm that all launcher and backup processes using
that directory have exited and prevent another invocation during inspection.
Only then may the owner remove the verified, direct, empty lock directory
with a nonrecursive directory removal. Keep an unknown, redirected or
nonempty lock for inspection. The launcher never breaks an abandoned lock
automatically. Keep the receipt, pending record and private generations when
the state cannot be verified.

Use the same checkout and launcher version until recovery finishes. An older
launcher does not recognize a pending renewal, and raw Compose does not take
the ownership lock. Once the journal is finalized the receipt format is still
the same, but a downgrade must satisfy the normal checkout, Compose and input
fingerprint checks. Never rewrite a receipt to force acceptance. The recovery
protocol addresses **process interruption** on a supported local filesystem.
Physical power loss, filesystem corruption, and storage loss have separate,
unqualified durability boundaries.

## Rotate managed operator and broker secrets

Stop the owned project before rotating credentials. Use the original mode,
project, private directory and overlay flags for each command. Choose one action
per rotation:

```text
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch rotate-operator-token @selection
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch rotate-broker-secrets @selection
uv run --locked --project apps/server --extra dev python -m scripts.compose_launch recover-secrets @selection
```

The first action replaces the dashboard operator token for managed batch or
stream. Re-enter the new token after explicit resume. The second action is
stream-only. It replaces the three NATS passwords and their authorization
include together, keeping the account names and exact subject permissions.
The same stopped broker starts with the new include and its existing JetStream
volume. Existing connections terminate during the stop. The initializer,
consumer, producer and operator tools authenticate again with the new files.
Stop and remove disposable stream-tools containers before rotation. An attached
foreign container or mismatched resource blocks the transition.

Pause stream consumption and stop producers before routine rotation. Retain
accepted and indeterminate outbox receipts and the original producer input.
After explicit resume, reconcile the broker watermark, durable consumer,
Cassandra outcomes, committed result bytes and the outbox before new admission.
Reconcile an indeterminate receipt with its original identity and sealed bytes
using the documented producer retry. Rotation leaves the outbox untouched.
For a suspected disclosure, stop promptly and retain state for reconciliation.

The launcher publishes a protected intent before staging. A complete replacement
stays private until the ordinary receipt commits, even if a file replacement is
interrupted. The pinned broker validates the staged configuration without
network access. The broker include remains owner-only, and Linux grants the
existing service UID only the access needed for its own mounted files.

A pending rotation reports `rotation-pending`. Launcher mutations, certificate
renewal, backup and restore refuse the project until recovery finishes.
`recover-secrets` resumes the same authorized transition. It can restage before
the first replacement if staging was interrupted. Once any credential has
been replaced, recovery requires the complete verified candidate until commit.
It never restores retired credentials. Preserve the receipt, journal and
private directory if inspection cannot establish a safe next step.

Use the same launcher version until finalization. Older launchers do not
recognize the rotation record. Raw Compose and manual file edits bypass the
operation lock. For an abandoned lock, use the explicit owner verification
procedure above and remove only the verified empty lock after confirming
that the processes have exited. The recovery protocol covers **process
interruption** on a supported local filesystem. Physical power-loss durability
has a separate, unqualified boundary.

## Back up and restore standalone data

Use the launcher to stop the managed source deployment before creating its
backup. Pause new submissions and let work finish first. The commands below
use the default source project and a new destination. Set `--archive` to the
direct, absolute path of a new local directory under an existing parent you
control, outside the checkout. Keep the original backend and dashboard images
available by image ID.

```sh
python -m scripts.compose_launch stop
python -m scripts.compose_backup backup --archive /private/tachyron-archive
python -m scripts.compose_backup verify --archive /private/tachyron-archive
python -m scripts.compose_backup restore --archive /private/tachyron-archive --project tachyron-recovered --manifest-sha256 "$TRUSTED_MANIFEST_SHA256"
python -m scripts.compose_launch status --project tachyron-recovered
python -m scripts.compose_launch resume --project tachyron-recovered
```

Keep the `backup-manifest-sha256` printed by `backup` in a trusted record
separate from the archive. Set `TRUSTED_MANIFEST_SHA256` from that record before
restore. You can also supply `--manifest-sha256` to offline `verify` to check
the same record.

Repeat the original `--project` on `stop` and `backup` for a named source.
If the source used an explicit `--env-file`, use that same file for `stop`,
`backup`, `restore`, `status` and `resume`. Keep the same effective
interpolation and the same checkout, Git revision and local Docker engine.
Restore needs two available bridge allocations for the fresh project. It
creates a stopped deployment with a new receipt and leaves its startup to
`resume`. Only one standalone dashboard can use the loopback port at a time.

| Mode       | Consistency set and restore topology                                                                                                                                                                                                                                                                                                                                                                                          |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Standalone | The single `state` volume contains the SQLite import catalog, managed dataset objects, benchmark history and experiment files, execution receipts, and published outputs. Restore supports a fresh Compose project on the original local engine and checkout using the archived image IDs. Active connections, work queues in memory, container logs, and runtime telemetry are outside the volume.                           |
| Batch      | A verified backup would require a coordinated Cassandra replica snapshot, original replica and quorum identity, sealed coordinator manifest and workload identity, plus all committed result blobs reconciled with authoritative terminal rows. A fresh project does not establish replica identity, quorum continuity, or fencing of the original owner. [Batch recovery contract](distributed-batch.md)                     |
| Stream     | A verified backup would also require a consistent JetStream stream and durable consumer position, reconciled Cassandra terminal outcomes and coordinator blobs, and the durable producer outbox with accepted and indeterminate publish receipts. Stopping the consumer leaves upstream and broker state to reconcile. A cloned volume lock cannot fence an original owner. [Stream recovery contract](distributed-stream.md) |

The backup command requires a completed ownership receipt, observed shutdown
and exclusive attachment of the persistent volume. An isolated read-only
helper checks SQLite schema version, integrity and foreign keys, requires a
stopped rollback-mode database without sidecars or unfinished job or import
state, and checks retained dataset bytes and execution evidence. It rejects
unconfirmed execution receipts. A deployment with such receipts may require
application-level investigation before backup.

The private archive contains `state.bin` and a completion marker called
`manifest.json`. The versioned stream records the managed path inventory,
owner and group contract (Linux UID/GID 10001), permission bits, modification
times, and hard links. Its limit is 8 GiB of regular-file data and 65,536
entries. The manifest binds the payload SHA-256, size and entry count to
the observed source resources, revision, immutable image IDs and Compose
configuration fingerprint. Offline `verify` checks the archive structure
and digest. Restore also requires the manifest digest from the separately
trusted record. Protect the archive as sensitive application data. The digest
check relies on the provenance of the trusted record. The archive is unencrypted.

Restore validates the archive and compatibility before reserving a destination.
Existing project resources, receipts and destination image tags are refused.
The helper writes only inside the newly created volume, reruns the application
checks and compares the restored payload hash before the launcher completes the
destination receipt. The original archive is retained. If backup is interrupted,
an archive without a valid completion marker is unusable. If restore is
interrupted, preserve the pending receipt and project for inspection. Choose
another unused project for a separate restore attempt. The workflow assumes
exclusive administrative control of the selected deployment during both
commands, including any direct Docker access. Keep the archive and its parents
under your control and avoid concurrent archive edits.

This workflow refuses batch and stream. Their supported recovery continues
to use the retained resources and original topology described above.

### Docker network capacity

Stopped containers and named networks remain attached to the project and can
retain subnets. Compose labels help inventory resources but cannot establish
that a network or volume is safe to remove. The launcher retains these
resources and uses the recorded container and network identities for resume.
Removing the containers would discard part of that ownership evidence. Docker
named volumes have no immutable ID exposed by volume inspection.
If Docker reports `all predefined address pools have been fully subnetted`, the
selected engine could not supply an automatic subnet. Changing the Compose
project name does not free one. Preserve the receipt and any partial resources
from the attempt. For a fresh deployment, use a separate supported engine with
available default pools and a free loopback dashboard port if one is available.
On the original engine, have its operator reconcile the retained project
inventory and review pool sizing against LAN and VPN routes. Carry out any
configuration change or retirement of a project in a separate maintenance window
with its owner's approval. Avoid global network pruning.

With the intended local context selected, inspect the bridge allocations and
the project's containers before drawing conclusions from an empty network:

```sh
docker context show
docker info --format '{{json .DefaultAddressPools}}'
docker network ls --filter driver=bridge
docker network inspect NETWORK_NAME --format '{{json .IPAM.Config}}'
docker ps --all --filter label=com.docker.compose.project=PROJECT_NAME
```

`null` or an empty pool list means Docker did not report configured pools. It can
still use built-in defaults. A subnet inventory alone cannot confirm future
allocation. See [Docker subnet allocation](https://docs.docker.com/engine/network/#subnet-allocation)
for how pool sizes and host routes affect capacity.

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
