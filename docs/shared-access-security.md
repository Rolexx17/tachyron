# Shared and remote dashboard access: security model

**Status: proposed.** This document defines the authorization and isolation model
that must be approved before any listener, default or deployment profile accepts
non-loopback clients. It changes no code. Loopback defaults and the existing
private deployment workflows stay exactly as documented until separate,
reviewed changes implement this model.

## Current boundaries

| Surface                      | Listener                                                            | Authentication                                                                                                             | What it protects against                                                                                                                                                                                      |
| ---------------------------- | ------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Standalone API and dashboard | Loopback only; Host must be `127.0.0.1`, `localhost` or `[::1]`     | None. The local OS account and every local program are trusted                                                             | Browser-driven writes and DNS rebinding: protected routes need `X-Tachyron-Request: 1`, an allowed Origin if present, and no `Sec-Fetch-Site: cross-site` ([request boundary](api.md#local-request-boundary)) |
| Docker standalone            | Nginx published on `127.0.0.1:8000`; backend on an internal network | None, same as standalone                                                                                                   | Same checks; the proxy forwards Host and Origin ([Docker guide](docker.md))                                                                                                                                   |
| Distributed dashboard        | `127.0.0.1:8000`; brokers and storage on private networks           | One shared operator bearer capability from a private file, compared by SHA-256 digest; the browser keeps it in memory only | Unauthenticated reads and control of `/api/distributed/v1/*` ([distributed contract](distributed-observability.md))                                                                                           |
| Worker transport             | Private networks                                                    | mTLS with a private CA and pinned per-worker leaf fingerprints                                                             | Unenrolled workers and claim theft between workers ([remote workers](remote-workers.md))                                                                                                                      |

The custom header and Origin checks are not authentication. Nothing in the
standalone model identifies a user, so every job, dataset, operation and
calibration belongs to one implicit operator. The distributed capability
authorizes everything it covers and cannot distinguish people.

## Threat model

Assets: imported images and outputs, benchmark and calibration evidence, job and
operation history, workload controls (start, cancel, distributed start, stop and
publish), credentials, and host CPU, memory and disk.

In scope once access is shared:

- **Network clients** that can reach the listener but hold no credential.
- **Authenticated users** who try to read, cancel or reuse another user's work, or
  to perform administrative actions.
- **Hostile web pages** open in a legitimate user's browser (CSRF, rebinding).
- **Credential leakage** through logs, URLs, exports, evidence or browser storage.

Out of scope: a compromised host or administrator account, other processes
running as the service account, and hostile tenants who need CPU, memory or disk
isolation from each other. All users share one host pool and the existing global
queue and resource admission.

## Supported scopes

| Scope           | Description                                                                         | Status                                                                                            |
| --------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Local (default) | Loopback, one implicit operator                                                     | Unchanged                                                                                         |
| Shared private  | Named users from one trusted organization over a private network or VPN, behind TLS | Target of this model                                                                              |
| Public internet | Direct exposure to untrusted networks                                               | Not supported. Reach a shared private deployment through a VPN or an authenticating proxy instead |

## Users and roles

Every request in shared mode resolves to exactly one principal with one role.
Roles are cumulative.

| Role          | Allowed                                                                                              |
| ------------- | ---------------------------------------------------------------------------------------------------- |
| Viewer        | Read datasets visible to them, their own and shared history, metrics, live snapshots and diagnostics |
| Operator      | Viewer, plus import datasets, start Benchmark, Manual, Adaptive and Reuse, and cancel their own work |
| Administrator | Operator, plus read and cancel any user's work                                                       |

Minimum role per current route group:

| Routes                                                           | Minimum role | Ownership check                                                   |
| ---------------------------------------------------------------- | ------------ | ----------------------------------------------------------------- |
| `GET /health`                                                    | None         | No                                                                |
| `GET /api/datasets`, `GET /api/dataset-imports/policy`           | Viewer       | Visible datasets only                                             |
| `POST /api/dataset-imports`, `GET` and `POST …/{id}/cancel`      | Operator     | Owner or administrator                                            |
| `POST /api/jobs`, `POST /api/operations`                         | Operator     | Dataset must be visible; Reuse source calibration must be visible |
| `GET /api/jobs/{id}`, `…/metrics`, `GET /api/benchmarks…`        | Viewer       | Owner, shared, or administrator                                   |
| `GET /api/operations…`, `…/diagnostics`                          | Viewer       | Owner, shared, or administrator                                   |
| `POST /api/jobs/{id}/cancel`, `POST /api/operations/{id}/cancel` | Operator     | Owner or administrator                                            |
| `/api/distributed/v1/*`                                          | Not served   | Loopback only in the first shared release (see below)             |

## Data isolation

- Jobs, operations, imports and calibrations gain an owner principal and a
  visibility of `private` (default) or `shared`. Ownership lives in a separate
  access table keyed by the existing identifiers. Receipts, evidence, exports and
  context digests are not rewritten.
- Environment-allowlisted datasets are global and read-only. Imported datasets
  belong to their importer unless shared.
- A resource the requester may not see is reported as `404 not_found`, the same
  as an unknown identifier, so identifiers cannot be confirmed by probing.
- Reuse accepts a source calibration only if it is visible to the requester. The
  existing compatibility checks still apply.
- Live snapshots, history pages and exports list only visible resources.
- Submission retries are principal-scoped. Today a benchmark
  `Idempotency-Key` is looked up globally before the dataset is resolved, and an
  import uses its key directly as the operation identifier. In shared mode:
  - Benchmark keys are stored and looked up as the pair of principal and key.
  - An import's operation identifier is derived as a UUIDv5 of the principal
    namespace and the client key, so a replay maps to the same import for the
    same principal only.
  - The same key from another principal is unrelated to the first submission. It
    starts a fresh admission and can neither return the earlier receipt nor
    cause `409`.
  - `409 idempotency_conflict` applies only when one principal reuses a key for
    a different request.
  - Local mode keeps the current key and identifier behavior, so existing
    replays and import URLs do not change.

## Distributed routes in the first shared release

The shared listener does not serve `/api/distributed/v1/*`, and such requests
return `404 not_found`. Distributed routes stay on the loopback listener with
their current contract: exactly one `Authorization` header carrying the operator
capability. The Prometheus scrape configuration keeps using that capability on
loopback, as it does today.

Serving distributed routes to shared users later would need two distinct
credential channels, a user credential and the operator capability. It is out
of scope until a reviewed design specifies both headers. That design needs tests
that each channel is validated independently, that neither can substitute for
the other, and that duplicate or conflicting values are refused.

## Authentication

- Per-user API tokens: at least 32 random bytes from a CSPRNG, shown once,
  stored only as SHA-256 digests and compared with `compare_digest`, as the
  operator capability already is.
- Native clients send `Authorization: Bearer <token>`.
- Browsers exchange a token once for a server-side session in an `HttpOnly`,
  `Secure`, `SameSite=Strict` cookie, with a 30-minute idle timeout and a
  12-hour absolute timeout. Tokens never enter browser storage. The existing
  header, Origin and Fetch Metadata checks stay mandatory, so the cookie is not
  enough on its own.
- TLS is mandatory for any non-loopback listener, terminated by the service or by
  a reverse proxy under the trust boundary below.
- Rejected alternatives: built-in passwords (password storage, reset and lockout
  flows add risk without need) and trusting identity headers from a proxy
  (unsafe unless every path to the backend strips and re-signs them). Single
  sign-on can be added later through a reviewed proxy design.

## Proxy-to-backend trust boundary

Bearer tokens and session cookies must never cross a network hop in cleartext,
and clients must not reach the backend except through the proxy. A shared
deployment uses exactly one of these upstreams:

- A Unix domain socket on the same host, in an owner-only directory shared only
  by the proxy and the backend. The backend binds no TCP listener.
- A container network on the same host, created as internal and attached only to
  the proxy and the backend. The backend publishes no host port.
- Mutually authenticated TLS from the proxy to the backend. The backend accepts
  only the pinned proxy client certificate.

In shared mode the backend refuses to start on any other listener. The proxy
overwrites forwarding headers instead of appending to them, and the backend never
uses forwarded values as identity. Host and Origin checks apply to the values the
backend receives. Tests must show that:

- a client connecting to the backend's address or socket directly, without the
  proxy, is refused;
- the backend's network attachments are exactly the proxy and the backend for
  the container-network option;
- the backend rejects a connection without the pinned client certificate for
  the TLS option.

## Administrative boundaries

- Filesystem paths, dataset allowlists, data directories, distributed
  configuration, TLS material and user management stay operator-owned host
  configuration, created and rotated with local commands. No HTTP route creates
  users, issues tokens or changes configuration.
- The administrator role covers cross-user visibility, cancellation and
  distributed control only.
- The distributed operator capability stays separate from user tokens and is not
  accepted on the shared listener. Worker mTLS and broker credentials stay
  separate and are never reused. Prometheus scraping keeps using the operator
  capability on loopback.

## Listener policy

- Defaults stay loopback. Shared mode requires an explicit setting together with
  configured users, explicit allowed Hosts and Origins, and TLS.
- Startup in shared mode fails closed if any of these is missing. The launcher
  and Compose profiles keep publishing `127.0.0.1` unless a separate, reviewed
  shared profile is selected.
- Allowed Hosts and Origins are exact values; wildcards and permissive CORS stay
  disabled.

## Credential handling

- Never log, export or record tokens, session cookies or their digests in
  evidence, receipts, diagnostics, metrics labels or URLs. Error bodies keep the
  existing sanitized `{"detail": "stable_code"}` form.
- Token and session stores use owner-only file permissions (POSIX `0600`, or an
  owner-only ACL on Windows) inside the operator-owned data directory.
- Each session records the credential it was issued from. The server checks that
  credential on every request. Revoking a user, or retiring or rotating a token,
  invalidates every session issued from the affected credentials. The next
  request with an old cookie fails with `401 authentication_required`, well
  before the 12-hour absolute timeout. Tests must cover a cookie issued before
  rotation. Rotation never changes resource ownership.

## Auditability

Shared mode appends one bounded JSON Lines record per security event:

- sign-in success and failure;
- session creation, expiry and revocation;
- role and ownership denials;
- cancellations of another user's work;
- every distributed control request.

Each record holds a UTC timestamp, request ID, principal ID (never a credential),
route template, action and stable result code. It does not include image paths
or request bodies. Retention is bounded and rotation is owned by the operator.
Audit records are separate from benchmark evidence and never alter it.

## Rejection cases

| Case                                                                | Response                                                      |
| ------------------------------------------------------------------- | ------------------------------------------------------------- |
| Missing, malformed, unknown or revoked token                        | `401 authentication_required` with `WWW-Authenticate: Bearer` |
| Expired session                                                     | `401 session_expired`                                         |
| Session issued from a revoked, retired or rotated token             | `401 authentication_required`                                 |
| Role too low                                                        | `403 role_forbidden`                                          |
| Another user's private resource                                     | `404 not_found`                                               |
| Disallowed Host                                                     | `403 invalid_host` (existing)                                 |
| Missing request header, disallowed Origin or cross-site request     | `403 request_forbidden` (existing)                            |
| Distributed route without the operator capability                   | `401 distributed_operator_required` (existing)                |
| Repeated authentication failures from one client                    | `429 too_many_requests` with `Retry-After`                    |
| Distributed route on the shared listener                            | `404 not_found`                                               |
| Shared mode without users, TLS, or explicit Hosts and Origins       | Startup refusal                                               |
| Shared mode with a backend listener outside the permitted upstreams | Startup refusal                                               |

Rejections happen in two phases:

1. **Before reading the body:** Host, request header, Origin and Fetch Metadata
   checks, then authentication, then the route's minimum role.
2. **After the existing bounded body parse, before admission or any state
   change:** principal-scoped idempotency replay, which can only return the
   requester's own record. For a new admission, the visibility of every
   referenced object follows, such as `dataset_id`, Reuse's `calibration_id`,
   and an import or job identifier.

Unauthenticated or under-privileged requests never cause a body read. An
invisible referenced object returns `404 not_found`, the same as an unknown one,
and leaves no admission, queue entry or receipt behind.

## Migration

- Local mode keeps its exact behavior. It maps every request to a built-in
  `local` principal with the administrator role and needs no credential.
- Switching to shared mode requires creating at least one administrator. Existing
  records are assigned to `local` in the access table, visible to administrators,
  and can be reassigned or shared explicitly. Their stored bytes and digests do
  not change.
- Switching back to local mode leaves the access table unused and keeps all data
  readable.

## Implementation increments

Each step needs its own approved pull request and tests:

1. Principal resolution and the access table, with local mode unchanged and
   tests proving identical loopback behavior.
2. Token store, local credential commands and bearer authentication with the
   rejection cases above, including the two-phase rejection order.
3. Ownership checks on every route group, including `404` for invisible
   resources, Reuse visibility, and principal-scoped benchmark and import
   replay. Tests cover matching and conflicting retries across two users.
4. Browser sessions with credential-bound invalidation, audit log and
   authentication rate limiting.
5. An opt-in shared deployment profile with TLS, one of the permitted upstreams,
   proxy-bypass tests and startup refusal checks. Distributed routes stay on
   loopback. Loopback profiles stay unchanged.

## Open decisions

- Whether viewers may see other users' shared work or only their own.
- Session timeout values and audit retention length.
