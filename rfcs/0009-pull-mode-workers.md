# RFC 0009: Pull-Mode Workers via HTTP/2-over-WebSocket Reverse Tunnel

- **Status:** Accepted
- **Scope:** `cairn-server`, `sdk/rust` (and future Go / TypeScript / Python SDKs)
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen; pull deployments use existing `deployments/<tenant>/<id>` JSON with `endpoint: "pull://<pool>"`)

## 1. Summary

This RFC adds **pull mode** to Cairnflow so application workers running behind NAT, private subnets, corporate firewalls, or local development laptops can serve Cairnflow invocations without exposing any public inbound HTTP port.

Workers initiate an outbound WebSocket connection to `GET /workers/connect` on any Cairnflow node using subprotocol `cairnflow.pull.v1`. Once upgraded, both sides reverse HTTP/2 roles over the WebSocket binary byte stream: the worker runs a standard HTTP/2 server (`GET /discover`, `POST /invoke/{service}/{handler}`) and the Cairnflow node runs a standard HTTP/2 client. Every existing Service Protocol v1–v6 feature—`REQUEST_RESPONSE`, `BIDI_STREAM`, keepalives, mid-turn `CANCEL`, wire v5 replay cache, wire v6 segmented values, gzip compression, and Ed25519 request identity—works unchanged inside the tunnel.

## 2. Motivation and Non-Goals

In push mode (`REQUEST_RESPONSE` and `BIDI_STREAM`), the Cairnflow runtime initiates HTTP connections to a deployment's URI. This fits serverless and publicly reachable services, but creates friction when:
- workers run inside private VPCs or on-prem networks with egress-only firewall rules,
- developers run workers on `localhost` against a remote cluster without third-party tunnels, or
- platforms sit behind HTTP/1.1-only proxies that buffer request bodies and break direct `BIDI_STREAM`.

**Non-goals:**
- Replacing Cairnflow's fair-queue scheduler or introducing a Temporal-style external task-queue polling protocol.
- Changing `cairn-engine`, `cairn-runtime`, `cairn-lifecycle`, or `DATA_FORMAT`.
- Writing worker heartbeats to object storage (0 S3 PUTs for worker liveness).

## 3. Transport Protocol (`cairnflow.pull.v1`)

### 3.1 Handshake & Authentication

A worker connects to any Cairnflow ingress node via HTTP/1.1 WebSocket upgrade:

```text
GET /workers/connect?pool=<pool>[&activate=true|false] HTTP/1.1
Authorization: Bearer <tenant-admin-or-cluster-admin-key>
Sec-WebSocket-Protocol: cairnflow.pull.v1
x-cairn-max-concurrency: <optional positive integer, default 100>
```

- **Auth & Tenant Binding:** `GET /workers/connect` requires `Capability::Operate` (`admin` or `cluster-admin`), matching `POST /deployments`. The tenant is derived from the authenticated identity (`acting_tenant`). A worker for tenant A can never serve or register deployments for tenant B.
- **Connection Cap:** Each open worker WebSocket holds one `TenantSlot` (`--max-open-streams-per-tenant`) for its entire lifetime.
- **Pool Name Validation:** `<pool>` must be 1–128 ASCII characters from `[A-Za-z0-9._-]`.
- **Node HTTP Loop:** `node/http.rs` keeps HTTP/1.1-only parsing and slowloris/body timers, enabling `serve_connection_with_upgrades` so WebSocket upgrade requests (`101 Switching Protocols`) succeed.

### 3.2 HTTP/2 Role Reversal over WebSocket

After upgrade, the WebSocket carries binary frames containing raw HTTP/2 bytes:
- **Worker side:** runs an HTTP/2 server (`hyper::server::conn::http2`) on the `WsByteStream`, setting `SETTINGS_MAX_CONCURRENT_STREAMS` to the worker's concurrency cap.
- **Node side:** runs an HTTP/2 client (`hyper::client::conn::http2`) on the `WsByteStream`, with periodic HTTP/2 PING keepalives to detect half-open TCP drops.
- Text WebSocket frames are ignored; WebSocket Close or stream EOF closes the HTTP/2 connection and removes the worker from the node's `TunnelPool`.

### 3.3 Auto-Discovery and Immutable Revisions

Immediately after the HTTP/2 handshake succeeds (before accepting invocations):
1. The node calls `GET /discover` inside the tunnel (signing with the tenant's Ed25519 request identity if enabled, and enforcing `--deploy-require-identity`, `--deploy-require-compression`, `max-deployments=`, and tenant state).
2. The node builds a `Deployment` with `endpoint = "pull://<pool>"` (keeping `BIDI_STREAM` if declared—no TLS proxy buffering exists inside the tunnel!).
3. **Revision Reuse vs New Revision:**
   - The node inspects existing deployments for `(tenant, endpoint == "pull://<pool>")`.
   - If an existing deployment matches the manifest semantically (`wire_version`, `protocol_mode`, `services`, `request_identity`, `rr_compression`, `replay_cache`), the worker attaches directly to that `deployment.id`—enabling horizontal scaling across N worker replicas with zero extra deployments.
   - If the manifest changed (or none exists yet), the node registers a new immutable `deployment.id` in `DeploymentStore` and (when `activate=true`) advances the tenant's catalog pointers to the new `deployment.id`. Existing workers running the previous revision remain attached to the old `deployment.id` so pinned in-flight invocations finish cleanly without replay mismatches.
4. Once attached, the node wakes local partitions (`deployments_changed`) so any invocations waiting on that deployment resume immediately.

## 4. Invocation Routing (Single-Node and Multi-Node)

When `invoker::call` (`REQUEST_RESPONSE`) or `invoker::open_bidi` (`BIDI_STREAM`) targets a deployment whose `endpoint` starts with `pull://`:
1. **Local Fast Path (0 hops):** The node queries its local `TunnelPool` for `(tenant, deployment_id)` (choosing the worker with the lowest active stream count under its concurrency cap). If found, it opens an HTTP/2 request directly over that worker's tunnel.
2. **Cluster 1-Hop Internal Proxy:** If no local worker is connected for `(tenant, deployment_id)` and a `ClusterSecret` is configured, the node queries peers in `RoutingTable` (cached briefly in memory, refreshed on miss via `GET /internal/pull/workers`) to find a peer holding a connected worker for `(tenant, deployment_id)`:
   - For `REQUEST_RESPONSE`: sends a signed `POST /internal/pull/rr` to that peer, which dispatches into its local `TunnelPool` and streams back the response (preserving status, headers including `cairn-replay*` / `cairn-affinity`, and body).
   - For `BIDI_STREAM`: opens a signed WebSocket `GET /internal/pull/bidi` to that peer's internal port, which bridges binary frames full-duplex directly into the worker's HTTP/2 stream (including mid-turn `CANCEL`, keepalives, and clean `END_STREAM` close).
3. **No Worker Online:** Returns `InvokeError::Transport("no connected pull worker for ...")`. The turn retries with standard exponential backoff until a worker connects.
4. **D16 Compliance:** Every tunnel lookup, local HTTP/2 stream, and internal proxy call executes strictly outside the engine lock (`&Released`).

## 5. Graceful Shutdown and Resilience

- **Worker shutdown:** On `SIGINT`/`SIGTERM`, the worker initiates an HTTP/2 `GOAWAY` (no new streams), lets in-flight turns finish up to its drain timeout, and closes the WebSocket cleanly.
- **Worker reconnect:** On disconnect or transient error, the SDK reconnects with exponential backoff and jitter.
- **Server shutdown:** Dropping `TunnelPool` connections closes worker WebSockets cleanly; workers reconnect to surviving cluster nodes.

## 6. Security Invariants

- `pull://` URIs are rejected on `POST /deployments` (pull deployments can only be created by an authenticated worker connecting to `GET /workers/connect`).
- `pull://` URIs never reach `TenantHttp` / outbound egress.
- Every internal pull route (`/internal/pull/*`) is protected by `require_cluster_signature` (HMAC-SHA256 with `ClusterSecret`) and never hops more than once.
- Ed25519 request identity (`x-cairn-signature-scheme` and `x-cairn-jwt-v1`) is still signed by the runtime and verified by the SDK inside the tunnel using host `"pull.<pool>"`. Internal `ClusterSecret` HMAC headers (`x-cairn-timestamp`, `x-cairn-signature`, `x-cairn-content-sha256`) are never forwarded to customer workers.

## 7. Deviations from the Accepted Version

1. **First-class `revision`, safe rolling deploy, and intentional rollback (§3.1, §3.3):**
   - `GET /workers/connect?pool=<pool>[&activate=true|false|force][&revision=<rev>]` accepts an optional `revision` identifier (1–128 ASCII characters from `[A-Za-z0-9._:@/-]`, e.g., git SHA or container image digest). `Deployment` stores `revision: Option<String>` and `same_pull_revision` compares `revision` alongside the manifest fields so code-only deploys with a distinct `revision` allocate a fresh immutable `deploymentId` and avoid `JournalMismatch` on long-running pinned invocations.
   - When an older worker reconnects while the service's current deployment already has healthy connected workers, the server does **not** automatically promote the older `existingId` back to current (`activate=true` attaches without silently rolling back). Intentional rollbacks remain supported via `?activate=force`, explicit `PUT /services/{service}/revision`, or rolling forward with a new `revision`.
2. **Pull-Mode WebSocket Close codes (§3.2, §5, §6):**
   - Server-initiated disconnects use explicit RFC 6455 application close codes (2-byte big-endian payload on opcode `0x8`):
     - `4401` (`key_revoked`): the API key that authenticated the tunnel was revoked; workers must stop reconnecting and surface a terminal auth error.
     - `4403` (`tenant_suspended` / `forbidden`): the tenant was suspended, deleting, or purged; workers must stop reconnecting and surface a terminal error.
     - `4409` (`conflict`): worker registration/attachment conflict (e.g., pool/revision conflict); workers must surface the reason.
     - `4410` (`deployment_deleted`): the attached deployment was deleted; workers must stop reconnecting to that revision (or re-discover if reconfigured).
3. **Worker inspection endpoint (`GET /workers`):**
   - `GET /workers[?scope=local|cluster][&tenant=<t>]` (requires `Capability::View`, tenant-scoped) returns `{ "scope": "local"|"cluster", "partial": bool, "missing": [string], "workers": [{ "workerId": string, "node": string, "pool": string, "deploymentId": string, "revision"?: string, "services": [string], "inflight": integer, "maxConcurrency": integer, "connectedAtMs": integer, "attachedToNonCurrent": bool }] }`.
   - `attachedToNonCurrent: true` flags workers attached to an older deployment while the current deployment has zero online workers (helping operators detect stalled rollouts or rollbacks).
