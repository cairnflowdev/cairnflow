# RFC 0002: Node Extension Seams and `ext/` Bucket Prefix

- **Status:** Accepted
- **Scope:** `cairn-store`, `cairn-server`
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen; `ext/` is read leniently and absent ≡ empty)

## 1. Summary

This RFC defines a minimal, neutral set of Rust extension seams so downstream binaries built on
top of `cairn-server` and `cairn-store` can add custom object-store decorators, per-tenant
telemetry sinks, per-tenant egress hooks, in-process queue ingestion, HTTP routes, metrics, and
UI bootstrap metadata without forking core `cairnflow` or leaking deployment-specific policy
into the core repository.

## 2. Motivation and Non-Goals

Core `cairnflow` ships as a standalone open-source durable execution engine. Operators and
downstream distributions often need environment-specific integrations (for example, client-side
envelope encryption on the object store, per-tenant OTLP routing, private-network egress tunnels,
or custom operational endpoints) while keeping the exact storage engine, lease protocol, and CLI
semantics of upstream `cairnflow`.

**Non-goals:**
- Dynamic plugin loading (`.so` / WASM). Extensions are compiled in Rust against `cairn-server`.
- Allowing extensions to bypass core security boundaries (auth fail-closed rules, egress IP/redirect
  defences, or data-plane audit logging).
- Changing `DATA_FORMAT` or altering core range-DB keyspaces.

## 3. Storage Seams (`cairn-store`)

### 3.1 `ObjectStores::map_stores` and `StoreTier`

`ObjectStores::map_stores(self, f: impl Fn(StoreTier, Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>)`
wraps each tier (`StoreTier::Main`, and `StoreTier::Wal` when split) with a caller-supplied
`ObjectStore` decorator. In `node::start`, `StoreDecorator` is applied **after**
`ObjectStores::exclusive_local` and **before** `ObjectStores::with_disk_cache`, ensuring every
cluster object, shared WAL stripe, range SST, and manifest passes through the decorator while
local cache reads still hit the disk cache.

`cairn-ctl` exposes `cairn_server::ctl::cli::run_with_decorator` so offline repair, verification,
and backup binaries open the exact same decorated store.

### 3.2 `ext/` Bucket Prefix and Tenant Purge (`PrefixKind::Ext`)

Two lenient object policies are added to `OBJECT_POLICIES` (`crates/cairn-store/src/format.rs`):

| Object pattern | Read mode | Ownership & Lifecycle |
|---|---|---|
| `ext/cluster/<rel>` | Lenient | Cluster-scoped extension state; core never reads or overwrites it. Included in full cluster backups (not copied by `cairn-ctl fork`, which copies a fixed core list). |
| `ext/tenants/<tenant>/<rel>` | Lenient | Tenant-scoped extension state; core never reads or overwrites it. Reclaimed automatically on tenant purge through `PrefixKind::Ext` (`crates/cairn-store/src/tenant_purge.rs`) via the standard trash + delete-proof gate. |

Because both prefixes are lenient and absent means no extension state, `DATA_FORMAT` stays at 10
and no migration step is required.

## 4. Runtime Seams (`cairn-server`)

### 4.1 Library-Exposed CLIs (`cli` and `ctl::cli`)

The CLI logic of `cairnflow` (`src/cli.rs`) and `cairn-ctl` (`src/ctl/cli.rs`) lives in the
`cairn-server` library crate, while `src/main.rs` (keeping `#[global_allocator]` exclusively in
the binary) and `src/bin/cairn-ctl.rs` remain thin entrypoints. Embedding binaries call
`cli::run_binary` / `cli::run_binary_with_args` with `BinaryHooks` to reuse all standard flags,
`--profile saas`, and graceful shutdown handling.

### 4.2 `TelemetrySink` (`otel.rs`, `streams.rs`, `engine_pool.rs`)

`TelemetrySink` receives raw `$trace` and `$log` payloads synchronously on stream append, tagged
with `tenant: Option<&TenantId>`:
- `Some(&tenant)` for streams bound to a tenant (including `TenantId::default()` on unauthenticated
  single-tenant clusters);
- `None` for unbound streams, so sinks never conflate unbound streams with `"default"`.

Unlike the built-in shared operator OTLP exporter (`offer_trace` / `offer_log`), which
`--no-user-otlp` / `--profile saas` disables so a shared collector does not mix tenants, a
`TelemetrySink` installed by an embedding binary receives attributed records so it can route per
tenant. `StreamBook::with_telemetry` attaches the sink at construction time so a single `NodeRam`
ledger is always shared across all hubs.

### 4.3 Policy-Preserving `TenantEgressHook` (`egress.rs`)

Core passes `Option<&TenantId>` through `egress::send_for_tenant` at all tenant call sites
(`discovery::discover_for`, `discovery::probe_bidi_for`, `invoker::call`, `invoker::call_detached`,
`invoker::open_bidi`; cluster-level OIDC fetches in `auth/oidc.rs` pass `None`).

`TenantEgressHook::resolve(tenant, url, h2c)` returns `EgressOverride`:
- `Default`: use the node's default `TenantHttp` client and full three-layer `EgressPolicy`.
- `Deny(Denied)`: reject immediately with `403 egress_denied`.
- `Client(TenantClient)`: use a sealed `TenantClient` constructed **only** via:
  - `EgressPolicy::build_client`: runs the caller's customizer (e.g., mTLS client cert) first,
    then unconditionally enforces `.no_proxy()`, `redirect::Policy::none()`,
    `TENANT_CONNECT_TIMEOUT`, `PolicyResolver`, `PeerGuardLayer`, and layer-1 `check_url`.
  - `EgressPolicy::build_tunnel_client`: explicit tenant-isolated tunnel proxy (e.g., PrivateLink
    or WireGuard egress proxy). Bypasses `deny_private`/`deny_cidr` on the target URL while still
    unconditionally enforcing `check_scheme` (`--egress-require-https`), `redirect::Policy::none()`,
    `TENANT_CONNECT_TIMEOUT`, and ambient proxy stripping.

### 4.4 In-Process `QueueIngress` (`ingress/queues.rs`)

`QueueIngress::enqueue` shares a single `enqueue_tail` implementation with HTTP
`POST .../queues/{name}/messages`. It computes batch bytes over payload, key, **and all header
keys and values** before enforcing `max-queue-batch-bytes` and `queue_inflight` backpressure.

In-process callers run inside the trusted node process and bypass HTTP authentication and per-key
HTTP rate-limit buckets; extensions are responsible for authenticating and rate-limiting external
producers before calling `QueueIngress::enqueue`.

### 4.5 `NodeExtension`, Declared Routes, and Bounded Lifecycle (`ext.rs`, `node/`)

Extensions implement `NodeExtension` (`name`, `routes`, `start`, `on_registry_refresh`,
`shutdown`, `render_metrics`):
- **Auth & Audit enforcement:** Every ingress route is declared in
  `ExtensionRoutes::declared_routes` (`DeclaredRoute { method, path, need, audit }`). At startup,
  `node::start` rejects any route colliding with a core route (`auth::declared_caps`), and rejects
  any mutating route (`method` other than `GET`/`HEAD`) whose `audit` is `None`. Core routes
  always win in `Auth::need_for`, unclassified paths fail closed to `Cluster`, and `Role::Metrics`
  stays restricted to `GET /metrics`.
- **UI base-path reservation & `config.json`:** Top-level path segments of declared routes (plus
  `reserved_prefixes`) are checked against `--ui-base-path`. `UiConfig::runtime_config` is served
  at `GET <base>/config.json` (`Cache-Control: no-store`) **unauthenticated** on the ingress port;
  only public UI bootstrap metadata may be placed there.
- **Startup rollback:** If extension `N + 1` returns `Err` from `start()`, `node::start` signals
  shutdown and runs bounded parallel `shutdown()` on extensions `1..=N` before returning.
- **Bounded registry refresh:** `RefreshLoop` invokes `on_registry_refresh` only after healthy
  rounds (`!failed`), running all extensions concurrently under one `EXT_REFRESH_TIMEOUT` (5 s)
  cap so a slow extension cannot stall key revocations or tenant suspensions.
- **Parallel shutdown:** `RunningNode::shutdown` signals `ext_shutdown` and runs all extension
  `shutdown()` futures concurrently under one shared `SHUTDOWN_STEP` (5 s) budget before engines
  seal.

## 5. Security Review Summary

The following trust boundaries were checked and pinned by integration tests (`tests/node_extensions.rs`,
`tests/egress_policy.rs`, `src/streams.rs`, `src/ingress/queues.rs`):
1. **Auth fail-closed:** `declared_caps` precedes `extra_caps`; core collisions fail at startup;
   `Role::Metrics` is rejected (`403`) on extension routes.
2. **Audit coverage:** Mutating extension routes without `Class::Object` or explicit `Class::Exempt`
   fail at startup (`node_start_refuses_unaudited_mutation_and_core_collision`).
3. **Egress defences:** `TenantClient` is sealed; `build_client` overwrites redirect/proxy/DNS/peer
   settings after customization (`egress_hook_custom_client_still_enforces_ip_and_redirect_policy`);
   `build_tunnel_client` enforces `--egress-require-https` and no-redirect (`egress_hook_tunnel_client_enforces_scheme`).
4. **Queue batch accounting:** In-process `QueueIngress::enqueue` counts header bytes in
   `max-queue-batch-bytes` (`queue_ingress_enforces_header_bytes_in_batch_limit`).
5. **Unauthenticated UI metadata:** `UiConfig::runtime_config` is documented as world-readable and
   restricted to non-secret bootstrap metadata.
6. **Liveness under extension faults:** `RefreshLoop` caps extension refresh under one 5 s timeout
   and skips failed store rounds; `shutdown` runs extensions concurrently under one 5 s budget.

## 6. Deviations from the accepted version

None.
