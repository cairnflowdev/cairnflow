// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Extension seams for embedding binaries built on top of `cairn-server`.
//!
//! All traits and types here are neutral infrastructure: core `cairnflow` contains no
//! commercial, billing, or provider-specific logic. An embedding binary implements one or
//! more of [`StoreDecorator`], [`crate::otel::TelemetrySink`],
//! [`crate::egress::TenantEgressHook`], and [`NodeExtension`], and passes them via
//! [`crate::node::NodeConfig`] or [`BinaryHooks`].
//!
//! # Security invariants
//!
//! - **Fail-closed auth:** [`crate::auth::declared_caps`] always takes precedence over
//!   extension routes, `Role::Metrics` stays restricted to `GET /metrics`, and
//!   [`validate_declared_routes`] rejects any extension route that collides with a core route.
//! - **No silent unaudited mutations:** every mutating extension route (any method other than
//!   `GET` or `HEAD`) must declare an explicit [`crate::audit::Class`] in
//!   [`ExtensionRoutes::declared_routes`]; `node::start` refuses to boot otherwise.
//! - **Bounded lifecycle:** registry refresh callbacks run concurrently under one bounded
//!   timeout and only on healthy rounds; shutdown runs all extensions concurrently under one
//!   shared `SHUTDOWN_STEP` budget; partial startup failures roll back already-started
//!   extensions.

use {
    crate::{
        audit::{Class, ExtraAuditClass},
        auth::{ClusterSecret, ExtraCaps, Identity, Need},
        ingress::QueueIngress,
        node::NodeConfig,
        registry_sync::RegistrySync,
        tenants::TenantSettings,
        tunnel::{PullWorkerSummary, TunnelPool},
    },
    axum::{
        handler::Handler,
        http::{Extensions, HeaderMap, Method, StatusCode},
        routing::{delete, get, patch, post, put},
        Router,
    },
    cairn_store::{ObjectStores, Session, StoreTier, TenantId},
    slatedb::object_store::ObjectStore,
    std::{future::Future, pin::Pin, sync::Arc, time::Duration},
    tokio::sync::watch,
};

/// Post-auth ingress guard hook evaluated after authentication, capability checks, and
/// tenant-state checks. Returning `Err((status, msg))` rejects the request with a JSON
/// error body before reaching any route handler.
pub trait IngressGuard: Send + Sync {
    fn check(
        &self,
        headers: &HeaderMap,
        extensions: &Extensions,
        identity: Option<&Identity>,
    ) -> Result<(), (StatusCode, String)>;
}

/// Boxed `Send` future returned by async extension lifecycle hooks.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Wraps each underlying [`ObjectStore`] tier opened by a node or `cairn-ctl` (for example,
/// client-side encryption / BYOK or store-level observability).
///
/// Applied in `node::start` **after** `exclusive_local` and **before** `with_disk_cache`,
/// so every cluster object, WAL stripe, range SST, and manifest passes through the
/// decorator transparently.
pub trait StoreDecorator: Send + Sync {
    fn decorate(&self, tier: StoreTier, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>;
}

/// Neutral handle allowing a [`NodeExtension`] to discover peer nodes in the same cluster
/// and send HMAC-authenticated requests to peer `/internal/*` routes.
#[derive(Clone)]
pub struct ClusterPeers {
    self_address: String,
    session: Session,
    secret: ClusterSecret,
    client: reqwest::Client,
}

impl ClusterPeers {
    pub(crate) fn new(
        self_address: String,
        session: Session,
        secret: ClusterSecret,
        client: reqwest::Client,
    ) -> Self {
        Self {
            self_address,
            session,
            secret,
            client,
        }
    }

    /// This node's own advertised internal URL (`http://<advertise_host>:<internal_port>`).
    pub fn self_address(&self) -> &str {
        &self.self_address
    }

    /// Cached internal URLs of currently known live peers (excluding this node).
    pub fn peer_addresses(&self) -> Vec<String> {
        self.session
            .membership()
            .peer_addresses()
            .into_iter()
            .filter(|a| a != &self.self_address)
            .collect()
    }

    /// Freshly discovers live peer internal URLs from the bucket's session records (excluding
    /// this node).
    pub async fn discover_peer_addresses(&self) -> Vec<String> {
        self.session
            .membership()
            .discover_peers()
            .await
            .into_iter()
            .filter(|a| a != &self.self_address)
            .collect()
    }

    /// Internal HTTP client (no redirects, no proxy env) for building requests to peer
    /// `/internal/*` routes.
    pub fn internal_client(&self) -> &reqwest::Client {
        &self.client
    }

    /// Signs and sends a node-to-node request using the cluster's HMAC [`ClusterSecret`].
    pub async fn send_internal(
        &self,
        req: reqwest::RequestBuilder,
    ) -> reqwest::Result<reqwest::Response> {
        self.secret.send(&self.client, req).await
    }
}

/// Runtime handles provided to [`NodeExtension::routes`], [`NodeExtension::start`], and
/// [`NodeExtension::on_registry_refresh`].
#[derive(Clone)]
pub struct ExtensionContext {
    /// Decorated object stores of this node (main + optional WAL tier). Extensions store
    /// persistent state under `ext/cluster/<rel>` or `ext/tenants/<tenant>/<rel>`.
    pub stores: ObjectStores,
    /// Stable node identifier (`--node-id`).
    pub node_id: String,
    /// Live tenant settings registry (limits, states, identity keys).
    pub tenant_settings: Option<TenantSettings>,
    /// In-process durable queue enqueue handle (shares validation and backpressure with HTTP).
    pub queues: QueueIngress,
    /// Peer discovery and HMAC-signed node-to-node `/internal/*` client.
    pub cluster: ClusterPeers,
    /// Cluster-level registry change notifier: extensions wrap bucket registry writes in
    /// [`RegistrySync::write`] to bump/seal `control/registry-gen` and wake peers (< 500 ms).
    pub registry_sync: RegistrySync,
    /// Shutdown signal: becomes `true` as soon as graceful shutdown begins.
    pub shutdown: watch::Receiver<bool>,
    /// Local pull-mode worker tunnel pool (exposed read-only via [`Self::pull_workers`]).
    pub(crate) tunnels: TunnelPool,
}

impl ExtensionContext {
    /// Read-only snapshot of pull-mode workers currently connected to this node.
    /// When `tenant` is `Some`, filters to workers belonging to that tenant.
    pub fn pull_workers(&self, tenant: Option<&TenantId>) -> Vec<PullWorkerSummary> {
        let all = self.tunnels.connected_deployments();
        match tenant {
            None => all,
            Some(t) => all.into_iter().filter(|w| w.tenant == t.as_str()).collect(),
        }
    }
}

/// Declarative contract for one HTTP route added to the ingress port by a [`NodeExtension`].
///
/// Declaring every route here lets `node::start` enforce:
/// 1. No route collides with a core `cairnflow` route.
/// 2. Every mutating route (method other than `GET` or `HEAD`) has an explicit
///    [`crate::audit::Class`] — either `Class::Object("ext.action")` or an explicit
///    `Class::Exempt("reason")` — so extension mutations cannot be silently unaudited.
/// 3. Auth capabilities and object-level audit classification come from a single source of
///    truth.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredRoute {
    /// Uppercase HTTP method (`"GET"`, `"HEAD"`, `"POST"`, `"PUT"`, `"DELETE"`, `"PATCH"`).
    pub method: &'static str,
    /// Route pattern with `{param}` or `{*tail}` segments (matching `axum` and `audit::CLASSES`).
    pub path: &'static str,
    /// Required capability (`Need::Any(...)` or `Need::Open`).
    pub need: Need,
    /// Audit classification. **Required (`Some`)** for every method other than `GET` and `HEAD`.
    pub audit: Option<crate::audit::Class>,
}

/// Routes and policies contributed by a [`NodeExtension`].
#[derive(Default)]
pub struct ExtensionRoutes {
    /// Additional routes merged onto the public ingress router (inside auth/audit layers).
    pub ingress: Option<Router>,
    /// Additional routes merged onto the HMAC-authenticated `/internal/*` router.
    pub internal: Option<Router>,
    /// Declarative capability and audit entries for every route in [`Self::ingress`].
    ///
    /// Every route mounted in `ingress` must have a matching entry here (unclassified paths
    /// fail closed to `Cluster` in auth). Every mutating route (not `GET`/`HEAD`) **must**
    /// set `audit: Some(...)`; `node::start` rejects extensions that omit it.
    pub declared_routes: Vec<DeclaredRoute>,
    /// Extra top-level path segments (beyond those automatically derived from
    /// [`Self::declared_routes`]) that `--ui-base-path` must not collide with.
    pub reserved_prefixes: Vec<&'static str>,
}

/// Type-safe builder for [`ExtensionRoutes`] that couples every mounted ingress route with
/// its [`DeclaredRoute`] capability and [`Class`] audit classification so an extension
/// cannot mount an undeclared or unaudited mutating route by accident.
#[derive(Default)]
pub struct ExtensionRouterBuilder {
    ingress: Router,
    has_ingress: bool,
    internal: Option<Router>,
    declared_routes: Vec<DeclaredRoute>,
    reserved_prefixes: Vec<&'static str>,
}

impl ExtensionRouterBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get<H, T>(mut self, path: &'static str, handler: H, need: Need) -> Self
    where
        H: Handler<T, ()>,
        T: 'static,
    {
        self.ingress = self.ingress.route(path, get(handler));
        self.has_ingress = true;
        self.declared_routes.push(DeclaredRoute {
            method: "GET",
            path,
            need,
            audit: None,
        });
        self
    }

    pub fn post<H, T>(mut self, path: &'static str, handler: H, need: Need, audit: Class) -> Self
    where
        H: Handler<T, ()>,
        T: 'static,
    {
        self.ingress = self.ingress.route(path, post(handler));
        self.has_ingress = true;
        self.declared_routes.push(DeclaredRoute {
            method: "POST",
            path,
            need,
            audit: Some(audit),
        });
        self
    }

    pub fn put<H, T>(mut self, path: &'static str, handler: H, need: Need, audit: Class) -> Self
    where
        H: Handler<T, ()>,
        T: 'static,
    {
        self.ingress = self.ingress.route(path, put(handler));
        self.has_ingress = true;
        self.declared_routes.push(DeclaredRoute {
            method: "PUT",
            path,
            need,
            audit: Some(audit),
        });
        self
    }

    pub fn delete<H, T>(mut self, path: &'static str, handler: H, need: Need, audit: Class) -> Self
    where
        H: Handler<T, ()>,
        T: 'static,
    {
        self.ingress = self.ingress.route(path, delete(handler));
        self.has_ingress = true;
        self.declared_routes.push(DeclaredRoute {
            method: "DELETE",
            path,
            need,
            audit: Some(audit),
        });
        self
    }

    pub fn patch<H, T>(mut self, path: &'static str, handler: H, need: Need, audit: Class) -> Self
    where
        H: Handler<T, ()>,
        T: 'static,
    {
        self.ingress = self.ingress.route(path, patch(handler));
        self.has_ingress = true;
        self.declared_routes.push(DeclaredRoute {
            method: "PATCH",
            path,
            need,
            audit: Some(audit),
        });
        self
    }

    pub fn internal(mut self, router: Router) -> Self {
        self.internal = Some(match self.internal {
            Some(prev) => prev.merge(router),
            None => router,
        });
        self
    }

    pub fn reserve_prefix(mut self, prefix: &'static str) -> Self {
        self.reserved_prefixes.push(prefix);
        self
    }

    pub fn build(self) -> ExtensionRoutes {
        ExtensionRoutes {
            ingress: self.has_ingress.then_some(self.ingress),
            internal: self.internal,
            declared_routes: self.declared_routes,
            reserved_prefixes: self.reserved_prefixes,
        }
    }
}

/// Pluggable extension attached to a `cairnflow` node.
pub trait NodeExtension: Send + Sync {
    /// Short, stable name used in logs and startup diagnostics.
    fn name(&self) -> &'static str;

    /// Optional HTTP routes, route declarations, and UI-reserved prefixes contributed by
    /// this extension. Called once during `node::start` before the HTTP servers bind.
    fn routes(&self, _ctx: &ExtensionContext) -> ExtensionRoutes {
        ExtensionRoutes::default()
    }

    /// Starts background work (connectors, caches, exporters) after the node's stores and
    /// ingress router are ready. Returning `Err` aborts node startup and triggers graceful
    /// `shutdown()` on all previously started extensions.
    fn start<'a>(&'a self, _ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    /// Called after a **healthy** registry refresh round in `RefreshLoop` (never called on
    /// failed store rounds). Bounded by a shared timeout so a slow extension cannot stall
    /// key revocations or tenant suspensions.
    fn on_registry_refresh<'a>(&'a self, _ctx: &'a ExtensionContext) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Graceful shutdown hook called concurrently across all extensions under one shared
    /// `SHUTDOWN_STEP` timeout before the engines seal and the cluster session closes.
    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// Appends Prometheus text-format metrics (`# HELP`, `# TYPE`, samples) to `out` on
    /// `GET /metrics`.
    fn render_metrics(&self, _out: &mut String) {}
}

/// Mutator callback passed to [`BinaryHooks::configure`].
pub type ConfigureHook = Box<dyn FnOnce(&mut NodeConfig) -> Result<(), String> + Send>;

/// Hooks passed to [`crate::cli::run_binary`] / [`crate::cli::run_binary_with_args`] by an
/// embedding binary so it can reuse the full `cairnflow` CLI, flags, profiles, and graceful
/// shutdown loop while injecting custom extensions, store decorators, egress hooks, telemetry
/// sinks, or UI runtime configuration.
#[derive(Default)]
pub struct BinaryHooks {
    /// Optional mutator called after standard CLI arguments and `--profile saas` are applied,
    /// right before `node::start`.
    pub configure: Option<ConfigureHook>,
}

/// Matches a concrete request `path` against a route `pattern` containing `{param}` or
/// `{*tail}` segments (same rules as [`crate::audit::match_route`]).
pub(crate) fn match_route_pattern(pattern: &str, path: &str) -> bool {
    let segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let pat: Vec<&str> = pattern.trim_start_matches('/').split('/').collect();
    let mut i = 0;
    for (j, p) in pat.iter().enumerate() {
        if p.starts_with("{*") {
            return segs.len() > j;
        }
        let Some(s) = segs.get(i) else {
            return false;
        };
        if !(p.starts_with('{') || p == s) || s.is_empty() {
            return false;
        }
        i += 1;
    }
    i == segs.len()
}

/// Validates all [`DeclaredRoute`] entries from an extension:
/// - rejects empty or non-leading-slash paths;
/// - rejects collisions with core `cairnflow` routes (`auth::declared_caps`);
/// - rejects any mutating method (`!= "GET" && != "HEAD"`) missing an `audit` classification.
pub(crate) fn validate_declared_routes(
    ext_name: &str,
    routes: &[DeclaredRoute],
) -> Result<(), String> {
    for r in routes {
        if !r.path.starts_with('/') || r.path.len() < 2 {
            return Err(format!(
                "extension {ext_name:?} declared invalid route path {:?}",
                r.path
            ));
        }
        let method = Method::from_bytes(r.method.as_bytes()).map_err(|_| {
            format!(
                "extension {ext_name:?} declared invalid HTTP method {:?} for {:?}",
                r.method, r.path
            )
        })?;
        // Check against core routes by substituting sample segments for `{param}` / `{*tail}`.
        let sample = sample_path(r.path);
        if crate::auth::declared_caps(&method, &sample).is_some() {
            return Err(format!(
                "extension {ext_name:?} route `{} {}` collides with a core route",
                r.method, r.path
            ));
        }
        let is_read = method == Method::GET || method == Method::HEAD;
        if !is_read && r.audit.is_none() {
            return Err(format!(
                "extension {ext_name:?} mutating route `{} {}` must declare an audit::Class \
                 (Class::Object or Class::Exempt)",
                r.method, r.path
            ));
        }
    }
    Ok(())
}

/// Substitutes placeholder segments (`{x}` -> `x`, `{*x}` -> `x/y`) to test a route pattern
/// against core `auth::declared_caps`.
fn sample_path(pattern: &str) -> String {
    let mut out = String::new();
    for seg in pattern.trim_start_matches('/').split('/') {
        out.push('/');
        if seg.starts_with("{*") {
            out.push_str("a/b");
        } else if seg.starts_with('{') && seg.ends_with('}') {
            out.push_str("sample");
        } else {
            out.push_str(seg);
        }
    }
    out
}

/// Builds a combined [`ExtraCaps`] resolver from validated [`DeclaredRoute`] entries.
pub(crate) fn compile_caps(routes: Vec<DeclaredRoute>) -> Option<ExtraCaps> {
    if routes.is_empty() {
        return None;
    }
    let routes = Arc::new(routes);
    Some(Arc::new(move |method: &Method, path: &str| {
        let m = method.as_str();
        routes
            .iter()
            .find(|r| r.method == m && match_route_pattern(r.path, path))
            .map(|r| r.need)
    }))
}

/// Builds a combined [`ExtraAuditClass`] resolver from validated [`DeclaredRoute`] entries
/// covering every route with an explicit [`Class`] (including [`Class::Exempt`], so
/// fail-closed `audit::object_layer` distinguishes declared exemptions from undeclared
/// mutations).
pub(crate) fn compile_audit(routes: Vec<DeclaredRoute>) -> Option<ExtraAuditClass> {
    let audited: Vec<(&'static str, &'static str, Class)> = routes
        .into_iter()
        .filter_map(|r| r.audit.map(|class| (r.method, r.path, class)))
        .collect();
    if audited.is_empty() {
        return None;
    }
    let audited = Arc::new(audited);
    Some(Arc::new(move |method: &str, path: &str| {
        audited
            .iter()
            .find(|(m, pat, _)| *m == method && match_route_pattern(pat, path))
            .map(|(_, pat, class)| (*pat, *class))
    }))
}

/// Extracts top-level path segments from `routes` to reserve against `--ui-base-path`.
pub(crate) fn reserved_prefixes_from(routes: &[DeclaredRoute]) -> Vec<&'static str> {
    let mut out = Vec::new();
    for r in routes {
        if let Some(first) = r.path.trim_start_matches('/').split('/').next() {
            if !first.is_empty() && !first.starts_with('{') && !out.contains(&first) {
                out.push(first);
            }
        }
    }
    out
}

/// Shuts down all extensions **concurrently** under one shared `budget` timeout (never
/// sequentially summing `N * budget` against the node's 20 s `SIGTERM` cap).
pub(crate) async fn shutdown_extensions(extensions: &[Arc<dyn NodeExtension>], budget: Duration) {
    if extensions.is_empty() {
        return;
    }
    let mut set = tokio::task::JoinSet::new();
    for ext in extensions {
        let ext = Arc::clone(ext);
        set.spawn(async move {
            let name = ext.name();
            ext.shutdown().await;
            name
        });
    }
    let join_all = async {
        while let Some(res) = set.join_next().await {
            if let Err(e) = res {
                tracing::warn!(error = %e, "extension shutdown task panicked");
            }
        }
    };
    if tokio::time::timeout(budget, join_all).await.is_err() {
        tracing::warn!(
            budget_ms = budget.as_millis() as u64,
            "one or more extensions exceeded shared shutdown budget"
        );
        set.abort_all();
    }
}
