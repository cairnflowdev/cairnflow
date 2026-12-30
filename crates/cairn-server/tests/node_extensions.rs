// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Integration tests for node extension seams (`cairn_server::ext`), fail-closed auth,
//! strict mutation-audit enforcement, bounded parallel shutdown & rollback, UI
//! `runtime_config`, `StoreDecorator`, and in-process `QueueIngress`.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "integration test outside deterministic simulation"
)]

mod common;

use {
    anyhow::{anyhow, ensure, Result},
    axum::{routing::get, routing::post, Json, Router},
    bytes::Bytes,
    cairn_server::{
        audit::Class,
        auth::{AuthConfig, Capability, Caps, Need},
        ext::{
            BoxFuture, DeclaredRoute, ExtensionContext, ExtensionRouterBuilder, ExtensionRoutes,
            IngressGuard, NodeExtension, StoreDecorator,
        },
        ingress::{QueueEnqueueRequest, QueueIngress, QueueMessage},
        node::{self, NodeMode},
        ui::UiConfig,
    },
    cairn_store::{StoreTier, TenantId},
    sha2::{Digest, Sha256},
    slatedb::object_store::ObjectStore,
    std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::{Duration, Instant},
    },
};

fn sha256_hex(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

struct SampleExt {
    started: AtomicBool,
    stopped: AtomicBool,
    refreshes: AtomicUsize,
    captured_queues: Mutex<Option<QueueIngress>>,
}

impl SampleExt {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            refreshes: AtomicUsize::new(0),
            captured_queues: Mutex::new(None),
        })
    }
}

impl NodeExtension for SampleExt {
    fn name(&self) -> &'static str {
        "sample"
    }

    fn routes(&self, _ctx: &ExtensionContext) -> ExtensionRoutes {
        ExtensionRoutes {
            ingress: Some(
                Router::new()
                    .route(
                        "/ext-sample/ping",
                        get(|| async { Json(serde_json::json!({"ok": true})) }),
                    )
                    .route(
                        "/ext-sample/action",
                        post(|| async { Json(serde_json::json!({"done": true})) }),
                    ),
            ),
            internal: None,
            declared_routes: vec![
                DeclaredRoute {
                    method: "GET",
                    path: "/ext-sample/ping",
                    need: Need::Any(Caps::of(&[Capability::Provision])),
                    audit: None,
                },
                DeclaredRoute {
                    method: "POST",
                    path: "/ext-sample/action",
                    need: Need::Any(Caps::of(&[Capability::Provision])),
                    audit: Some(Class::Object("ext.sample.action")),
                },
            ],
            reserved_prefixes: vec!["ext-sample"],
        }
    }

    fn start<'a>(&'a self, ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
        self.started.store(true, Ordering::SeqCst);
        *self.captured_queues.lock().unwrap() = Some(ctx.queues.clone());
        Box::pin(async { Ok(()) })
    }

    fn on_registry_refresh<'a>(&'a self, _ctx: &'a ExtensionContext) -> BoxFuture<'a, ()> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        self.stopped.store(true, Ordering::SeqCst);
        Box::pin(async {})
    }

    fn render_metrics(&self, out: &mut String) {
        out.push_str("# HELP cairnflow_ext_sample_up Sample extension metric.\n");
        out.push_str("# TYPE cairnflow_ext_sample_up gauge\n");
        out.push_str("cairnflow_ext_sample_up 1\n");
    }
}

/// Extension routes enforce declared capabilities, render metrics, trigger lifecycle hooks,
/// and never allow `Role::Metrics` outside `GET /metrics`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extension_routes_auth_metrics_and_lifecycle() -> Result<()> {
    let ext = SampleExt::new();
    let admin_key = "cf_boot_secret_0123456789_00000000000000000000";
    let provision_key = "cf_prov_secret_0123456789_00000000000000000000";
    let metrics_key = "cf_metr_secret_0123456789_00000000000000000000";

    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.auth = AuthConfig {
        required: true,
        admin_key: None,
        cluster_secret: None,
        metrics_key: Some(metrics_key.into()),
        admin_key_sha256: Some(sha256_hex(admin_key)),
        provision_key_sha256: Some(sha256_hex(provision_key)),
    };
    cfg.extensions.push(ext.clone());
    cfg.deploy_refresh = Duration::from_millis(100);

    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    ensure!(
        ext.started.load(Ordering::SeqCst),
        "extension did not start"
    );

    let client = reqwest::Client::new();
    let base = running.url();

    // Unauthenticated => 401.
    let r = client.get(format!("{base}/ext-sample/ping")).send().await?;
    ensure!(r.status() == 401, "expected 401, got {}", r.status());

    // Metrics token => 403 on extension route, 200 on /metrics with extension metric.
    let r = client
        .get(format!("{base}/ext-sample/ping"))
        .bearer_auth(metrics_key)
        .send()
        .await?;
    ensure!(
        r.status() == 403,
        "metrics token must be refused: {}",
        r.status()
    );

    let m = client
        .get(format!("{base}/metrics"))
        .bearer_auth(metrics_key)
        .send()
        .await?
        .text()
        .await?;
    ensure!(
        m.contains("cairnflow_ext_sample_up 1"),
        "missing ext metric"
    );

    // Provision token => 200 on GET and POST extension routes.
    let r = client
        .get(format!("{base}/ext-sample/ping"))
        .bearer_auth(provision_key)
        .send()
        .await?;
    ensure!(
        r.status() == 200,
        "provision key expected 200, got {}",
        r.status()
    );

    let r = client
        .post(format!("{base}/ext-sample/action"))
        .bearer_auth(provision_key)
        .send()
        .await?;
    ensure!(
        r.status() == 200,
        "provision key expected 200 on POST, got {}",
        r.status()
    );

    // Wait briefly for at least one healthy registry refresh round.
    tokio::time::sleep(Duration::from_millis(250)).await;
    ensure!(
        ext.refreshes.load(Ordering::SeqCst) >= 1,
        "expected refresh callback"
    );

    running.shutdown().await;
    ensure!(
        ext.stopped.load(Ordering::SeqCst),
        "extension shutdown not called"
    );
    Ok(())
}

/// `node::start` refuses a mutating extension route that omits an audit classification,
/// and refuses any extension route colliding with a core route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_start_refuses_unaudited_mutation_and_core_collision() -> Result<()> {
    struct UnauditedMutExt;
    impl NodeExtension for UnauditedMutExt {
        fn name(&self) -> &'static str {
            "unaudited"
        }
        fn routes(&self, _ctx: &ExtensionContext) -> ExtensionRoutes {
            ExtensionRoutes {
                ingress: Some(Router::new().route("/ext-bad/write", post(|| async { "ok" }))),
                declared_routes: vec![DeclaredRoute {
                    method: "POST",
                    path: "/ext-bad/write",
                    need: Need::Any(Caps::of(&[Capability::Cluster])),
                    audit: None,
                }],
                ..Default::default()
            }
        }
    }

    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.extensions.push(Arc::new(UnauditedMutExt));
    let err = match node::start(cfg).await {
        Ok(running) => {
            running.shutdown().await;
            anyhow::bail!("node::start must reject unaudited mutation route");
        }
        Err(e) => e.to_string(),
    };
    ensure!(
        err.contains("audit::Class"),
        "expected audit::Class error, got: {err}"
    );

    struct CoreShadowExt;
    impl NodeExtension for CoreShadowExt {
        fn name(&self) -> &'static str {
            "shadow"
        }
        fn routes(&self, _ctx: &ExtensionContext) -> ExtensionRoutes {
            ExtensionRoutes {
                declared_routes: vec![DeclaredRoute {
                    method: "GET",
                    path: "/admin/keys",
                    need: Need::Open,
                    audit: None,
                }],
                ..Default::default()
            }
        }
    }

    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.extensions.push(Arc::new(CoreShadowExt));
    let err = match node::start(cfg).await {
        Ok(running) => {
            running.shutdown().await;
            anyhow::bail!("node::start must reject core route collision");
        }
        Err(e) => e.to_string(),
    };
    ensure!(
        err.contains("collides with a core route"),
        "expected collision error, got: {err}"
    );
    Ok(())
}

/// When extension N+1 fails in `start()`, already-started extensions 1..N receive
/// `shutdown()` before `node::start` returns the error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_extension_startup_rolls_back_started_extensions() -> Result<()> {
    struct GoodExt {
        started: AtomicBool,
        stopped: AtomicBool,
    }
    impl NodeExtension for GoodExt {
        fn name(&self) -> &'static str {
            "good"
        }
        fn start<'a>(&'a self, _ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
            self.started.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
            self.stopped.store(true, Ordering::SeqCst);
            Box::pin(async {})
        }
    }
    struct FailingExt;
    impl NodeExtension for FailingExt {
        fn name(&self) -> &'static str {
            "failing"
        }
        fn start<'a>(&'a self, _ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async { Err("boom".into()) })
        }
    }

    let good = Arc::new(GoodExt {
        started: AtomicBool::new(false),
        stopped: AtomicBool::new(false),
    });
    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.extensions.push(good.clone());
    cfg.extensions.push(Arc::new(FailingExt));

    let err = match node::start(cfg).await {
        Ok(running) => {
            running.shutdown().await;
            anyhow::bail!("expected startup failure");
        }
        Err(e) => e.to_string(),
    };
    ensure!(err.contains("boom"), "unexpected error: {err}");
    ensure!(
        good.started.load(Ordering::SeqCst),
        "good ext should have started"
    );
    ensure!(
        good.stopped.load(Ordering::SeqCst),
        "good ext must be shut down when a later extension fails to start"
    );
    Ok(())
}

/// Extension shutdowns run concurrently under one shared `SHUTDOWN_STEP` budget rather than
/// sequentially summing `N * delay`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extension_shutdowns_run_concurrently() -> Result<()> {
    struct SlowShutdownExt(&'static str);
    impl NodeExtension for SlowShutdownExt {
        fn name(&self) -> &'static str {
            self.0
        }
        fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(400)).await;
            })
        }
    }

    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.extensions.push(Arc::new(SlowShutdownExt("s1")));
    cfg.extensions.push(Arc::new(SlowShutdownExt("s2")));
    cfg.extensions.push(Arc::new(SlowShutdownExt("s3")));
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let t0 = Instant::now();
    running.shutdown().await;
    let elapsed = t0.elapsed();
    // Sequential would be >= 1200 ms; concurrent should finish well under 1000 ms.
    ensure!(
        elapsed < Duration::from_millis(1000),
        "expected parallel shutdown (< 1 s), took {elapsed:?}"
    );
    Ok(())
}

/// `UiConfig::runtime_config` is served at `GET <base>/config.json` with `no-store`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ui_runtime_config_is_served_at_config_json() -> Result<()> {
    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.auth = AuthConfig {
        required: true,
        admin_key: None,
        cluster_secret: None,
        metrics_key: None,
        admin_key_sha256: Some(sha256_hex("cf_boot_secret_0123456789_00000000000000000000")),
        provision_key_sha256: None,
    };
    cfg.ui = UiConfig {
        enabled: true,
        runtime_config: Some(
            serde_json::json!({"mode": "cloud", "portal": "https://example.test"}),
        ),
        ..Default::default()
    };
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let r = reqwest::get(format!("{}/ui/config.json", running.url())).await?;
    ensure!(r.status() == 200, "expected 200, got {}", r.status());
    ensure!(
        r.headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            == Some("no-store"),
        "expected Cache-Control: no-store"
    );
    let body: serde_json::Value = r.json().await?;
    ensure!(body["mode"] == "cloud", "unexpected config.json: {body}");
    running.shutdown().await;
    Ok(())
}

/// `StoreDecorator` wraps each tier opened by `node::start`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_decorator_wraps_opened_tiers() -> Result<()> {
    struct CountingDecorator {
        tiers: Mutex<Vec<StoreTier>>,
    }
    impl StoreDecorator for CountingDecorator {
        fn decorate(&self, tier: StoreTier, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
            self.tiers.lock().unwrap().push(tier);
            store
        }
    }

    let dec = Arc::new(CountingDecorator {
        tiers: Mutex::new(Vec::new()),
    });
    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.store_decorators.push(dec.clone());
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let tiers = dec.tiers.lock().unwrap().clone();
    ensure!(
        tiers.contains(&StoreTier::Main),
        "main tier not decorated: {tiers:?}"
    );
    running.shutdown().await;
    Ok(())
}

/// In-process `QueueIngress::enqueue` shares validation with HTTP, including counting header
/// bytes against `max-queue-batch-bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_ingress_enforces_header_bytes_in_batch_limit() -> Result<()> {
    let ext = SampleExt::new();
    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.extensions.push(ext.clone());
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;

    let queues = ext
        .captured_queues
        .lock()
        .unwrap()
        .clone()
        .expect("QueueIngress captured");

    // A batch whose payload is tiny (2 bytes) but whose headers exceed 2 MiB default cap
    // must be rejected with 413 PayloadTooLarge before touching any queue.
    let big_val = "x".repeat(4000);
    let messages: Vec<QueueMessage> = (0..600)
        .map(|_| QueueMessage {
            key: None,
            headers: vec![("x-pad".into(), big_val.clone())],
            payload: Bytes::from_static(b"{}"),
            is_json: true,
        })
        .collect();
    let err = queues
        .enqueue(QueueEnqueueRequest {
            tenant: TenantId::default(),
            scope: None,
            queue: "events".into(),
            messages,
            idempotency_key: None,
            match_seq: None,
        })
        .await
        .expect_err("oversized header batch must be rejected");
    ensure!(
        err.status == reqwest::StatusCode::PAYLOAD_TOO_LARGE,
        "expected 413 PayloadTooLarge, got {err:?}"
    );
    running.shutdown().await;
    Ok(())
}

/// `ExtensionContext::cluster` lets a `NodeExtension` discover peer nodes and call
/// HMAC-authenticated `/internal/*` routes mounted via `ExtensionRoutes::internal`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extension_cluster_peers_discovers_and_calls_signed_internal_route() -> Result<()> {
    struct PeerExt {
        peers: Mutex<Option<cairn_server::ext::ClusterPeers>>,
    }
    impl PeerExt {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                peers: Mutex::new(None),
            })
        }
    }
    impl NodeExtension for PeerExt {
        fn name(&self) -> &'static str {
            "peer-echo"
        }
        fn routes(&self, ctx: &ExtensionContext) -> ExtensionRoutes {
            let nid = ctx.node_id.clone();
            let internal = Router::new().route(
                "/internal/ext-test/echo",
                post(move |body: String| {
                    let nid = nid.clone();
                    async move { format!("{nid}:{body}") }
                }),
            );
            ExtensionRoutes {
                internal: Some(internal),
                ..Default::default()
            }
        }
        fn start<'a>(&'a self, ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
            *self.peers.lock().unwrap() = Some(ctx.cluster.clone());
            Box::pin(async { Ok(()) })
        }
    }

    let bucket = common::bucket();
    let secret = "ext-cluster-secret-0123456789abcdef";

    let ext_a = PeerExt::new();
    let ext_a_c = ext_a.clone();
    let node_a = common::start_cluster_node_tweaked(
        &bucket,
        "node-a",
        2,
        Duration::from_secs(10),
        move |cfg| {
            cfg.auth.cluster_secret = Some(secret.into());
            cfg.extensions.push(ext_a_c);
        },
    )
    .await?;

    let ext_b = PeerExt::new();
    let ext_b_c = ext_b.clone();
    let node_b = common::start_cluster_node_tweaked(
        &bucket,
        "node-b",
        2,
        Duration::from_secs(10),
        move |cfg| {
            cfg.auth.cluster_secret = Some(secret.into());
            cfg.extensions.push(ext_b_c);
        },
    )
    .await?;

    let cluster_a = ext_a
        .peers
        .lock()
        .unwrap()
        .clone()
        .expect("node-a ClusterPeers");
    let cluster_b = ext_b
        .peers
        .lock()
        .unwrap()
        .clone()
        .expect("node-b ClusterPeers");

    let discovered = cluster_a.discover_peer_addresses().await;
    ensure!(
        discovered.iter().any(|p| p == cluster_b.self_address()),
        "node-a did not discover node-b ({}) in {discovered:?}",
        cluster_b.self_address()
    );
    ensure!(
        !discovered.iter().any(|p| p == cluster_a.self_address()),
        "discover_peer_addresses must exclude self ({})",
        cluster_a.self_address()
    );

    // Unsigned request directly to node-b's internal port must fail closed (401).
    let unsigned = reqwest::Client::new()
        .post(format!(
            "{}/internal/ext-test/echo",
            cluster_b.self_address()
        ))
        .body("hi")
        .send()
        .await?;
    ensure!(
        unsigned.status() == reqwest::StatusCode::UNAUTHORIZED,
        "unsigned internal extension route must return 401, got {}",
        unsigned.status()
    );

    // Signed request via `ClusterPeers::send_internal` succeeds.
    let signed = cluster_a
        .send_internal(
            cluster_a
                .internal_client()
                .post(format!(
                    "{}/internal/ext-test/echo",
                    cluster_b.self_address()
                ))
                .body("hello-peer"),
        )
        .await?;
    ensure!(
        signed.status().is_success(),
        "signed internal request failed: {}",
        signed.status()
    );
    let reply = signed.text().await?;
    ensure!(reply == "node-b:hello-peer", "unexpected reply: {reply:?}");

    node_b.node.shutdown().await;
    node_a.node.shutdown().await;
    Ok(())
}

/// M2.4 seams: `ExtensionRouterBuilder`, fail-closed audit preserving `Class::Exempt`,
/// post-auth `IngressGuard`, `ExtensionContext::registry_sync` & `pull_workers()`, and
/// composable `store_decorators` + `egress.hooks`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m2_4_extension_builder_exempt_audit_ingress_guard_and_registry_sync() -> Result<()> {
    struct GuardedExt {
        workers_checked: AtomicBool,
        sync_ran: AtomicBool,
    }
    impl NodeExtension for GuardedExt {
        fn name(&self) -> &'static str {
            "m24-ext"
        }
        fn routes(&self, _ctx: &ExtensionContext) -> ExtensionRoutes {
            let mut routes = ExtensionRouterBuilder::new()
                .get(
                    "/ext-m24/ping",
                    || async { Json(serde_json::json!({"ok": true})) },
                    Need::Open,
                )
                .post(
                    "/ext-m24/webhook/{id}",
                    || async { Json(serde_json::json!({"accepted": true})) },
                    Need::Open,
                    Class::Exempt("signed webhook receiver"),
                )
                .post(
                    "/ext-m24/audited",
                    || async { Json(serde_json::json!({"written": true})) },
                    Need::Any(Caps::of(&[Capability::Cluster])),
                    Class::Object("ext.m24.write"),
                )
                .build();
            // Intentionally mount an undeclared mutation route to prove fail-closed
            // `audit::object_layer` blocks it with 500 rather than letting it run.
            routes.ingress = routes.ingress.map(|r| {
                r.route(
                    "/ext-m24/undeclared-write",
                    post(|| async { Json(serde_json::json!({"oops": true})) }),
                )
            });
            routes
        }
        fn start<'a>(&'a self, ctx: &'a ExtensionContext) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async move {
                let workers = ctx.pull_workers(None);
                assert!(workers.is_empty());
                self.workers_checked.store(true, Ordering::SeqCst);
                ctx.registry_sync
                    .write(async {}, |_| cairn_server::registry_sync::After::Quiet)
                    .await
                    .map_err(|e| e.to_string())?;
                self.sync_ran.store(true, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    struct HeaderGuard;
    impl IngressGuard for HeaderGuard {
        fn check(
            &self,
            headers: &axum::http::HeaderMap,
            _extensions: &axum::http::Extensions,
            _identity: Option<&cairn_server::auth::Identity>,
        ) -> Result<(), (axum::http::StatusCode, String)> {
            if headers.get("x-edge-deny").is_some() {
                return Err((
                    axum::http::StatusCode::FORBIDDEN,
                    "blocked by edge ingress guard".into(),
                ));
            }
            Ok(())
        }
    }

    let ext = Arc::new(GuardedExt {
        workers_checked: AtomicBool::new(false),
        sync_ran: AtomicBool::new(false),
    });
    let mut cfg = common::test_config(NodeMode::single(1));
    ensure!(!cfg.saas_profile, "default saas_profile must be false");
    cfg.extensions.push(ext.clone());
    cfg.ingress_guards.push(Arc::new(HeaderGuard));

    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    ensure!(ext.workers_checked.load(Ordering::SeqCst));
    ensure!(ext.sync_ran.load(Ordering::SeqCst));

    let http = reqwest::Client::new();
    let base = running.url();

    // 1. Class::Exempt POST webhook succeeds (not blocked by fail-closed audit).
    let r = http
        .post(format!("{base}/ext-m24/webhook/wh_1"))
        .send()
        .await?;
    ensure!(
        r.status() == 200,
        "exempt webhook expected 200, got {}",
        r.status()
    );

    // 2. Class::Object POST succeeds.
    let r = http.post(format!("{base}/ext-m24/audited")).send().await?;
    ensure!(
        r.status() == 200,
        "audited route expected 200, got {}",
        r.status()
    );

    // 3. Undeclared mounted POST fails closed with 500 in audit::object_layer.
    let r = http
        .post(format!("{base}/ext-m24/undeclared-write"))
        .send()
        .await?;
    ensure!(
        r.status() == 500,
        "undeclared mutation must fail closed with 500, got {}",
        r.status()
    );

    // 4. Unknown POST route still returns 404 (object_layer is a route_layer).
    let r = http
        .post(format!("{base}/ext-m24/does-not-exist"))
        .send()
        .await?;
    ensure!(
        r.status() == 404,
        "unknown route must stay 404, got {}",
        r.status()
    );

    // 5. Post-auth IngressGuard blocks requests with x-edge-deny.
    let r = http
        .get(format!("{base}/ext-m24/ping"))
        .header("x-edge-deny", "1")
        .send()
        .await?;
    ensure!(
        r.status() == 403,
        "IngressGuard expected 403, got {}",
        r.status()
    );

    running.shutdown().await;
    Ok(())
}

/// An `IngressGuard` requiring an edge-injected header (e.g. `x-edge-token`) must not
/// break in-process `/query` fetches of `sys_*` view tables (`RouterSource::get`) after
/// the outer `POST /query` request has already passed the guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingress_guard_does_not_break_query_sys_view_tables() -> Result<()> {
    struct RequireEdgeHeader;
    impl IngressGuard for RequireEdgeHeader {
        fn check(
            &self,
            headers: &axum::http::HeaderMap,
            _ext: &axum::http::Extensions,
            _identity: Option<&cairn_server::auth::Identity>,
        ) -> std::result::Result<(), (axum::http::StatusCode, String)> {
            if headers.get("x-edge-ok").and_then(|v| v.to_str().ok()) == Some("1") {
                Ok(())
            } else {
                Err((
                    axum::http::StatusCode::FORBIDDEN,
                    "missing x-edge-ok".into(),
                ))
            }
        }
    }

    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.ingress_guards.push(Arc::new(RequireEdgeHeader));
    let running = node::start(cfg).await.map_err(|e| anyhow!("{e}"))?;
    let http = reqwest::Client::new();
    let base = running.url();

    // Direct request without edge header is blocked.
    let blocked = http
        .post(format!("{base}/query"))
        .json(&serde_json::json!({ "sql": "SELECT id FROM sys_deployment" }))
        .send()
        .await?;
    ensure!(
        blocked.status() == 403,
        "direct /query without edge header must be 403, got {}",
        blocked.status()
    );

    // Outer POST /query WITH edge header passes the guard; internal RouterSource::get to
    // /deployments must succeed even though it does not carry x-edge-ok.
    let ok = http
        .post(format!("{base}/query"))
        .header("x-edge-ok", "1")
        .json(&serde_json::json!({ "sql": "SELECT id FROM sys_deployment" }))
        .send()
        .await?;
    let status = ok.status();
    let body = ok.text().await?;
    ensure!(
        status == 200,
        "POST /query over sys_deployment with valid edge header must return 200, got {status}: {body}"
    );

    running.shutdown().await;
    Ok(())
}
