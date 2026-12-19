// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Pull-mode worker ingress (`GET /workers/connect`) and 1-hop cluster internal proxy
//! (`/internal/pull/*`), RFC 0009.

use {
    super::*,
    crate::tunnel::{
        self, InternalBidiOpenReply, PullWorkerSummary, DEFAULT_MAX_CONCURRENCY,
        INTERNAL_PULL_PROXY_ERR_HEADER, INTERNAL_PULL_PROXY_ERR_TOO_LARGE,
        INTERNAL_PULL_PROXY_ERR_TRANSPORT, MAX_WORKER_CONCURRENCY, PULL_SUBPROTOCOL,
        WS_MAX_FRAME_SIZE, WS_MAX_MESSAGE_SIZE, WS_MAX_WRITE_BUFFER_SIZE,
    },
    axum::{
        extract::ws::{Message as WsMessage, WebSocketUpgrade},
        http::{header, HeaderMap, HeaderValue},
        response::{IntoResponse, Response},
    },
    futures::StreamExt,
    std::{collections::BTreeSet, time::Duration},
};

/// Grace period while shutting down to let active HTTP/2 streams on a worker finish before
/// dropping the tunnel.
const WORKER_SHUTDOWN_INFLIGHT_GRACE: Duration = Duration::from_secs(2);
const WORKER_SHUTDOWN_DRIVER_GRACE: Duration = Duration::from_millis(500);

/// Aborts a spawned `JoinHandle` if dropped before finishing (prevents detached H2 driver
/// tasks from outliving a cancelled `run_worker_session`).
struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl AbortOnDrop {
    fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self(Some(handle))
    }

    fn take(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.0.take()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

fn offers_pull_subprotocol(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .any(|tok| tok.trim() == PULL_SUBPROTOCOL)
}

/// `GET /workers/connect?pool=<name>[&activate=true|false]`
///
/// Upgrades an authenticated worker connection to WebSocket (`cairnflow.pull.v1`), runs
/// HTTP/2 `/discover` inside the reverse tunnel, attaches to an existing matching
/// deployment revision (or registers a new immutable revision), and keeps the worker in
/// [`crate::tunnel::TunnelPool`] until the connection closes.
pub(super) async fn connect_worker(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    meta: Meta,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    if st.tunnels.is_shutting_down() {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "node is shutting down".into(),
        ));
    }

    let tenant = acting_tenant(&who, &q)?;
    let pool = q.get("pool").map(String::as_str).ok_or_else(|| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "missing ?pool=<name> query parameter".into(),
        )
    })?;
    tunnel::validate_pool_name(pool)
        .map_err(|why| ApiError(StatusCode::BAD_REQUEST, why.to_string()))?;
    let pool = pool.to_string();

    if !offers_pull_subprotocol(&headers) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("Sec-WebSocket-Protocol must include {PULL_SUBPROTOCOL}"),
        ));
    }

    let activate = match q.get("activate").map(String::as_str) {
        None | Some("true") => true,
        Some("false") => false,
        Some(v) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("activate must be true or false, not {v:?}"),
            ));
        }
    };

    let max_concurrency = match headers
        .get("x-cairn-max-concurrency")
        .and_then(|v| v.to_str().ok())
    {
        None => DEFAULT_MAX_CONCURRENCY,
        Some(raw) => raw
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|&n| n >= 1)
            .map(|n| n.min(MAX_WORKER_CONCURRENCY))
            .ok_or_else(|| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    format!("x-cairn-max-concurrency must be a positive integer, not {raw:?}"),
                )
            })?,
    };

    // Enforce tenant operational state and deploy rate limit before upgrading.
    if let Some(settings) = &st.tenant_settings {
        let state = settings.flags(&tenant).state();
        if state.refuses_turns() {
            return Err(super::error::tenant_refused(
                cairn_engine::TenantRefusal::State(state),
            ));
        }
        if let Err(wait_ms) = settings.admit_deploy(&tenant, now_ms()) {
            crate::metrics::tenant::bump(&crate::metrics::tenant::DEPLOY_RATE_LIMITED);
            let wait = u32::try_from(wait_ms).unwrap_or(u32::MAX).max(1);
            return Err(ApiError::coded(
                StatusCode::TOO_MANY_REQUESTS,
                super::error::Code::DeployRateLimited,
                format!("tenant {tenant} exceeded the deployment registration rate limit"),
            )
            .retry_after_ms(wait));
        }
    }

    // Hold a per-tenant long-lived connection slot for the full lifetime of the worker tunnel.
    let Some(slot) = streams::TenantSlot::take(&st, &tenant) else {
        return Ok(streams::too_many_open_streams(&st));
    };

    let req_meta = meta.map(|axum::Extension(m)| m);
    Ok(ws
        .protocols([PULL_SUBPROTOCOL])
        .max_frame_size(WS_MAX_FRAME_SIZE)
        .max_message_size(WS_MAX_MESSAGE_SIZE)
        .max_write_buffer_size(WS_MAX_WRITE_BUFFER_SIZE)
        .on_upgrade(move |socket| async move {
            let _slot = slot;
            let _session = st.tunnels.track_session();
            run_worker_session(
                st,
                who,
                req_meta,
                tenant,
                pool,
                activate,
                max_concurrency,
                socket,
            )
            .await;
        }))
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_session(
    st: AppState,
    who: crate::auth::Identity,
    meta: Option<crate::audit::RequestMeta>,
    tenant: cairn_store::TenantId,
    pool: String,
    activate: bool,
    max_concurrency: usize,
    socket: axum::extract::ws::WebSocket,
) {
    let mut shutdown_rx = st.tunnels.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return;
    }

    let (worker, mut deployment, driver) = {
        let stop_wait = async {
            let _ = shutdown_rx.wait_for(|v| *v).await;
        };
        let discovered = tokio::select! {
            biased;
            _ = stop_wait => return,
            res = st.tunnels.handshake_and_discover(
                socket,
                &pool,
                max_concurrency,
                Some((&st.identity, tenant.as_str())),
            ) => res,
        };
        match discovered {
            Ok(res) => res,
            Err(e) => {
                tracing::warn!(
                    tenant = %tenant,
                    pool = %pool,
                    error = %e,
                    "pull worker discovery failed; closing tunnel"
                );
                return;
            }
        }
    };
    let mut driver = AbortOnDrop::new(driver);

    if st.deploy_require_identity
        && deployment.request_identity.as_deref() != Some(crate::identity::SCHEME_V1)
    {
        tracing::warn!(
            tenant = %tenant,
            pool = %pool,
            "rejecting pull worker without requestIdentity: v1 (--deploy-require-identity)"
        );
        worker.mark_closed();
        return;
    }
    if st.deploy_no_rr_compression {
        deployment.rr_compression = None;
    }
    if st.deploy_require_compression
        && deployment.protocol_mode == discovery::ProtocolMode::RequestResponse
        && deployment.rr_compression.as_deref() != Some(discovery::RR_GZIP)
    {
        tracing::warn!(
            tenant = %tenant,
            pool = %pool,
            "rejecting REQUEST_RESPONSE pull worker without gzip compression (--deploy-require-compression)"
        );
        worker.mark_closed();
        return;
    }
    deployment.tenant = tenant.as_str().to_string();

    // Reuse an existing immutable deployment revision if the manifest matches identically;
    // otherwise register a brand-new revision so pinned in-flight invocations on older
    // revisions continue running on older worker replicas cleanly.
    let deployment_id = match register_or_reuse_pull_deployment(
        &st,
        &who,
        meta.as_ref(),
        &tenant,
        &pool,
        deployment,
        activate,
    )
    .await
    {
        Ok(id) => id,
        Err(e) => {
            tracing::warn!(
                tenant = %tenant,
                pool = %pool,
                error = %e.public_message(),
                "pull worker deployment registration failed; closing tunnel"
            );
            worker.mark_closed();
            return;
        }
    };

    if *shutdown_rx.borrow() {
        worker.mark_closed();
        return;
    }

    let worker_id = worker.id();
    let guard = st
        .tunnels
        .register_worker(tenant.as_str(), &deployment_id, Arc::clone(&worker));
    tracing::info!(
        tenant = %tenant,
        pool = %pool,
        deployment_id = %deployment_id,
        worker_id,
        "pull worker connected"
    );

    // Wake local partitions that may have invocations retrying while waiting for a worker.
    st.router.partitions.deployments_changed().await;

    let mut handle = driver.take().expect("driver handle present");
    let stop_wait = async {
        let _ = shutdown_rx.wait_for(|v| *v).await;
    };
    tokio::select! {
        _ = &mut handle => {
            drop(guard);
            tracing::info!(
                tenant = %tenant,
                pool = %pool,
                deployment_id = %deployment_id,
                worker_id,
                "pull worker disconnected"
            );
        }
        _ = stop_wait => {
            // Node is shutting down: stop dispatching new turns, let active streams drain
            // briefly, then drop `worker` so hyper closes the HTTP/2-over-WS tunnel cleanly.
            drop(guard);
            let _ = tokio::time::timeout(
                WORKER_SHUTDOWN_INFLIGHT_GRACE,
                worker.wait_inflight_zero(),
            )
            .await;
            drop(worker);
            if tokio::time::timeout(WORKER_SHUTDOWN_DRIVER_GRACE, &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
            tracing::info!(
                tenant = %tenant,
                pool = %pool,
                deployment_id = %deployment_id,
                worker_id,
                "pull worker closed for node shutdown"
            );
        }
    }
}

async fn write_audit_intent(
    st: &AppState,
    who: &crate::auth::Identity,
    meta: Option<&crate::audit::RequestMeta>,
    tenant: &cairn_store::TenantId,
    action: &str,
    target: serde_json::Value,
) -> Result<Option<crate::audit::Intent>, ApiError> {
    let Some(sink) = st.audit_sink() else {
        return Ok(None);
    };
    let note = crate::audit::AuditNote::new(meta, who, Some(tenant), action, target);
    let intent = sink.intent(note).await.map_err(|e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("audit intent failed: {e}"),
        )
    })?;
    Ok(Some(intent))
}

/// Refreshes any deployments referenced by `tenant`'s bucket catalog for `deployment.services`
/// into `st.registry` so simultaneous multi-node boots discover a peer's freshly created revision.
async fn hydrate_pull_revisions_from_bucket(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    services: &[discovery::ServiceManifest],
) -> Result<(), ApiError> {
    let Some(store) = &st.deployments else {
        return Ok(());
    };
    let ticket = st.registry.catalog_ticket();
    let loaded = store.load_catalog(tenant).await.map_err(store_error)?;
    let mut ids: BTreeSet<String> = BTreeSet::new();
    for svc in services {
        if let Some(id) = loaded.doc.services.get(&svc.name) {
            ids.insert(id.clone());
        }
    }
    let snapshot = st.registry.snapshot();
    for id in ids {
        if snapshot.get(&id).is_some() {
            continue;
        }
        if let Some(raw) = store.get(tenant, &id).await.map_err(store_error)? {
            if let Ok(mut d) = serde_json::from_slice::<discovery::Deployment>(&raw) {
                d.tenant = tenant.as_str().to_string();
                st.registry.insert(d);
            }
        }
    }
    // Preserve existing pointers for services whose new revision has not been loaded yet
    // (mirrors `node/refresh.rs` so we never install a dangling pointer into `st.registry`).
    let mut apply = std::collections::BTreeMap::new();
    for (svc, id) in &loaded.doc.services {
        if st.registry.contains(id) {
            apply.insert(svc.clone(), id.clone());
        } else if let Some(old) = st.registry.find_in(tenant.as_str(), svc) {
            apply.insert(svc.clone(), old.id);
        }
    }
    st.registry
        .set_revisions_read(tenant.as_str(), ticket, loaded.doc.version, &apply);
    Ok(())
}

async fn run_with_registry_sync<T, F>(st: &AppState, fut: F) -> Result<T, ApiError>
where
    F: std::future::Future<Output = Result<T, ApiError>>,
{
    if let Some(sync) = &st.registry_sync {
        sync.write(fut, |res| {
            if res.is_ok() {
                crate::registry_sync::After::Publish
            } else {
                crate::registry_sync::After::Quiet
            }
        })
        .await
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    } else {
        fut.await
    }
}

async fn register_or_reuse_pull_deployment(
    st: &AppState,
    who: &crate::auth::Identity,
    meta: Option<&crate::audit::RequestMeta>,
    tenant: &cairn_store::TenantId,
    pool: &str,
    mut deployment: discovery::Deployment,
    activate: bool,
) -> Result<String, ApiError> {
    // Serialize registration per `(tenant, pool)` on this node so N concurrent replicas
    // connecting simultaneously reuse one deployment revision instead of minting N duplicates.
    let _reg_lock = st.tunnels.lock_registration(tenant.as_str(), pool).await;

    let mut snapshot = st.registry.snapshot();
    let mut matched = snapshot
        .deployments()
        .into_iter()
        .rev()
        .find(|d| d.same_pull_revision(&deployment))
        .cloned();
    if matched.is_none() && st.deployments.is_some() {
        hydrate_pull_revisions_from_bucket(st, tenant, &deployment.services).await?;
        snapshot = st.registry.snapshot();
        matched = snapshot
            .deployments()
            .into_iter()
            .rev()
            .find(|d| d.same_pull_revision(&deployment))
            .cloned();
    }

    // Prefer the most recent matching non-retiring revision for `(tenant, pull://<pool>)`.
    if let Some(existing) = matched {
        let existing_id = existing.id.clone();
        let reusable = match deployments::ensure_not_retiring(st, tenant, &existing_id).await {
            Ok(()) => true,
            Err(e) if e.status == StatusCode::CONFLICT => false,
            Err(e) => return Err(e),
        };
        if reusable {
            if activate {
                let needs_activate = existing.services.iter().any(|s| {
                    snapshot.current_id(tenant.as_str(), &s.name) != Some(existing_id.as_str())
                });
                if needs_activate {
                    let svc_names: Vec<&str> =
                        existing.services.iter().map(|s| s.name.as_str()).collect();
                    let intent = write_audit_intent(
                        st,
                        who,
                        meta,
                        tenant,
                        "service.revision",
                        serde_json::json!({
                            "deployment": existing_id,
                            "pool": pool,
                            "services": svc_names,
                            "source": "pull_worker",
                        }),
                    )
                    .await?;
                    let res = run_with_registry_sync(
                        st,
                        promote_pull_services_checked(st, tenant, &existing_id, &existing.services),
                    )
                    .await;
                    if let Some(i) = intent {
                        match &res {
                            Ok(()) => i.done("ok", StatusCode::OK.as_u16()).await,
                            Err(e) => i.done("error", e.status.as_u16()).await,
                        }
                    }
                    match res {
                        Ok(()) => return Ok(existing_id),
                        Err(e) if e.status == StatusCode::CONFLICT => {
                            // Deployment started retiring mid-promotion; fall through to create
                            // a fresh revision instead of attaching to a retiring one.
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    return Ok(existing_id);
                }
            } else {
                return Ok(existing_id);
            }
        }
    }

    // Re-snapshot and check max-deployments limit before creating a new revision.
    let snapshot = st.registry.snapshot();
    if let Some(settings) = &st.tenant_settings {
        if let Some(max) = settings.limits_of(tenant).max_deployments {
            let have = snapshot
                .deployments()
                .iter()
                .filter(|d| d.tenant == tenant.as_str())
                .count();
            if have >= max as usize {
                return Err(ApiError::coded(
                    StatusCode::CONFLICT,
                    super::error::Code::DeploymentsLimit,
                    format!(
                        "tenant {tenant} already has {have} deployments (max-deployments limit {max})"
                    ),
                ));
            }
        }
    }

    let now = now_ms();
    deployment.id = discovery::new_deployment_id(now);
    deployment.created_at_ms = now;
    let id = deployment.id.clone();
    let services = deployment.services.clone();
    let svc_names: Vec<&str> = services.iter().map(|s| s.name.as_str()).collect();

    let intent = write_audit_intent(
        st,
        who,
        meta,
        tenant,
        "deployment.register",
        serde_json::json!({
            "deployment": id,
            "endpoint": deployment.endpoint,
            "pool": pool,
            "services": svc_names,
            "activate": activate,
            "source": "pull_worker",
        }),
    )
    .await?;

    let res = run_with_registry_sync(st, async {
        match &st.deployments {
            Some(store) => {
                let bytes = serde_json::to_vec(&deployment)
                    .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                store
                    .create(tenant, &id, &bytes)
                    .await
                    .map_err(store_error)?;
                st.registry.insert(deployment);
                if activate {
                    promote_pull_services(st, tenant, &id, &services).await?;
                }
            }
            None if activate => {
                st.registry.upsert(deployment);
            }
            None => {
                st.registry.insert(deployment);
            }
        }
        Ok::<_, ApiError>(())
    })
    .await;

    if let Some(i) = intent {
        match &res {
            Ok(()) => i.done("ok", StatusCode::CREATED.as_u16()).await,
            Err(e) => i.done("error", e.status.as_u16()).await,
        }
    }
    res?;
    Ok(id)
}

async fn promote_pull_services(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    deployment_id: &str,
    services: &[discovery::ServiceManifest],
) -> Result<(), ApiError> {
    let names: Vec<String> = services.iter().map(|s| s.name.clone()).collect();
    match &st.deployments {
        Some(store) => {
            let id = deployment_id.to_string();
            let doc = store
                .update_catalog(tenant, &mut |c: &mut cairn_store::CatalogDoc| {
                    for svc in &names {
                        c.services.insert(svc.clone(), id.clone());
                    }
                    Ok(())
                })
                .await
                .map_err(store_error)?;
            st.registry
                .set_revisions_written(tenant.as_str(), doc.version, &doc.services);
        }
        None => {
            let snapshot = st.registry.snapshot();
            let mut revs: std::collections::BTreeMap<String, String> = snapshot
                .revisions()
                .into_iter()
                .filter(|(t, _, _)| *t == tenant.as_str())
                .map(|(_, s, id)| (s.to_string(), id.to_string()))
                .collect();
            for svc in &names {
                revs.insert(svc.clone(), deployment_id.to_string());
            }
            st.registry.set_revisions(tenant.as_str(), &revs);
        }
    }
    Ok(())
}

/// Promotes `services` to `deployment_id`, verifying `ensure_not_retiring` AFTER the catalog
/// CAS and rolling back if the deployment began retiring concurrently (matching `set_revision`).
async fn promote_pull_services_checked(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    deployment_id: &str,
    services: &[discovery::ServiceManifest],
) -> Result<(), ApiError> {
    let names: Vec<String> = services.iter().map(|s| s.name.clone()).collect();
    match &st.deployments {
        Some(store) => {
            let before =
                std::sync::Mutex::new(std::collections::BTreeMap::<String, Option<String>>::new());
            let id = deployment_id.to_string();
            let doc = store
                .update_catalog(tenant, &mut |c: &mut cairn_store::CatalogDoc| {
                    let mut prev = before.lock().unwrap_or_else(|e| e.into_inner());
                    prev.clear();
                    for svc in &names {
                        prev.insert(svc.clone(), c.services.get(svc).cloned());
                        c.services.insert(svc.clone(), id.clone());
                    }
                    Ok(())
                })
                .await
                .map_err(store_error)?;
            if let Err(refused) = deployments::ensure_not_retiring(st, tenant, deployment_id).await
            {
                let prev = before.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let target = deployment_id.to_string();
                let doc = store
                    .update_catalog(tenant, &mut |c: &mut cairn_store::CatalogDoc| {
                        for (svc, back) in &prev {
                            if c.services.get(svc) == Some(&target) {
                                match back {
                                    Some(b) => {
                                        c.services.insert(svc.clone(), b.clone());
                                    }
                                    None => {
                                        c.services.remove(svc);
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                    .await
                    .map_err(store_error)?;
                st.registry
                    .set_revisions_written(tenant.as_str(), doc.version, &doc.services);
                return Err(refused);
            }
            st.registry
                .set_revisions_written(tenant.as_str(), doc.version, &doc.services);
            Ok(())
        }
        None => promote_pull_services(st, tenant, deployment_id, services).await,
    }
}

// ── Internal 1-hop cluster proxy routes (/internal/pull/*) ────────────────

#[derive(Deserialize)]
pub(super) struct PullProxyQuery {
    tenant: String,
    deployment_id: String,
    pool: String,
    service: String,
    handler: String,
}

/// `GET /internal/pull/workers` — lists deployments with live local pull workers on this node.
pub(super) async fn internal_pull_workers(
    State(st): State<AppState>,
) -> Json<Vec<PullWorkerSummary>> {
    Json(st.tunnels.connected_deployments())
}

fn proxy_err_response(status: StatusCode, kind: &'static str, body: String) -> Response {
    let mut resp = (status, body).into_response();
    resp.headers_mut().insert(
        INTERNAL_PULL_PROXY_ERR_HEADER,
        HeaderValue::from_static(kind),
    );
    resp
}

/// `POST /internal/pull/rr` — 1-hop internal proxy for `REQUEST_RESPONSE` pull turns.
pub(super) async fn internal_pull_rr(
    State(st): State<AppState>,
    Query(q): Query<PullProxyQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match st
        .tunnels
        .local_proxy_raw_rr(
            &q.tenant,
            &q.deployment_id,
            &q.pool,
            &q.service,
            &q.handler,
            &headers,
            body,
        )
        .await
    {
        Ok((status, sdk_headers, sdk_body)) => {
            let mut builder = Response::builder().status(status);
            for name in [
                header::CONTENT_TYPE,
                header::CONTENT_ENCODING,
                header::SET_COOKIE,
            ] {
                for v in sdk_headers.get_all(&name) {
                    builder = builder.header(&name, v);
                }
            }
            for (k, v) in sdk_headers.iter() {
                if k.as_str().starts_with("cairn-") {
                    builder = builder.header(k, v);
                }
            }
            builder
                .body(axum::body::Body::from(sdk_body))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(crate::invoker::InvokeError::Transport(msg)) => proxy_err_response(
            StatusCode::SERVICE_UNAVAILABLE,
            INTERNAL_PULL_PROXY_ERR_TRANSPORT,
            msg,
        ),
        Err(crate::invoker::InvokeError::TooLarge(max)) => proxy_err_response(
            StatusCode::BAD_GATEWAY,
            INTERNAL_PULL_PROXY_ERR_TOO_LARGE,
            format!("response body exceeds limit of {max} bytes"),
        ),
        Err(crate::invoker::InvokeError::Status { status, body }) => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            (code, body).into_response()
        }
        Err(e) => proxy_err_response(
            StatusCode::BAD_GATEWAY,
            INTERNAL_PULL_PROXY_ERR_TRANSPORT,
            e.to_string(),
        ),
    }
}

/// `GET /internal/pull/bidi` — 1-hop internal WebSocket proxy for `BIDI_STREAM` pull turns.
pub(super) async fn internal_pull_bidi(
    State(st): State<AppState>,
    Query(q): Query<PullProxyQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if st.tunnels.is_shutting_down() {
        return (StatusCode::SERVICE_UNAVAILABLE, "node is shutting down").into_response();
    }
    // Check local worker presence BEFORE upgrading so a stale peer cache gets HTTP 503.
    let Some((worker, guard)) = st.tunnels.pick_local_worker(&q.tenant, &q.deployment_id) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "no connected pull worker locally for pool {:?} (deployment {})",
                q.pool, q.deployment_id
            ),
        )
            .into_response();
    };

    let tunnels = st.tunnels.clone();
    let max_internal_msg = crate::invoker::RESPONSE_BODY_MAX + (64 << 10);
    let mut resp = ws
        .max_frame_size(max_internal_msg)
        .max_message_size(max_internal_msg)
        .on_upgrade(move |mut socket| async move {
            let _session = tunnels.track_session();
            let mut shutdown_rx = tunnels.subscribe_shutdown();
            if *shutdown_rx.borrow() {
                drop(guard);
                return;
            }
            // First binary WS message carries the opening turn frames (bounded by BIDI_HEADERS_TIMEOUT
            // and interrupted immediately on node shutdown).
            let opening = {
                let stop_wait = async {
                    let _ = shutdown_rx.wait_for(|v| *v).await;
                };
                tokio::select! {
                    biased;
                    _ = stop_wait => None,
                    res = tokio::time::timeout(crate::invoker::BIDI_HEADERS_TIMEOUT, async {
                        loop {
                            match socket.next().await {
                                Some(Ok(WsMessage::Binary(b))) => return Some(b),
                                Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => return None,
                                Some(Ok(_)) => continue,
                            }
                        }
                    }) => res.ok().flatten(),
                }
            };
            let Some(opening) = opening else {
                drop(guard);
                return;
            };

            let open_res = {
                let stop_wait = async {
                    let _ = shutdown_rx.wait_for(|v| *v).await;
                };
                tokio::select! {
                    biased;
                    _ = stop_wait => {
                        drop(guard);
                        return;
                    }
                    res = tunnel::TunnelPool::open_raw_bidi_on_worker(
                        &worker, &q.pool, &q.service, &q.handler, &headers, opening,
                    ) => res,
                }
            };
            match open_res {
                Ok((to_sdk, from_sdk, _resp_headers)) => {
                    let ack = serde_json::to_string(&InternalBidiOpenReply::Ok)
                        .expect("serialize InternalBidiOpenReply::Ok");
                    if socket.send(WsMessage::Text(ack.into())).await.is_err() {
                        drop(guard);
                        return;
                    }
                    tunnel::bridge_internal_bidi_ws(socket, to_sdk, from_sdk, guard, shutdown_rx)
                        .await;
                }
                Err(e) => {
                    tracing::debug!(
                        pool = %q.pool,
                        deployment_id = %q.deployment_id,
                        error = %e,
                        "internal pull bidi open failed"
                    );
                    let reply = InternalBidiOpenReply::from_error(&e);
                    if let Ok(txt) = serde_json::to_string(&reply) {
                        let _ = socket.send(WsMessage::Text(txt.into())).await;
                        let _ = socket.send(WsMessage::Close(None)).await;
                    }
                    drop(guard);
                }
            }
        });
    resp.headers_mut()
        .insert("x-cairn-pull-hop", HeaderValue::from_static("1"));
    resp
}
