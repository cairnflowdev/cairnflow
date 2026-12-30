// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Pull-mode worker ingress (`GET /workers/connect`) and 1-hop cluster internal proxy
//! (`/internal/pull/*`), RFC 0009.

use {
    super::*,
    crate::tunnel::{
        self, CloseReason, InternalBidiOpenReply, PullWorkerDetail, PullWorkerSummary,
        DEFAULT_MAX_CONCURRENCY, INTERNAL_BIDI_OPENING_CHUNKED, INTERNAL_BIDI_OPENING_END,
        INTERNAL_BIDI_OPENING_HEADER, INTERNAL_PULL_PROXY_ERR_HEADER,
        INTERNAL_PULL_PROXY_ERR_TOO_LARGE, INTERNAL_PULL_PROXY_ERR_TRANSPORT,
        MAX_WORKER_CONCURRENCY, PULL_SUBPROTOCOL, WS_CLOSE_CONFLICT, WS_CLOSE_DEPLOYMENT_DELETED,
        WS_CLOSE_GOING_AWAY, WS_CLOSE_KEY_REVOKED, WS_CLOSE_TENANT_FORBIDDEN, WS_MAX_FRAME_SIZE,
        WS_MAX_MESSAGE_SIZE, WS_MAX_WRITE_BUFFER_SIZE,
    },
    axum::{
        extract::ws::{Message as WsMessage, WebSocketUpgrade},
        http::{header, HeaderMap, HeaderValue},
        response::{IntoResponse, Response},
    },
    bytes::BytesMut,
    futures::StreamExt,
    std::{collections::BTreeSet, time::Duration},
};

/// Grace period while shutting down to let active HTTP/2 streams on a worker finish before
/// dropping the tunnel.
const WORKER_SHUTDOWN_INFLIGHT_GRACE: Duration = Duration::from_secs(2);
const WORKER_SHUTDOWN_DRIVER_GRACE: Duration = Duration::from_millis(500);
/// Periodic auth + tenant-state re-validation cadence on open worker tunnels (<= 30 s).
const WORKER_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// Maximum tunnel lifetime before graceful GOAWAY + jittered reconnect (4 hours).
const WORKER_MAX_LIFETIME_BASE: Duration = Duration::from_secs(4 * 3600);
const WORKER_MAX_LIFETIME_JITTER_MS: u64 = 15 * 60 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActivateMode {
    /// Activate new revisions; only activate an existing older revision if the current
    /// deployment has zero healthy online workers (prevents silent rollback during drain).
    Auto,
    /// Never move current service pointers.
    False,
    /// Always promote the matching revision to current (supports intentional rollback).
    Force,
}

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

    async fn finish_or_abort(mut self, grace: Duration) {
        let timed_out = match self.0.as_mut() {
            Some(h) => tokio::time::timeout(grace, h).await.is_err(),
            None => return,
        };
        if timed_out {
            if let Some(h) = self.0.take() {
                h.abort();
                let _ = h.await;
            }
        } else {
            // Task finished cleanly within `grace`; disarm `Drop`.
            self.0 = None;
        }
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

/// `GET /workers/connect?pool=<name>[&activate=true|false|force][&revision=<rev>]`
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
    ext: axum::http::Extensions,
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

    let revision = match q.get("revision").map(String::as_str) {
        None => None,
        Some(rev) => {
            tunnel::validate_revision_name(rev)
                .map_err(|why| ApiError(StatusCode::BAD_REQUEST, why.to_string()))?;
            Some(rev.to_string())
        }
    };

    if !offers_pull_subprotocol(&headers) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("Sec-WebSocket-Protocol must include {PULL_SUBPROTOCOL}"),
        ));
    }

    let activate = match q.get("activate").map(String::as_str) {
        None | Some("true") => ActivateMode::Auto,
        Some("false") => ActivateMode::False,
        Some("force") => ActivateMode::Force,
        Some(v) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("activate must be true, false, or force, not {v:?}"),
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

    // Enforce tenant operational state and dedicated worker-connect rate limit before
    // upgrading. `deploy-rate=` is only charged later if this worker actually mints a new
    // deployment revision, so replica reconnects never starve deploys.
    if let Some(settings) = &st.tenant_settings {
        let state = settings.flags(&tenant).state();
        if state.refuses_turns() {
            return Err(super::error::tenant_refused(
                cairn_engine::TenantRefusal::State(state),
            ));
        }
    }
    if let Err(wait_ms) = st.tunnels.admit_connect(tenant.as_str(), now_ms()) {
        let wait = u32::try_from(wait_ms).unwrap_or(u32::MAX).max(1);
        return Err(ApiError::coded(
            StatusCode::TOO_MANY_REQUESTS,
            super::error::Code::TooManyWorkers,
            format!("tenant {tenant} exceeded the worker connection rate limit"),
        )
        .retry_after_ms(wait));
    }

    // Hold a dedicated per-tenant worker slot (separate from SSE `TenantSlot`) for the
    // full lifetime of the worker tunnel so SSE and pull workers cannot starve each other.
    let Some(slot) =
        streams::TenantSlot::take_in(&st.worker_open, &tenant, st.max_workers_per_tenant)
    else {
        return Err(ApiError::coded(
            StatusCode::TOO_MANY_REQUESTS,
            super::error::Code::TooManyWorkers,
            format!(
                "tenant already has {} pull workers connected on this node — retry later",
                st.max_workers_per_tenant
            ),
        )
        .retry_after_ms(1_000));
    };

    let req_meta = meta.map(|axum::Extension(m)| m);
    let mut auth_ext = axum::http::Extensions::new();
    if let Some(ci) = ext.get::<axum::extract::ConnectInfo<std::net::SocketAddr>>() {
        auth_ext.insert(*ci);
    }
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
                headers,
                auth_ext,
                tenant,
                pool,
                revision,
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
    req_headers: HeaderMap,
    req_ext: axum::http::Extensions,
    tenant: cairn_store::TenantId,
    pool: String,
    revision: Option<String>,
    activate: ActivateMode,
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
                tenant.as_str(),
                who.key_id.clone(),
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
        worker.evict(CloseReason {
            code: WS_CLOSE_CONFLICT,
            reason: "identity_required",
        });
        driver.finish_or_abort(WORKER_SHUTDOWN_DRIVER_GRACE).await;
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
        worker.evict(CloseReason {
            code: WS_CLOSE_CONFLICT,
            reason: "compression_required",
        });
        driver.finish_or_abort(WORKER_SHUTDOWN_DRIVER_GRACE).await;
        return;
    }
    deployment.tenant = tenant.as_str().to_string();
    deployment.revision = revision.clone();
    let svc_names: Vec<String> = deployment.services.iter().map(|s| s.name.clone()).collect();

    // Reuse an existing immutable deployment revision if the manifest and `revision` match;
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
            worker.evict(CloseReason {
                code: WS_CLOSE_CONFLICT,
                reason: "registration_failed",
            });
            driver.finish_or_abort(WORKER_SHUTDOWN_DRIVER_GRACE).await;
            return;
        }
    };

    if *shutdown_rx.borrow() {
        worker.mark_closed();
        return;
    }

    worker.set_attached(revision, svc_names);
    let worker_id = worker.id();
    let guard = st
        .tunnels
        .register_worker(tenant.as_str(), &deployment_id, Arc::clone(&worker));

    // Close the handshake -> register_worker race: re-verify key validity, tenant state,
    // and deployment existence immediately after registering so a revocation/suspension/
    // deletion that landed mid-handshake cannot leave an active tunnel behind.
    let mid_handshake_close: Option<CloseReason> = match st.auth.check_live(&req_headers, &req_ext)
    {
        crate::auth::LiveAuthStatus::KeyRevoked => Some(CloseReason {
            code: WS_CLOSE_KEY_REVOKED,
            reason: "key_revoked",
        }),
        crate::auth::LiveAuthStatus::RegistryStale => Some(CloseReason {
            code: WS_CLOSE_GOING_AWAY,
            reason: "registry_stale",
        }),
        crate::auth::LiveAuthStatus::TenantForbidden => Some(CloseReason {
            code: WS_CLOSE_TENANT_FORBIDDEN,
            reason: "tenant_suspended",
        }),
        crate::auth::LiveAuthStatus::Valid => {
            if st
                .tenant_settings
                .as_ref()
                .is_some_and(|s| s.flags(&tenant).state().refuses_turns())
            {
                Some(CloseReason {
                    code: WS_CLOSE_TENANT_FORBIDDEN,
                    reason: "tenant_suspended",
                })
            } else if !st.registry.contains(&deployment_id) {
                Some(CloseReason {
                    code: WS_CLOSE_DEPLOYMENT_DELETED,
                    reason: "deployment_deleted",
                })
            } else {
                None
            }
        }
    };
    if let Some(reason) = mid_handshake_close {
        drop(guard);
        worker.evict(reason);
        driver.finish_or_abort(WORKER_SHUTDOWN_DRIVER_GRACE).await;
        return;
    }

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
    let mut jitter_bytes = [0u8; 8];
    cairn_store::entropy::fill(&mut jitter_bytes);
    let jitter_ms = u64::from_le_bytes(jitter_bytes) % WORKER_MAX_LIFETIME_JITTER_MS;
    let max_lifetime =
        tokio::time::sleep(WORKER_MAX_LIFETIME_BASE + Duration::from_millis(jitter_ms));
    tokio::pin!(max_lifetime);
    let mut heartbeat = tokio::time::interval(WORKER_HEARTBEAT_INTERVAL);
    heartbeat.tick().await; // consume immediate first tick
    let stop_wait = async {
        let _ = shutdown_rx.wait_for(|v| *v).await;
    };
    tokio::pin!(stop_wait);

    loop {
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
                return;
            }
            _ = heartbeat.tick() => {
                let close_reason = match st.auth.check_live(&req_headers, &req_ext) {
                    crate::auth::LiveAuthStatus::KeyRevoked => Some(CloseReason {
                        code: WS_CLOSE_KEY_REVOKED,
                        reason: "key_revoked",
                    }),
                    crate::auth::LiveAuthStatus::RegistryStale => Some(CloseReason {
                        code: WS_CLOSE_GOING_AWAY,
                        reason: "registry_stale",
                    }),
                    crate::auth::LiveAuthStatus::TenantForbidden => Some(CloseReason {
                        code: WS_CLOSE_TENANT_FORBIDDEN,
                        reason: "tenant_suspended",
                    }),
                    crate::auth::LiveAuthStatus::Valid => st
                        .tenant_settings
                        .as_ref()
                        .is_some_and(|s| s.flags(&tenant).state().refuses_turns())
                        .then_some(CloseReason {
                            code: WS_CLOSE_TENANT_FORBIDDEN,
                            reason: "tenant_suspended",
                        }),
                };
                if let Some(reason) = close_reason {
                    drop(guard);
                    worker.evict(reason);
                    if tokio::time::timeout(WORKER_SHUTDOWN_DRIVER_GRACE, &mut handle)
                        .await
                        .is_err()
                    {
                        handle.abort();
                        let _ = handle.await;
                    }
                    return;
                }
            }
            _ = &mut max_lifetime => {
                // Max connection lifetime reached: stop dispatching new turns, let active
                // streams drain briefly, then close cleanly (1001) so the worker reconnects.
                drop(guard);
                let _ = tokio::time::timeout(
                    WORKER_SHUTDOWN_INFLIGHT_GRACE,
                    worker.wait_inflight_zero(),
                )
                .await;
                worker.evict(CloseReason {
                    code: WS_CLOSE_GOING_AWAY,
                    reason: "max_lifetime",
                });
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
                    "pull worker rotated after max lifetime"
                );
                return;
            }
            _ = &mut stop_wait => {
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
                return;
            }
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

/// Refreshes all deployments of `tenant` in the bucket (including non-current revisions of
/// `pull://<pool>`) into `st.registry` so simultaneous multi-node boots and draining pods
/// always see every existing revision of the pool.
async fn hydrate_pull_revisions_from_bucket(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    pool: &str,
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
    // Hydrate only this tenant's deployments so older pull revisions of `pull://<pool>`
    // are visible on peers without listing other tenants in the cluster bucket.
    let tenant_ids = store
        .list_ids_for_tenant(tenant)
        .await
        .map_err(store_error)?;
    for id in tenant_ids {
        ids.insert(id);
    }
    let want_endpoint = format!("{}{pool}", tunnel::PULL_SCHEME);
    let snapshot = st.registry.snapshot();
    for id in ids {
        if snapshot.get(&id).is_some() {
            continue;
        }
        if let Some(raw) = store.get(tenant, &id).await.map_err(store_error)? {
            if let Ok(mut d) = serde_json::from_slice::<discovery::Deployment>(&raw) {
                d.tenant = tenant.as_str().to_string();
                if d.endpoint == want_endpoint || loaded.doc.services.values().any(|cur| cur == &id)
                {
                    st.registry.insert(d);
                }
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
    activate: ActivateMode,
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
        hydrate_pull_revisions_from_bucket(st, tenant, pool, &deployment.services).await?;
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
            if activate != ActivateMode::False {
                // For `ActivateMode::Auto`, refresh the tenant's catalog from S3 before
                // deciding whether to promote so a push deployment or newer pull revision
                // registered on another node cannot be overwritten using stale RAM state.
                if activate == ActivateMode::Auto && st.deployments.is_some() {
                    hydrate_pull_revisions_from_bucket(st, tenant, pool, &existing.services)
                        .await?;
                    snapshot = st.registry.snapshot();
                }
                // Only promote an older matching revision when:
                // - the caller explicitly asked for `activate=force` (intentional rollback), OR
                // - the service has no current deployment, OR
                // - the current deployment is a `pull://` deployment with zero healthy online
                //   workers (prevents a draining v1 pod reconnect from silently rolling back
                //   a healthy v2 deploy or hijacking a push endpoint).
                let mut should_promote = false;
                let mut expected_current: std::collections::BTreeMap<String, Option<String>> =
                    std::collections::BTreeMap::new();
                for s in &existing.services {
                    let cur = snapshot
                        .current_id(tenant.as_str(), &s.name)
                        .map(str::to_string);
                    expected_current.insert(s.name.clone(), cur.clone());
                    match cur.as_deref() {
                        None => {
                            should_promote = true;
                        }
                        Some(cur) if cur == existing_id.as_str() => {}
                        Some(cur) => {
                            let cur_is_pull = snapshot
                                .get(cur)
                                .is_some_and(|d| tunnel::is_pull_endpoint(&d.endpoint));
                            if activate == ActivateMode::Force
                                || (cur_is_pull
                                    && !st.tunnels.has_any_workers(tenant.as_str(), cur).await)
                            {
                                should_promote = true;
                            } else {
                                // Current deployment is a push endpoint or a healthy pull
                                // deployment with live workers: refuse to silently hijack or
                                // roll back; attach quietly to `existing_id`.
                                should_promote = false;
                                break;
                            }
                        }
                    }
                }
                if should_promote {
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
                    let expected_ref =
                        (activate == ActivateMode::Auto).then_some(&expected_current);
                    let res = run_with_registry_sync(
                        st,
                        promote_pull_services_checked(
                            st,
                            tenant,
                            &existing_id,
                            &existing.services,
                            expected_ref,
                        ),
                    )
                    .await;
                    if let Some(i) = intent {
                        match &res {
                            Ok(true) => i.done("ok", StatusCode::OK.as_u16()).await,
                            Ok(false) => i.done("skipped", StatusCode::OK.as_u16()).await,
                            Err(e) => i.done("error", e.status.as_u16()).await,
                        }
                    }
                    match res {
                        Ok(_) => return Ok(existing_id),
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

    // Charge `deploy-rate=` and check `max-deployments=` ONLY when minting a new revision.
    let snapshot = st.registry.snapshot();
    if let Some(settings) = &st.tenant_settings {
        if let Err(wait_ms) = settings.admit_deploy(tenant, now_ms()) {
            crate::metrics::tenant::bump(&crate::metrics::tenant::DEPLOY_RATE_LIMITED);
            let wait = u32::try_from(wait_ms).unwrap_or(u32::MAX).max(1);
            return Err(ApiError::coded(
                StatusCode::TOO_MANY_REQUESTS,
                super::error::Code::DeployRateLimited,
                format!("tenant {tenant} exceeded the deployment registration rate limit"),
            )
            .retry_after_ms(wait));
        }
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

    let activate_new = activate != ActivateMode::False;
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
            "activate": activate_new,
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
                if activate_new {
                    promote_pull_services(st, tenant, &id, &services).await?;
                }
            }
            None if activate_new => {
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
/// When `expected_current` is `Some` (`ActivateMode::Auto`), aborts without modifying the
/// catalog (`Ok(false)`) if any service's current deployment moved concurrently.
async fn promote_pull_services_checked(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    deployment_id: &str,
    services: &[discovery::ServiceManifest],
    expected_current: Option<&std::collections::BTreeMap<String, Option<String>>>,
) -> Result<bool, ApiError> {
    let names: Vec<String> = services.iter().map(|s| s.name.clone()).collect();
    match &st.deployments {
        Some(store) => {
            let before =
                std::sync::Mutex::new(std::collections::BTreeMap::<String, Option<String>>::new());
            let moved = std::sync::atomic::AtomicBool::new(false);
            let id = deployment_id.to_string();
            let doc = match store
                .update_catalog(tenant, &mut |c: &mut cairn_store::CatalogDoc| {
                    if let Some(exp) = expected_current {
                        let still_matches = names.iter().all(|svc| {
                            c.services.get(svc).map(String::as_str)
                                == exp.get(svc).and_then(|v| v.as_deref())
                        });
                        if !still_matches {
                            moved.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Err("catalog moved".into());
                        }
                    }
                    moved.store(false, std::sync::atomic::Ordering::Relaxed);
                    let mut prev = before.lock().unwrap_or_else(|e| e.into_inner());
                    prev.clear();
                    for svc in &names {
                        prev.insert(svc.clone(), c.services.get(svc).cloned());
                        c.services.insert(svc.clone(), id.clone());
                    }
                    Ok(())
                })
                .await
            {
                Ok(doc) => doc,
                Err(cairn_store::StoreError::CatalogRejected { .. })
                    if moved.load(std::sync::atomic::Ordering::Relaxed) =>
                {
                    return Ok(false);
                }
                Err(e) => return Err(store_error(e)),
            };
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
            Ok(true)
        }
        None => {
            promote_pull_services(st, tenant, deployment_id, services).await?;
            Ok(true)
        }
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
    #[serde(default)]
    opening: Option<String>,
}

/// `GET /workers[?scope=local|cluster][&tenant=<t>]` — lists live pull-mode workers for
/// the acting tenant (RFC 0009 §7), flagging `attachedToNonCurrent: true` when a worker is
/// attached to an older deployment while the current deployment has zero online workers.
pub(super) async fn list_workers(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let cluster = observe::parse_scope(&q)?;
    let tenant = acting_tenant(&who, &q)?;
    let node = st.me();
    let mut workers = st
        .tunnels
        .local_worker_details(&node, Some(tenant.as_str()));
    let mut missing = Vec::new();
    let discovered_peers = if cluster {
        let (peer_workers, peer_missing) = st.tunnels.cluster_worker_details(tenant.as_str()).await;
        workers.extend(peer_workers);
        missing = peer_missing;
        Vec::new()
    } else {
        st.tunnels.discover_peer_addrs().await
    };

    // Compute `attachedToNonCurrent`: true iff we have a complete view (either cluster-wide
    // with no missing peers, or a single-node cluster where local IS the whole cluster) and
    // this worker serves at least one service whose current revision is a *different*
    // `pull://` deployment that currently has 0 online workers.
    let online_deployments: BTreeSet<&str> =
        workers.iter().map(|w| w.deployment_id.as_str()).collect();
    let catalog = st.registry.snapshot();
    let has_peers = !discovered_peers.is_empty()
        || st
            .router
            .routing
            .snapshot()
            .into_iter()
            .any(|(_, leader)| Some(leader.node_id.as_str()) != st.router.node_id.as_deref());
    let complete_view = missing.is_empty() && (cluster || !has_peers);
    let flags: Vec<bool> = workers
        .iter()
        .map(|w| {
            complete_view
                && w.services.iter().any(|svc| {
                    catalog.current_id(tenant.as_str(), svc).is_some_and(|cur| {
                        cur != w.deployment_id
                            && catalog
                                .get(cur)
                                .is_some_and(|d| tunnel::is_pull_endpoint(&d.endpoint))
                            && !online_deployments.contains(cur)
                    })
                })
        })
        .collect();
    for (w, flag) in workers.iter_mut().zip(flags) {
        w.attached_to_non_current = flag;
    }

    workers.sort_by(|a, b| {
        a.pool
            .cmp(&b.pool)
            .then_with(|| a.deployment_id.cmp(&b.deployment_id))
            .then_with(|| a.worker_id.cmp(&b.worker_id))
    });
    Ok(Json(serde_json::json!({
        "scope": if cluster { "cluster" } else { "local" },
        "partial": !missing.is_empty(),
        "missing": missing,
        "workers": workers,
    })))
}

/// `GET /internal/pull/workers/details[?tenant=<t>]` — detailed local workers for `GET /workers` fan-out.
pub(super) async fn internal_pull_worker_details(
    State(st): State<AppState>,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Vec<PullWorkerDetail>> {
    let node = st.me();
    let tenant = q.get("tenant").map(String::as_str);
    Json(st.tunnels.local_worker_details(&node, tenant))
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

    let chunked_opening = q.opening.as_deref() == Some(INTERNAL_BIDI_OPENING_CHUNKED);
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
            // Receive the opening turn frames (bounded by BIDI_HEADERS_TIMEOUT and interrupted
            // immediately on node shutdown). Supports negotiated chunked mode (`?opening=chunked`)
            // and legacy single-frame mode for N-1 rolling-upgrade compatibility.
            let opening = {
                let stop_wait = async {
                    let _ = shutdown_rx.wait_for(|v| *v).await;
                };
                tokio::select! {
                    biased;
                    _ = stop_wait => None,
                    res = tokio::time::timeout(crate::invoker::BIDI_HEADERS_TIMEOUT, async {
                        if chunked_opening {
                            let mut buf = BytesMut::new();
                            loop {
                                match socket.next().await {
                                    Some(Ok(WsMessage::Binary(b))) => {
                                        if buf.len().saturating_add(b.len()) > max_internal_msg {
                                            return None;
                                        }
                                        buf.extend_from_slice(&b);
                                    }
                                    Some(Ok(WsMessage::Text(t)))
                                        if t.as_str() == INTERNAL_BIDI_OPENING_END =>
                                    {
                                        return Some(buf.freeze());
                                    }
                                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                                        return None;
                                    }
                                    Some(Ok(_)) => continue,
                                }
                            }
                        } else {
                            loop {
                                match socket.next().await {
                                    Some(Ok(WsMessage::Binary(b))) => return Some(b),
                                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                                        return None;
                                    }
                                    Some(Ok(_)) => continue,
                                }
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
    if chunked_opening {
        resp.headers_mut().insert(
            INTERNAL_BIDI_OPENING_HEADER,
            HeaderValue::from_static(INTERNAL_BIDI_OPENING_CHUNKED),
        );
    }
    resp
}
