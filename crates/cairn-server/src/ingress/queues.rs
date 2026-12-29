// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Durable ingestion queue HTTP API (RFC 0001 §5.1, §6.1): `/queues/...` and
//! `/scope/{scope}/queues/...`, plus internal `/internal/queues` and `/internal/queues/counts`.

use {
    super::*,
    crate::queues::{PutQueue, QueueAnswer, QueueDeleteState, QueueOp, QueueView},
    axum::http::HeaderMap,
    base64::Engine as _,
    cairn_engine::{
        queue::{
            enqueue_idempotency_hash, format_key_hash, parse_key_hash, ChunkStorage, DebounceMeta,
            DebounceRow, RateUnit, SingletonMode, DEFAULT_DEBOUNCE_LIST_LIMIT,
            DEFAULT_MAX_BATCH_BYTES, MAX_BATCH_SIZE, MAX_DEBOUNCE_BATCH_ITEMS,
            MAX_DEBOUNCE_INLINE_BYTES, MAX_DEBOUNCE_LIST_LIMIT,
        },
        AdvanceChunkOutcome, AppendChunkOutcome, AppendChunkRequest, DebounceOpOutcome,
        DebouncedItem, EnqueueDebouncedOutcome, EnqueueDebouncedRequest,
    },
    cairn_store::queue_chunk::{
        encode_chunk, encode_chunk_async, ChunkItem, QueueChunkRef, INLINE_THRESHOLD_BYTES,
        INLINE_THRESHOLD_ITEMS, MAX_CHUNK_ITEMS, MAX_HEADER_KEY_BYTES, MAX_HEADER_VALUE_BYTES,
        MAX_ITEM_HEADERS, MAX_OBJECT_KEY_BYTES,
    },
    std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    },
};

/// Index rows per listing/counting chunk (releases engine between chunks).
const PAGE: usize = 256;
/// Cap on queues of the asking tenant per range in one listing.
const LIST_LIMIT: usize = 1_000;
/// Cap on index chunks per range per `GET /queues` request (matching `schedules`).
const LIST_PAGES_PER_RANGE: usize = 8;
/// Read units charged to the asking tenant's bucket before each chunk.
const PAGE_READ_UNITS: u64 = 2 * PAGE as u64;
/// Default `Retry-After` (ms) on `429 queue_overloaded`.
const OVERLOADED_RETRY_MS: u32 = 1_000;

/// Non-blocking node-wide + per-tenant byte cap on in-flight `POST .../messages` requests.
#[derive(Debug)]
pub(crate) struct InflightBytes {
    node_cap: u64,
    tenant_cap: u64,
    state: Mutex<InflightState>,
}

#[derive(Debug, Default)]
struct InflightState {
    node: u64,
    by_tenant: BTreeMap<cairn_store::TenantId, u64>,
}

/// RAII reservation released automatically on return or cancellation.
struct InflightGuard {
    pool: Arc<InflightBytes>,
    tenant: cairn_store::TenantId,
    bytes: u64,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Ok(mut s) = self.pool.state.lock() {
            s.node = s.node.saturating_sub(self.bytes);
            if let Some(cur) = s.by_tenant.get_mut(&self.tenant) {
                *cur = cur.saturating_sub(self.bytes);
                if *cur == 0 {
                    s.by_tenant.remove(&self.tenant);
                }
            }
        }
        crate::metrics::queues::inflight_bytes_add(-(self.bytes as i64));
    }
}

impl InflightBytes {
    pub(crate) fn new(node_cap: u64, tenant_cap: u64) -> Self {
        Self {
            node_cap,
            tenant_cap,
            state: Mutex::new(InflightState::default()),
        }
    }

    fn try_acquire(
        self: &Arc<Self>,
        tenant: &cairn_store::TenantId,
        bytes: u64,
    ) -> Option<InflightGuard> {
        let bytes = bytes.max(1);
        let mut s = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if self.node_cap > 0 && s.node.saturating_add(bytes) > self.node_cap {
            return None;
        }
        let cur_t = s.by_tenant.get(tenant).copied().unwrap_or(0);
        if self.tenant_cap > 0 && cur_t.saturating_add(bytes) > self.tenant_cap {
            return None;
        }
        s.node = s.node.saturating_add(bytes);
        *s.by_tenant.entry(tenant.clone()).or_insert(0) = cur_t.saturating_add(bytes);
        drop(s);
        crate::metrics::queues::inflight_bytes_add(bytes as i64);
        Some(InflightGuard {
            pool: Arc::clone(self),
            tenant: tenant.clone(),
            bytes,
        })
    }
}

fn bad(message: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, message.into())
}

fn not_found(name: &str) -> ApiError {
    ApiError(StatusCode::NOT_FOUND, format!("no queue {name:?}"))
}

fn scoped(raw: Option<String>) -> ApiResult<Option<Scope>> {
    raw.map(|s| super::invoke::parse_scope(&s)).transpose()
}

/// Queue name: 1–128 characters `[A-Za-z0-9._-]`.
fn check_name(name: &str) -> ApiResult<()> {
    let ok = (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(bad("queue name must be 1–128 characters [A-Za-z0-9._-]"))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QueueTargetBody {
    service: String,
    handler: String,
    #[serde(alias = "defaultKey", alias = "default_key")]
    key: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PutQueueBody {
    target: QueueTargetBody,
    #[serde(alias = "limit_key")]
    limit_key: Option<String>,
    #[serde(default, alias = "rate_per_sec")]
    rate_per_sec: u32,
    burst: Option<u32>,
    #[serde(alias = "rate_unit")]
    rate_unit: Option<String>,
    #[serde(alias = "batch_size")]
    batch_size: Option<u32>,
    #[serde(default, alias = "batch_window_ms")]
    batch_window_ms: u64,
    #[serde(default, alias = "max_in_flight")]
    max_in_flight: u32,
    #[serde(default, alias = "max_backlog_bytes")]
    max_backlog_bytes: Option<u64>,
    #[serde(default)]
    paused: Option<bool>,
    #[serde(default, alias = "dead_letter_queue")]
    dead_letter_queue: Option<String>,
    #[serde(default, alias = "on_failure")]
    on_failure: Option<QueueTargetBody>,
    #[serde(default, alias = "debounce_ms")]
    debounce_ms: u64,
    #[serde(default, alias = "debounce_max_wait_ms")]
    debounce_max_wait_ms: u64,
    #[serde(default, alias = "singleton_mode")]
    singleton_mode: Option<String>,
}

/// Default per-queue `maxBacklogBytes` enforced under `--profile saas` when the caller
/// omits `maxBacklogBytes` (256 MiB, clamped to tenant `max-queue-bytes=` if smaller).
const SAAS_DEFAULT_QUEUE_MAX_BACKLOG_BYTES: u64 = 256 << 20;

fn parse_put_body(
    tenant: &cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    body: &[u8],
    saas_profile: bool,
    tenant_max_queue_bytes: Option<u64>,
) -> ApiResult<PutQueue> {
    let b: PutQueueBody =
        serde_json::from_slice(body).map_err(|e| bad(format!("invalid queue body: {e}")))?;
    if b.target.service.is_empty() || b.target.handler.is_empty() {
        return Err(bad("target.service and target.handler must be non-empty"));
    }
    let default_key = b.target.key.unwrap_or_default();
    if default_key.len() > MAX_OBJECT_KEY_BYTES {
        return Err(bad(format!(
            "target.key is at most {MAX_OBJECT_KEY_BYTES} bytes, got {}",
            default_key.len()
        )));
    }
    if let Some(k) = &b.limit_key {
        LimitKey::parse(k).map_err(|e: IdentError| bad(e.to_string()))?;
    }
    let rate_unit = match b.rate_unit.as_deref() {
        None => RateUnit::Invocations,
        Some(s) => RateUnit::parse(s).ok_or_else(|| {
            bad(format!(
                "rateUnit {s:?} is invalid; choose \"invocations\" or \"messages\""
            ))
        })?,
    };
    let batch_size = b.batch_size.unwrap_or(1);
    if batch_size == 0 || batch_size > MAX_BATCH_SIZE {
        return Err(bad(format!(
            "batchSize must be between 1 and {MAX_BATCH_SIZE}"
        )));
    }
    if b.max_in_flight > 0 && scope.is_none() {
        return Err(bad(
            "maxInFlight requires a scoped queue (/scope/{scope}/queues/{name})",
        ));
    }
    let burst = match b.burst {
        Some(0) if b.rate_per_sec > 0 => {
            return Err(bad("burst must be at least 1 when ratePerSec > 0"))
        }
        Some(v) => v.max(1),
        None => b.rate_per_sec.max(1),
    };
    let dead_letter_queue = match b.dead_letter_queue {
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                None
            } else {
                check_name(&trimmed)?;
                if trimmed == name {
                    return Err(bad("deadLetterQueue must differ from the queue name"));
                }
                Some(trimmed)
            }
        }
        None => None,
    };
    let on_failure = match b.on_failure {
        Some(ft) => {
            if ft.service.is_empty() || ft.handler.is_empty() {
                return Err(bad(
                    "onFailure.service and onFailure.handler must be non-empty",
                ));
            }
            let key = ft.key.unwrap_or_default();
            if key.len() > MAX_OBJECT_KEY_BYTES {
                return Err(bad(format!(
                    "onFailure.key is at most {MAX_OBJECT_KEY_BYTES} bytes, got {}",
                    key.len()
                )));
            }
            Some(cairn_engine::queue::FailureTarget {
                service: ft.service,
                handler: ft.handler,
                key,
            })
        }
        None => None,
    };
    let singleton_mode = match b.singleton_mode.as_deref() {
        None => None,
        Some(s) if s.trim().is_empty() => None,
        Some(s) => Some(SingletonMode::parse(s).ok_or_else(|| {
            bad(format!(
                "singletonMode {s:?} is invalid; choose \"skip\" or \"cancel\""
            ))
        })?),
    };
    let max_backlog_bytes = match b.max_backlog_bytes {
        Some(0) if saas_profile => {
            return Err(ApiError::coded(
                StatusCode::BAD_REQUEST,
                Code::InvalidQueueConfig,
                "maxBacklogBytes cannot be 0 (unlimited) under --profile saas".into(),
            ));
        }
        Some(n) => n,
        None if saas_profile => tenant_max_queue_bytes
            .map(|cap| cap.min(SAAS_DEFAULT_QUEUE_MAX_BACKLOG_BYTES))
            .unwrap_or(SAAS_DEFAULT_QUEUE_MAX_BACKLOG_BYTES),
        None => 0,
    };
    Ok(PutQueue {
        tenant: tenant.clone(),
        scope,
        name,
        service: b.target.service,
        handler: b.target.handler,
        default_key,
        limit_key: b.limit_key,
        rate_per_sec: b.rate_per_sec,
        burst,
        rate_unit,
        batch_size,
        batch_window_ms: b.batch_window_ms,
        max_in_flight: b.max_in_flight,
        max_backlog_bytes,
        paused: b.paused,
        dead_letter_queue,
        on_failure,
        debounce_ms: b.debounce_ms,
        debounce_max_wait_ms: b.debounce_max_wait_ms,
        singleton_mode,
    })
}

fn render(v: &QueueView) -> serde_json::Value {
    let r = &v.row;
    let h = &v.head;
    let mut target = serde_json::json!({ "service": r.service, "handler": r.handler });
    if !r.default_key.is_empty() {
        target["key"] = r.default_key.clone().into();
    }
    let mut out = serde_json::json!({
        "name": r.name,
        "id": hex(&v.id),
        "target": target,
        "ratePerSec": r.rate_per_sec,
        "burst": r.burst,
        "rateUnit": r.rate_unit.as_str(),
        "batchSize": r.batch_size,
        "batchWindowMs": r.batch_window_ms,
        "maxInFlight": r.max_in_flight,
        "maxBacklogBytes": r.max_backlog_bytes,
        "paused": r.paused,
        "deleting": r.deleting,
        "tailSeq": h.tail_seq,
        "cursorSeq": h.cursor_seq,
        "backlog": h.backlog(),
        "inFlight": h.in_flight,
        "backlogBytes": h.backlog_bytes,
        "chunkCount": h.chunk_count,
        "debounceMs": r.debounce_ms,
        "debounceMaxWaitMs": r.debounce_max_wait_ms,
        "pendingDebounceKeys": h.active_debounce_keys,
        "createdAt": r.created_ms,
        "updatedAt": r.updated_ms,
    });
    if let Some(m) = r.singleton_mode {
        out["singletonMode"] = m.as_str().into();
    }
    if let Some(s) = &r.scope {
        out["scope"] = s.clone().into();
    }
    if let Some(k) = &r.limit_key {
        out["limitKey"] = k.clone().into();
    }
    if let Some(err) = &r.last_error {
        out["lastError"] = err.clone().into();
    }
    if let Some(dlq) = &r.dead_letter_queue {
        out["deadLetterQueue"] = dlq.clone().into();
    }
    if let Some(ft) = &r.on_failure {
        let mut obj = serde_json::json!({ "service": ft.service, "handler": ft.handler });
        if !ft.key.is_empty() {
            obj["key"] = ft.key.clone().into();
        }
        out["onFailure"] = obj;
    }
    out
}

async fn ask(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    scope: Option<&Scope>,
    name: &str,
    op: QueueOp,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<QueueAnswer> {
    let pk = cairn_store::partition_key_for_queue(tenant, scope, name);
    let (_, r) = st
        .router
        .ask_range(pk, |e| {
            let (op, note) = (op.clone(), note.clone());
            async move { e.audited(note).queue(op).await }
        })
        .await
        .ok_or_else(range_settling)?;
    let answer = r.map_err(|e| ApiError::from_actor_keyed(e, StatusCode::BAD_GATEWAY, st, pk))?;
    if let QueueAnswer::TenantRefused(state) = answer {
        return Err(tenant_refused(cairn_engine::TenantRefusal::State(state)));
    }
    if let QueueAnswer::Refused {
        status,
        code,
        message,
    } = answer
    {
        let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST);
        return Err(match code {
            Some(crate::queues::QUEUES_DISABLED) => {
                ApiError::coded(status, Code::QueuesDisabled, message)
            }
            Some(crate::queues::QUEUES_DLQ_DISABLED) => {
                ApiError::coded(status, Code::QueuesDlqDisabled, message)
            }
            Some(crate::queues::QUEUES_COALESCE_DISABLED) => {
                ApiError::coded(status, Code::QueuesCoalesceDisabled, message)
            }
            Some(crate::queues::SINGLETON_REQUIRES_SCOPE) => {
                ApiError::coded(status, Code::SingletonRequiresScope, message)
            }
            Some(crate::queues::INVALID_QUEUE_CONFIG) => {
                ApiError::coded(status, Code::InvalidQueueConfig, message)
            }
            Some(crate::queues::MISSING_DEBOUNCE_KEY) => {
                ApiError::coded(status, Code::MissingDebounceKey, message)
            }
            Some(crate::queues::MISSING_SINGLETON_KEY) => {
                ApiError::coded(status, Code::MissingSingletonKey, message)
            }
            Some(crate::queues::QUEUE_DELETING) => {
                ApiError::coded(status, Code::QueueDeleting, message)
            }
            _ => ApiError(status, message),
        });
    }
    Ok(answer)
}

fn unexpected(a: QueueAnswer) -> ApiError {
    ApiError(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("unexpected queue reply: {a:?}"),
    )
}

fn fresh_chunk_gen() -> u64 {
    loop {
        let mut b = [0u8; 8];
        cairn_store::entropy::fill(&mut b);
        let g = u64::from_be_bytes(b);
        if g != 0 {
            return g;
        }
    }
}

// ─────────────────────────────────────────────────────────── PUT / GET / DELETE / pause / resume

async fn put_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    body: Bytes,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let tenant_max_queue_bytes = st
        .tenant_settings
        .as_ref()
        .and_then(|t| t.limits_of(&tenant).max_queue_bytes);
    let def = parse_put_body(
        &tenant,
        scope.clone(),
        name.clone(),
        &body,
        st.saas_profile,
        tenant_max_queue_bytes,
    )?;
    // Enforce soft tenant `max-queues=` only when creating a new queue (updates to existing
    // queues remain allowed even at the cap).
    if let Some(cap) = st
        .tenant_settings
        .as_ref()
        .and_then(|t| t.limits_of(&tenant).max_queues)
    {
        let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
        let existing = matches!(
            ask(&st, &tenant, scope.as_ref(), &name, QueueOp::Get(id), None).await?,
            QueueAnswer::View(Some(_))
        );
        if !existing && st.queues_in_use(&tenant) >= u64::from(cap) {
            return Err(ApiError::coded(
                StatusCode::CONFLICT,
                Code::QueuesLimit,
                format!("tenant already has {cap} queues (max-queues limit)"),
            ));
        }
    }
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::Put(Box::new(def)),
        note,
    )
    .await?
    {
        QueueAnswer::Put {
            view,
            created,
            changed,
        } => {
            if created {
                st.note_queue_delta(&tenant, 1, 0);
            }
            let mut out = render(&view);
            out["created"] = created.into();
            out["changed"] = changed.into();
            Ok(Json(out))
        }
        other => Err(unexpected(other)),
    }
}

pub(super) async fn put_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    put_inner(st, tenant, None, name, body, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_put_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    put_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        body,
        audit.map(|a| a.0),
    )
    .await
}

async fn get_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(&st, &tenant, scope.as_ref(), &name, QueueOp::Get(id), None).await? {
        QueueAnswer::View(Some(v)) => Ok(Json(render(&v))),
        QueueAnswer::View(None) => Err(not_found(&name)),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn get_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    get_inner(st, tenant, None, name).await
}

pub(super) async fn scoped_get_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    get_inner(st, tenant, scoped(Some(scope))?, name).await
}

async fn delete_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::Delete(id),
        note,
    )
    .await?
    {
        QueueAnswer::Deleted(QueueDeleteState::NotFound) => Err(not_found(&name)),
        QueueAnswer::Deleted(QueueDeleteState::Finished {
            newly_marked,
            freed_bytes,
        }) => {
            if newly_marked {
                st.note_queue_delta(&tenant, -1, -(freed_bytes as i64));
            }
            Ok((
                StatusCode::OK,
                Json(serde_json::json!({ "deleted": true, "deleting": false })),
            ))
        }
        QueueAnswer::Deleted(QueueDeleteState::Pending {
            newly_marked,
            freed_bytes,
        }) => {
            if newly_marked {
                st.note_queue_delta(&tenant, -1, -(freed_bytes as i64));
            }
            Ok((
                StatusCode::ACCEPTED,
                Json(serde_json::json!({ "deleted": false, "deleting": true })),
            ))
        }
        other => Err(unexpected(other)),
    }
}

pub(super) async fn delete_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let tenant = acting_tenant(&who, &q)?;
    delete_inner(st, tenant, None, name, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_delete_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let tenant = acting_tenant(&who, &q)?;
    delete_inner(st, tenant, scoped(Some(scope))?, name, audit.map(|a| a.0)).await
}

async fn toggle_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    pause: bool,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    let op = if pause {
        QueueOp::Pause(id)
    } else {
        QueueOp::Resume(id)
    };
    match ask(&st, &tenant, scope.as_ref(), &name, op, note).await? {
        QueueAnswer::View(Some(v)) => Ok(Json(render(&v))),
        QueueAnswer::View(None) => Err(not_found(&name)),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn pause_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    toggle_inner(st, tenant, None, name, true, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_pause_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    toggle_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        true,
        audit.map(|a| a.0),
    )
    .await
}

pub(super) async fn resume_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    toggle_inner(st, tenant, None, name, false, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_resume_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    toggle_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        false,
        audit.map(|a| a.0),
    )
    .await
}

// ─────────────────────────────────────────────────────────── POST .../advance

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AdvanceBody {
    #[serde(alias = "past_chunk")]
    past_chunk: u64,
    #[serde(default)]
    apply: bool,
}

async fn advance_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    body: Bytes,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let req: AdvanceBody =
        serde_json::from_slice(&body).map_err(|e| bad(format!("invalid advance body: {e}")))?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    let audit = req.apply.then_some(note).flatten();
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::Advance {
            id,
            start_seq: req.past_chunk,
            apply: req.apply,
        },
        audit,
    )
    .await?
    {
        QueueAnswer::Advanced(AdvanceChunkOutcome::NotFound) => Err(not_found(&name)),
        QueueAnswer::Advanced(AdvanceChunkOutcome::Deleting) => Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueueDeleting,
            "queue is currently being deleted".into(),
        )),
        QueueAnswer::Advanced(AdvanceChunkOutcome::TenantRefused(state)) => {
            Err(tenant_refused(cairn_engine::TenantRefusal::State(state)))
        }
        QueueAnswer::Advanced(AdvanceChunkOutcome::ChunkNotFound) => Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no active chunk at start_seq {}", req.past_chunk),
        )),
        QueueAnswer::Advanced(AdvanceChunkOutcome::ChunkMismatch { cursor_chunk_start }) => {
            Err(ApiError(
                StatusCode::CONFLICT,
                format!(
                    "chunk start_seq {} does not match cursor_chunk_start {:?}",
                    req.past_chunk, cursor_chunk_start
                ),
            ))
        }
        QueueAnswer::Advanced(AdvanceChunkOutcome::Planned {
            applied,
            start_seq,
            end_seq,
            count,
            next_cursor_chunk_start,
        }) => Ok(Json(serde_json::json!({
            "applied": applied,
            "startSeq": start_seq,
            "endSeq": end_seq,
            "count": count,
            "nextCursorChunkStart": next_cursor_chunk_start,
        }))),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn advance_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    advance_inner(st, tenant, None, name, body, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_advance_queue(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    advance_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        body,
        audit.map(|a| a.0),
    )
    .await
}

// ─────────────────────────────────────────────────────────── POST .../messages

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnqueueItemBody {
    key: Option<String>,
    headers: Option<BTreeMap<String, String>>,
    body: Option<Box<serde_json::value::RawValue>>,
    #[serde(alias = "body_base64")]
    body_base64: Option<String>,
    #[serde(default, alias = "event_timestamp_ms")]
    event_timestamp_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnqueueBody {
    #[serde(alias = "idempotency_key")]
    idempotency_key: Option<String>,
    #[serde(alias = "match_seq")]
    match_seq: Option<u64>,
    messages: Vec<EnqueueItemBody>,
}

async fn enqueue_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;

    // 1. Check tenant max-queue-batch-bytes before decoding.
    let limits = st
        .tenant_settings
        .as_ref()
        .map(|t| t.limits_of(&tenant))
        .unwrap_or_default();
    let max_batch_bytes = limits
        .max_queue_batch_bytes
        .unwrap_or(DEFAULT_MAX_BATCH_BYTES);
    if (body.len() as u64) > max_batch_bytes {
        return Err(ApiError::coded(
            StatusCode::PAYLOAD_TOO_LARGE,
            Code::PayloadTooLarge,
            format!(
                "enqueue body {} bytes exceeds max-queue-batch-bytes ({max_batch_bytes} bytes)",
                body.len()
            ),
        ));
    }

    // 2. Leader check + queue view + header `Idempotency-Key` pre-check in ONE actor call
    //    (before any S3 PUT or byte reservation): if this node does not lead `queue_pk`, `ask`
    //    returns `503 NotLeaderAt` with zero S3 upload so `forward.rs` relays verbatim.
    let header_idem = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let header_idem_hash = header_idem.as_deref().map(enqueue_idempotency_hash);
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    let (view, prepared_idem) = match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::PrepareEnqueue {
            id,
            key_hash: header_idem_hash,
        },
        None,
    )
    .await?
    {
        QueueAnswer::Prepared {
            view: Some(v),
            idempotency,
        } => (v, idempotency),
        QueueAnswer::Prepared { view: None, .. } => return Err(not_found(&name)),
        other => return Err(unexpected(other)),
    };
    if view.row.deleting {
        return Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueueDeleting,
            "queue is currently being deleted".into(),
        ));
    }

    // 3. Ingress in-flight bytes backpressure (node-wide + per-tenant RAII guard).
    let _inflight = st
        .queue_inflight
        .try_acquire(&tenant, body.len() as u64)
        .ok_or_else(|| {
            ApiError::coded(
                StatusCode::TOO_MANY_REQUESTS,
                Code::QueueOverloaded,
                "queue enqueue buffer saturated — retry shortly".into(),
            )
            .retry_after_ms(OVERLOADED_RETRY_MS)
        })?;

    // 4. Tenant state pre-check (`limited` ⇒ 429, `suspended`/`deleting`/`purged` ⇒ 403).
    if let Some(ts) = st.tenant_settings.as_ref() {
        let state = ts.limits().snapshot().of(&tenant).state;
        if state.refuses_new_work() {
            return Err(tenant_refused(cairn_engine::TenantRefusal::State(state)));
        }
    }

    // 5. Parse HTTP body into `Vec<QueueMessage>` using zero-DOM `RawValue` and drop the
    //    raw HTTP body immediately after decoding to bound peak RAM.
    let req: EnqueueBody =
        serde_json::from_slice(&body).map_err(|e| bad(format!("invalid enqueue body: {e}")))?;
    drop(body);
    let idem_key = match (header_idem, req.idempotency_key) {
        (Some(h), Some(b)) if h != b => {
            return Err(bad(
                "Idempotency-Key header and body idempotencyKey do not match",
            ));
        }
        (Some(h), _) => Some(h),
        (None, Some(b)) if !b.is_empty() => Some(b),
        _ => None,
    };
    if req.messages.is_empty() {
        return Err(bad("messages must contain at least 1 item"));
    }
    if req.messages.len() > MAX_CHUNK_ITEMS as usize {
        return Err(bad(format!(
            "messages contains {} items (maximum {MAX_CHUNK_ITEMS} per request)",
            req.messages.len()
        )));
    }
    // Fast-path return when the header `Idempotency-Key` already matched in Step 2 (avoids
    // item validation, base64 decoding, encoding, and S3 PUT on retries).
    if let Some(hit) = prepared_idem {
        return Ok(Json(ack_json(QueueEnqueueAck {
            start_seq: hit.start_seq,
            end_seq: hit.end_seq,
            tail_seq: view.head.tail_seq,
            deduplicated: true,
        })));
    }

    let mut messages = Vec::with_capacity(req.messages.len());
    let mut event_timestamps = Vec::with_capacity(req.messages.len());
    for (idx, m) in req.messages.into_iter().enumerate() {
        let (is_json, payload) = match (m.body, m.body_base64) {
            (Some(_), Some(_)) => {
                return Err(bad(format!(
                    "messages[{idx}] cannot set both body and bodyBase64"
                )));
            }
            (Some(raw), None) => (true, Bytes::from(raw.get().as_bytes().to_vec())),
            (None, Some(b64)) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(b64.as_bytes())
                    .map_err(|e| bad(format!("messages[{idx}].bodyBase64 invalid base64: {e}")))?;
                (false, Bytes::from(bytes))
            }
            (None, None) => (true, Bytes::from_static(b"null")),
        };
        event_timestamps.push(m.event_timestamp_ms);
        messages.push(QueueMessage {
            key: m.key,
            headers: m
                .headers
                .map(|h| h.into_iter().collect())
                .unwrap_or_default(),
            payload,
            is_json,
        });
    }

    let idem_hash = header_idem_hash.or_else(|| idem_key.as_deref().map(enqueue_idempotency_hash));
    let ack = enqueue_tail(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        id,
        view,
        &limits,
        messages,
        &event_timestamps,
        idem_hash,
        header_idem_hash.is_some(),
        req.match_seq,
        false,
    )
    .await?;
    Ok(Json(ack_json(ack)))
}

fn ack_json(ack: QueueEnqueueAck) -> serde_json::Value {
    serde_json::json!({
        "startSeq": ack.start_seq,
        "endSeq": ack.end_seq,
        "tailSeq": ack.tail_seq,
        "deduplicated": ack.deduplicated,
    })
}

/// Shared enqueue tail used by both HTTP `POST .../queues/{name}/messages` and in-process
/// [`QueueIngress::enqueue`]: validates keys/headers/rendered size, runs optional body-only
/// idempotency pre-check, checks `matchSeq`/backlog caps, encodes inline or uploads segment
/// chunk to object storage, and commits `QueueOp::AppendChunk` (with 1 retry on stale upload
/// or epoch change).
#[allow(clippy::too_many_arguments)]
async fn enqueue_tail(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    scope: Option<&cairn_store::Scope>,
    name: &str,
    id: cairn_store::InvocationId,
    view: QueueView,
    limits: &cairn_engine::TenantLimit,
    messages: Vec<QueueMessage>,
    event_timestamps: &[Option<u64>],
    idem_hash: Option<[u8; 16]>,
    idem_checked_in_prepare: bool,
    match_seq: Option<u64>,
    allow_dlq_origin: bool,
) -> ApiResult<QueueEnqueueAck> {
    let is_debounced = view.row.debounce_ms > 0;
    if is_debounced && messages.len() > MAX_DEBOUNCE_BATCH_ITEMS {
        return Err(bad(format!(
            "debounced queue accepts at most {MAX_DEBOUNCE_BATCH_ITEMS} items per request, got {}",
            messages.len()
        )));
    }
    let snap = st.router.registry.snapshot();
    let dep = snap.current(tenant.as_str(), &view.row.service);
    let needs_key = dep.as_ref().is_some_and(|d| {
        d.service(&view.row.service).is_some_and(|s| {
            matches!(
                s.ty,
                crate::discovery::ServiceType::VirtualObject
                    | crate::discovery::ServiceType::Workflow
            )
        })
    });
    let max_fire_bytes = crate::turn::queue::max_fire_bytes_for(limits.max_payload);
    let max_debounce_bytes = limits
        .max_payload
        .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
        .unwrap_or(usize::MAX)
        .min(MAX_DEBOUNCE_INLINE_BYTES);
    let now_ms = cairn_store::entropy::now_ms();

    let mut items: Vec<ChunkItem> = Vec::with_capacity(messages.len());
    let mut debounced_items: Vec<DebouncedItem> = if is_debounced {
        Vec::with_capacity(messages.len())
    } else {
        Vec::new()
    };
    let mut raw_bytes: u64 = 0;

    for (idx, m) in messages.into_iter().enumerate() {
        let key = m.key.unwrap_or_default();
        if key.len() > MAX_OBJECT_KEY_BYTES {
            return Err(bad(format!(
                "messages[{idx}].key is {} bytes (maximum {MAX_OBJECT_KEY_BYTES})",
                key.len()
            )));
        }
        let resolved_key = if !key.is_empty() {
            key.as_str()
        } else {
            view.row.default_key.as_str()
        };
        if is_debounced && resolved_key.is_empty() {
            return Err(ApiError::coded(
                StatusCode::BAD_REQUEST,
                Code::MissingDebounceKey,
                format!("messages[{idx}].key is required for debounced queue (or set target.key)"),
            ));
        }
        if !is_debounced && view.row.singleton_mode.is_some() && resolved_key.is_empty() {
            return Err(ApiError::coded(
                StatusCode::BAD_REQUEST,
                Code::MissingSingletonKey,
                format!("messages[{idx}].key is required for singleton queue (or set target.key)"),
            ));
        }
        if needs_key && resolved_key.is_empty() {
            return Err(bad(format!(
                "messages[{idx}].key is required for VirtualObject/Workflow target without defaultKey"
            )));
        }
        if m.headers.len() > MAX_ITEM_HEADERS {
            return Err(bad(format!(
                "messages[{idx}].headers has {} entries (maximum {MAX_ITEM_HEADERS})",
                m.headers.len()
            )));
        }
        let mut hdrs = Vec::with_capacity(m.headers.len());
        for (k, v) in m.headers {
            if k.is_empty() || k.len() > MAX_HEADER_KEY_BYTES {
                return Err(bad(format!(
                    "messages[{idx}] header key must be 1..={MAX_HEADER_KEY_BYTES} bytes"
                )));
            }
            if axum::http::header::HeaderName::from_bytes(k.as_bytes()).is_err() {
                return Err(bad(format!(
                    "messages[{idx}] header name {k:?} is not a valid HTTP header name"
                )));
            }
            let is_reserved = k.to_ascii_lowercase().starts_with("cairnflow-");
            let allowed_internal = allow_dlq_origin && k == cairn_engine::queue::HDR_DLQ_ORIGIN;
            if is_reserved && !allowed_internal {
                return Err(bad(format!(
                    "messages[{idx}] header {k:?} uses reserved prefix \"cairnflow-\""
                )));
            }
            if v.len() > MAX_HEADER_VALUE_BYTES {
                return Err(bad(format!(
                    "messages[{idx}] header {k:?} value exceeds {MAX_HEADER_VALUE_BYTES} bytes"
                )));
            }
            if axum::http::header::HeaderValue::from_str(&v).is_err() {
                return Err(bad(format!(
                    "messages[{idx}] header {k:?} value is not a valid HTTP header value"
                )));
            }
            hdrs.push((k, v));
        }
        let item_key_owned = if is_debounced {
            resolved_key.to_string()
        } else {
            key
        };
        let item = ChunkItem {
            enqueued_ms: now_ms,
            is_json: m.is_json,
            object_key: item_key_owned.clone(),
            headers: hdrs,
            payload: m.payload,
        };
        let encoded_len = cairn_store::queue_chunk::item_encoded_bytes(&item);
        if is_debounced && (encoded_len as usize) > max_debounce_bytes {
            return Err(ApiError::coded(
                StatusCode::PAYLOAD_TOO_LARGE,
                Code::PayloadTooLarge,
                format!(
                    "messages[{idx}] encoded debounce item ({encoded_len} bytes) exceeds limit ({max_debounce_bytes} bytes)"
                ),
            ));
        }
        let rendered = crate::turn::queue::rendered_single_item_bytes(
            &view.row.name,
            view.row.batch_size,
            &item,
        );
        if rendered > max_fire_bytes {
            return Err(ApiError::coded(
                StatusCode::PAYLOAD_TOO_LARGE,
                Code::PayloadTooLarge,
                format!(
                    "messages[{idx}] rendered payload ({rendered} bytes) exceeds max fire payload ({max_fire_bytes} bytes)"
                ),
            ));
        }
        raw_bytes = raw_bytes.saturating_add(encoded_len);
        // Enforce tenant-wide `max-queue-bytes=` BEFORE dispatching debounced or chunked paths
        // so debounced queues cannot bypass the tenant byte quota.
        if let Some(cap) = limits.max_queue_bytes {
            if st.queue_bytes_in_use(tenant).saturating_add(raw_bytes) > cap {
                return Err(ApiError::coded(
                    StatusCode::TOO_MANY_REQUESTS,
                    Code::QueueBytesLimit,
                    format!(
                        "tenant queue backlog bytes would exceed max-queue-bytes ({cap} bytes)"
                    ),
                ));
            }
        }

        if is_debounced {
            debounced_items.push(DebouncedItem {
                key: item_key_owned,
                event_ts_ms: event_timestamps.get(idx).copied().flatten(),
                item,
            });
        } else {
            items.push(item);
        }
    }

    // Enforce tenant-wide `max-queue-bytes=` BEFORE dispatching debounced or chunked paths
    // so debounced queues cannot bypass the tenant byte quota.
    if let Some(cap) = limits.max_queue_bytes {
        if st.queue_bytes_in_use(tenant).saturating_add(raw_bytes) > cap {
            return Err(ApiError::coded(
                StatusCode::TOO_MANY_REQUESTS,
                Code::QueueBytesLimit,
                format!("tenant queue backlog bytes would exceed max-queue-bytes ({cap} bytes)"),
            ));
        }
    }

    if is_debounced {
        let count = debounced_items.len() as u64;
        let mut expected_epoch = view.row.queue_epoch;
        for attempt in 0..2 {
            let req = EnqueueDebouncedRequest {
                expected_epoch,
                items: debounced_items.clone(),
                idempotency_hash: idem_hash,
                idempotency_ttl_ms: None,
                match_seq,
            };
            match ask(
                st,
                tenant,
                scope,
                name,
                QueueOp::EnqueueDebounced {
                    id,
                    req: Box::new(req),
                },
                None,
            )
            .await?
            {
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::Committed {
                    start_seq,
                    end_seq,
                    tail_seq,
                    net_bytes_delta,
                    coalesced_delta,
                }) => {
                    st.note_queue_delta(tenant, 0, net_bytes_delta);
                    crate::metrics::queues::enqueued(count, raw_bytes);
                    crate::metrics::queues::debounce_coalesced(coalesced_delta);
                    return Ok(QueueEnqueueAck {
                        start_seq,
                        end_seq,
                        tail_seq,
                        deduplicated: false,
                    });
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::Duplicate {
                    start_seq,
                    end_seq,
                    tail_seq,
                }) => {
                    return Ok(QueueEnqueueAck {
                        start_seq,
                        end_seq,
                        tail_seq,
                        deduplicated: true,
                    });
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::Disabled) => {
                    return Err(ApiError::coded(
                        StatusCode::CONFLICT,
                        Code::QueuesDisabled,
                        "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`"
                            .into(),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::CoalesceDisabled) => {
                    return Err(ApiError::coded(
                        StatusCode::CONFLICT,
                        Code::QueuesCoalesceDisabled,
                        "gate queues/coalesce is not enabled — `cairn-ctl cluster enable-queues-coalesce`"
                            .into(),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::NotFound) => {
                    return Err(not_found(name));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::Deleting) => {
                    return Err(ApiError::coded(
                        StatusCode::CONFLICT,
                        Code::QueueDeleting,
                        "queue is currently being deleted".into(),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::TenantRefused(state)) => {
                    return Err(tenant_refused(cairn_engine::TenantRefusal::State(state)));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::SeqMismatch {
                    expected,
                    actual,
                }) => {
                    return Err(ApiError::coded(
                        StatusCode::CONFLICT,
                        Code::SeqMismatch,
                        format!("matchSeq mismatch: expected {expected}, actual tailSeq {actual}"),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::BacklogBytesLimit {
                    limit,
                }) => {
                    return Err(ApiError::coded(
                        StatusCode::TOO_MANY_REQUESTS,
                        Code::QueueBytesLimit,
                        format!("queue backlog bytes would exceed maxBacklogBytes ({limit} bytes)"),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::MaxKeysLimit { limit }) => {
                    return Err(ApiError::coded(
                        StatusCode::TOO_MANY_REQUESTS,
                        Code::QueueBytesLimit,
                        format!("queue pending debounce keys reached limit ({limit})"),
                    ));
                }
                QueueAnswer::EnqueuedDebounced(EnqueueDebouncedOutcome::EpochMismatch {
                    actual_epoch,
                }) if attempt == 0 => {
                    expected_epoch = actual_epoch;
                    continue;
                }
                QueueAnswer::EnqueuedDebounced(
                    EnqueueDebouncedOutcome::NotDebounced
                    | EnqueueDebouncedOutcome::EpochMismatch { .. },
                ) => {
                    return Err(ApiError::coded(
                        StatusCode::SERVICE_UNAVAILABLE,
                        Code::StoreUnavailable,
                        "queue configuration changed during enqueue — retry".into(),
                    ));
                }
                other => return Err(unexpected(other)),
            }
        }
        unreachable!("loop returns on attempt 1");
    }

    let count = items.len() as u32;
    let inline_bytes = cairn_store::queue_chunk::chunk_uncompressed_bytes(&items);
    let use_inline =
        (inline_bytes as usize) <= INLINE_THRESHOLD_BYTES && items.len() < INLINE_THRESHOLD_ITEMS;

    // 6. Body-only idempotency pre-check before S3 PUT (header/in-process keys were already
    //    checked in `PrepareEnqueue`, and inline chunks skip this round-trip because there is
    //    no S3 PUT to avoid).
    if !use_inline && !idem_checked_in_prepare {
        if let Some(hash) = idem_hash {
            if let QueueAnswer::Idempotency(Some(hit)) = ask(
                st,
                tenant,
                scope,
                name,
                QueueOp::CheckIdempotency {
                    id,
                    epoch: view.row.queue_epoch,
                    key_hash: hash,
                },
                None,
            )
            .await?
            {
                return Ok(QueueEnqueueAck {
                    start_seq: hit.start_seq,
                    end_seq: hit.end_seq,
                    tail_seq: view.head.tail_seq,
                    deduplicated: true,
                });
            }
        }
    }

    // 7. Pre-check `matchSeq`, soft tenant-wide `max-queue-bytes=`, and per-queue
    //    `maxBacklogBytes` BEFORE any S3 PUT to prevent unbilled orphan chunk uploads.
    if let Some(expected) = match_seq {
        if expected != view.head.tail_seq {
            return Err(ApiError::coded(
                StatusCode::CONFLICT,
                Code::SeqMismatch,
                format!(
                    "matchSeq mismatch: expected {expected}, actual tailSeq {}",
                    view.head.tail_seq
                ),
            ));
        }
    }
    if let Some(cap) = limits.max_queue_bytes {
        if st.queue_bytes_in_use(tenant).saturating_add(raw_bytes) > cap {
            return Err(ApiError::coded(
                StatusCode::TOO_MANY_REQUESTS,
                Code::QueueBytesLimit,
                format!("tenant queue backlog bytes would exceed max-queue-bytes ({cap} bytes)"),
            ));
        }
    }
    if view.row.max_backlog_bytes > 0
        && view.head.backlog_bytes.saturating_add(raw_bytes) > view.row.max_backlog_bytes
    {
        return Err(ApiError::coded(
            StatusCode::TOO_MANY_REQUESTS,
            Code::QueueBytesLimit,
            format!(
                "queue backlog bytes would exceed maxBacklogBytes ({} bytes)",
                view.row.max_backlog_bytes
            ),
        ));
    }

    let items: Arc<[ChunkItem]> = Arc::from(items);
    let pk = cairn_store::partition_key_of(&id);
    let mut expected_epoch = view.row.queue_epoch;

    // Retry at most once on `UploadStale` or `EpochMismatch`.
    for attempt in 0..2 {
        let upload_started_ms = cairn_store::entropy::now_ms();
        let storage = if use_inline {
            let encoded = encode_chunk(&items, false)
                .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;
            ChunkStorage::Inline(encoded)
        } else {
            let store = st.queue_chunk_store().ok_or_else(|| {
                ApiError(
                    StatusCode::NOT_IMPLEMENTED,
                    "this node has no object store configured for queue chunks".into(),
                )
            })?;
            let encoded = encode_chunk_async(Arc::clone(&items), true)
                .await
                .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;
            let stored_bytes = encoded.len() as u64;
            let sha = cairn_store::artifact::sha256(&encoded);
            let chunk_gen = fresh_chunk_gen();
            let chunk_ref = QueueChunkRef {
                tenant: tenant.as_str().to_string(),
                pk,
                queue_id: id,
                epoch: expected_epoch,
                chunk_gen,
            };
            store
                .put_with_items(&chunk_ref, encoded, sha, Arc::clone(&items))
                .await
                .map_err(|e| {
                    tracing::warn!(queue = %name, error = %e, "queue chunk S3 upload failed");
                    ApiError::coded(
                        StatusCode::SERVICE_UNAVAILABLE,
                        Code::StoreUnavailable,
                        "queue chunk storage is temporarily unavailable — retry".into(),
                    )
                })?;
            cairn_store::failpoint!("queue::enqueue::after_put", |m| Err(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                m.unwrap_or_else(|| "failpoint: queue::enqueue::after_put".to_string()),
            )));
            ChunkStorage::Segment {
                chunk_gen,
                stored_bytes,
                sha256: sha,
            }
        };

        let commit_req = AppendChunkRequest {
            expected_epoch,
            count,
            raw_bytes,
            storage,
            upload_started_ms,
            idempotency_hash: idem_hash,
            idempotency_ttl_ms: None,
            match_seq,
        };
        match ask(
            st,
            tenant,
            scope,
            name,
            QueueOp::AppendChunk {
                id,
                req: Box::new(commit_req),
            },
            None,
        )
        .await?
        {
            QueueAnswer::Appended(AppendChunkOutcome::Committed {
                start_seq,
                end_seq,
                tail_seq,
            }) => {
                st.note_queue_delta(tenant, 0, raw_bytes as i64);
                crate::metrics::queues::enqueued(u64::from(count), raw_bytes);
                return Ok(QueueEnqueueAck {
                    start_seq,
                    end_seq,
                    tail_seq,
                    deduplicated: false,
                });
            }
            QueueAnswer::Appended(AppendChunkOutcome::Duplicate {
                start_seq,
                end_seq,
                tail_seq,
            }) => {
                return Ok(QueueEnqueueAck {
                    start_seq,
                    end_seq,
                    tail_seq,
                    deduplicated: true,
                });
            }
            QueueAnswer::Appended(AppendChunkOutcome::Disabled) => {
                return Err(ApiError::coded(
                    StatusCode::CONFLICT,
                    Code::QueuesDisabled,
                    "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`".into(),
                ));
            }
            QueueAnswer::Appended(AppendChunkOutcome::NotFound) => return Err(not_found(name)),
            QueueAnswer::Appended(AppendChunkOutcome::Deleting) => {
                return Err(ApiError::coded(
                    StatusCode::CONFLICT,
                    Code::QueueDeleting,
                    "queue is currently being deleted".into(),
                ));
            }
            QueueAnswer::Appended(AppendChunkOutcome::TenantRefused(state)) => {
                return Err(tenant_refused(cairn_engine::TenantRefusal::State(state)));
            }
            QueueAnswer::Appended(AppendChunkOutcome::SeqMismatch { expected, actual }) => {
                return Err(ApiError::coded(
                    StatusCode::CONFLICT,
                    Code::SeqMismatch,
                    format!("matchSeq mismatch: expected {expected}, actual tailSeq {actual}"),
                ));
            }
            QueueAnswer::Appended(AppendChunkOutcome::BacklogBytesLimit { limit }) => {
                return Err(ApiError::coded(
                    StatusCode::TOO_MANY_REQUESTS,
                    Code::QueueBytesLimit,
                    format!("queue backlog bytes would exceed maxBacklogBytes ({limit} bytes)"),
                ));
            }
            QueueAnswer::Appended(AppendChunkOutcome::EpochMismatch { actual_epoch })
                if attempt == 0 =>
            {
                expected_epoch = actual_epoch;
                continue;
            }
            QueueAnswer::Appended(AppendChunkOutcome::UploadStale) if attempt == 0 => {
                continue;
            }
            QueueAnswer::Appended(
                AppendChunkOutcome::EpochMismatch { .. } | AppendChunkOutcome::UploadStale,
            ) => {
                return Err(ApiError::coded(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Code::StoreUnavailable,
                    "queue chunk upload expired before commit — retry".into(),
                ));
            }
            other => return Err(unexpected(other)),
        }
    }
    unreachable!("loop returns on attempt 1")
}

pub(super) async fn enqueue_messages(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    enqueue_inner(st, tenant, None, name, headers, body).await
}

pub(super) async fn scoped_enqueue_messages(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    enqueue_inner(st, tenant, scoped(Some(scope))?, name, headers, body).await
}

// ─────────────────────────────────────────────────────────── Debounce & Singleton inspection/ops

#[derive(Deserialize)]
pub(super) struct DebounceListQuery {
    limit: Option<usize>,
    cursor: Option<String>,
    tenant: Option<String>,
}

fn render_debounce_meta(entry: &DebounceMeta) -> serde_json::Value {
    let mut out = serde_json::json!({
        "key": entry.key,
        "firstSeenMs": entry.first_seen_ms,
        "dueMs": entry.due_ms,
        "coalescedCount": entry.coalesced_count,
        "encodedBytes": entry.encoded_bytes,
    });
    if let Some(ts) = entry.event_ts_ms {
        out["eventTimestampMs"] = ts.into();
    }
    out
}

fn render_debounce_entry(entry: &DebounceRow) -> serde_json::Value {
    let mut out = serde_json::json!({
        "key": entry.item.object_key,
        "firstSeenMs": entry.first_seen_ms,
        "dueMs": entry.due_ms,
        "coalescedCount": entry.coalesced_count,
        "encodedBytes": entry.encoded_bytes,
    });
    if let Some(ts) = entry.event_ts_ms {
        out["eventTimestampMs"] = ts.into();
    }
    out
}

async fn debounce_list_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    q: DebounceListQuery,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let limit = q
        .limit
        .unwrap_or(DEFAULT_DEBOUNCE_LIST_LIMIT)
        .clamp(1, MAX_DEBOUNCE_LIST_LIMIT);
    let after_hash = match q.cursor.as_deref() {
        None | Some("") => None,
        Some(s) => Some(
            parse_key_hash(s)
                .ok_or_else(|| bad("invalid cursor; expected 32-character hex key hash"))?,
        ),
    };
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::DebounceList {
            id,
            after_hash,
            limit,
        },
        None,
    )
    .await?
    {
        QueueAnswer::DebounceList { rows, next } => {
            let entries: Vec<serde_json::Value> = rows
                .iter()
                .map(|(_, meta)| render_debounce_meta(meta))
                .collect();
            let mut out = serde_json::json!({ "entries": entries });
            if let Some(next_kh) = next {
                out["nextCursor"] = format_key_hash(&next_kh).into();
            }
            Ok(Json(out))
        }
        QueueAnswer::View(None) => Err(not_found(&name)),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn list_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path(name): Path<String>,
    Query(q): Query<DebounceListQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant_map: HashMap<String, String> = q
        .tenant
        .clone()
        .map(|t| [("tenant".to_string(), t)].into_iter().collect())
        .unwrap_or_default();
    let tenant = acting_tenant(&who, &tenant_map)?;
    debounce_list_inner(st, tenant, None, name, q).await
}

pub(super) async fn scoped_list_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((scope, name)): Path<(String, String)>,
    Query(q): Query<DebounceListQuery>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant_map: HashMap<String, String> = q
        .tenant
        .clone()
        .map(|t| [("tenant".to_string(), t)].into_iter().collect())
        .unwrap_or_default();
    let tenant = acting_tenant(&who, &tenant_map)?;
    debounce_list_inner(st, tenant, scoped(Some(scope))?, name, q).await
}

async fn debounce_get_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    key: String,
) -> ApiResult<Json<serde_json::Value>> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::DebounceGet {
            id,
            key: key.clone(),
        },
        None,
    )
    .await?
    {
        QueueAnswer::DebounceGet(None) => Err(not_found(&name)),
        QueueAnswer::DebounceGet(Some(None)) => Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no pending debounce key {key:?} in queue {name:?}"),
        )),
        QueueAnswer::DebounceGet(Some(Some(row))) => Ok(Json(render_debounce_entry(&row))),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn get_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((name, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_get_inner(st, tenant, None, name, key).await
}

pub(super) async fn scoped_get_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((scope, name, key)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_get_inner(st, tenant, scoped(Some(scope))?, name, key).await
}

async fn debounce_flush_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    key: String,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::DebounceFlush {
            id,
            key: key.clone(),
        },
        note,
    )
    .await?
    {
        QueueAnswer::DebounceOp(DebounceOpOutcome::Disabled) => Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueuesCoalesceDisabled,
            "gate queues/coalesce is not enabled — `cairn-ctl cluster enable-queues-coalesce`"
                .into(),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::QueueNotFound) => Err(not_found(&name)),
        QueueAnswer::DebounceOp(DebounceOpOutcome::Deleting) => Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueueDeleting,
            "queue is currently being deleted".into(),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::TenantRefused(state)) => {
            Err(tenant_refused(cairn_engine::TenantRefusal::State(state)))
        }
        QueueAnswer::DebounceOp(DebounceOpOutcome::KeyNotFound) => Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no pending debounce key {key:?} in queue {name:?}"),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::Flushed { due_ms }) => Ok((
            StatusCode::ACCEPTED,
            Json(serde_json::json!({ "key": key, "dueMs": due_ms })),
        )),
        other => Err(unexpected(other)),
    }
}

pub(super) async fn flush_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((name, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_flush_inner(st, tenant, None, name, key, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_flush_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name, key)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_flush_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        key,
        audit.map(|a| a.0),
    )
    .await
}

async fn debounce_delete_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
    name: String,
    key: String,
    note: Option<crate::audit::AuditNote>,
) -> ApiResult<StatusCode> {
    check_name(&name)?;
    let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        scope.as_ref(),
        &name,
        QueueOp::DebounceDelete {
            id,
            key: key.clone(),
        },
        note,
    )
    .await?
    {
        QueueAnswer::DebounceOp(DebounceOpOutcome::Disabled) => Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueuesCoalesceDisabled,
            "gate queues/coalesce is not enabled — `cairn-ctl cluster enable-queues-coalesce`"
                .into(),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::QueueNotFound) => Err(not_found(&name)),
        QueueAnswer::DebounceOp(DebounceOpOutcome::Deleting) => Err(ApiError::coded(
            StatusCode::CONFLICT,
            Code::QueueDeleting,
            "queue is currently being deleted".into(),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::TenantRefused(state)) => {
            Err(tenant_refused(cairn_engine::TenantRefusal::State(state)))
        }
        QueueAnswer::DebounceOp(DebounceOpOutcome::KeyNotFound) => Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no pending debounce key {key:?} in queue {name:?}"),
        )),
        QueueAnswer::DebounceOp(DebounceOpOutcome::Deleted { encoded_bytes }) => {
            st.note_queue_delta(&tenant, 0, -(encoded_bytes as i64));
            Ok(StatusCode::NO_CONTENT)
        }
        other => Err(unexpected(other)),
    }
}

pub(super) async fn delete_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((name, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<StatusCode> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_delete_inner(st, tenant, None, name, key, audit.map(|a| a.0)).await
}

pub(super) async fn scoped_delete_debounce(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    audit: Option<axum::Extension<crate::audit::AuditNote>>,
    Path((scope, name, key)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<StatusCode> {
    let tenant = acting_tenant(&who, &q)?;
    debounce_delete_inner(
        st,
        tenant,
        scoped(Some(scope))?,
        name,
        key,
        audit.map(|a| a.0),
    )
    .await
}

pub(super) async fn scoped_get_singleton(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path((scope, name, key)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = acting_tenant(&who, &q)?;
    check_name(&name)?;
    let sc = scoped(Some(scope))?;
    let id = cairn_store::queue_id(&tenant, sc.as_ref(), &name);
    match ask(
        &st,
        &tenant,
        sc.as_ref(),
        &name,
        QueueOp::SingletonGet {
            id,
            key: key.clone(),
        },
        None,
    )
    .await?
    {
        QueueAnswer::SingletonGet(None) => Err(not_found(&name)),
        QueueAnswer::SingletonGet(Some(active)) => Ok(Json(serde_json::json!({
            "key": key,
            "activeInvocationId": active.map(|inv| hex(&inv)),
        }))),
        other => Err(unexpected(other)),
    }
}

// ─────────────────────────────────────────────────────────── GET /queues + internal fan-out

#[derive(Serialize, Deserialize)]
pub(super) struct NodeQueues {
    ranges: Vec<u32>,
    queues: Vec<serde_json::Value>,
    truncated: Vec<u32>,
}

async fn local_queues(
    st: &AppState,
    tenant: &cairn_store::TenantId,
    scope: Option<&Scope>,
) -> ApiResult<NodeQueues> {
    let mut out = NodeQueues {
        ranges: Vec::new(),
        queues: Vec::new(),
        truncated: Vec::new(),
    };
    let want_tenant = (!tenant.is_default()).then(|| tenant.as_str().to_string());
    'ranges: for (p, engine) in st.router.partitions.iter() {
        let mut after = None;
        let mut mine = Vec::new();
        let mut pages = 0;
        loop {
            if pages == LIST_PAGES_PER_RANGE
                || st
                    .query()
                    .is_some_and(|svc| !svc.spend_read_units(tenant.as_str(), PAGE_READ_UNITS))
            {
                out.truncated.push(p);
                break;
            }
            pages += 1;
            let (rows, next) = match engine
                .queue(QueueOp::Page {
                    after,
                    limit: PAGE,
                    tenant: want_tenant.clone(),
                    scope: scope.map(|s| s.as_str().to_string()),
                })
                .await
            {
                Ok(QueueAnswer::Page { rows, next }) => (rows, next),
                Ok(other) => return Err(unexpected(other)),
                Err(e) if e.is_fenced() => continue 'ranges,
                Err(crate::actor::ActorError::Stopped) => continue 'ranges,
                Err(e) => return Err(ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
            };
            mine.extend(rows);
            if mine.len() > LIST_LIMIT {
                mine.truncate(LIST_LIMIT);
                out.truncated.push(p);
                break;
            }
            match next {
                Some(n) => after = Some(n),
                None => break,
            }
        }
        out.ranges.push(p);
        out.queues.extend(mine.iter().map(render));
    }
    Ok(out)
}

/// Per-range breakdown of `(queues, backlog_bytes)` per tenant so leader-handover
/// deduplication across nodes is exact per range.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct NodeQueueCounts {
    by_range: BTreeMap<u32, BTreeMap<String, (u64, u64)>>,
}

async fn local_queue_counts(st: &AppState) -> ApiResult<NodeQueueCounts> {
    let mut out = NodeQueueCounts::default();
    'ranges: for (p, engine) in st.router.partitions.iter() {
        let mut after = None;
        let mut counts: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        loop {
            let (by_tenant, next) = match engine.queue(QueueOp::Counts { after, limit: PAGE }).await
            {
                Ok(QueueAnswer::Counts { by_tenant, next }) => (by_tenant, next),
                Ok(other) => return Err(unexpected(other)),
                Err(e) if e.is_fenced() => continue 'ranges,
                Err(crate::actor::ActorError::Stopped) => continue 'ranges,
                Err(e) => return Err(ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
            };
            for (t, (q, b)) in by_tenant {
                let e = counts.entry(t).or_default();
                e.0 = e.0.saturating_add(q);
                e.1 = e.1.saturating_add(b);
            }
            match next {
                Some(n) => after = Some(n),
                None => break,
            }
        }
        out.by_range.insert(p, counts);
    }
    Ok(out)
}

/// `GET /internal/queues/counts` — this node's per-range queue counts and backlog bytes.
pub(super) async fn internal_queue_counts(
    State(st): State<AppState>,
) -> ApiResult<Json<NodeQueueCounts>> {
    Ok(Json(local_queue_counts(&st).await?))
}

/// Cluster-wide `(queues, backlog_bytes)` per tenant across all ranges (exact per-range dedup).
pub(crate) async fn queue_counts(
    st: &AppState,
) -> Result<BTreeMap<cairn_store::TenantId, (u64, u64)>, String> {
    let local = local_queue_counts(st)
        .await
        .map_err(|e| e.public_message())?;
    let fanned = observe::fan_out::<NodeQueueCounts>(st, "/internal/queues/counts", &[]).await;
    let mut out: BTreeMap<cairn_store::TenantId, (u64, u64)> = BTreeMap::new();
    let mut seen_ranges: std::collections::BTreeSet<u32> = Default::default();
    for part in std::iter::once(local).chain(fanned.parts.into_iter().map(|(_, p)| p)) {
        for (range_id, by_tenant) in part.by_range {
            if !seen_ranges.insert(range_id) {
                continue;
            }
            for (t_str, (q, b)) in by_tenant {
                let tid = if t_str.is_empty() || t_str == cairn_store::TenantId::DEFAULT {
                    cairn_store::TenantId::default()
                } else {
                    match cairn_store::TenantId::new(&t_str) {
                        Ok(t) => t,
                        Err(_) => continue,
                    }
                };
                let e = out.entry(tid).or_default();
                e.0 = e.0.saturating_add(q);
                e.1 = e.1.saturating_add(b);
            }
        }
    }
    Ok(out)
}

fn list_tenant(
    who: &crate::auth::Identity,
    q: &HashMap<String, String>,
) -> ApiResult<cairn_store::TenantId> {
    match q.get("tenant") {
        None => Ok(who.tenant.clone()),
        Some(t) => {
            let t = cairn_store::TenantId::new(t).map_err(|e| bad(e.to_string()))?;
            if t != who.tenant && !who.all_tenants() {
                return Err(ApiError(
                    StatusCode::FORBIDDEN,
                    "another tenant's queues need a cluster-admin key".into(),
                ));
            }
            Ok(t)
        }
    }
}

async fn list_inner(
    st: AppState,
    tenant: cairn_store::TenantId,
    scope: Option<Scope>,
) -> ApiResult<Json<serde_json::Value>> {
    if st
        .query()
        .is_some_and(|svc| !svc.spend_read_units(tenant.as_str(), 0))
    {
        return Err(super::archive::read_budget_spent());
    }
    let mut query = vec![("tenant", tenant.to_string())];
    if let Some(s) = &scope {
        query.push(("scope", s.as_str().to_string()));
    }
    let (local, fanned) = futures::join!(
        local_queues(&st, &tenant, scope.as_ref()),
        observe::fan_out::<NodeQueues>(&st, "/internal/queues", &query),
    );
    let local = local?;
    let mut answered: std::collections::BTreeSet<u32> = local.ranges.into_iter().collect();
    let mut truncated: std::collections::BTreeSet<u32> = local.truncated.into_iter().collect();
    let mut rows = local.queues;
    for (_, part) in fanned.parts {
        answered.extend(part.ranges);
        truncated.extend(part.truncated);
        rows.extend(part.queues);
    }
    let mut seen = std::collections::BTreeSet::new();
    rows.retain(|r| seen.insert(r["id"].as_str().unwrap_or_default().to_string()));
    rows.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let missing_ranges: Vec<u32> = st
        .router
        .cluster
        .partitions()
        .iter()
        .map(|p| p.0)
        .filter(|p| !answered.contains(p))
        .collect();
    Ok(Json(serde_json::json!({
        "queues": rows,
        "partial": !fanned.missing.is_empty()
            || !missing_ranges.is_empty()
            || !truncated.is_empty(),
        "missing": fanned.missing,
        "missingRanges": missing_ranges,
        "truncatedRanges": truncated.into_iter().collect::<Vec<_>>(),
    })))
}

pub(super) async fn list_queues(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = list_tenant(&who, &q)?;
    list_inner(st, tenant, None).await
}

pub(super) async fn scoped_list_queues(
    State(st): State<AppState>,
    axum::Extension(who): axum::Extension<crate::auth::Identity>,
    Path(scope): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant = list_tenant(&who, &q)?;
    list_inner(st, tenant, scoped(Some(scope))?).await
}

/// `GET /internal/queues?tenant=&scope=` — this node's part.
pub(super) async fn internal_queues(
    State(st): State<AppState>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<NodeQueues>> {
    let tenant =
        cairn_store::TenantId::new(q.get("tenant").map(String::as_str).unwrap_or_default())
            .map_err(|e| bad(e.to_string()))?;
    let scope = scoped(q.get("scope").cloned())?;
    Ok(Json(local_queues(&st, &tenant, scope.as_ref()).await?))
}

// ─────────────────────────────────────────────────────────── In-process QueueIngress

/// One message enqueued through [`QueueIngress::enqueue`].
#[derive(Clone, Debug)]
pub struct QueueMessage {
    /// Optional VirtualObject/Workflow key (falls back to queue `defaultKey`).
    pub key: Option<String>,
    /// Optional HTTP headers delivered with the item (same validation as HTTP enqueue).
    pub headers: Vec<(String, String)>,
    /// Raw payload bytes (`is_json = true` for UTF-8 JSON bytes, `false` for opaque bytes).
    pub payload: Bytes,
    /// Whether `payload` is JSON (`true`) or opaque binary (`false`).
    pub is_json: bool,
}

/// Request accepted by [`QueueIngress::enqueue`].
#[derive(Clone, Debug)]
pub struct QueueEnqueueRequest {
    pub tenant: cairn_store::TenantId,
    pub scope: Option<cairn_store::Scope>,
    pub queue: String,
    pub messages: Vec<QueueMessage>,
    pub idempotency_key: Option<String>,
    pub match_seq: Option<u64>,
}

/// Acknowledgement returned by [`QueueIngress::enqueue`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueEnqueueAck {
    pub start_seq: u64,
    pub end_seq: u64,
    pub tail_seq: u64,
    pub deduplicated: bool,
}

/// Error returned by [`QueueIngress::enqueue`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("queue enqueue failed ({status}): {message}")]
pub struct QueueIngressError {
    pub status: StatusCode,
    pub code: Option<&'static str>,
    pub message: String,
    pub retry_after_ms: Option<u32>,
    /// Present when this node does not lead the queue's range (`503`).
    pub leader: Option<String>,
}

impl From<ApiError> for QueueIngressError {
    fn from(e: ApiError) -> Self {
        Self {
            status: e.status,
            code: e.code.map(Code::as_str),
            message: e.public_message(),
            retry_after_ms: e.overloaded.map(std::num::NonZeroU32::get),
            leader: e.leader,
        }
    }
}

/// Byte footprint of an in-process batch used for `max-queue-batch-bytes` and `queue_inflight`
/// backpressure: sums payload, key, and **all header keys and values** of every item.
fn in_process_batch_bytes(messages: &[QueueMessage]) -> u64 {
    messages.iter().fold(0u64, |acc, m| {
        let headers_bytes: u64 = m.headers.iter().fold(0u64, |h, (k, v)| {
            h.saturating_add(k.len() as u64)
                .saturating_add(v.len() as u64)
        });
        acc.saturating_add(m.payload.len() as u64)
            .saturating_add(m.key.as_deref().map_or(0, |k| k.len() as u64))
            .saturating_add(headers_bytes)
    })
}

/// In-process durable queue enqueue handle passed to node extensions (for example, event
/// bridges pulling from Kafka/SQS/webhooks directly into a queue without HTTP loopback).
///
/// # Trust boundary & limits
///
/// Because callers run in-process inside the node, [`QueueIngress::enqueue`] **bypasses HTTP
/// authentication** and **does not consume per-key HTTP rate-limit buckets**. Extensions are
/// responsible for authenticating and rate-limiting external producers before calling it.
///
/// Every data-plane guardrail is enforced identically to `POST .../queues/{name}/messages`
/// through the same shared enqueue tail: tenant state (`limited`/`suspended`/`deleting`/`purged`),
/// `max-queue-batch-bytes` (counting payload, key, and all headers), node-wide and per-tenant
/// `queue_inflight` backpressure, `max-queue-bytes`, `maxBacklogBytes`, idempotency,
/// `matchSeq`, and per-item rendered fire size limits.
#[derive(Clone)]
pub struct QueueIngress {
    state: AppState,
}

impl std::fmt::Debug for QueueIngress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueIngress").finish_non_exhaustive()
    }
}

impl QueueIngress {
    pub(crate) fn new(state: AppState) -> Self {
        Self { state }
    }

    /// Enqueues a batch of messages into a durable queue without HTTP serialization overhead.
    pub async fn enqueue(
        &self,
        req: QueueEnqueueRequest,
    ) -> Result<QueueEnqueueAck, QueueIngressError> {
        self.enqueue_api(req, false)
            .await
            .map_err(QueueIngressError::from)
    }

    /// Internal enqueue path used exclusively by `OutboxEntry::QueueDlq` (RFC 0003) to append
    /// a structured failure envelope with the loop-prevention header `cairnflow-dlq-origin`.
    /// When the target DLQ partition is led by a peer node, forwards over the HMAC-signed
    /// `POST /internal/queues/dlq` internal endpoint (single hop).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn enqueue_dlq(
        &self,
        tenant: cairn_store::TenantId,
        scope: Option<Scope>,
        dlq_queue: String,
        source_queue: String,
        key: Option<String>,
        payload: Bytes,
        idempotency_key: String,
    ) -> Result<QueueEnqueueAck, QueueIngressError> {
        let pk = cairn_store::partition_key_for_queue(&tenant, scope.as_ref(), &dlq_queue);
        let partition = self.state.router.cluster.partition_of_key(pk);
        if let Some(addr) = super::forward::leader_address(&self.state, partition) {
            return self
                .forward_dlq_to_leader(
                    &addr,
                    tenant,
                    scope,
                    dlq_queue,
                    source_queue,
                    key,
                    payload,
                    idempotency_key,
                )
                .await;
        }
        let local_res = self
            .enqueue_dlq_local(
                tenant.clone(),
                scope.clone(),
                dlq_queue.clone(),
                source_queue.clone(),
                key.clone(),
                payload.clone(),
                idempotency_key.clone(),
            )
            .await;
        if let Err(ref err) = local_res {
            if err.status == StatusCode::SERVICE_UNAVAILABLE {
                let partition = self.state.router.cluster.partition_of_key(pk);
                if let Some(addr) = super::forward::leader_address(&self.state, partition) {
                    return self
                        .forward_dlq_to_leader(
                            &addr,
                            tenant,
                            scope,
                            dlq_queue,
                            source_queue,
                            key,
                            payload,
                            idempotency_key,
                        )
                        .await;
                }
            }
        }
        local_res
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_dlq_local(
        &self,
        tenant: cairn_store::TenantId,
        scope: Option<Scope>,
        dlq_queue: String,
        source_queue: String,
        key: Option<String>,
        payload: Bytes,
        idempotency_key: String,
    ) -> Result<QueueEnqueueAck, QueueIngressError> {
        let req = QueueEnqueueRequest {
            tenant,
            scope,
            queue: dlq_queue,
            messages: vec![QueueMessage {
                key,
                headers: vec![(
                    cairn_engine::queue::HDR_DLQ_ORIGIN.to_string(),
                    source_queue,
                )],
                payload,
                is_json: true,
            }],
            idempotency_key: Some(idempotency_key),
            match_seq: None,
        };
        self.enqueue_api(req, true)
            .await
            .map_err(QueueIngressError::from)
    }

    #[allow(clippy::too_many_arguments)]
    async fn forward_dlq_to_leader(
        &self,
        addr: &str,
        tenant: cairn_store::TenantId,
        scope: Option<Scope>,
        dlq_queue: String,
        source_queue: String,
        key: Option<String>,
        payload: Bytes,
        idempotency_key: String,
    ) -> Result<QueueEnqueueAck, QueueIngressError> {
        let body = InternalQueueDlqReq {
            tenant: (!tenant.is_default()).then(|| tenant.as_str().to_string()),
            scope: scope.map(|s| s.as_str().to_string()),
            dlq_queue,
            source_queue,
            key,
            payload_base64: base64::engine::general_purpose::STANDARD.encode(&payload),
            idempotency_key,
        };
        let bytes = serde_json::to_vec(&body).map_err(|e| {
            QueueIngressError::from(ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("encode internal dlq request: {e}"),
            ))
        })?;
        let Some(secret) = self.state.cluster_secret.as_ref() else {
            return Err(QueueIngressError::from(ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "cannot forward dlq to peer leader without cluster secret".into(),
            )));
        };
        let url = format!("{}/internal/queues/dlq", addr.trim_end_matches('/'));
        let req = self
            .state
            .client
            .post(url)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .timeout(Duration::from_secs(10))
            .body(bytes);
        let resp = match secret.send(&self.state.client, req).await {
            Ok(r) => r,
            Err(e) => {
                return Err(QueueIngressError::from(ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("forward dlq to leader failed: {e}"),
                )));
            }
        };
        let status = resp.status();
        let resp_bytes = resp.bytes().await.unwrap_or_default();
        if status.is_success() {
            let ack: InternalQueueDlqAck = serde_json::from_slice(&resp_bytes).map_err(|e| {
                QueueIngressError::from(ApiError(
                    StatusCode::BAD_GATEWAY,
                    format!("decode internal dlq ack: {e}"),
                ))
            })?;
            return Ok(QueueEnqueueAck {
                start_seq: ack.start_seq,
                end_seq: ack.end_seq,
                tail_seq: ack.tail_seq,
                deduplicated: ack.deduplicated,
            });
        }
        let msg = serde_json::from_slice::<serde_json::Value>(&resp_bytes)
            .ok()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
            .unwrap_or_else(|| String::from_utf8_lossy(&resp_bytes).into_owned());
        Err(QueueIngressError::from(ApiError(status, msg)))
    }

    async fn enqueue_api(
        &self,
        req: QueueEnqueueRequest,
        allow_dlq_origin: bool,
    ) -> ApiResult<QueueEnqueueAck> {
        let st = &self.state;
        let tenant = req.tenant;
        let scope = req.scope;
        let name = req.queue;
        check_name(&name)?;

        if req.messages.is_empty() {
            return Err(bad("messages must contain at least 1 item"));
        }
        if req.messages.len() > MAX_CHUNK_ITEMS as usize {
            return Err(bad(format!(
                "messages contains {} items (maximum {MAX_CHUNK_ITEMS} per request)",
                req.messages.len()
            )));
        }

        let limits = st
            .tenant_settings
            .as_ref()
            .map(|t| t.limits_of(&tenant))
            .unwrap_or_default();
        let max_batch_bytes = limits
            .max_queue_batch_bytes
            .unwrap_or(DEFAULT_MAX_BATCH_BYTES);
        let batch_bytes = in_process_batch_bytes(&req.messages);
        if batch_bytes > max_batch_bytes {
            return Err(ApiError::coded(
                StatusCode::PAYLOAD_TOO_LARGE,
                Code::PayloadTooLarge,
                format!(
                    "enqueue body {batch_bytes} bytes exceeds max-queue-batch-bytes ({max_batch_bytes} bytes)"
                ),
            ));
        }

        let idem_hash = req
            .idempotency_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(enqueue_idempotency_hash);
        let id = cairn_store::queue_id(&tenant, scope.as_ref(), &name);
        let (view, prepared_idem) = match ask(
            st,
            &tenant,
            scope.as_ref(),
            &name,
            QueueOp::PrepareEnqueue {
                id,
                key_hash: idem_hash,
            },
            None,
        )
        .await?
        {
            QueueAnswer::Prepared {
                view: Some(v),
                idempotency,
            } => (v, idempotency),
            QueueAnswer::Prepared { view: None, .. } => return Err(not_found(&name)),
            other => return Err(unexpected(other)),
        };
        if view.row.deleting {
            return Err(ApiError::coded(
                StatusCode::CONFLICT,
                Code::QueueDeleting,
                "queue is currently being deleted".into(),
            ));
        }

        let _inflight = st
            .queue_inflight
            .try_acquire(&tenant, batch_bytes)
            .ok_or_else(|| {
                ApiError::coded(
                    StatusCode::TOO_MANY_REQUESTS,
                    Code::QueueOverloaded,
                    "queue enqueue buffer saturated — retry shortly".into(),
                )
                .retry_after_ms(OVERLOADED_RETRY_MS)
            })?;

        if let Some(ts) = st.tenant_settings.as_ref() {
            let state = ts.limits().snapshot().of(&tenant).state;
            if state.refuses_new_work() {
                return Err(tenant_refused(cairn_engine::TenantRefusal::State(state)));
            }
        }

        if let Some(hit) = prepared_idem {
            return Ok(QueueEnqueueAck {
                start_seq: hit.start_seq,
                end_seq: hit.end_seq,
                tail_seq: view.head.tail_seq,
                deduplicated: true,
            });
        }

        enqueue_tail(
            st,
            &tenant,
            scope.as_ref(),
            &name,
            id,
            view,
            &limits,
            req.messages,
            &[],
            idem_hash,
            true,
            req.match_seq,
            allow_dlq_origin,
        )
        .await
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InternalQueueDlqReq {
    tenant: Option<String>,
    scope: Option<String>,
    dlq_queue: String,
    source_queue: String,
    key: Option<String>,
    payload_base64: String,
    idempotency_key: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InternalQueueDlqAck {
    start_seq: u64,
    end_seq: u64,
    tail_seq: u64,
    deduplicated: bool,
}

/// `POST /internal/queues/dlq` — peer-forwarded single-hop DLQ enqueue on the partition leader.
pub(super) async fn internal_queue_dlq(
    State(st): State<AppState>,
    Json(body): Json<InternalQueueDlqReq>,
) -> ApiResult<Json<InternalQueueDlqAck>> {
    let tenant = match body.tenant.as_deref() {
        None => cairn_store::TenantId::default(),
        Some(raw) => {
            cairn_store::TenantId::new(raw).map_err(|e| bad(format!("invalid tenant: {e}")))?
        }
    };
    let scope = match body.scope.as_deref() {
        None => None,
        Some(raw) => Some(Scope::new(raw).map_err(|e| bad(format!("invalid scope: {e}")))?),
    };
    let payload = base64::engine::general_purpose::STANDARD
        .decode(&body.payload_base64)
        .map_err(|e| bad(format!("invalid payloadBase64: {e}")))?;
    let ack = QueueIngress::new(st)
        .enqueue_dlq_local(
            tenant,
            scope,
            body.dlq_queue,
            body.source_queue,
            body.key,
            Bytes::from(payload),
            body.idempotency_key,
        )
        .await
        .map_err(|e| ApiError(e.status, e.message))?;
    Ok(Json(InternalQueueDlqAck {
        start_seq: ack.start_seq,
        end_seq: ack.end_seq,
        tail_seq: ack.tail_seq,
        deduplicated: ack.deduplicated,
    }))
}

#[cfg(test)]
mod in_process_tests {
    use super::*;

    #[test]
    fn batch_bytes_counts_headers_key_and_payload() {
        let msgs = vec![QueueMessage {
            key: Some("k123".into()),
            headers: vec![
                ("x-a".into(), "12345".into()),
                ("x-b".into(), "67890".into()),
            ],
            payload: Bytes::from_static(b"{}"),
            is_json: true,
        }];
        // payload (2) + key (4) + headers (3+5 + 3+5 = 16) = 22
        assert_eq!(in_process_batch_bytes(&msgs), 22);
    }
}
