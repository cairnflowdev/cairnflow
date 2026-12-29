// #[hot-path] — a file on every queue fire's path (AGENTS.md §6): no `info`-level log on
// the normal path, no global lock, no synchronous I/O.
//
// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Durable ingestion queue firing (RFC 0001 §5.2): [`fire_one_queue`].
//!
//! Each fire executes in three phases obeying D16 (no network I/O under the engine lock) and
//! INV-3 (one atomic SlateDB commit per fire):
//!
//! 1. **Plan (engine lock, O(1)):** [`Engine::queue_plan_feed`] reads `QueueRow`, `QueueHeadRow`,
//!    and a bounded slice of `Table::QueueChunks` rows. Tenant refusal (`FL-24`) and missing
//!    deployments return [`QueueFireOutcome::HoldInRam`] with zero S3 GETs and zero WAL writes.
//! 2. **Fetch (`&Released`):** Segment-backed chunks are fetched through [`QueueChunkStore`]
//!    (path-keyed LRU cache + SHA-256 verification). Missing (`404`) or corrupt chunks trigger
//!    bounded grace retries with cache eviction via `cairn_store::pace::retry_pause`; persistent
//!    missing/corrupt chunks fail closed by pausing the queue and raising the
//!    `queue_missing_chunk` invariant tripwire.
//! 3. **Commit (engine lock, 1 atomic commit):** Re-verifies queue state, slices up to
//!    `batch_size` items within `MAX_FIRE_BYTES`, enforces `batch_window_ms` anchored at
//!    `min(first_item.enqueued_ms, first_chunk.committed_ms)`, and commits either:
//!    - **Path A (same range):** `admit::admit` with `admit::Source::Queue` + `QueueStamp`
//!      (scoped queues via `D-F1`, or unscoped + unkeyed targets via deterministic
//!      `queue_run_id` with `idempotency_key: None`).
//!    - **Path B (cross range):** [`Engine::queue_commit_remote_fire`] writing
//!      `OutboxEntry::QueueFire` (v9) in the same commit as advancing `QueueHeadRow` and retiring
//!      drained chunks.

use {
    super::*,
    base64::Engine as _,
    cairn_engine::{
        queue::{
            coalesce_key_hash, fire_idempotency_key, format_key_hash, format_seq_header,
            next_refill_due_ms, refill_tokens, ChunkStorage, DebounceRow, QueueChunkRow,
            QueueHeadRow, QueueRow, RateUnit, SingletonMode, DEFAULT_MAX_FIRE_BYTES,
            DELETE_CHUNK_LIMIT, HDR_QUEUE_COALESCED, HDR_QUEUE_KEY_HASH,
            MAX_SEGMENT_CHUNKS_PER_FIRE,
        },
        DeleteStepOutcome, FeedPlan, OutboundQueueFire, QueueFeedCommit, QueueStamp,
    },
    cairn_store::queue_chunk::{decode_chunk, ChunkItem, QueueChunkRef, QueueChunkStore},
    futures::stream::{self, StreamExt as _},
    serde::Serialize,
    std::{collections::BTreeMap, sync::Arc, time::Duration},
};

/// Grace retry delays after a missing (`404`) or corrupt chunk before failing closed.
const CHUNK_GRACE_DELAYS: [Duration; 2] = [Duration::from_millis(250), Duration::from_millis(750)];

/// Outcome of one [`fire_one_queue`] attempt, consumed by `queue_feeder_loop`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueueFireOutcome {
    /// One fire committed (Path A `Created`/`Attached`, or Path B `OutboxEntry::QueueFire`).
    Fired {
        /// Owning tenant of the queue.
        tenant: cairn_store::TenantId,
        /// Number of queued messages drained by this fire.
        items: usize,
        /// Total `raw_bytes` of chunks retired by this fire (for real-time soft usage deltas).
        retired_bytes: u64,
        /// Whether more work is immediately eligible (`new_due <= now_ms`).
        more_due_now: bool,
    },
    /// One bounded deletion step ran for a queue with `deleting == true`.
    DeletedStep { finished: bool },
    /// Queue is not immediately runnable and `Index::QueueDue` has been updated (or cleared).
    DeferredDb,
    /// Held in RAM with **zero** WAL writes (`FL-24` tenant refusal, L0 shed, target
    /// deployment/handler missing, invocation lock busy, or transient S3 I/O error).
    HoldInRam,
    /// State changed while fetching chunks (e.g., concurrent advance or epoch change); retry
    /// immediately without entering the in-RAM backoff map.
    RetryNow,
    /// Missing/corrupt segment chunk seen before exhausting [`CHUNK_GRACE_DELAYS`]: defer
    /// ONLY this queue for `delay` in `queue_feeder_loop` without blocking other due queues
    /// in the same range.
    ChunkGraceRetry { delay: Duration },
    /// Missing/corrupt chunk (after grace retries) or permanent target misconfiguration: the
    /// queue has been paused fail-closed with `last_error` and `Index::QueueDue = u64::MAX`.
    PausedError,
}

/// Computes `MAX_FIRE_BYTES = min(DEFAULT_MAX_FIRE_BYTES, tenant.max_payload)`.
pub fn max_fire_bytes_for(max_payload: Option<u64>) -> usize {
    let cap = max_payload
        .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
        .unwrap_or(usize::MAX);
    DEFAULT_MAX_FIRE_BYTES.min(cap).max(1)
}

/// Exact worst-case rendered payload size (bytes) of a single queued item for ingress
/// validation (`POST .../messages`), matching the feeder's exact wire format.
pub fn rendered_single_item_bytes(queue_name: &str, batch_size: u32, item: &ChunkItem) -> usize {
    if batch_size <= 1 {
        return item.payload.len();
    }
    // Use `u64::MAX - 1` as a worst-case 20-digit sequence span so any item accepted at
    // ingress is guaranteed to fit in a 1-item batch envelope at any future sequence number.
    let (taken, bytes, _) = render_batch_slice(
        queue_name,
        u64::MAX - 1,
        &[(u64::MAX - 1, item)],
        usize::MAX,
    );
    debug_assert_eq!(taken, 1);
    bytes.len()
}

/// Zero-DOM body representation inside a `batch_size > 1` JSON batch envelope.
#[derive(Serialize)]
#[serde(untagged)]
enum BatchItemBody<'a> {
    Json(&'a serde_json::value::RawValue),
    Base64(String),
}

/// Serializable item inside a `batch_size > 1` JSON batch envelope.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchItemJson<'a> {
    seq: u64,
    enqueued_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
    headers: BTreeMap<&'a str, &'a str>,
    encoding: &'static str,
    body: BatchItemBody<'a>,
}

fn serialize_batch_item(seq: u64, item: &ChunkItem) -> Vec<u8> {
    let headers: BTreeMap<&str, &str> = item
        .headers
        .iter()
        .filter(|(k, _)| !k.to_ascii_lowercase().starts_with("cairnflow-"))
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let (encoding, body) = if item.is_json {
        match serde_json::from_slice::<&serde_json::value::RawValue>(&item.payload) {
            Ok(raw) => ("json", BatchItemBody::Json(raw)),
            Err(_) => (
                "base64",
                BatchItemBody::Base64(
                    base64::engine::general_purpose::STANDARD.encode(&item.payload),
                ),
            ),
        }
    } else {
        (
            "base64",
            BatchItemBody::Base64(base64::engine::general_purpose::STANDARD.encode(&item.payload)),
        )
    };
    let wire = BatchItemJson {
        seq,
        enqueued_ms: item.enqueued_ms,
        key: (!item.object_key.is_empty()).then_some(item.object_key.as_str()),
        headers,
        encoding,
        body,
    };
    serde_json::to_vec(&wire).expect("BatchItemJson serialization cannot fail")
}

/// Renders up to `candidates.len()` items into the RFC 0001 §5.2 JSON batch envelope while
/// staying within `max_fire_bytes`. Always takes at least 1 item.
///
/// Returns `(taken_count, encoded_bytes, capped_by_bytes)`.
pub(crate) fn render_batch_slice(
    queue_name: &str,
    start_seq: u64,
    candidates: &[(u64, &ChunkItem)],
    max_fire_bytes: usize,
) -> (usize, Bytes, bool) {
    debug_assert!(!candidates.is_empty());
    let name_json = serde_json::to_string(queue_name).expect("string JSON encoding cannot fail");
    let max_end_seq = start_seq.saturating_add(candidates.len() as u64);
    // Reserve upper-bound header width using `max_end_seq` so the final assembled envelope is
    // strictly <= `max_fire_bytes` whenever `taken >= 2`.
    let max_prefix_len =
        format!(r#"{{"queue":{name_json},"startSeq":{start_seq},"endSeq":{max_end_seq},"items":["#)
            .len();
    const SUFFIX_LEN: usize = 2; // "]}"

    let mut serialized: Vec<Vec<u8>> = Vec::with_capacity(candidates.len());
    let mut total = max_prefix_len + SUFFIX_LEN;
    let mut capped_by_bytes = false;

    for (idx, &(seq, item)) in candidates.iter().enumerate() {
        let item_bytes = serialize_batch_item(seq, item);
        let added = item_bytes.len() + usize::from(idx > 0);
        if idx > 0 && total.saturating_add(added) > max_fire_bytes {
            capped_by_bytes = true;
            break;
        }
        total = total.saturating_add(added);
        serialized.push(item_bytes);
    }

    let taken = serialized.len();
    let end_seq = start_seq.saturating_add(taken as u64);
    let prefix =
        format!(r#"{{"queue":{name_json},"startSeq":{start_seq},"endSeq":{end_seq},"items":["#);
    let exact_len = prefix.len()
        + serialized.iter().map(Vec::len).sum::<usize>()
        + taken.saturating_sub(1)
        + SUFFIX_LEN;
    let mut out = Vec::with_capacity(exact_len);
    out.extend_from_slice(prefix.as_bytes());
    for (i, item_bytes) in serialized.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(item_bytes);
    }
    out.extend_from_slice(b"]}");
    (taken, Bytes::from(out), capped_by_bytes)
}

enum ChunkFetchError {
    /// Confirmed 404 NotFound after grace retries.
    Missing { chunk_gen: u64 },
    /// Confirmed SHA-256, length, codec, or count corruption after grace retries.
    Corrupt {
        chunk_gen: Option<u64>,
        start_seq: u64,
    },
    /// Transient object-store I/O failure — retry later without pausing the queue.
    TransientIo(String),
}

async fn fetch_segment_once(
    store: &QueueChunkStore,
    chunk_ref: &QueueChunkRef,
    expected_bytes: u64,
    expected_sha: &[u8; 32],
    expected_count: u32,
    start_seq: u64,
    evict_first: bool,
) -> std::result::Result<Arc<[ChunkItem]>, ChunkFetchError> {
    if evict_first {
        store.evict(chunk_ref);
    }
    match store
        .get_decoded_verified(chunk_ref, expected_bytes, expected_sha)
        .await
    {
        Ok(Some(items)) => {
            if items.len() as u32 == expected_count {
                Ok(items)
            } else {
                store.evict(chunk_ref);
                Err(ChunkFetchError::Corrupt {
                    chunk_gen: Some(chunk_ref.chunk_gen),
                    start_seq,
                })
            }
        }
        Ok(None) => {
            store.evict(chunk_ref);
            Err(ChunkFetchError::Missing {
                chunk_gen: chunk_ref.chunk_gen,
            })
        }
        Err(cairn_store::StoreError::Corrupt(_)) => {
            store.evict(chunk_ref);
            Err(ChunkFetchError::Corrupt {
                chunk_gen: Some(chunk_ref.chunk_gen),
                start_seq,
            })
        }
        Err(e) => Err(ChunkFetchError::TransientIo(e.to_string())),
    }
}

fn compute_due_after_fire(
    row: &QueueRow,
    head: &QueueHeadRow,
    next_debounce_due_ms: u64,
    now_ms: u64,
) -> u64 {
    if row.paused || row.deleting || head.is_empty() {
        return u64::MAX;
    }
    if row.max_in_flight > 0 && head.in_flight >= row.max_in_flight {
        return u64::MAX;
    }
    let refill = if row.rate_per_sec > 0 {
        next_refill_due_ms(
            head.tokens_milli,
            head.last_refill_ms,
            now_ms,
            row.rate_per_sec,
            row.burst,
            1_000,
        )
    } else {
        now_ms
    };
    let chunk_due = if head.chunk_backlog > 0 {
        refill
    } else {
        u64::MAX
    };
    let deb_due = if head.active_debounce_keys > 0 && next_debounce_due_ms != u64::MAX {
        next_debounce_due_ms.max(refill)
    } else {
        u64::MAX
    };
    chunk_due.min(deb_due)
}

async fn fail_closed(
    engine: &mut Lease,
    id: &InvocationId,
    err: String,
    tripwire: bool,
    now_ms: u64,
) -> Result<QueueFireOutcome> {
    if tripwire {
        crate::metrics::floor::invariant_violation("queue_missing_chunk");
    }
    tracing::error!(
        queue = %hex(id),
        error = %err,
        "durable queue paused fail-closed"
    );
    let _ = engine.queue_pause_error(id, err, now_ms).await?;
    Ok(QueueFireOutcome::PausedError)
}

/// Drives one fire (or deletion step) for due queue `id`.
///
/// `grace_attempt` counts prior missing/corrupt chunk retries tracked per queue in
/// `queue_feeder_loop` so [`CHUNK_GRACE_DELAYS`] never block other due queues in the range.
pub async fn fire_one_queue(
    engine: &mut Lease,
    ctx: &Ctx<'_>,
    clock: &dyn cairn_store::clock::Clock,
    id: InvocationId,
    grace_attempt: usize,
) -> Result<QueueFireOutcome> {
    let now_ms = clock.wall_ms();
    let plan = engine.queue_plan_feed(&id, now_ms).await?;

    let (planned_row, planned_old_due, planned_head, planned_chunks, mut next_debounce_due_ms) =
        match plan {
            FeedPlan::Disabled | FeedPlan::Absent => return Ok(QueueFireOutcome::DeferredDb),
            FeedPlan::Deleting { .. } => {
                let step = engine.queue_delete_step(&id, DELETE_CHUNK_LIMIT).await?;
                let finished = matches!(
                    step,
                    DeleteStepOutcome::Finished { .. } | DeleteStepOutcome::NotFound
                );
                return Ok(QueueFireOutcome::DeletedStep { finished });
            }
            FeedPlan::Paused { old_due, head }
            | FeedPlan::Empty { old_due, head }
            | FeedPlan::SaturatedInFlight { old_due, head, .. } => {
                engine.queue_set_due(&id, old_due, u64::MAX, &head).await?;
                return Ok(QueueFireOutcome::DeferredDb);
            }
            FeedPlan::NeedRefill {
                old_due,
                head,
                next_due_ms,
            }
            | FeedPlan::DebounceWait {
                old_due,
                head,
                next_due_ms,
            } => {
                engine
                    .queue_set_due(&id, old_due, next_due_ms, &head)
                    .await?;
                return Ok(QueueFireOutcome::DeferredDb);
            }
            FeedPlan::DebounceReady {
                row,
                old_due,
                head,
                due_ms,
                key_hash,
                entry,
                next_debounce_due_ms,
            } => {
                return fire_debounced_entry(
                    engine,
                    ctx,
                    clock,
                    id,
                    row,
                    old_due,
                    head,
                    due_ms,
                    key_hash,
                    entry,
                    next_debounce_due_ms,
                )
                .await;
            }
            FeedPlan::Ready {
                row,
                old_due,
                head,
                chunks,
                next_debounce_due_ms,
            } => (row, old_due, head, chunks, next_debounce_due_ms),
        };

    // ── Pre-fetch checks (zero S3 GETs, zero WAL writes when held) ──────────
    let Some(tenant) = tenant_of_wire(planned_row.tenant.as_deref(), &id) else {
        return fail_closed(engine, &id, "corrupt queue tenant".into(), false, now_ms).await;
    };
    if engine.tenant_refusal(&tenant).is_some() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    if ctx.l0.defer_background() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    let scope = match planned_row.scope.as_deref() {
        None => None,
        Some(s) => match Scope::new(s) {
            Ok(sc) => Some(sc),
            Err(_) => {
                return fail_closed(engine, &id, "corrupt queue scope".into(), false, now_ms).await;
            }
        },
    };
    let probe_target = Target {
        tenant: tenant.clone(),
        scope: scope.clone(),
        service: planned_row.service.clone(),
        handler: planned_row.handler.clone(),
        object_key: String::new(),
    };
    let Some(dep) = deployment_for(ctx.deployments, &probe_target) else {
        return Ok(QueueFireOutcome::HoldInRam);
    };
    if dep
        .handler(&planned_row.service, &planned_row.handler)
        .is_none()
    {
        return Ok(QueueFireOutcome::HoldInRam);
    }

    let has_segments = planned_chunks
        .iter()
        .any(|(_, c)| matches!(c.storage, ChunkStorage::Segment { .. }));
    let queue_store = engine.queue_store().cloned();
    let pk = cairn_store::partition_key_of(&id);
    let planned_epoch = planned_head.queue_epoch;
    let planned_cursor_seq = planned_head.cursor_seq;
    let tenant_str = tenant.as_str().to_string();

    // ── Phase 2: Decode inline chunks & fetch segment chunks under &Released ─
    type DecodedChunk = (u64, QueueChunkRow, Arc<[ChunkItem]>);
    let decoded: std::result::Result<Vec<DecodedChunk>, ChunkFetchError> = if !has_segments {
        let mut out = Vec::with_capacity(planned_chunks.len());
        let mut err = None;
        for (start_seq, chunk_row) in planned_chunks {
            match &chunk_row.storage {
                ChunkStorage::Inline(raw) => match decode_chunk(raw) {
                    Ok(items) if items.len() as u32 == chunk_row.count => {
                        out.push((start_seq, chunk_row, Arc::from(items)));
                    }
                    Ok(_) | Err(_) => {
                        err = Some(ChunkFetchError::Corrupt {
                            chunk_gen: None,
                            start_seq,
                        });
                        break;
                    }
                },
                ChunkStorage::Segment { .. } => unreachable!("has_segments is false"),
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(out),
        }
    } else {
        engine
            .released(async move |_r| {
                let mut out = Vec::with_capacity(planned_chunks.len());
                let queue_store = queue_store.as_ref();
                let tenant_ref = tenant_str.as_str();
                // Fetch segment chunks concurrently (bounded by MAX_SEGMENT_CHUNKS_PER_FIRE)
                // while preserving deterministic ascending `start_seq` order via `.buffered()`.
                let mut stream = stream::iter(planned_chunks.into_iter().map(
                    |(start_seq, chunk_row)| async move {
                        match &chunk_row.storage {
                            ChunkStorage::Inline(raw) => match decode_chunk(raw) {
                                Ok(items) if items.len() as u32 == chunk_row.count => {
                                    Ok((start_seq, chunk_row, Arc::from(items)))
                                }
                                Ok(_) | Err(_) => Err(ChunkFetchError::Corrupt {
                                    chunk_gen: None,
                                    start_seq,
                                }),
                            },
                            ChunkStorage::Segment {
                                chunk_gen,
                                stored_bytes,
                                sha256,
                            } => {
                                let Some(store) = queue_store else {
                                    return Err(ChunkFetchError::Missing {
                                        chunk_gen: *chunk_gen,
                                    });
                                };
                                let chunk_ref = QueueChunkRef {
                                    tenant: tenant_ref.to_string(),
                                    pk,
                                    queue_id: id,
                                    epoch: planned_epoch,
                                    chunk_gen: *chunk_gen,
                                };
                                let items = fetch_segment_once(
                                    store,
                                    &chunk_ref,
                                    *stored_bytes,
                                    sha256,
                                    chunk_row.count,
                                    start_seq,
                                    grace_attempt > 0,
                                )
                                .await?;
                                Ok((start_seq, chunk_row, items))
                            }
                        }
                    },
                ))
                .buffered(MAX_SEGMENT_CHUNKS_PER_FIRE);
                while let Some(res) = stream.next().await {
                    out.push(res?);
                }
                Ok(out)
            })
            .await
    };

    let now_ms = clock.wall_ms();
    let decoded_chunks = match decoded {
        Ok(c) => c,
        Err(ChunkFetchError::TransientIo(e)) => {
            tracing::warn!(queue = %hex(&id), error = %e, "transient S3 error reading queue chunk; retrying");
            return Ok(QueueFireOutcome::HoldInRam);
        }
        Err(ChunkFetchError::Missing { chunk_gen }) => {
            if let Some(&delay) = CHUNK_GRACE_DELAYS.get(grace_attempt) {
                return Ok(QueueFireOutcome::ChunkGraceRetry { delay });
            }
            return fail_closed(
                engine,
                &id,
                format!("missing_chunk:{chunk_gen:016x}"),
                true,
                now_ms,
            )
            .await;
        }
        Err(ChunkFetchError::Corrupt {
            chunk_gen: Some(chunk_gen),
            ..
        }) => {
            if let Some(&delay) = CHUNK_GRACE_DELAYS.get(grace_attempt) {
                return Ok(QueueFireOutcome::ChunkGraceRetry { delay });
            }
            return fail_closed(
                engine,
                &id,
                format!("corrupt_chunk:{chunk_gen:016x}"),
                true,
                now_ms,
            )
            .await;
        }
        Err(ChunkFetchError::Corrupt {
            chunk_gen: None,
            start_seq,
        }) => {
            return fail_closed(
                engine,
                &id,
                format!("corrupt_chunk:inline:{start_seq}"),
                true,
                now_ms,
            )
            .await;
        }
    };

    // ── Phase 3: Re-verify under engine lock & commit atomically ────────────
    let (row, old_due, mut head) = if has_segments {
        let Some(fresh) = engine.queue_with_head(&id).await? else {
            return Ok(QueueFireOutcome::DeferredDb);
        };
        if fresh.0.deleting {
            return Ok(QueueFireOutcome::RetryNow);
        }
        if fresh.0.paused || fresh.2.is_empty() {
            engine
                .queue_set_due(&id, fresh.1, u64::MAX, &fresh.2)
                .await?;
            return Ok(QueueFireOutcome::DeferredDb);
        }
        if fresh.2.chunk_backlog == 0 {
            return Ok(QueueFireOutcome::RetryNow);
        }
        if fresh.2.queue_epoch != planned_epoch || fresh.2.cursor_seq != planned_cursor_seq {
            return Ok(QueueFireOutcome::RetryNow);
        }
        if engine.tenant_refusal(&tenant).is_some() {
            return Ok(QueueFireOutcome::HoldInRam);
        }
        if fresh.0.max_in_flight > 0 && fresh.2.in_flight >= fresh.0.max_in_flight {
            engine
                .queue_set_due(&id, fresh.1, u64::MAX, &fresh.2)
                .await?;
            return Ok(QueueFireOutcome::DeferredDb);
        }
        // Re-read the earliest pending debounce deadline under the engine lock so a debounced
        // enqueue that committed during the S3 segment fetch can never be stranded by a stale
        // `next_debounce_due_ms == u64::MAX`.
        next_debounce_due_ms = engine.queue_earliest_debounce_due(&id, &fresh.2).await?;
        fresh
    } else {
        (planned_row, planned_old_due, planned_head)
    };

    let (avail_tokens, new_refill_ms) = if row.rate_per_sec > 0 {
        let r = refill_tokens(
            head.tokens_milli,
            head.last_refill_ms,
            now_ms,
            row.rate_per_sec,
            row.burst,
        );
        if r.0 < 1_000 {
            let next_due = next_refill_due_ms(
                head.tokens_milli,
                head.last_refill_ms,
                now_ms,
                row.rate_per_sec,
                row.burst,
                1_000,
            );
            engine.queue_set_due(&id, old_due, next_due, &head).await?;
            return Ok(QueueFireOutcome::DeferredDb);
        }
        r
    } else {
        (u64::MAX, now_ms)
    };

    // Collect candidate items starting at `head.cursor_seq`.
    let token_item_cap = if row.rate_per_sec > 0 && row.rate_unit == RateUnit::Messages {
        (avail_tokens / 1_000).max(1) as usize
    } else {
        usize::MAX
    };
    let want_items = (row.batch_size as usize).min(token_item_cap).max(1);
    let mut candidates: Vec<(u64, &ChunkItem)> = Vec::with_capacity(want_items);
    let mut seq_cursor = head.cursor_seq;
    let mut capped_by_dlq_boundary = false;
    let item_has_dlq_origin = |item: &ChunkItem| {
        item.headers
            .iter()
            .any(|(k, _)| k == cairn_engine::queue::HDR_DLQ_ORIGIN)
    };
    for (start_seq, chunk_row, items) in &decoded_chunks {
        let end_seq = start_seq.saturating_add(chunk_row.count as u64);
        if seq_cursor < *start_seq || seq_cursor >= end_seq {
            return fail_closed(
                engine,
                &id,
                format!("corrupt_chunk:seq_gap:{seq_cursor}"),
                true,
                now_ms,
            )
            .await;
        }
        let offset = (seq_cursor - *start_seq) as usize;
        for item in &items[offset..] {
            // Never mix DLQ-origin items with ordinary items in one batch: otherwise a single
            // DLQ item would suppress DLQ/onFailure routing for the ordinary items.
            if let Some((_, first)) = candidates.first() {
                if item_has_dlq_origin(item) != item_has_dlq_origin(first) {
                    capped_by_dlq_boundary = true;
                    break;
                }
            }
            candidates.push((seq_cursor, item));
            seq_cursor += 1;
            if candidates.len() >= want_items {
                break;
            }
        }
        if candidates.len() >= want_items || capped_by_dlq_boundary {
            break;
        }
    }
    if candidates.is_empty() {
        engine.queue_set_due(&id, old_due, u64::MAX, &head).await?;
        return Ok(QueueFireOutcome::DeferredDb);
    }

    let max_fire_bytes = max_fire_bytes_for(engine.tenant_limit(&tenant).max_payload);
    let (taken, payload, capped_by_bytes) = if row.batch_size <= 1 {
        (1usize, candidates[0].1.payload.clone(), false)
    } else {
        render_batch_slice(&row.name, head.cursor_seq, &candidates, max_fire_bytes)
    };

    let from_seq = head.cursor_seq;
    let to_seq = from_seq.saturating_add(taken as u64);
    let capped_by_tokens =
        row.rate_per_sec > 0 && row.rate_unit == RateUnit::Messages && taken >= token_item_cap;
    let capped_by_chunks = (taken as u32) < row.batch_size && head.chunk_backlog > (taken as u64);

    // Batch window check: wait only when we have a genuinely partial batch (not capped by
    // bytes, chunks, message tokens, or DLQ-origin boundary) and the oldest item is still inside the window.
    if !capped_by_bytes
        && !capped_by_tokens
        && !capped_by_chunks
        && !capped_by_dlq_boundary
        && (taken as u32) < row.batch_size
    {
        let first_committed = decoded_chunks[0].1.committed_ms;
        let oldest_ms = candidates[0].1.enqueued_ms.min(first_committed);
        let window_due = oldest_ms.saturating_add(row.batch_window_ms);
        if window_due > now_ms {
            engine
                .queue_set_due(&id, old_due, window_due.min(next_debounce_due_ms), &head)
                .await?;
            return Ok(QueueFireOutcome::DeferredDb);
        }
    }

    // Target resolution & deployment/handler check.
    let target_key = if row.batch_size <= 1 && !candidates[0].1.object_key.is_empty() {
        candidates[0].1.object_key.clone()
    } else {
        row.default_key.clone()
    };
    let target = Target {
        tenant: tenant.clone(),
        scope: scope.clone(),
        service: row.service.clone(),
        handler: row.handler.clone(),
        object_key: target_key,
    };
    let Some(dep) = deployment_for(ctx.deployments, &target) else {
        return Ok(QueueFireOutcome::HoldInRam);
    };
    if dep.handler(&target.service, &target.handler).is_none() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    let kind = kind_of(ctx.deployments, &target);
    let needs_key = dep.service(&target.service).is_some_and(|s| {
        matches!(
            s.ty,
            crate::discovery::ServiceType::VirtualObject | crate::discovery::ServiceType::Workflow
        )
    });
    if needs_key && target.object_key.is_empty() {
        return fail_closed(
            engine,
            &id,
            format!(
                "target {}/{} requires a non-empty object key",
                target.service, target.handler
            ),
            false,
            now_ms,
        )
        .await;
    }
    if kind == InvocationKind::WorkflowRun && row.batch_size > 1 {
        return fail_closed(
            engine,
            &id,
            format!(
                "WorkflowRun target {}/{} cannot use batch_size > 1",
                target.service, target.handler
            ),
            false,
            now_ms,
        )
        .await;
    }
    if kind == InvocationKind::WorkflowRun && row.singleton_mode.is_some() {
        return fail_closed(
            engine,
            &id,
            format!(
                "WorkflowRun target {}/{} cannot use singletonMode",
                target.service, target.handler
            ),
            false,
            now_ms,
        )
        .await;
    }

    // Compute updated QueueHeadRow and retired chunks.
    let mut retired_chunks: Vec<(u64, Option<u64>)> = Vec::new();
    let mut retired_bytes: u64 = 0;
    let mut next_cursor_chunk: Option<u64> = None;
    for (start_seq, chunk_row, _) in &decoded_chunks {
        let end_seq = start_seq.saturating_add(chunk_row.count as u64);
        if end_seq <= to_seq {
            let chunk_gen = match chunk_row.storage {
                ChunkStorage::Segment { chunk_gen, .. } => Some(chunk_gen),
                ChunkStorage::Inline(_) => None,
            };
            retired_chunks.push((*start_seq, chunk_gen));
            retired_bytes = retired_bytes.saturating_add(chunk_row.raw_bytes);
            head.chunk_count = head.chunk_count.saturating_sub(1);
            head.backlog_bytes = head.backlog_bytes.saturating_sub(chunk_row.raw_bytes);
        } else {
            next_cursor_chunk = Some(*start_seq);
            break;
        }
    }
    head.cursor_seq = to_seq;
    head.chunk_backlog = head.chunk_backlog.saturating_sub(taken as u64);
    if head.chunk_backlog == 0 {
        head.cursor_chunk_start = None;
        head.chunk_count = 0;
        head.cursor_seq = head.tail_seq;
        if head.is_empty() {
            head.backlog_bytes = 0;
        }
    } else if let Some(next_start) = next_cursor_chunk {
        head.cursor_chunk_start = Some(next_start);
        head.cursor_seq = head.cursor_seq.max(next_start);
    } else if let Some(&(last_retired, _)) = retired_chunks.last() {
        head.cursor_chunk_start = engine
            .next_queue_chunk_start(&id, head.queue_epoch, last_retired)
            .await?;
        if let Some(next_start) = head.cursor_chunk_start {
            head.cursor_seq = head.cursor_seq.max(next_start);
        }
    }

    // Keyed singleton collision check (RFC 0004 §4.2, scoped queues only).
    let singleton_kh = if row.scope.is_some() && row.singleton_mode.is_some() {
        if target.object_key.is_empty() {
            return fail_closed(
                engine,
                &id,
                "singletonMode requires a non-empty message or default key".into(),
                false,
                now_ms,
            )
            .await;
        }
        Some(coalesce_key_hash(&target.object_key))
    } else {
        None
    };
    let mut cancel_inv = None;
    if let (Some(mode), Some(kh)) = (row.singleton_mode, singleton_kh) {
        if let Some(existing_inv) = engine
            .queue_singleton_live(&id, head.queue_epoch, &kh)
            .await?
        {
            match mode {
                SingletonMode::Skip => {
                    // Charge 0 rate-limit tokens and advance past the duplicate item (RFC 0004 §4.2).
                    let skip_due =
                        compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
                    engine
                        .queue_commit_attached(QueueFeedCommit {
                            queue_id: id,
                            old_due,
                            new_due: skip_due,
                            head,
                            retired_chunks,
                            fired_debounce: None,
                            in_flight_inv: None,
                            key_in_flight: None,
                            cancel_inv: None,
                        })
                        .await?;
                    crate::metrics::queues::singleton_skipped();
                    tracing::debug!(
                        queue = %row.name,
                        key = %target.object_key,
                        existing_invocation_id = %hex(&existing_inv),
                        "skipped queue fire because singleton invocation is live"
                    );
                    return Ok(QueueFireOutcome::Fired {
                        tenant,
                        items: 0,
                        retired_bytes,
                        more_due_now: skip_due <= now_ms,
                    });
                }
                SingletonMode::Cancel => {
                    cancel_inv = Some(existing_inv);
                }
            }
        }
    }

    if row.rate_per_sec > 0 {
        let cost_milli = match row.rate_unit {
            RateUnit::Invocations => 1_000u64,
            RateUnit::Messages => (taken as u64).saturating_mul(1_000),
        };
        head.tokens_milli = avail_tokens.saturating_sub(cost_milli);
        head.last_refill_ms = new_refill_ms;
    }

    // Preserve `cairnflow-dlq-origin` from the actually-taken slice so DLQ items never loop (RFC 0003).
    let dlq_origin = candidates[..taken].iter().find_map(|(_, item)| {
        item.headers
            .iter()
            .find(|(k, _)| k == cairn_engine::queue::HDR_DLQ_ORIGIN)
            .map(|(_, v)| v.clone())
    });
    let mut user_headers: Vec<(String, String)> = if row.batch_size <= 1 {
        candidates[0]
            .1
            .headers
            .iter()
            .filter(|(k, _)| !k.to_ascii_lowercase().starts_with("cairnflow-"))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    if let Some(origin) = dlq_origin {
        user_headers.push((cairn_engine::queue::HDR_DLQ_ORIGIN.to_string(), origin));
    } else if engine.queues_dlq() {
        if let Some(dlq) = &row.dead_letter_queue {
            user_headers.push((cairn_engine::queue::HDR_QUEUE_DLQ.to_string(), dlq.clone()));
        }
        if let Some(ft) = &row.on_failure {
            user_headers.push((
                cairn_engine::queue::HDR_QUEUE_ON_FAILURE.to_string(),
                cairn_engine::queue::format_failure_target(ft),
            ));
        }
    }
    if let Some(kh) = singleton_kh {
        user_headers.push((HDR_QUEUE_KEY_HASH.to_string(), format_key_hash(&kh)));
    }
    let seq_hdr = format_seq_header(from_seq, to_seq);
    let limit_key = row
        .limit_key
        .as_deref()
        .and_then(|k| LimitKey::parse(k).ok());

    // ── Path A (same range): scoped queue OR unscoped + unkeyed target ──────
    cairn_store::failpoint!("turn::queue::before_fire", err);
    let is_path_a = row.scope.is_some() || target.object_key.is_empty();
    if is_path_a {
        let (run_id, idem_key) = if row.scope.is_some() {
            if kind == InvocationKind::WorkflowRun {
                let id = cairn_store::workflow_invocation_id(
                    pk,
                    &tenant,
                    scope.as_ref(),
                    &target.service,
                    &target.object_key,
                );
                (id, None)
            } else {
                let idem = fire_idempotency_key(&id, head.queue_epoch, from_seq, to_seq);
                let id = cairn_store::idempotent_invocation_id(
                    pk,
                    &tenant,
                    scope.as_ref(),
                    &target.service,
                    &target.handler,
                    &target.object_key,
                    &idem,
                );
                (id, Some(idem))
            }
        } else {
            // Unscoped + unkeyed: deterministic queue_run_id carrying `queue_pk`, no
            // Table::Idempotency row (mirrors turn/schedule.rs).
            (
                cairn_store::queue_run_id(&id, head.queue_epoch, from_seq),
                None,
            )
        };

        let mut create_head = head.clone();
        let in_flight_inv = if row.max_in_flight > 0 {
            create_head.in_flight = create_head.in_flight.saturating_add(1);
            Some(run_id)
        } else {
            None
        };
        let create_due = compute_due_after_fire(&row, &create_head, next_debounce_due_ms, now_ms);
        let create_commit = QueueFeedCommit {
            queue_id: id,
            old_due,
            new_due: create_due,
            head: create_head,
            retired_chunks: retired_chunks.clone(),
            fired_debounce: None,
            in_flight_inv,
            key_in_flight: singleton_kh.map(|kh| (kh, run_id)),
            cancel_inv,
        };
        let origin =
            (row.max_in_flight > 0 || singleton_kh.is_some()).then_some((id, head.queue_epoch));

        let admitted = admit::admit(
            engine,
            ctx,
            admit::Source::Queue,
            admit::Request {
                id: run_id,
                target: &target,
                limit_key: limit_key.as_ref(),
                idempotency_key: idem_key.as_deref(),
                input: payload,
                log_level: None,
                schedule: None,
                queue_fire: Some(QueueStamp {
                    name: &row.name,
                    seq: &seq_hdr,
                    origin,
                    user_headers: &user_headers,
                    commit: Some(create_commit),
                }),
                tags: &[],
                sender: None,
                root_id: None,
            },
        )
        .await;

        use admit::Admission as A;
        return match admitted {
            Ok(A::Created { guard, held }) => {
                drop(guard);
                if let Some(old_inv) = cancel_inv {
                    ctx.drainer.nudge();
                    crate::metrics::queues::singleton_replaced();
                    tracing::debug!(
                        queue = %row.name,
                        key = %target.object_key,
                        replaced_invocation_id = %hex(&old_inv),
                        new_invocation_id = %hex(&run_id),
                        "replaced live singleton invocation via outbox cancel"
                    );
                }
                if held.is_none() {
                    ctx.runner.queue(run_id);
                }
                cairn_store::failpoint!("turn::queue::after_fire", err);
                Ok(QueueFireOutcome::Fired {
                    tenant,
                    items: taken,
                    retired_bytes,
                    more_due_now: create_due <= now_ms,
                })
            }
            Ok(A::Attached { guard, .. }) => {
                drop(guard);
                let attached_due =
                    compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
                engine
                    .queue_commit_attached(QueueFeedCommit {
                        queue_id: id,
                        old_due,
                        new_due: attached_due,
                        head,
                        retired_chunks,
                        fired_debounce: None,
                        in_flight_inv: None,
                        key_in_flight: None,
                        cancel_inv: None,
                    })
                    .await?;
                cairn_store::failpoint!("turn::queue::after_fire", err);
                Ok(QueueFireOutcome::Fired {
                    tenant,
                    items: taken,
                    retired_bytes,
                    more_due_now: attached_due <= now_ms,
                })
            }
            Ok(A::Shed | A::NotYet(_) | A::Refused(_)) => Ok(QueueFireOutcome::HoldInRam),
            Ok(A::Rejected(msg)) | Err(ActorError::Rejected(msg)) => {
                fail_closed(engine, &id, msg, false, now_ms).await
            }
            Err(e) => Err(e),
            Ok(A::Answered(_) | A::Admitted) => {
                unreachable!("Source::Queue never receives Answered/Admitted")
            }
        };
    }

    // ── Path B (cross range): OutboxEntry::QueueFire (v9) + head advance ────
    head.fire_seq = head.fire_seq.wrapping_add(1);
    let new_due = compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
    let idem_key = if kind == InvocationKind::WorkflowRun {
        None
    } else {
        Some(fire_idempotency_key(
            &id,
            head.queue_epoch,
            from_seq,
            to_seq,
        ))
    };
    let fire = OutboundQueueFire {
        queue: id,
        fire_seq: head.fire_seq,
        name: row.name.clone(),
        seq: seq_hdr,
        tenant: row.tenant.clone(),
        scope: row.scope.clone(),
        service: row.service.clone(),
        handler: row.handler.clone(),
        object_key: target.object_key,
        parameter: payload,
        limit_key: row.limit_key.clone(),
        idempotency_key: idem_key,
        user_headers,
    };
    engine
        .queue_commit_remote_fire(
            QueueFeedCommit {
                queue_id: id,
                old_due,
                new_due,
                head,
                retired_chunks,
                fired_debounce: None,
                in_flight_inv: None,
                key_in_flight: None,
                cancel_inv: None,
            },
            fire,
        )
        .await?;
    ctx.drainer.nudge();
    cairn_store::failpoint!("turn::queue::after_fire", err);
    Ok(QueueFireOutcome::Fired {
        tenant,
        items: taken,
        retired_bytes,
        more_due_now: new_due <= now_ms,
    })
}

/// Fires one due debounced entry from `Table::QueueDebounce` / `Table::QueueDebounceDue`
/// (RFC 0004 §4.1 & §4.2) in a single atomic commit.
#[allow(clippy::too_many_arguments)]
async fn fire_debounced_entry(
    engine: &mut Lease,
    ctx: &Ctx<'_>,
    clock: &dyn cairn_store::clock::Clock,
    id: InvocationId,
    row: QueueRow,
    old_due: u64,
    mut head: QueueHeadRow,
    due_ms: u64,
    key_hash: [u8; 16],
    entry: DebounceRow,
    next_debounce_due_ms: u64,
) -> Result<QueueFireOutcome> {
    let now_ms = clock.wall_ms();
    let Some(tenant) = tenant_of_wire(row.tenant.as_deref(), &id) else {
        return fail_closed(engine, &id, "corrupt queue tenant".into(), false, now_ms).await;
    };
    if engine.tenant_refusal(&tenant).is_some() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    if ctx.l0.defer_background() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    let scope = match row.scope.as_deref() {
        None => None,
        Some(s) => match Scope::new(s) {
            Ok(sc) => Some(sc),
            Err(_) => {
                return fail_closed(engine, &id, "corrupt queue scope".into(), false, now_ms).await;
            }
        },
    };
    let target_key = if !entry.item.object_key.is_empty() {
        entry.item.object_key.clone()
    } else {
        row.default_key.clone()
    };
    let target = Target {
        tenant: tenant.clone(),
        scope: scope.clone(),
        service: row.service.clone(),
        handler: row.handler.clone(),
        object_key: target_key,
    };
    let Some(dep) = deployment_for(ctx.deployments, &target) else {
        return Ok(QueueFireOutcome::HoldInRam);
    };
    if dep.handler(&target.service, &target.handler).is_none() {
        return Ok(QueueFireOutcome::HoldInRam);
    }
    let kind = kind_of(ctx.deployments, &target);
    let needs_key = dep.service(&target.service).is_some_and(|s| {
        matches!(
            s.ty,
            crate::discovery::ServiceType::VirtualObject | crate::discovery::ServiceType::Workflow
        )
    });
    if needs_key && target.object_key.is_empty() {
        return fail_closed(
            engine,
            &id,
            format!(
                "target {}/{} requires a non-empty object key",
                target.service, target.handler
            ),
            false,
            now_ms,
        )
        .await;
    }
    if kind == InvocationKind::WorkflowRun && row.singleton_mode.is_some() {
        return fail_closed(
            engine,
            &id,
            format!(
                "WorkflowRun target {}/{} cannot use singletonMode",
                target.service, target.handler
            ),
            false,
            now_ms,
        )
        .await;
    }

    let (avail_tokens, new_refill_ms) = if row.rate_per_sec > 0 {
        let r = refill_tokens(
            head.tokens_milli,
            head.last_refill_ms,
            now_ms,
            row.rate_per_sec,
            row.burst,
        );
        if r.0 < 1_000 {
            let next_due = next_refill_due_ms(
                head.tokens_milli,
                head.last_refill_ms,
                now_ms,
                row.rate_per_sec,
                row.burst,
                1_000,
            );
            engine.queue_set_due(&id, old_due, next_due, &head).await?;
            return Ok(QueueFireOutcome::DeferredDb);
        }
        r
    } else {
        (u64::MAX, now_ms)
    };

    let from_seq = entry.last_seq;
    let to_seq = from_seq.saturating_add(1);
    let retired_bytes = entry.encoded_bytes;
    head.active_debounce_keys = head.active_debounce_keys.saturating_sub(1);
    head.backlog_bytes = head.backlog_bytes.saturating_sub(entry.encoded_bytes);
    if head.is_empty() {
        head.backlog_bytes = 0;
    }

    let singleton_kh = if row.scope.is_some() && row.singleton_mode.is_some() {
        Some(key_hash)
    } else {
        None
    };
    let mut cancel_inv = None;
    if let (Some(mode), Some(kh)) = (row.singleton_mode, singleton_kh) {
        if let Some(existing_inv) = engine
            .queue_singleton_live(&id, head.queue_epoch, &kh)
            .await?
        {
            match mode {
                SingletonMode::Skip => {
                    let skip_due =
                        compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
                    engine
                        .queue_commit_attached(QueueFeedCommit {
                            queue_id: id,
                            old_due,
                            new_due: skip_due,
                            head,
                            retired_chunks: vec![],
                            fired_debounce: Some((due_ms, key_hash)),
                            in_flight_inv: None,
                            key_in_flight: None,
                            cancel_inv: None,
                        })
                        .await?;
                    crate::metrics::queues::singleton_skipped();
                    tracing::debug!(
                        queue = %row.name,
                        key = %target.object_key,
                        existing_invocation_id = %hex(&existing_inv),
                        "skipped debounced queue fire because singleton invocation is live"
                    );
                    return Ok(QueueFireOutcome::Fired {
                        tenant,
                        items: 0,
                        retired_bytes,
                        more_due_now: skip_due <= now_ms,
                    });
                }
                SingletonMode::Cancel => {
                    cancel_inv = Some(existing_inv);
                }
            }
        }
    }

    // A debounced fire always consumes 1 token regardless of `rateUnit` (RFC 0004 §4.1 step 5).
    if row.rate_per_sec > 0 {
        head.tokens_milli = avail_tokens.saturating_sub(1_000);
        head.last_refill_ms = new_refill_ms;
    }

    let dlq_origin = entry
        .item
        .headers
        .iter()
        .find(|(k, _)| k == cairn_engine::queue::HDR_DLQ_ORIGIN)
        .map(|(_, v)| v.clone());
    let mut user_headers: Vec<(String, String)> = entry
        .item
        .headers
        .iter()
        .filter(|(k, _)| !k.to_ascii_lowercase().starts_with("cairnflow-"))
        .cloned()
        .collect();
    user_headers.push((
        HDR_QUEUE_COALESCED.to_string(),
        entry.coalesced_count.to_string(),
    ));
    if let Some(origin) = dlq_origin {
        user_headers.push((cairn_engine::queue::HDR_DLQ_ORIGIN.to_string(), origin));
    } else if engine.queues_dlq() {
        if let Some(dlq) = &row.dead_letter_queue {
            user_headers.push((cairn_engine::queue::HDR_QUEUE_DLQ.to_string(), dlq.clone()));
        }
        if let Some(ft) = &row.on_failure {
            user_headers.push((
                cairn_engine::queue::HDR_QUEUE_ON_FAILURE.to_string(),
                cairn_engine::queue::format_failure_target(ft),
            ));
        }
    }
    if let Some(kh) = singleton_kh {
        user_headers.push((HDR_QUEUE_KEY_HASH.to_string(), format_key_hash(&kh)));
    }
    let seq_hdr = format_seq_header(from_seq, to_seq);
    let limit_key = row
        .limit_key
        .as_deref()
        .and_then(|k| LimitKey::parse(k).ok());
    let pk = cairn_store::partition_key_of(&id);
    let payload = entry.item.payload;

    cairn_store::failpoint!("turn::queue::before_fire", err);
    let is_path_a = row.scope.is_some() || target.object_key.is_empty();
    if is_path_a {
        let (run_id, idem_key) = if row.scope.is_some() {
            if kind == InvocationKind::WorkflowRun {
                let id = cairn_store::workflow_invocation_id(
                    pk,
                    &tenant,
                    scope.as_ref(),
                    &target.service,
                    &target.object_key,
                );
                (id, None)
            } else {
                let idem = fire_idempotency_key(&id, head.queue_epoch, from_seq, to_seq);
                let id = cairn_store::idempotent_invocation_id(
                    pk,
                    &tenant,
                    scope.as_ref(),
                    &target.service,
                    &target.handler,
                    &target.object_key,
                    &idem,
                );
                (id, Some(idem))
            }
        } else {
            (
                cairn_store::queue_run_id(&id, head.queue_epoch, from_seq),
                None,
            )
        };

        let mut create_head = head.clone();
        let in_flight_inv = if row.max_in_flight > 0 {
            create_head.in_flight = create_head.in_flight.saturating_add(1);
            Some(run_id)
        } else {
            None
        };
        let create_due = compute_due_after_fire(&row, &create_head, next_debounce_due_ms, now_ms);
        let create_commit = QueueFeedCommit {
            queue_id: id,
            old_due,
            new_due: create_due,
            head: create_head,
            retired_chunks: vec![],
            fired_debounce: Some((due_ms, key_hash)),
            in_flight_inv,
            key_in_flight: singleton_kh.map(|kh| (kh, run_id)),
            cancel_inv,
        };
        let origin =
            (row.max_in_flight > 0 || singleton_kh.is_some()).then_some((id, head.queue_epoch));

        let admitted = admit::admit(
            engine,
            ctx,
            admit::Source::Queue,
            admit::Request {
                id: run_id,
                target: &target,
                limit_key: limit_key.as_ref(),
                idempotency_key: idem_key.as_deref(),
                input: payload,
                log_level: None,
                schedule: None,
                queue_fire: Some(QueueStamp {
                    name: &row.name,
                    seq: &seq_hdr,
                    origin,
                    user_headers: &user_headers,
                    commit: Some(create_commit),
                }),
                tags: &[],
                sender: None,
                root_id: None,
            },
        )
        .await;

        use admit::Admission as A;
        return match admitted {
            Ok(A::Created { guard, held }) => {
                drop(guard);
                if let Some(old_inv) = cancel_inv {
                    ctx.drainer.nudge();
                    crate::metrics::queues::singleton_replaced();
                    tracing::debug!(
                        queue = %row.name,
                        key = %target.object_key,
                        replaced_invocation_id = %hex(&old_inv),
                        new_invocation_id = %hex(&run_id),
                        "replaced live debounced singleton invocation via outbox cancel"
                    );
                }
                if held.is_none() {
                    ctx.runner.queue(run_id);
                }
                cairn_store::failpoint!("turn::queue::after_fire", err);
                Ok(QueueFireOutcome::Fired {
                    tenant,
                    items: 1,
                    retired_bytes,
                    more_due_now: create_due <= now_ms,
                })
            }
            Ok(A::Attached { guard, .. }) => {
                drop(guard);
                let attached_due =
                    compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
                engine
                    .queue_commit_attached(QueueFeedCommit {
                        queue_id: id,
                        old_due,
                        new_due: attached_due,
                        head,
                        retired_chunks: vec![],
                        fired_debounce: Some((due_ms, key_hash)),
                        in_flight_inv: None,
                        key_in_flight: None,
                        cancel_inv: None,
                    })
                    .await?;
                cairn_store::failpoint!("turn::queue::after_fire", err);
                Ok(QueueFireOutcome::Fired {
                    tenant,
                    items: 1,
                    retired_bytes,
                    more_due_now: attached_due <= now_ms,
                })
            }
            Ok(A::Shed | A::NotYet(_) | A::Refused(_)) => Ok(QueueFireOutcome::HoldInRam),
            Ok(A::Rejected(msg)) | Err(ActorError::Rejected(msg)) => {
                fail_closed(engine, &id, msg, false, now_ms).await
            }
            Err(e) => Err(e),
            Ok(A::Answered(_) | A::Admitted) => {
                unreachable!("Source::Queue never receives Answered/Admitted")
            }
        };
    }

    // ── Path B (cross range): OutboxEntry::QueueFire (v9) + debounce delete ─
    head.fire_seq = head.fire_seq.wrapping_add(1);
    let new_due = compute_due_after_fire(&row, &head, next_debounce_due_ms, now_ms);
    let idem_key = if kind == InvocationKind::WorkflowRun {
        None
    } else {
        Some(fire_idempotency_key(
            &id,
            head.queue_epoch,
            from_seq,
            to_seq,
        ))
    };
    let fire = OutboundQueueFire {
        queue: id,
        fire_seq: head.fire_seq,
        name: row.name.clone(),
        seq: seq_hdr,
        tenant: row.tenant.clone(),
        scope: row.scope.clone(),
        service: row.service.clone(),
        handler: row.handler.clone(),
        object_key: target.object_key,
        parameter: payload,
        limit_key: row.limit_key.clone(),
        idempotency_key: idem_key,
        user_headers,
    };
    engine
        .queue_commit_remote_fire(
            QueueFeedCommit {
                queue_id: id,
                old_due,
                new_due,
                head,
                retired_chunks: vec![],
                fired_debounce: Some((due_ms, key_hash)),
                in_flight_inv: None,
                key_in_flight: None,
                cancel_inv: None,
            },
            fire,
        )
        .await?;
    ctx.drainer.nudge();
    cairn_store::failpoint!("turn::queue::after_fire", err);
    Ok(QueueFireOutcome::Fired {
        tenant,
        items: 1,
        retired_bytes,
        more_due_now: new_due <= now_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json_item(enqueued_ms: u64, key: &str, body: &str, headers: Vec<(&str, &str)>) -> ChunkItem {
        ChunkItem {
            enqueued_ms,
            is_json: true,
            object_key: key.into(),
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            payload: Bytes::from(body.to_string()),
        }
    }

    fn bin_item(enqueued_ms: u64, key: &str, raw: &[u8]) -> ChunkItem {
        ChunkItem {
            enqueued_ms,
            is_json: false,
            object_key: key.into(),
            headers: vec![],
            payload: Bytes::copy_from_slice(raw),
        }
    }

    #[test]
    fn batch_envelope_renders_json_and_base64_and_strips_reserved_headers() {
        let a = json_item(
            1_000,
            "user-1",
            r#"{"ok":true}"#,
            vec![("x-trace", "abc"), ("Cairnflow-Queue", "spoof")],
        );
        let b = bin_item(1_005, "", &[0x01, 0x02, 0xFF]);
        let (taken, bytes, capped) =
            render_batch_slice("orders", 10, &[(10, &a), (11, &b)], 64 * 1024);
        assert_eq!(taken, 2);
        assert!(!capped);

        let v: serde_json::Value = serde_json::from_slice(&bytes).expect("valid JSON");
        assert_eq!(v["queue"], "orders");
        assert_eq!(v["startSeq"], 10);
        assert_eq!(v["endSeq"], 12);
        let items = v["items"].as_array().expect("items array");
        assert_eq!(items.len(), 2);

        assert_eq!(items[0]["seq"], 10);
        assert_eq!(items[0]["enqueuedMs"], 1_000);
        assert_eq!(items[0]["key"], "user-1");
        assert_eq!(items[0]["encoding"], "json");
        assert_eq!(items[0]["body"]["ok"], true);
        assert_eq!(items[0]["headers"]["x-trace"], "abc");
        assert!(items[0]["headers"].get("Cairnflow-Queue").is_none());

        assert_eq!(items[1]["seq"], 11);
        assert!(items[1].get("key").is_none());
        assert_eq!(items[1]["encoding"], "base64");
        assert_eq!(items[1]["body"], "AQL/");
    }

    #[test]
    fn batch_envelope_respects_max_fire_bytes_and_always_takes_at_least_one() {
        let big = json_item(1_000, "", &format!(r#""{}""#, "a".repeat(200)), vec![]);
        let cands = vec![(0, &big), (1, &big), (2, &big)];

        // Tight budget that fits only 1 item still takes 1 and sets `capped_by_bytes`.
        let (taken1, bytes1, capped1) = render_batch_slice("q", 0, &cands, 350);
        assert_eq!(taken1, 1);
        assert!(capped1);
        let v1: serde_json::Value = serde_json::from_slice(&bytes1).unwrap();
        assert_eq!(v1["endSeq"], 1);

        // Budget that fits 2 items stops at 2 and stays strictly <= budget.
        let (taken2, bytes2, capped2) = render_batch_slice("q", 0, &cands, 650);
        assert_eq!(taken2, 2);
        assert!(capped2);
        assert!(bytes2.len() <= 650, "got {} > 650", bytes2.len());

        // Single-item size helper matches or upper-bounds actual 1-item envelope.
        let est = rendered_single_item_bytes("q", 10, &big);
        assert!(est >= bytes1.len());
    }
}
