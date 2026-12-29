// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Engine operations for durable ingestion queues (RFC 0001).
//!
//! Every operation is bounded (zero O(backlog) scans while holding the engine lock, D16)
//! and atomic within one SlateDB commit (INV-3).

use {
    super::*,
    crate::{
        outbox::{OutboundQueueDlq, OutboundQueueFire},
        queue::{
            coalesce_key_hash, next_refill_due_ms, refill_tokens, ChunkStorage, DebounceMeta,
            DebounceRow, QueueChunkRow, QueueHeadRow, QueueIdempRow, QueueRow, QueueRowError,
            RateUnit, SingletonMode, DEFAULT_IDEMP_TTL_MS, MAX_DEBOUNCE_KEYS_PER_QUEUE,
            MAX_INLINE_CHUNKS_PER_FIRE, MAX_SEGMENT_CHUNKS_PER_FIRE, UPLOAD_FRESHNESS_MS,
        },
    },
    cairn_store::keys as keyspace,
    std::collections::BTreeMap,
};

/// Mutable configuration submitted to [`Engine::queue_upsert`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueUpsert {
    pub name: String,
    pub tenant: Option<String>,
    pub scope: Option<String>,
    pub service: String,
    pub handler: String,
    pub default_key: String,
    pub limit_key: Option<String>,
    pub rate_per_sec: u32,
    pub burst: u32,
    pub rate_unit: RateUnit,
    pub batch_size: u32,
    pub batch_window_ms: u64,
    pub max_in_flight: u32,
    pub max_backlog_bytes: u64,
    /// `None` preserves the current pause state on update (and defaults to `false` on create).
    pub paused: Option<bool>,
    /// Opt-in physical dead-letter queue name in the same tenant/scope (RFC 0003).
    pub dead_letter_queue: Option<String>,
    /// Opt-in failure callback target (RFC 0003).
    pub on_failure: Option<crate::queue::FailureTarget>,
    /// Opt-in keyed trailing-edge debounce window in ms (`0` = off, RFC 0004).
    pub debounce_ms: u64,
    /// Optional anti-starvation ceiling in ms (`0` = auto, RFC 0004).
    pub debounce_max_wait_ms: u64,
    /// Opt-in keyed singleton execution policy (scoped queues only, RFC 0004).
    pub singleton_mode: Option<SingletonMode>,
}

/// Outcome of [`Engine::queue_upsert`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueueUpsertOutcome {
    Created(QueueRow, QueueHeadRow),
    Updated(QueueRow, QueueHeadRow),
    Unchanged(QueueRow, QueueHeadRow),
    Deleting,
    Disabled,
    DlqDisabled,
    CoalesceDisabled,
    TenantRefused(crate::TenantState),
}

/// Request to commit an encoded chunk (inline or already uploaded to S3) to a queue.
#[derive(Clone, Debug)]
pub struct AppendChunkRequest {
    pub expected_epoch: u64,
    pub count: u32,
    pub raw_bytes: u64,
    pub storage: ChunkStorage,
    /// Leader wall-clock ms when S3 chunk upload began (checked for `ChunkStorage::Segment`).
    pub upload_started_ms: u64,
    pub idempotency_hash: Option<[u8; 16]>,
    pub idempotency_ttl_ms: Option<u64>,
    pub match_seq: Option<u64>,
}

/// Outcome of [`Engine::queue_append_chunk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendChunkOutcome {
    Committed {
        start_seq: u64,
        end_seq: u64,
        tail_seq: u64,
    },
    Duplicate {
        start_seq: u64,
        end_seq: u64,
        tail_seq: u64,
    },
    Disabled,
    NotFound,
    Deleting,
    EpochMismatch {
        actual_epoch: u64,
    },
    TenantRefused(crate::TenantState),
    UploadStale,
    SeqMismatch {
        expected: u64,
        actual: u64,
    },
    BacklogBytesLimit {
        limit: u64,
    },
}

/// One validated message submitted to [`Engine::queue_enqueue_debounced`].
#[derive(Clone, Debug)]
pub struct DebouncedItem {
    pub key: String,
    pub event_ts_ms: Option<u64>,
    pub item: cairn_store::queue_chunk::ChunkItem,
}

/// Request to commit a batch of debounced messages to a queue with `debounce_ms > 0`.
#[derive(Clone, Debug)]
pub struct EnqueueDebouncedRequest {
    pub expected_epoch: u64,
    pub items: Vec<DebouncedItem>,
    pub idempotency_hash: Option<[u8; 16]>,
    pub idempotency_ttl_ms: Option<u64>,
    pub match_seq: Option<u64>,
}

/// Outcome of [`Engine::queue_enqueue_debounced`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnqueueDebouncedOutcome {
    Committed {
        start_seq: u64,
        end_seq: u64,
        tail_seq: u64,
        /// Exact signed delta applied to `head.backlog_bytes` for ingress usage tracking.
        net_bytes_delta: i64,
        /// Number of incoming messages coalesced into an existing or intra-batch key.
        coalesced_delta: u64,
    },
    Duplicate {
        start_seq: u64,
        end_seq: u64,
        tail_seq: u64,
    },
    Disabled,
    CoalesceDisabled,
    NotFound,
    Deleting,
    NotDebounced,
    EpochMismatch {
        actual_epoch: u64,
    },
    TenantRefused(crate::TenantState),
    SeqMismatch {
        expected: u64,
        actual: u64,
    },
    BacklogBytesLimit {
        limit: u64,
    },
    MaxKeysLimit {
        limit: u64,
    },
}

/// Outcome of operational debounce mutations (`queue_debounce_flush` / `queue_debounce_delete`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebounceOpOutcome {
    Disabled,
    QueueNotFound,
    Deleting,
    TenantRefused(crate::TenantState),
    KeyNotFound,
    Flushed { due_ms: u64 },
    Deleted { encoded_bytes: u64 },
}

/// Result of [`Engine::queue_plan_feed`].
#[derive(Clone, Debug)]
pub enum FeedPlan {
    Disabled,
    Absent,
    Deleting {
        old_due: u64,
        row: QueueRow,
        head: QueueHeadRow,
    },
    Paused {
        old_due: u64,
        head: QueueHeadRow,
    },
    Empty {
        old_due: u64,
        head: QueueHeadRow,
    },
    SaturatedInFlight {
        old_due: u64,
        row: QueueRow,
        head: QueueHeadRow,
    },
    NeedRefill {
        old_due: u64,
        head: QueueHeadRow,
        next_due_ms: u64,
    },
    DebounceWait {
        old_due: u64,
        head: QueueHeadRow,
        next_due_ms: u64,
    },
    DebounceReady {
        row: QueueRow,
        old_due: u64,
        head: QueueHeadRow,
        due_ms: u64,
        key_hash: [u8; 16],
        entry: DebounceRow,
        /// Deadline of the next pending debounce key (`u64::MAX` if none).
        next_debounce_due_ms: u64,
    },
    Ready {
        row: QueueRow,
        old_due: u64,
        head: QueueHeadRow,
        /// `(start_seq, row)` in ascending `start_seq` order starting at `cursor_chunk_start`.
        chunks: Vec<(u64, QueueChunkRow)>,
        /// Earliest pending debounce deadline (`u64::MAX` if none).
        next_debounce_due_ms: u64,
    },
}

/// Atomic state transition of a queue's head, retired chunks, fired debounce key, and optional
/// `QueueInFlight` / `QueueKeyInFlight` rows.
///
/// Staged either inside `Engine::create` (Path A, 1 commit), inside
/// [`Engine::queue_commit_remote_fire`] (Path B, 1 commit with `OutboxEntry::QueueFire`), or
/// inside [`Engine::queue_commit_attached`] (Path A when `admit` returns `Admission::Attached`
/// or `SingletonMode::Skip` drops a duplicate fire).
#[derive(Clone, Debug)]
pub struct QueueFeedCommit {
    pub queue_id: InvocationId,
    pub old_due: u64,
    pub new_due: u64,
    pub head: QueueHeadRow,
    /// `(start_seq, Option<chunk_gen>)` for every chunk completely drained (`end_seq <= cursor_seq`).
    pub retired_chunks: Vec<(u64, Option<u64>)>,
    /// When `Some((due_ms, key_hash))`, deletes the fired key from `Table::QueueDebounce` and
    /// `Table::QueueDebounceDue` in the same commit.
    pub fired_debounce: Option<(u64, [u8; 16])>,
    /// When `Some(inv_id)`, writes `Table::QueueInFlight(queue_id, head.queue_epoch, inv_id)`.
    pub in_flight_inv: Option<InvocationId>,
    /// When `Some((key_hash, inv_id))`, writes `Table::QueueKeyInFlight(queue_id, epoch, key_hash)`.
    pub key_in_flight: Option<([u8; 16], InvocationId)>,
    /// When `Some(old_inv)` (Path A `SingletonMode::Cancel`), stages `OutboxEntry::Cancel`
    /// targeting `old_inv` in the same atomic commit as `Engine::create` (RFC 0004 §4.2).
    pub cancel_inv: Option<InvocationId>,
}

/// Result of [`Engine::queue_delete_step`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteStepOutcome {
    /// Queue does not exist (already deleted).
    NotFound,
    /// More rows remain; `Index::QueueDue` stays armed for the next bounded step.
    More { deleted_rows: usize },
    /// Queue and all its rows have been completely removed.
    Finished { deleted_rows: usize },
}

/// Result of [`Engine::queue_mark_deleting`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarkDeletingOutcome {
    NotFound,
    /// Transitioned `deleting: false -> true`; carries `backlog_bytes` so ingress can
    /// decrement its soft tenant usage delta exactly once.
    NewlyMarked {
        backlog_bytes: u64,
    },
    /// Queue was already marked `deleting == true`.
    AlreadyDeleting,
}

/// Result of [`Engine::queue_advance_past_chunk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdvanceChunkOutcome {
    NotFound,
    Deleting,
    TenantRefused(crate::TenantState),
    ChunkNotFound,
    ChunkMismatch {
        cursor_chunk_start: Option<u64>,
    },
    /// Either dry-run preview (`applied == false`) or applied skip (`applied == true`).
    Planned {
        applied: bool,
        start_seq: u64,
        end_seq: u64,
        count: u32,
        next_cursor_chunk_start: Option<u64>,
    },
}

/// Result of [`Engine::queue_pause`] / [`Engine::queue_resume`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueueToggleOutcome {
    Disabled,
    NotFound,
    Deleting,
    TenantRefused(crate::TenantState),
    Updated(Box<QueueRow>, QueueHeadRow),
}

impl<S: RangeStore> Engine<S> {
    /// First half of [`cairn_store::proof::DeleteProof::queue_chunk_unreferenced`]: checks
    /// a bounded candidate batch of `chunk_gen` values via O(1) point GETs on
    /// `Table::QueueChunkRefs`. No network I/O outside the Db.
    pub async fn queue_chunks_referenced(
        &self,
        tenant: &str,
        queue_id: InvocationId,
        queue_epoch: u64,
        candidates: &[u64],
    ) -> Result<std::result::Result<cairn_store::proof::QueueChunksChecked, String>> {
        Ok(cairn_store::proof::queue_chunks_referenced(
            &self.writer,
            &self.cluster,
            tenant,
            queue_id,
            queue_epoch,
            candidates,
        )
        .await?)
    }

    /// Reads queue definition row `id` (`Table::Queues`).
    pub async fn queue(&self, id: &InvocationId) -> Result<Option<QueueRow>> {
        let Some(raw) = self.writer.queue(id).await? else {
            return Ok(None);
        };
        Ok(Some(decode_queue_row(&raw)?))
    }

    /// Reads queue head row `id` (`Table::QueueHead`): `(next_due_ms, head)`.
    pub async fn queue_head(&self, id: &InvocationId) -> Result<Option<(u64, QueueHeadRow)>> {
        let Some((due, raw)) = self.writer.queue_head(id).await? else {
            return Ok(None);
        };
        Ok(Some((due, decode_head_row(&raw)?)))
    }

    /// Reads both `Table::Queues` and `Table::QueueHead` for `id`.
    pub async fn queue_with_head(
        &self,
        id: &InvocationId,
    ) -> Result<Option<(QueueRow, u64, QueueHeadRow)>> {
        let Some(row) = self.queue(id).await? else {
            return Ok(None);
        };
        let Some((due, head)) = self.queue_head(id).await? else {
            return Err(EngineError::Store(StoreError::Corrupt(format!(
                "queue {} missing QueueHead row",
                cairn_store::id_hex(id)
            ))));
        };
        Ok(Some((row, due, head)))
    }

    /// Point-GET on `Table::QueueIdempotency` (used for ingress pre-check before uploading).
    pub async fn queue_idempotency(
        &self,
        id: &InvocationId,
        epoch: u64,
        key_hash: &[u8; 16],
    ) -> Result<Option<QueueIdempRow>> {
        let Some(raw) = self.writer.queue_idempotency(id, epoch, key_hash).await? else {
            return Ok(None);
        };
        Ok(Some(decode_idemp_row(&raw)?))
    }

    /// Point-GET on `Table::QueueChunks` at `(id, epoch, start_seq)`.
    pub async fn queue_chunk(
        &self,
        id: &InvocationId,
        epoch: u64,
        start_seq: u64,
    ) -> Result<Option<QueueChunkRow>> {
        let Some(raw) = self.writer.queue_chunk(id, epoch, start_seq).await? else {
            return Ok(None);
        };
        Ok(Some(decode_chunk_row(&raw)?))
    }

    /// Bounded 1-key scan returning the `start_seq` of the next chunk strictly after `after_seq`.
    pub async fn next_queue_chunk_start(
        &self,
        id: &InvocationId,
        epoch: u64,
        after_start_seq: u64,
    ) -> Result<Option<u64>> {
        Ok(self
            .writer
            .next_queue_chunk(id, epoch, after_start_seq)
            .await?
            .map(|(s, _)| s))
    }

    /// Creates or updates a durable ingestion queue (`PUT [/scope/{s}]/queues/{name}`).
    pub async fn queue_upsert(
        &mut self,
        id: InvocationId,
        spec: QueueUpsert,
        now_ms: u64,
    ) -> Result<QueueUpsertOutcome> {
        if !self.queues {
            return Ok(QueueUpsertOutcome::Disabled);
        }
        if !self.queues_dlq && (spec.dead_letter_queue.is_some() || spec.on_failure.is_some()) {
            return Ok(QueueUpsertOutcome::DlqDisabled);
        }
        if !self.queues_coalesce
            && (spec.debounce_ms > 0
                || spec.debounce_max_wait_ms > 0
                || spec.singleton_mode.is_some())
        {
            return Ok(QueueUpsertOutcome::CoalesceDisabled);
        }
        let tenant = spec
            .tenant
            .as_deref()
            .and_then(|t| cairn_store::TenantId::new(t).ok())
            .unwrap_or_default();
        let state = self.tenant_state(&tenant);
        let existing = self.queue_with_head(&id).await?;
        match existing {
            Some((row, _, _)) if row.deleting => Ok(QueueUpsertOutcome::Deleting),
            Some((mut row, old_due, mut head)) => {
                // Suspended/deleting/purged tenants cannot mutate existing queues; limited
                // tenants may still update/pause an existing queue to shed load.
                if state.refuses_turns() {
                    return Ok(QueueUpsertOutcome::TenantRefused(state));
                }
                let next_paused = spec.paused.unwrap_or(row.paused);
                let mut next = QueueRow {
                    name: row.name.clone(),
                    tenant: row.tenant.clone(),
                    scope: row.scope.clone(),
                    queue_epoch: row.queue_epoch,
                    service: spec.service,
                    handler: spec.handler,
                    default_key: spec.default_key,
                    limit_key: spec.limit_key,
                    rate_per_sec: spec.rate_per_sec,
                    burst: spec.burst.max(1),
                    rate_unit: spec.rate_unit,
                    batch_size: spec.batch_size.clamp(1, crate::queue::MAX_BATCH_SIZE),
                    batch_window_ms: spec.batch_window_ms,
                    max_in_flight: spec.max_in_flight,
                    max_backlog_bytes: spec.max_backlog_bytes,
                    paused: next_paused,
                    deleting: false,
                    last_error: if spec.paused == Some(false) && row.paused {
                        None
                    } else {
                        row.last_error.clone()
                    },
                    hash: [0u8; 16],
                    created_ms: row.created_ms,
                    updated_ms: now_ms,
                    dead_letter_queue: spec.dead_letter_queue,
                    on_failure: spec.on_failure,
                    debounce_ms: spec.debounce_ms,
                    debounce_max_wait_ms: spec.debounce_max_wait_ms,
                    singleton_mode: spec.singleton_mode,
                };
                next.hash = next.config_hash();
                if next.hash == row.hash && next.last_error == row.last_error {
                    return Ok(QueueUpsertOutcome::Unchanged(row, head));
                }
                row = next;
                let cap_milli = (row.burst.max(1) as u64).saturating_mul(1_000);
                if row.rate_per_sec > 0 {
                    head.tokens_milli = head.tokens_milli.min(cap_milli);
                }
                let earliest_deb = self.queue_earliest_debounce_due(&id, &head).await?;
                let new_due = compute_due_after_config(&row, &head, old_due, earliest_deb, now_ms);
                let mut muts = Mutations::new();
                self.take_audit_for(&id, &mut muts);
                muts.put_queue(&id, &row.encode()).put_queue_head(
                    &id,
                    Some(old_due),
                    new_due,
                    &head.encode(),
                );
                self.writer.commit(muts).await?;
                if new_due != u64::MAX {
                    self.queue_wake.offer(new_due);
                }
                Ok(QueueUpsertOutcome::Updated(row, head))
            }
            None => {
                if state.refuses_new_work() {
                    return Ok(QueueUpsertOutcome::TenantRefused(state));
                }
                let epoch = fresh_nonzero_epoch();
                let burst = spec.burst.max(1);
                let mut row = QueueRow {
                    name: spec.name,
                    tenant: spec.tenant,
                    scope: spec.scope,
                    queue_epoch: epoch,
                    service: spec.service,
                    handler: spec.handler,
                    default_key: spec.default_key,
                    limit_key: spec.limit_key,
                    rate_per_sec: spec.rate_per_sec,
                    burst,
                    rate_unit: spec.rate_unit,
                    batch_size: spec.batch_size.clamp(1, crate::queue::MAX_BATCH_SIZE),
                    batch_window_ms: spec.batch_window_ms,
                    max_in_flight: spec.max_in_flight,
                    max_backlog_bytes: spec.max_backlog_bytes,
                    paused: spec.paused.unwrap_or(false),
                    deleting: false,
                    last_error: None,
                    hash: [0u8; 16],
                    created_ms: now_ms,
                    updated_ms: now_ms,
                    dead_letter_queue: spec.dead_letter_queue,
                    on_failure: spec.on_failure,
                    debounce_ms: spec.debounce_ms,
                    debounce_max_wait_ms: spec.debounce_max_wait_ms,
                    singleton_mode: spec.singleton_mode,
                };
                row.hash = row.config_hash();
                let head = QueueHeadRow {
                    queue_epoch: epoch,
                    tail_seq: 0,
                    cursor_seq: 0,
                    cursor_chunk_start: None,
                    tokens_milli: (burst as u64).saturating_mul(1_000),
                    last_refill_ms: now_ms,
                    // Seed fire_seq from queue_epoch so delete+recreate never collides on
                    // cross-range Table::Inbound dedup key (queue_id, fire_seq).
                    fire_seq: epoch as u32,
                    in_flight: 0,
                    backlog_bytes: 0,
                    chunk_count: 0,
                    chunk_backlog: 0,
                    active_debounce_keys: 0,
                };
                let mut muts = Mutations::new();
                self.take_audit_for(&id, &mut muts);
                muts.put_queue(&id, &row.encode()).put_queue_head(
                    &id,
                    None,
                    u64::MAX,
                    &head.encode(),
                );
                self.writer.commit(muts).await?;
                Ok(QueueUpsertOutcome::Created(row, head))
            }
        }
    }

    /// Commits one chunk (inline or already PUT to S3) atomically into `id`.
    pub async fn queue_append_chunk(
        &mut self,
        id: InvocationId,
        req: AppendChunkRequest,
        now_ms: u64,
    ) -> Result<AppendChunkOutcome> {
        if !self.queues {
            return Ok(AppendChunkOutcome::Disabled);
        }
        let Some((row, old_due, mut head)) = self.queue_with_head(&id).await? else {
            return Ok(AppendChunkOutcome::NotFound);
        };
        if row.deleting {
            return Ok(AppendChunkOutcome::Deleting);
        }
        if head.queue_epoch != req.expected_epoch {
            return Ok(AppendChunkOutcome::EpochMismatch {
                actual_epoch: head.queue_epoch,
            });
        }
        // Tenant state check (`limited` / `suspended` / `deleting` / `purged` refuse enqueue;
        // `max-live=` does NOT block enqueue because queued items are not live invocations).
        let tenant = row.tenant_id();
        let state = self.tenant_state(&tenant);
        if state.refuses_new_work() {
            return Ok(AppendChunkOutcome::TenantRefused(state));
        }

        // Authoritative idempotency check inside the engine lock.
        let mut expired_idem_ts: Option<u64> = None;
        if let Some(hash) = &req.idempotency_hash {
            if let Some(existing) = self.queue_idempotency(&id, head.queue_epoch, hash).await? {
                if existing.expires_at_ms > now_ms {
                    return Ok(AppendChunkOutcome::Duplicate {
                        start_seq: existing.start_seq,
                        end_seq: existing.end_seq,
                        tail_seq: head.tail_seq,
                    });
                }
                expired_idem_ts = Some(existing.expires_at_ms);
            }
        }

        // Orphan-sweep freshness guard (prevents sweep-vs-commit race for segment uploads).
        if matches!(req.storage, ChunkStorage::Segment { .. })
            && now_ms.saturating_sub(req.upload_started_ms) >= UPLOAD_FRESHNESS_MS
        {
            return Ok(AppendChunkOutcome::UploadStale);
        }

        if let Some(expected) = req.match_seq {
            if expected != head.tail_seq {
                return Ok(AppendChunkOutcome::SeqMismatch {
                    expected,
                    actual: head.tail_seq,
                });
            }
        }
        let effective_cap = match (
            row.max_backlog_bytes,
            self.tenant_limits.of(&tenant).max_queue_bytes,
        ) {
            (0, Some(t)) => t,
            (q, Some(t)) => q.min(t),
            (q, None) => q,
        };
        if effective_cap > 0 && head.backlog_bytes.saturating_add(req.raw_bytes) > effective_cap {
            return Ok(AppendChunkOutcome::BacklogBytesLimit {
                limit: effective_cap,
            });
        }

        let start_seq = head.tail_seq;
        let end_seq = start_seq.saturating_add(req.count as u64);
        let chunk_row = QueueChunkRow {
            count: req.count,
            committed_ms: now_ms,
            raw_bytes: req.raw_bytes,
            storage: req.storage.clone(),
        };

        head.tail_seq = end_seq;
        head.backlog_bytes = head.backlog_bytes.saturating_add(req.raw_bytes);
        head.chunk_count = head.chunk_count.saturating_add(1);
        head.chunk_backlog = head.chunk_backlog.saturating_add(req.count as u64);
        if head.cursor_chunk_start.is_none() {
            head.cursor_chunk_start = Some(start_seq);
            head.cursor_seq = start_seq;
        }

        // Arm Index::QueueDue without stalling full batches or waking paused/saturated queues.
        let new_due = if !row.paused
            && !row.deleting
            && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight)
        {
            if head.chunk_backlog >= row.batch_size as u64 {
                let earliest = next_refill_due_ms(
                    head.tokens_milli,
                    head.last_refill_ms,
                    now_ms,
                    row.rate_per_sec,
                    row.burst,
                    1_000,
                );
                old_due.min(earliest)
            } else if old_due == u64::MAX {
                now_ms.saturating_add(row.batch_window_ms)
            } else {
                old_due
            }
        } else {
            old_due
        };

        let mut muts = Mutations::new();
        muts.put_queue_chunk(&id, head.queue_epoch, start_seq, &chunk_row.encode());
        if let ChunkStorage::Segment { chunk_gen, .. } = req.storage {
            muts.put_queue_chunk_ref(&id, head.queue_epoch, chunk_gen, start_seq);
        }
        if let Some(hash) = &req.idempotency_hash {
            if let Some(old_exp) = expired_idem_ts {
                muts.delete_queue_idemp_expiry(&id, head.queue_epoch, old_exp, hash);
            }
            let ttl = req.idempotency_ttl_ms.unwrap_or(DEFAULT_IDEMP_TTL_MS);
            let idem = QueueIdempRow {
                start_seq,
                end_seq,
                expires_at_ms: now_ms.saturating_add(ttl),
            };
            muts.put_queue_idempotency(&id, head.queue_epoch, hash, &idem.encode())
                .put_queue_idemp_expiry(&id, head.queue_epoch, idem.expires_at_ms, hash);
        }
        muts.put_queue_head(&id, Some(old_due), new_due, &head.encode());
        // Payload-based billing units for new chunk commit (counted only once durable).
        let units = cairn_store::units::of_payload(req.raw_bytes as usize);
        muts.meter_units(tenant.as_str(), units);

        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.offer(new_due);
        }
        Ok(AppendChunkOutcome::Committed {
            start_seq,
            end_seq,
            tail_seq: head.tail_seq,
        })
    }

    /// Commits a batch of keyed debounced messages into `Table::QueueDebounce` /
    /// `Table::QueueDebounceDue` in one atomic commit (RFC 0004 §4.1).
    pub async fn queue_enqueue_debounced(
        &mut self,
        id: InvocationId,
        req: EnqueueDebouncedRequest,
        now_ms: u64,
    ) -> Result<EnqueueDebouncedOutcome> {
        if !self.queues {
            return Ok(EnqueueDebouncedOutcome::Disabled);
        }
        if !self.queues_coalesce {
            return Ok(EnqueueDebouncedOutcome::CoalesceDisabled);
        }
        let Some((row, old_due, mut head)) = self.queue_with_head(&id).await? else {
            return Ok(EnqueueDebouncedOutcome::NotFound);
        };
        if row.deleting {
            return Ok(EnqueueDebouncedOutcome::Deleting);
        }
        if head.queue_epoch != req.expected_epoch {
            return Ok(EnqueueDebouncedOutcome::EpochMismatch {
                actual_epoch: head.queue_epoch,
            });
        }
        if row.debounce_ms == 0 {
            return Ok(EnqueueDebouncedOutcome::NotDebounced);
        }
        let tenant = row.tenant_id();
        let state = self.tenant_state(&tenant);
        if state.refuses_new_work() {
            return Ok(EnqueueDebouncedOutcome::TenantRefused(state));
        }

        // Authoritative request-level idempotency check inside the engine lock.
        let mut expired_idem_ts: Option<u64> = None;
        if let Some(hash) = &req.idempotency_hash {
            if let Some(existing) = self.queue_idempotency(&id, head.queue_epoch, hash).await? {
                if existing.expires_at_ms > now_ms {
                    return Ok(EnqueueDebouncedOutcome::Duplicate {
                        start_seq: existing.start_seq,
                        end_seq: existing.end_seq,
                        tail_seq: head.tail_seq,
                    });
                }
                expired_idem_ts = Some(existing.expires_at_ms);
            }
        }

        if let Some(expected) = req.match_seq {
            if expected != head.tail_seq {
                return Ok(EnqueueDebouncedOutcome::SeqMismatch {
                    expected,
                    actual: head.tail_seq,
                });
            }
        }

        let start_seq = head.tail_seq;
        let end_seq = start_seq.saturating_add(req.items.len() as u64);

        // Pre-collapse duplicate keys within the same HTTP batch before touching SlateDB.
        struct Collapsed {
            item: cairn_store::queue_chunk::ChunkItem,
            encoded_bytes: u64,
            event_ts_ms: Option<u64>,
            last_seq: u64,
            batch_count: u64,
        }
        let mut collapsed: BTreeMap<[u8; 16], Collapsed> = BTreeMap::new();
        let mut total_incoming_bytes: u64 = 0;
        let mut intra_batch_coalesced: u64 = 0;
        for (idx, d) in req.items.into_iter().enumerate() {
            let item_seq = start_seq.saturating_add(idx as u64);
            let encoded_bytes = cairn_store::queue_chunk::item_encoded_bytes(&d.item);
            total_incoming_bytes = total_incoming_bytes.saturating_add(encoded_bytes);
            let kh = coalesce_key_hash(&d.key);
            match collapsed.get_mut(&kh) {
                Some(entry) => {
                    entry.batch_count = entry.batch_count.saturating_add(1);
                    intra_batch_coalesced = intra_batch_coalesced.saturating_add(1);
                    let stale = matches!(
                        (entry.event_ts_ms, d.event_ts_ms),
                        (Some(prev_ts), Some(in_ts)) if in_ts < prev_ts
                    );
                    if !stale {
                        entry.item = d.item;
                        entry.encoded_bytes = encoded_bytes;
                        entry.event_ts_ms = d.event_ts_ms;
                        entry.last_seq = item_seq;
                    }
                }
                None => {
                    collapsed.insert(
                        kh,
                        Collapsed {
                            item: d.item,
                            encoded_bytes,
                            event_ts_ms: d.event_ts_ms,
                            last_seq: item_seq,
                            batch_count: 1,
                        },
                    );
                }
            }
        }

        let effective_cap = match (
            row.max_backlog_bytes,
            self.tenant_limits.of(&tenant).max_queue_bytes,
        ) {
            (0, Some(t)) => t,
            (q, Some(t)) => q.min(t),
            (q, None) => q,
        };
        let epoch = head.queue_epoch;
        let effective_max_wait = row.effective_debounce_max_wait_ms();
        let mut next_backlog_bytes = head.backlog_bytes;
        let mut next_active_keys = head.active_debounce_keys;
        let mut net_bytes_delta: i64 = 0;
        let mut coalesced_delta: u64 = intra_batch_coalesced;
        let mut min_new_due: u64 = u64::MAX;
        let mut muts = Mutations::new();

        for (kh, entry) in collapsed {
            if let Some(raw) = self.writer.queue_debounce_get(&id, epoch, &kh).await? {
                let old = decode_debounce_row(&raw)?;
                coalesced_delta = coalesced_delta.saturating_add(1);
                let stale = matches!(
                    (old.event_ts_ms, entry.event_ts_ms),
                    (Some(old_ts), Some(in_ts)) if in_ts < old_ts
                );
                let updated = if stale {
                    DebounceRow {
                        coalesced_count: old.coalesced_count.saturating_add(entry.batch_count),
                        ..old
                    }
                } else {
                    let max_due = old.first_seen_ms.saturating_add(effective_max_wait);
                    let new_due_ms = now_ms
                        .saturating_add(row.debounce_ms)
                        .min(max_due)
                        .max(now_ms);
                    let delta = (entry.encoded_bytes as i64) - (old.encoded_bytes as i64);
                    let candidate = if delta >= 0 {
                        let c = next_backlog_bytes.saturating_add(delta as u64);
                        if effective_cap > 0 && c > effective_cap {
                            return Ok(EnqueueDebouncedOutcome::BacklogBytesLimit {
                                limit: effective_cap,
                            });
                        }
                        c
                    } else {
                        next_backlog_bytes.saturating_sub((-delta) as u64)
                    };
                    next_backlog_bytes = candidate;
                    net_bytes_delta = net_bytes_delta.saturating_add(delta);
                    if new_due_ms != old.due_ms {
                        muts.delete_queue_debounce_due(&id, epoch, old.due_ms, &kh)
                            .put_queue_debounce_due(&id, epoch, new_due_ms, &kh);
                    }
                    min_new_due = min_new_due.min(new_due_ms);
                    DebounceRow {
                        first_seen_ms: old.first_seen_ms,
                        due_ms: new_due_ms,
                        coalesced_count: old.coalesced_count.saturating_add(entry.batch_count),
                        last_seq: entry.last_seq,
                        encoded_bytes: entry.encoded_bytes,
                        event_ts_ms: entry.event_ts_ms,
                        item: entry.item,
                    }
                };
                let encoded = encode_debounce_row(&updated)?;
                muts.put_queue_debounce(&id, epoch, &kh, &encoded);
            } else {
                if next_active_keys >= MAX_DEBOUNCE_KEYS_PER_QUEUE {
                    return Ok(EnqueueDebouncedOutcome::MaxKeysLimit {
                        limit: MAX_DEBOUNCE_KEYS_PER_QUEUE,
                    });
                }
                let candidate = next_backlog_bytes.saturating_add(entry.encoded_bytes);
                if effective_cap > 0 && candidate > effective_cap {
                    return Ok(EnqueueDebouncedOutcome::BacklogBytesLimit {
                        limit: effective_cap,
                    });
                }
                next_active_keys = next_active_keys.saturating_add(1);
                next_backlog_bytes = candidate;
                net_bytes_delta = net_bytes_delta.saturating_add(entry.encoded_bytes as i64);
                let new_due_ms = now_ms.saturating_add(row.debounce_ms);
                min_new_due = min_new_due.min(new_due_ms);
                let deb = DebounceRow {
                    first_seen_ms: now_ms,
                    due_ms: new_due_ms,
                    coalesced_count: entry.batch_count,
                    last_seq: entry.last_seq,
                    encoded_bytes: entry.encoded_bytes,
                    event_ts_ms: entry.event_ts_ms,
                    item: entry.item,
                };
                let encoded = encode_debounce_row(&deb)?;
                muts.put_queue_debounce(&id, epoch, &kh, &encoded)
                    .put_queue_debounce_due(&id, epoch, new_due_ms, &kh);
            }
        }

        head.tail_seq = end_seq;
        head.backlog_bytes = next_backlog_bytes;
        head.active_debounce_keys = next_active_keys;

        // O(1) due-time update on enqueue (RFC 0004 §4.1 step 8).
        let new_due = if !row.paused
            && !row.deleting
            && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight)
            && min_new_due != u64::MAX
        {
            old_due.min(min_new_due)
        } else {
            old_due
        };

        if let Some(hash) = &req.idempotency_hash {
            if let Some(old_exp) = expired_idem_ts {
                muts.delete_queue_idemp_expiry(&id, epoch, old_exp, hash);
            }
            let ttl = req.idempotency_ttl_ms.unwrap_or(DEFAULT_IDEMP_TTL_MS);
            let idem = QueueIdempRow {
                start_seq,
                end_seq,
                expires_at_ms: now_ms.saturating_add(ttl),
            };
            muts.put_queue_idempotency(&id, epoch, hash, &idem.encode())
                .put_queue_idemp_expiry(&id, epoch, idem.expires_at_ms, hash);
        }
        muts.put_queue_head(&id, Some(old_due), new_due, &head.encode());
        let units = cairn_store::units::of_payload(total_incoming_bytes as usize);
        muts.meter_units(tenant.as_str(), units);

        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.offer(new_due);
        }
        Ok(EnqueueDebouncedOutcome::Committed {
            start_seq,
            end_seq,
            tail_seq: head.tail_seq,
            net_bytes_delta,
            coalesced_delta,
        })
    }

    /// Reads the queue's state and bounded active chunk / debounce metadata under the engine lock
    /// to plan one feed turn (chunk S3 GETs happen outside the engine lock via `&Released`).
    pub async fn queue_plan_feed(&self, id: &InvocationId, now_ms: u64) -> Result<FeedPlan> {
        if !self.queues {
            return Ok(FeedPlan::Disabled);
        }
        let Some((row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(FeedPlan::Absent);
        };
        if row.deleting {
            return Ok(FeedPlan::Deleting { old_due, row, head });
        }
        if row.paused {
            return Ok(FeedPlan::Paused { old_due, head });
        }
        if head.is_empty() {
            return Ok(FeedPlan::Empty { old_due, head });
        }
        if row.max_in_flight > 0 && head.in_flight >= row.max_in_flight {
            return Ok(FeedPlan::SaturatedInFlight { old_due, row, head });
        }

        // Check pending debounce keys (`limit = 2` so we learn `next_debounce_due_ms` without
        // reading back an uncommitted delete).
        let mut next_debounce_due_ms = u64::MAX;
        let mut due_debounce: Option<(u64, [u8; 16], u64)> = None;
        if head.active_debounce_keys > 0 {
            let due_rows = self
                .writer
                .queue_debounce_due_under(id, head.queue_epoch, 2)
                .await?;
            if let Some(&(due0, kh0)) = due_rows.first() {
                if due0 <= now_ms {
                    let next1 = due_rows.get(1).map_or(u64::MAX, |&(d, _)| d);
                    due_debounce = Some((due0, kh0, next1));
                } else {
                    next_debounce_due_ms = due0;
                }
            }
        }

        // If only future debounce keys exist and no chunks are queued, sleep straight to due0.
        if due_debounce.is_none() && (head.chunk_backlog == 0 || head.cursor_chunk_start.is_none())
        {
            return if next_debounce_due_ms != u64::MAX {
                Ok(FeedPlan::DebounceWait {
                    old_due,
                    head,
                    next_due_ms: next_debounce_due_ms,
                })
            } else {
                Ok(FeedPlan::Empty { old_due, head })
            };
        }

        if row.rate_per_sec > 0 {
            let (avail, _) = refill_tokens(
                head.tokens_milli,
                head.last_refill_ms,
                now_ms,
                row.rate_per_sec,
                row.burst,
            );
            if avail < 1_000 {
                let next_due_ms = next_refill_due_ms(
                    head.tokens_milli,
                    head.last_refill_ms,
                    now_ms,
                    row.rate_per_sec,
                    row.burst,
                    1_000,
                );
                return Ok(FeedPlan::NeedRefill {
                    old_due,
                    head,
                    next_due_ms,
                });
            }
        }

        // Fire a due debounce entry first (bounded 1-fire-per-call).
        if let Some((due_ms, key_hash, next_deb_after)) = due_debounce {
            let Some(raw) = self
                .writer
                .queue_debounce_get(id, head.queue_epoch, &key_hash)
                .await?
            else {
                return Err(EngineError::Store(StoreError::Corrupt(format!(
                    "queue {} missing debounce row for due key",
                    cairn_store::id_hex(id)
                ))));
            };
            let entry = decode_debounce_row(&raw)?;
            return Ok(FeedPlan::DebounceReady {
                row,
                old_due,
                head,
                due_ms,
                key_hash,
                entry,
                next_debounce_due_ms: next_deb_after,
            });
        }

        let Some(chunk_start) = head.cursor_chunk_start else {
            return Ok(FeedPlan::Empty { old_due, head });
        };

        let mut chunks = Vec::new();
        let Some(first_raw) = self
            .writer
            .queue_chunk(id, head.queue_epoch, chunk_start)
            .await?
        else {
            return Err(EngineError::Store(StoreError::Corrupt(format!(
                "queue {} missing active chunk row at start_seq {chunk_start}",
                cairn_store::id_hex(id)
            ))));
        };
        let first = decode_chunk_row(&first_raw)?;
        let first_end = chunk_start.saturating_add(first.count as u64);
        let mut prev_end = first_end;
        let mut avail_items = first_end.saturating_sub(head.cursor_seq);
        let mut inline_seen = usize::from(matches!(first.storage, ChunkStorage::Inline(_)));
        let mut segment_seen = usize::from(matches!(first.storage, ChunkStorage::Segment { .. }));
        chunks.push((chunk_start, first));

        if row.batch_size > 1 && avail_items < row.batch_size as u64 {
            if let Some(next_from) = chunk_start.checked_add(1) {
                let scan_cap = MAX_INLINE_CHUNKS_PER_FIRE;
                let more = self
                    .writer
                    .queue_chunks_from(id, head.queue_epoch, next_from, scan_cap)
                    .await?;
                for (s, raw) in more {
                    // Stop a multi-chunk batch at any sequence gap left by interleaved debounced
                    // enqueues (live `debounceMs` toggle); the next fire advances across the gap.
                    if s != prev_end {
                        break;
                    }
                    let c = decode_chunk_row(&raw)?;
                    match c.storage {
                        ChunkStorage::Inline(_) => {
                            if inline_seen >= MAX_INLINE_CHUNKS_PER_FIRE {
                                break;
                            }
                            inline_seen += 1;
                        }
                        ChunkStorage::Segment { .. } => {
                            if segment_seen >= MAX_SEGMENT_CHUNKS_PER_FIRE {
                                break;
                            }
                            segment_seen += 1;
                        }
                    }
                    prev_end = s.saturating_add(c.count as u64);
                    avail_items = avail_items.saturating_add(c.count as u64);
                    chunks.push((s, c));
                    if avail_items >= row.batch_size as u64 {
                        break;
                    }
                }
            }
        }

        Ok(FeedPlan::Ready {
            row,
            old_due,
            head,
            chunks,
            next_debounce_due_ms,
        })
    }

    /// Stages a [`QueueFeedCommit`] onto `muts` (shared by Path A `Engine::create`, Path A
    /// `Admission::Attached`, `SingletonMode::Skip`, and Path B `OutboxEntry::QueueFire`).
    pub(super) fn stage_queue_feed(&self, muts: &mut Mutations, commit: &QueueFeedCommit) {
        for &(start_seq, chunk_gen) in &commit.retired_chunks {
            muts.delete_queue_chunk(&commit.queue_id, commit.head.queue_epoch, start_seq);
            if let Some(gen) = chunk_gen {
                muts.delete_queue_chunk_ref(&commit.queue_id, commit.head.queue_epoch, gen);
            }
        }
        if let Some((due_ms, key_hash)) = commit.fired_debounce {
            muts.delete_queue_debounce(&commit.queue_id, commit.head.queue_epoch, &key_hash)
                .delete_queue_debounce_due(
                    &commit.queue_id,
                    commit.head.queue_epoch,
                    due_ms,
                    &key_hash,
                );
        }
        if let Some(inv) = &commit.in_flight_inv {
            muts.put_queue_in_flight(&commit.queue_id, commit.head.queue_epoch, inv);
        }
        if let Some((key_hash, inv)) = &commit.key_in_flight {
            muts.put_queue_key_in_flight(&commit.queue_id, commit.head.queue_epoch, key_hash, inv);
        }
        muts.put_queue_head(
            &commit.queue_id,
            Some(commit.old_due),
            commit.new_due,
            &commit.head.encode(),
        );
    }

    /// Commits a Path A `Admission::Attached` or `SingletonMode::Skip` advance (advances cursor
    /// or retires a debounced key without writing `Table::QueueInFlight`/`Table::QueueKeyInFlight`).
    pub async fn queue_commit_attached(&mut self, mut commit: QueueFeedCommit) -> Result<()> {
        commit.in_flight_inv = None;
        commit.key_in_flight = None;
        commit.cancel_inv = None;
        let new_due = commit.new_due;
        let mut muts = Mutations::new();
        self.stage_queue_feed(&mut muts, &commit);
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.offer(new_due);
        }
        Ok(())
    }

    /// Commits a Path B cross-range fire: writes `OutboxEntry::QueueFire` (v9) and advances
    /// `QueueHeadRow` / retires chunks / updates `Index::QueueDue` in **one** atomic commit.
    pub async fn queue_commit_remote_fire(
        &mut self,
        mut commit: QueueFeedCommit,
        fire: crate::outbox::OutboundQueueFire,
    ) -> Result<()> {
        commit.in_flight_inv = None;
        commit.key_in_flight = None;
        commit.cancel_inv = None;
        let new_due = commit.new_due;
        let key = (fire.queue, fire.fire_seq);
        let owner_pk = partition_key_of(&fire.queue);
        let mut muts = Mutations::new();
        self.stage_outbox(
            &mut muts,
            owner_pk,
            key,
            &OutboxEntry::QueueFire(Box::new(fire)).encode(),
        )
        .await?;
        self.stage_queue_feed(&mut muts, &commit);
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.offer(new_due);
        }
        Ok(())
    }

    /// Updates `Index::QueueDue` and `QueueHeadRow` without advancing `cursor_seq` (used for
    /// `NeedRefill`, `BatchWindowWait`, `Paused`/`Empty`/`SaturatedInFlight` deferrals).
    pub async fn queue_set_due(
        &mut self,
        id: &InvocationId,
        old_due: u64,
        new_due: u64,
        head: &QueueHeadRow,
    ) -> Result<()> {
        if old_due == new_due {
            return Ok(());
        }
        let mut muts = Mutations::new();
        muts.put_queue_head(id, Some(old_due), new_due, &head.encode());
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.offer(new_due);
        }
        Ok(())
    }

    /// Fail-closed pause on unrecoverable missing/corrupt chunk or permanent target rejection.
    pub async fn queue_pause_error(
        &mut self,
        id: &InvocationId,
        err: String,
        now_ms: u64,
    ) -> Result<bool> {
        let Some((mut row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(false);
        };
        if row.deleting {
            return Ok(false);
        }
        row.paused = true;
        row.last_error = Some(err);
        row.updated_ms = now_ms;
        row.hash = row.config_hash();
        let mut muts = Mutations::new();
        muts.put_queue(id, &row.encode()).put_queue_head(
            id,
            Some(old_due),
            u64::MAX,
            &head.encode(),
        );
        self.writer.commit(muts).await?;
        Ok(true)
    }

    /// Pauses feeding on `id` (`POST .../pause`). Enqueue continues absorbing bursts.
    pub async fn queue_pause(
        &mut self,
        id: &InvocationId,
        now_ms: u64,
    ) -> Result<QueueToggleOutcome> {
        if !self.queues {
            return Ok(QueueToggleOutcome::Disabled);
        }
        let Some((mut row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(QueueToggleOutcome::NotFound);
        };
        if row.deleting {
            return Ok(QueueToggleOutcome::Deleting);
        }
        row.paused = true;
        row.updated_ms = now_ms;
        row.hash = row.config_hash();
        let mut muts = Mutations::new();
        self.take_audit_for(id, &mut muts);
        muts.put_queue(id, &row.encode()).put_queue_head(
            id,
            Some(old_due),
            u64::MAX,
            &head.encode(),
        );
        self.writer.commit(muts).await?;
        Ok(QueueToggleOutcome::Updated(Box::new(row), head))
    }

    /// Resumes feeding on `id` (`POST .../resume`), clearing `last_error` and re-arming
    /// `Index::QueueDue` when eligible.
    pub async fn queue_resume(
        &mut self,
        id: &InvocationId,
        now_ms: u64,
    ) -> Result<QueueToggleOutcome> {
        if !self.queues {
            return Ok(QueueToggleOutcome::Disabled);
        }
        let Some((mut row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(QueueToggleOutcome::NotFound);
        };
        if row.deleting {
            return Ok(QueueToggleOutcome::Deleting);
        }
        let state = self.tenant_state(&row.tenant_id());
        if state.refuses_turns() {
            return Ok(QueueToggleOutcome::TenantRefused(state));
        }
        row.paused = false;
        row.last_error = None;
        row.updated_ms = now_ms;
        row.hash = row.config_hash();
        let earliest_deb = self.queue_earliest_debounce_due(id, &head).await?;
        let new_due = compute_due_after_config(&row, &head, old_due, earliest_deb, now_ms);
        let mut muts = Mutations::new();
        self.take_audit_for(id, &mut muts);
        muts.put_queue(id, &row.encode()).put_queue_head(
            id,
            Some(old_due),
            new_due,
            &head.encode(),
        );
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.wake_now();
        }
        Ok(QueueToggleOutcome::Updated(Box::new(row), head))
    }

    /// Marks `id` for crash-safe background deletion (`deleting = true`, `Index::QueueDue = now_ms`).
    pub async fn queue_mark_deleting(
        &mut self,
        id: &InvocationId,
        now_ms: u64,
    ) -> Result<MarkDeletingOutcome> {
        if !self.queues {
            return Ok(MarkDeletingOutcome::NotFound);
        }
        let Some((mut row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(MarkDeletingOutcome::NotFound);
        };
        if !row.deleting {
            let backlog_bytes = head.backlog_bytes;
            row.deleting = true;
            row.updated_ms = now_ms;
            let mut muts = Mutations::new();
            self.take_audit_for(id, &mut muts);
            muts.put_queue(id, &row.encode()).put_queue_head(
                id,
                Some(old_due),
                now_ms,
                &head.encode(),
            );
            self.writer.commit(muts).await?;
            self.queue_wake.wake_now();
            return Ok(MarkDeletingOutcome::NewlyMarked { backlog_bytes });
        } else if old_due == u64::MAX {
            // Re-arm defensively if due somehow became u64::MAX while deleting.
            let mut muts = Mutations::new();
            muts.put_queue_head(id, Some(old_due), now_ms, &head.encode());
            self.writer.commit(muts).await?;
            self.queue_wake.wake_now();
        }
        Ok(MarkDeletingOutcome::AlreadyDeleting)
    }

    /// Executes one bounded deletion chunk (at most `limit` row deletes across `QueueChunks`,
    /// `QueueChunkRefs`, `QueueIdempotency`, and `QueueInFlight`). Once all four tables are
    /// empty, removes `QueueHead`, `Queues`, and `Index::QueueDue` in one final commit.
    pub async fn queue_delete_step(
        &mut self,
        id: &InvocationId,
        limit: usize,
    ) -> Result<DeleteStepOutcome> {
        let Some((row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(DeleteStepOutcome::NotFound);
        };
        if !row.deleting {
            return Ok(DeleteStepOutcome::NotFound);
        }
        let epoch = head.queue_epoch;
        let cap = limit.max(1);
        let mut muts = Mutations::new();
        let mut deleted = 0usize;

        // 1. QueueChunks
        if deleted < cap {
            let chunk_keys = self
                .writer
                .rows_under(
                    &keyspace::queue_chunks_prefix(id, epoch),
                    true,
                    cap - deleted,
                )
                .await?;
            for (k, _) in chunk_keys {
                if let Some((_, _, start_seq)) = keyspace::parse_queue_chunk(&k) {
                    muts.delete_queue_chunk(id, epoch, start_seq);
                    deleted += 1;
                }
            }
        }
        // 2. QueueChunkRefs
        if deleted < cap {
            let ref_keys = self
                .writer
                .rows_under(
                    &keyspace::queue_chunk_refs_prefix(id, epoch),
                    true,
                    cap - deleted,
                )
                .await?;
            for (k, _) in ref_keys {
                if let Some((_, _, chunk_gen)) = keyspace::parse_queue_chunk_ref(&k) {
                    muts.delete_queue_chunk_ref(id, epoch, chunk_gen);
                    deleted += 1;
                }
            }
        }
        // 3. QueueIdempotency
        if deleted < cap {
            let idem_keys = self
                .writer
                .rows_under(
                    &keyspace::queue_idempotency_prefix(id, epoch),
                    true,
                    cap - deleted,
                )
                .await?;
            for (k, _) in idem_keys {
                if let Some((_, _, hash)) = keyspace::parse_queue_idempotency(&k) {
                    muts.delete_queue_idempotency(id, epoch, &hash);
                    deleted += 1;
                }
            }
        }
        // 3b. QueueIdempExpiry
        if deleted < cap {
            let exp_keys = self
                .writer
                .rows_under(
                    &keyspace::queue_idemp_expiry_prefix(id, epoch),
                    true,
                    cap - deleted,
                )
                .await?;
            for (k, _) in exp_keys {
                if let Some((_, _, exp_ms, hash)) = keyspace::parse_queue_idemp_expiry(&k) {
                    muts.delete_queue_idemp_expiry(id, epoch, exp_ms, &hash);
                    deleted += 1;
                }
            }
        }
        // 4. QueueInFlight
        if deleted < cap {
            let inflight = self
                .writer
                .queue_in_flight_under(id, epoch, cap - deleted)
                .await?;
            for inv in inflight {
                muts.delete_queue_in_flight(id, epoch, &inv);
                deleted += 1;
            }
        }
        // 5. QueueDebounce
        if deleted < cap {
            let deb = self
                .writer
                .queue_debounce_under(id, epoch, None, cap - deleted)
                .await?;
            for (kh, _) in deb {
                muts.delete_queue_debounce(id, epoch, &kh);
                deleted += 1;
            }
        }
        // 6. QueueDebounceDue
        if deleted < cap {
            let deb_due = self
                .writer
                .queue_debounce_due_under(id, epoch, cap - deleted)
                .await?;
            for (due_ms, kh) in deb_due {
                muts.delete_queue_debounce_due(id, epoch, due_ms, &kh);
                deleted += 1;
            }
        }
        // 7. QueueKeyInFlight
        if deleted < cap {
            let key_inflight = self
                .writer
                .queue_key_in_flight_under(id, epoch, cap - deleted)
                .await?;
            for (kh, _) in key_inflight {
                muts.delete_queue_key_in_flight(id, epoch, &kh);
                deleted += 1;
            }
        }

        if deleted == 0 {
            muts.remove_queue_head(id, old_due).delete_queue(id);
            self.writer.commit(muts).await?;
            return Ok(DeleteStepOutcome::Finished { deleted_rows: 0 });
        }
        self.writer.commit(muts).await?;
        Ok(DeleteStepOutcome::More {
            deleted_rows: deleted,
        })
    }

    /// Operator escape hatch for an unrecoverable missing/corrupt chunk (§10.4): skips past
    /// `past_start_seq` (must match `head.cursor_chunk_start`), deletes the dangling
    /// `QueueChunks` + `QueueChunkRefs` rows, updates `cursor_chunk_start`, clears
    /// `last_error`, and keeps `paused = true` until explicitly resumed.
    pub async fn queue_advance_past_chunk(
        &mut self,
        id: &InvocationId,
        past_start_seq: u64,
        apply: bool,
        now_ms: u64,
    ) -> Result<AdvanceChunkOutcome> {
        let Some((mut row, old_due, mut head)) = self.queue_with_head(id).await? else {
            return Ok(AdvanceChunkOutcome::NotFound);
        };
        if row.deleting {
            return Ok(AdvanceChunkOutcome::Deleting);
        }
        if apply {
            let state = self.tenant_state(&row.tenant_id());
            if state.refuses_turns() {
                return Ok(AdvanceChunkOutcome::TenantRefused(state));
            }
        }
        if head.cursor_chunk_start != Some(past_start_seq) {
            return Ok(AdvanceChunkOutcome::ChunkMismatch {
                cursor_chunk_start: head.cursor_chunk_start,
            });
        }
        let Some(chunk) = self
            .queue_chunk(id, head.queue_epoch, past_start_seq)
            .await?
        else {
            return Ok(AdvanceChunkOutcome::ChunkNotFound);
        };
        let end_seq = past_start_seq.saturating_add(chunk.count as u64);
        let next_chunk_start = self
            .next_queue_chunk_start(id, head.queue_epoch, past_start_seq)
            .await?;

        if !apply {
            return Ok(AdvanceChunkOutcome::Planned {
                applied: false,
                start_seq: past_start_seq,
                end_seq,
                count: chunk.count,
                next_cursor_chunk_start: next_chunk_start,
            });
        }

        let skipped = end_seq.saturating_sub(head.cursor_seq.max(past_start_seq));
        head.chunk_backlog = head.chunk_backlog.saturating_sub(skipped);
        head.cursor_chunk_start = next_chunk_start;
        head.cursor_seq = match next_chunk_start {
            Some(next_start) => head
                .cursor_seq
                .max(end_seq)
                .max(next_start)
                .min(head.tail_seq),
            None => head.tail_seq,
        };
        head.backlog_bytes = head.backlog_bytes.saturating_sub(chunk.raw_bytes);
        head.chunk_count = head.chunk_count.saturating_sub(1);
        row.paused = true;
        row.last_error = None;
        row.updated_ms = now_ms;
        row.hash = row.config_hash();

        let mut muts = Mutations::new();
        self.take_audit_for(id, &mut muts);
        muts.delete_queue_chunk(id, head.queue_epoch, past_start_seq);
        if let ChunkStorage::Segment { chunk_gen, .. } = chunk.storage {
            muts.delete_queue_chunk_ref(id, head.queue_epoch, chunk_gen);
        }
        muts.put_queue(id, &row.encode()).put_queue_head(
            id,
            Some(old_due),
            u64::MAX,
            &head.encode(),
        );
        self.writer.commit(muts).await?;
        Ok(AdvanceChunkOutcome::Planned {
            applied: true,
            start_seq: past_start_seq,
            end_seq,
            count: chunk.count,
            next_cursor_chunk_start: next_chunk_start,
        })
    }

    /// Bounded expiry-order scrub of expired `Table::QueueIdempotency` /
    /// `Table::QueueIdempExpiry` rows with `expires_at_ms <= now_ms`.
    /// Returns `(deleted_count, has_more)` where `has_more` indicates the scan hit `limit`.
    pub async fn queue_scrub_idempotency(
        &mut self,
        id: &InvocationId,
        epoch: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<(usize, bool)> {
        let rows = self
            .writer
            .queue_idemp_expired(id, epoch, now_ms, limit)
            .await?;
        if rows.is_empty() {
            return Ok((0, false));
        }
        let has_more = rows.len() == limit;
        let deleted = rows.len();
        let mut muts = Mutations::new();
        for (exp_ms, hash) in rows {
            muts.delete_queue_idemp_expiry(id, epoch, exp_ms, &hash)
                .delete_queue_idempotency(id, epoch, &hash);
        }
        self.writer.commit(muts).await?;
        Ok((deleted, has_more))
    }

    /// Bounded self-healing reconciliation for `Table::QueueInFlight` (§5.4.5): scans only
    /// this queue's prefix (bounded by `max_in_flight.max(64) + 64`), prunes any invocation
    /// already terminal or purged, reconciles `QueueHeadRow.in_flight`, and re-arms
    /// `Index::QueueDue` if unblocked. Returns the number of drifted rows/counts healed.
    pub async fn queue_reconcile_inflight(
        &mut self,
        id: &InvocationId,
        now_ms: u64,
    ) -> Result<u64> {
        let Some((row, old_due, mut head)) = self.queue_with_head(id).await? else {
            return Ok(0);
        };
        if row.deleting {
            return Ok(0);
        }
        let scan_cap = (row.max_in_flight as usize).saturating_add(256).max(256);
        let entries = self
            .writer
            .queue_in_flight_under(id, head.queue_epoch, scan_cap)
            .await?;
        // If the prefix exceeded scan_cap, do not overwrite in_flight with a truncated count;
        // still prune any stale rows found in this slice.
        let complete = entries.len() < scan_cap;
        let mut muts = Mutations::new();
        let mut stale = 0u64;
        let mut live = 0u32;
        for inv in entries {
            let is_live = self.status(&inv).await?.is_some_and(|s| !s.is_terminal());
            if is_live {
                live = live.saturating_add(1);
            } else {
                muts.delete_queue_in_flight(id, head.queue_epoch, &inv);
                stale = stale.saturating_add(1);
            }
        }
        let mut drift = stale;
        let mut changed_head = false;
        if complete && head.in_flight != live {
            drift = drift.saturating_add(head.in_flight.abs_diff(live) as u64);
            head.in_flight = live;
            changed_head = true;
        } else if !complete && stale > 0 {
            head.in_flight = head.in_flight.saturating_sub(stale as u32);
            changed_head = true;
        }
        if drift == 0 && !changed_head {
            return Ok(0);
        }
        let new_due = if old_due == u64::MAX
            && !row.paused
            && !row.deleting
            && !head.is_empty()
            && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight)
        {
            now_ms
        } else {
            old_due
        };
        muts.put_queue_head(id, Some(old_due), new_due, &head.encode());
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.wake_now();
        }
        Ok(drift)
    }

    /// Stages atomic `Table::QueueInFlight` deletion, `QueueHeadRow.in_flight` decrement,
    /// and **`Index::QueueDue` re-arm (`u64::MAX → now_ms`)** on terminal retirement
    /// (`Effect::Finish`, `Engine::fail_in`, `Engine::purge`).
    ///
    /// Returns `true` if the caller should call `self.queue_wake.wake_now()` **after**
    /// committing `muts`.
    pub(super) async fn stage_queue_inflight_done(
        &self,
        muts: &mut Mutations,
        (queue_id, epoch): (InvocationId, u64),
        inv_id: &InvocationId,
        now_ms: u64,
    ) -> Result<bool> {
        if !self
            .writer
            .queue_in_flight_exists(&queue_id, epoch, inv_id)
            .await?
        {
            return Ok(false);
        }
        muts.delete_queue_in_flight(&queue_id, epoch, inv_id);
        let Some((old_due, mut head)) = self.queue_head(&queue_id).await? else {
            return Ok(false);
        };
        if head.queue_epoch != epoch {
            return Ok(false);
        }
        head.in_flight = head.in_flight.saturating_sub(1);
        let mut new_due = old_due;
        if old_due == u64::MAX && !head.is_empty() {
            if let Some(row) = self.queue(&queue_id).await? {
                if !row.paused
                    && !row.deleting
                    && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight)
                {
                    new_due = now_ms;
                }
            }
        }
        muts.put_queue_head(&queue_id, Some(old_due), new_due, &head.encode());
        Ok(new_due != u64::MAX)
    }

    /// Stages atomic compare-and-delete of `Table::QueueKeyInFlight` when a singleton-tracked
    /// invocation transitions to terminal or is purged (RFC 0004 §4.2).
    ///
    /// Runs independently of `Table::QueueInFlight` so scoped queues with `max_in_flight == 0`
    /// clean up their singleton slot immediately.
    pub(super) async fn stage_queue_key_inflight_done(
        &self,
        muts: &mut Mutations,
        (queue_id, epoch): (InvocationId, u64),
        key_hash: [u8; 16],
        inv_id: &InvocationId,
    ) -> Result<()> {
        if self
            .writer
            .queue_key_in_flight_get(&queue_id, epoch, &key_hash)
            .await?
            == Some(*inv_id)
        {
            muts.delete_queue_key_in_flight(&queue_id, epoch, &key_hash);
        }
        Ok(())
    }

    /// Stages atomic compare-and-swap of `Table::QueueKeyInFlight` (`old_inv → new_inv`) during
    /// live `Engine::restart_in`.
    pub(super) async fn stage_queue_key_inflight_transfer(
        &self,
        muts: &mut Mutations,
        (queue_id, epoch): (InvocationId, u64),
        key_hash: [u8; 16],
        old_inv: &InvocationId,
        new_inv: &InvocationId,
    ) -> Result<()> {
        if self
            .writer
            .queue_key_in_flight_get(&queue_id, epoch, &key_hash)
            .await?
            == Some(*old_inv)
        {
            muts.put_queue_key_in_flight(&queue_id, epoch, &key_hash, new_inv);
        }
        Ok(())
    }

    /// Checks whether a live invocation currently holds the singleton slot for `(id, epoch, key_hash)`.
    /// Self-heals stale pointers whose referenced invocation is already terminal or purged.
    pub async fn queue_singleton_live(
        &self,
        id: &InvocationId,
        epoch: u64,
        key_hash: &[u8; 16],
    ) -> Result<Option<InvocationId>> {
        let Some(inv_id) = self
            .writer
            .queue_key_in_flight_get(id, epoch, key_hash)
            .await?
        else {
            return Ok(None);
        };
        let is_live = self
            .status(&inv_id)
            .await?
            .is_some_and(|s| !s.is_terminal());
        Ok(is_live.then_some(inv_id))
    }

    /// O(1) point-GET for `GET /scope/{scope}/queues/{name}/singleton/{key}`:
    /// `None` if queue is absent/deleting, `Some(None)` if idle, `Some(Some(inv_id))` if live.
    pub async fn queue_singleton_get(
        &self,
        id: &InvocationId,
        key: &str,
    ) -> Result<Option<Option<InvocationId>>> {
        let Some(row) = self.queue(id).await? else {
            return Ok(None);
        };
        if row.deleting {
            return Ok(None);
        }
        let kh = coalesce_key_hash(key);
        Ok(Some(
            self.queue_singleton_live(id, row.queue_epoch, &kh).await?,
        ))
    }

    /// Bounded keyset listing of pending debounce metadata (`GET /queues/{name}/debounce`).
    /// Decodes only [`DebounceMeta`] under the engine lock (never copies payload bytes).
    #[allow(clippy::type_complexity)]
    pub async fn queue_debounce_list(
        &self,
        id: &InvocationId,
        after_hash: Option<[u8; 16]>,
        limit: usize,
    ) -> Result<Option<(Vec<([u8; 16], DebounceMeta)>, Option<[u8; 16]>)>> {
        let Some(row) = self.queue(id).await? else {
            return Ok(None);
        };
        if row.deleting {
            return Ok(None);
        }
        let cap = limit.clamp(1, crate::queue::MAX_DEBOUNCE_LIST_LIMIT);
        let raw_rows = self
            .writer
            .queue_debounce_under(id, row.queue_epoch, after_hash.as_ref(), cap)
            .await?;
        let next = if raw_rows.len() == cap {
            raw_rows.last().map(|(kh, _)| *kh)
        } else {
            None
        };
        let mut out = Vec::with_capacity(raw_rows.len());
        for (kh, raw) in raw_rows {
            out.push((kh, decode_debounce_meta(&raw)?));
        }
        Ok(Some((out, next)))
    }

    /// Point-GET one pending debounce entry (`GET /queues/{name}/debounce/{key}`).
    pub async fn queue_debounce_get(
        &self,
        id: &InvocationId,
        key: &str,
    ) -> Result<Option<Option<DebounceRow>>> {
        let Some(row) = self.queue(id).await? else {
            return Ok(None);
        };
        if row.deleting {
            return Ok(None);
        }
        let kh = coalesce_key_hash(key);
        let Some(raw) = self
            .writer
            .queue_debounce_get(id, row.queue_epoch, &kh)
            .await?
        else {
            return Ok(Some(None));
        };
        Ok(Some(Some(decode_debounce_row(&raw)?)))
    }

    /// Forces a pending debounce key due immediately (`POST /queues/{name}/debounce/{key}/flush`).
    pub async fn queue_debounce_flush(
        &mut self,
        id: &InvocationId,
        key: &str,
        now_ms: u64,
    ) -> Result<DebounceOpOutcome> {
        if !self.queues || !self.queues_coalesce {
            return Ok(DebounceOpOutcome::Disabled);
        }
        let Some((row, old_due, head)) = self.queue_with_head(id).await? else {
            return Ok(DebounceOpOutcome::QueueNotFound);
        };
        if row.deleting {
            return Ok(DebounceOpOutcome::Deleting);
        }
        let state = self.tenant_state(&row.tenant_id());
        if state.refuses_turns() {
            return Ok(DebounceOpOutcome::TenantRefused(state));
        }
        let kh = coalesce_key_hash(key);
        let epoch = head.queue_epoch;
        let Some(raw) = self.writer.queue_debounce_get(id, epoch, &kh).await? else {
            return Ok(DebounceOpOutcome::KeyNotFound);
        };
        let mut entry = decode_debounce_row(&raw)?;
        let old_entry_due = entry.due_ms;
        let target_due = old_entry_due.min(now_ms);
        let mut muts = Mutations::new();
        self.take_audit_for(id, &mut muts);
        if target_due != old_entry_due {
            entry.due_ms = target_due;
            let encoded = encode_debounce_row(&entry)?;
            muts.put_queue_debounce(id, epoch, &kh, &encoded)
                .delete_queue_debounce_due(id, epoch, old_entry_due, &kh)
                .put_queue_debounce_due(id, epoch, target_due, &kh);
        }
        let new_due = if !row.paused
            && !row.deleting
            && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight)
        {
            old_due.min(target_due)
        } else {
            old_due
        };
        if new_due != old_due {
            muts.put_queue_head(id, Some(old_due), new_due, &head.encode());
        }
        self.writer.commit(muts).await?;
        if new_due != u64::MAX {
            self.queue_wake.wake_now();
        }
        Ok(DebounceOpOutcome::Flushed { due_ms: target_due })
    }

    /// Discards a pending debounce key atomically (`DELETE /queues/{name}/debounce/{key}`).
    pub async fn queue_debounce_delete(
        &mut self,
        id: &InvocationId,
        key: &str,
    ) -> Result<DebounceOpOutcome> {
        if !self.queues || !self.queues_coalesce {
            return Ok(DebounceOpOutcome::Disabled);
        }
        let Some((row, old_due, mut head)) = self.queue_with_head(id).await? else {
            return Ok(DebounceOpOutcome::QueueNotFound);
        };
        if row.deleting {
            return Ok(DebounceOpOutcome::Deleting);
        }
        let state = self.tenant_state(&row.tenant_id());
        if state.refuses_turns() {
            return Ok(DebounceOpOutcome::TenantRefused(state));
        }
        let kh = coalesce_key_hash(key);
        let epoch = head.queue_epoch;
        let Some(raw) = self.writer.queue_debounce_get(id, epoch, &kh).await? else {
            return Ok(DebounceOpOutcome::KeyNotFound);
        };
        let entry = decode_debounce_row(&raw)?;
        let encoded_bytes = entry.encoded_bytes;
        head.active_debounce_keys = head.active_debounce_keys.saturating_sub(1);
        head.backlog_bytes = head.backlog_bytes.saturating_sub(encoded_bytes);
        if head.is_empty() {
            head.backlog_bytes = 0;
        }
        let new_due = if head.is_empty() { u64::MAX } else { old_due };
        let mut muts = Mutations::new();
        self.take_audit_for(id, &mut muts);
        muts.delete_queue_debounce(id, epoch, &kh)
            .delete_queue_debounce_due(id, epoch, entry.due_ms, &kh)
            .put_queue_head(id, Some(old_due), new_due, &head.encode());
        self.writer.commit(muts).await?;
        Ok(DebounceOpOutcome::Deleted { encoded_bytes })
    }

    /// Bounded 1-key scan returning the earliest pending debounce deadline, or `u64::MAX`.
    pub async fn queue_earliest_debounce_due(
        &self,
        id: &InvocationId,
        head: &QueueHeadRow,
    ) -> Result<u64> {
        if head.active_debounce_keys == 0 {
            return Ok(u64::MAX);
        }
        let rows = self
            .writer
            .queue_debounce_due_under(id, head.queue_epoch, 1)
            .await?;
        Ok(rows.first().map_or(u64::MAX, |&(due, _)| due))
    }

    /// Stages atomic `Table::QueueInFlight` transfer (`old_inv → new_inv`) during
    /// `Engine::restart_in` when `old_inv` is still non-terminal (preserves `in_flight`).
    pub(super) async fn stage_queue_inflight_transfer(
        &self,
        muts: &mut Mutations,
        (queue_id, epoch): (InvocationId, u64),
        old_inv: &InvocationId,
        new_inv: &InvocationId,
    ) -> Result<()> {
        if !self
            .writer
            .queue_in_flight_exists(&queue_id, epoch, old_inv)
            .await?
        {
            return Ok(());
        }
        muts.delete_queue_in_flight(&queue_id, epoch, old_inv)
            .put_queue_in_flight(&queue_id, epoch, new_inv);
        Ok(())
    }

    /// Emits opt-in `OutboxEntry::QueueDlq` and/or one-way `onFailure` callback in the **same**
    /// atomic commit as a terminal `InvocationStatus::Failed` (RFC 0003 §5.1).
    ///
    /// No-op when `queues/dlq` is off, when `code == 572` (explicit cancel), when entry 0 carries
    /// `cairnflow-dlq-origin` (loop prevention), or when neither DLQ nor `onFailure` is set.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stage_queue_failure_routes(
        &mut self,
        muts: &mut Mutations,
        id: &InvocationId,
        target: &Target,
        first: &JournalEntry,
        code: u32,
        message: &str,
        now_ms: u64,
    ) -> Result<()> {
        if !self.queues_dlq || code == super::types::CANCELLED {
            return Ok(());
        }
        let Some(policy) = queue_failure_policy_of(first) else {
            return Ok(());
        };
        let tenant_opt = (!target.tenant.is_default()).then(|| target.tenant.as_str().to_string());
        let scope_opt = target.scope().map(|s| s.as_str().to_string());
        let envelope = crate::queue::build_dlq_envelope(
            &policy.source_queue,
            scope_opt.as_deref(),
            id,
            &target.service,
            &target.handler,
            &target.object_key,
            &policy.seq,
            code,
            message,
            now_ms,
            policy.inline_input.as_deref(),
        );
        if let Some(dlq_queue) = policy.dlq_queue {
            let entry = OutboxEntry::QueueDlq(Box::new(OutboundQueueDlq {
                failed_invocation: *id,
                tenant: tenant_opt.clone(),
                scope: scope_opt.clone(),
                source_queue: policy.source_queue.clone(),
                dlq_queue,
                key: (!target.object_key.is_empty()).then(|| target.object_key.clone()),
                payload: envelope.clone(),
            }));
            self.stage_outbox_for(
                *id,
                muts,
                partition_key_of(id),
                (*id, u32::MAX - 1),
                &entry.encode(),
            )
            .await?;
        }
        if let Some(ft) = policy.on_failure {
            let entry = OutboxEntry::QueueFire(Box::new(OutboundQueueFire {
                queue: *id,
                fire_seq: 0,
                name: policy.source_queue.clone(),
                seq: policy.seq,
                tenant: tenant_opt,
                scope: scope_opt,
                service: ft.service,
                handler: ft.handler,
                object_key: ft.key,
                parameter: envelope,
                limit_key: None,
                idempotency_key: Some(format!("dlq-cb/{}", cairn_store::id_hex(id))),
                user_headers: vec![(
                    crate::queue::HDR_DLQ_ORIGIN.to_string(),
                    policy.source_queue,
                )],
            }));
            self.stage_outbox_for(
                *id,
                muts,
                partition_key_of(id),
                (*id, u32::MAX),
                &entry.encode(),
            )
            .await?;
        }
        Ok(())
    }

    /// Queues due at or before `now_ms`, scanning after optional cursor `after` (exclusive).
    /// Cleans stale index rows and updates `queue_wake` with `next_due`.
    pub async fn due_queues_after(
        &mut self,
        now_ms: u64,
        after: Option<(u64, InvocationId)>,
        limit: usize,
    ) -> Result<Vec<(u64, InvocationId, QueueHeadRow)>> {
        let got = self.writer.due_queues_after(now_ms, after, limit).await?;
        self.queue_wake.offer_scanned(got.next_due);
        self.forget_stale(got.stale).await?;
        let mut out = Vec::with_capacity(got.rows.len());
        for (due, id, raw) in got.rows {
            match QueueHeadRow::decode(&raw) {
                Ok(head) => out.push((due, id, head)),
                Err(e) => tracing::warn!(
                    queue = %cairn_store::id_hex(&id),
                    error = %e,
                    "unreadable queue head row — skipped"
                ),
            }
        }
        Ok(out)
    }

    /// One bounded page of this range's queues via `Index::QueueDue`, returning
    /// `(rows, next_cursor)` for `GET /queues` and `GET /internal/queues/counts`.
    #[allow(clippy::type_complexity)]
    pub async fn list_queues_page(
        &self,
        after: Option<(u64, InvocationId)>,
        limit: usize,
    ) -> Result<(
        Vec<(u64, InvocationId, QueueRow, QueueHeadRow)>,
        Option<(u64, InvocationId)>,
    )> {
        let index = self.writer.queue_index_after(after, limit).await?;
        let next = if index.len() == limit {
            index.last().copied()
        } else {
            None
        };
        let mut out = Vec::with_capacity(index.len());
        for (due, id) in index {
            if let Some((row, head_due, head)) = self.queue_with_head(&id).await? {
                if head_due == due {
                    out.push((due, id, row, head));
                }
            }
        }
        Ok((out, next))
    }

    /// Bounded per-tenant `(queue_count, backlog_bytes)` aggregation for one page of
    /// `Index::QueueDue` (callers paginate across chunks releasing the engine between pages).
    pub async fn queue_counts_page(
        &self,
        after: Option<(u64, InvocationId)>,
        limit: usize,
    ) -> Result<(BTreeMap<String, (u64, u64)>, Option<(u64, InvocationId)>)> {
        let (rows, next) = self.list_queues_page(after, limit).await?;
        let mut counts: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for (_, _, row, head) in rows {
            if row.deleting {
                continue;
            }
            let tenant = row.tenant.unwrap_or_else(|| "default".to_string());
            let entry = counts.entry(tenant).or_default();
            entry.0 = entry.0.saturating_add(1);
            entry.1 = entry.1.saturating_add(head.backlog_bytes);
        }
        Ok((counts, next))
    }
}

fn compute_due_after_config(
    row: &QueueRow,
    head: &QueueHeadRow,
    old_due: u64,
    earliest_debounce_due: u64,
    now_ms: u64,
) -> u64 {
    if row.paused || row.deleting || head.is_empty() {
        return u64::MAX;
    }
    if row.max_in_flight > 0 && head.in_flight >= row.max_in_flight {
        return u64::MAX;
    }
    let chunk_due = if head.chunk_backlog == 0 {
        u64::MAX
    } else if head.chunk_backlog >= row.batch_size as u64 {
        let earliest = next_refill_due_ms(
            head.tokens_milli,
            head.last_refill_ms,
            now_ms,
            row.rate_per_sec,
            row.burst,
            1_000,
        );
        old_due.min(earliest)
    } else if old_due == u64::MAX {
        now_ms.saturating_add(row.batch_window_ms)
    } else {
        old_due
    };
    let deb_due = if earliest_debounce_due != u64::MAX {
        let refill = next_refill_due_ms(
            head.tokens_milli,
            head.last_refill_ms,
            now_ms,
            row.rate_per_sec,
            row.burst,
            1_000,
        );
        earliest_debounce_due.max(refill)
    } else {
        u64::MAX
    };
    chunk_due.min(deb_due)
}

fn fresh_nonzero_epoch() -> u64 {
    let mut buf = [0u8; 8];
    cairn_store::entropy::fill(&mut buf);
    let e = u64::from_le_bytes(buf);
    if e == 0 {
        1
    } else {
        e
    }
}

fn decode_queue_row(raw: &[u8]) -> Result<QueueRow> {
    QueueRow::decode(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue row: {e}")))
    })
}

fn decode_head_row(raw: &[u8]) -> Result<QueueHeadRow> {
    QueueHeadRow::decode(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue head row: {e}")))
    })
}

fn decode_chunk_row(raw: &[u8]) -> Result<QueueChunkRow> {
    QueueChunkRow::decode(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue chunk row: {e}")))
    })
}

fn decode_idemp_row(raw: &[u8]) -> Result<QueueIdempRow> {
    QueueIdempRow::decode(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue idempotency row: {e}")))
    })
}

fn decode_debounce_row(raw: &[u8]) -> Result<DebounceRow> {
    DebounceRow::decode(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue debounce row: {e}")))
    })
}

fn decode_debounce_meta(raw: &[u8]) -> Result<DebounceMeta> {
    DebounceRow::decode_meta(raw).map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue debounce row: {e}")))
    })
}

fn encode_debounce_row(row: &DebounceRow) -> Result<Vec<u8>> {
    row.encode().map_err(|e: QueueRowError| {
        EngineError::Store(StoreError::Corrupt(format!("queue debounce row: {e}")))
    })
}
