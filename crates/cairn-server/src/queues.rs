// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Durable ingestion queue management: `PUT`/`GET`/`DELETE`/pause/resume/append/advance/list,
//! running on the engine of the range that owns the queue's partition key
//! ([`crate::actor::Command::Queue`]).
//!
//! The hot-path feeder lives in `turn/queue.rs`; these are the command handlers invoked by
//! HTTP ingress (`ingress/queues.rs`) and `cairn queue advance`.

use {
    crate::{actor::ActorError, lease::Lease, turn},
    cairn_engine::{
        queue::{
            QueueHeadRow, QueueIdempRow, QueueRow, RateUnit, DELETE_CHUNK_LIMIT, MAX_BATCH_SIZE,
        },
        AdvanceChunkOutcome, AppendChunkOutcome, AppendChunkRequest, DeleteStepOutcome,
        InvocationId, MarkDeletingOutcome, QueueToggleOutcome, QueueUpsert, QueueUpsertOutcome,
        TenantState,
    },
    cairn_store::{Scope, TenantId},
    std::collections::BTreeMap,
};

/// `code` of the `409` when the `queues/table` gate is not enabled yet.
pub const QUEUES_DISABLED: &str = "queues_disabled";
/// `code` of the `409` when the `queues/dlq` gate is not enabled yet (RFC 0003).
pub const QUEUES_DLQ_DISABLED: &str = "queues_dlq_disabled";
/// `code` of the `409` when mutating or enqueueing into a queue currently being deleted.
pub const QUEUE_DELETING: &str = "queue_deleting";

/// Validated queue creation / update specification submitted to [`QueueOp::Put`].
#[derive(Clone, Debug)]
pub struct PutQueue {
    pub tenant: TenantId,
    pub scope: Option<Scope>,
    pub name: String,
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
    pub paused: Option<bool>,
    pub dead_letter_queue: Option<String>,
    pub on_failure: Option<cairn_engine::queue::FailureTarget>,
}

/// A durable ingestion queue command dispatched to the owning range actor.
#[derive(Clone, Debug)]
pub enum QueueOp {
    Put(Box<PutQueue>),
    Get(InvocationId),
    Delete(InvocationId),
    Pause(InvocationId),
    Resume(InvocationId),
    /// Combined leader check + queue view + optional header `Idempotency-Key` pre-check in
    /// one actor round-trip before uploading a segment chunk to S3.
    PrepareEnqueue {
        id: InvocationId,
        key_hash: Option<[u8; 16]>,
    },
    /// Check an enqueue `Idempotency-Key` before uploading a segment chunk to S3.
    CheckIdempotency {
        id: InvocationId,
        epoch: u64,
        key_hash: [u8; 16],
    },
    /// Commit an inline or already-uploaded segment chunk atomically.
    AppendChunk {
        id: InvocationId,
        req: Box<AppendChunkRequest>,
    },
    /// Operator escape hatch for `missing_chunk` / `corrupt_chunk` (dry-run by default).
    Advance {
        id: InvocationId,
        start_seq: u64,
        apply: bool,
    },
    /// Bounded page of queues in this range, filtered under the engine lock.
    Page {
        after: Option<(u64, InvocationId)>,
        limit: usize,
        tenant: Option<String>,
        scope: Option<String>,
    },
    /// Bounded count chunk across queues in this range: tenant (row form) → `(queues, backlog_bytes)`.
    Counts {
        after: Option<(u64, InvocationId)>,
        limit: usize,
    },
}

/// API view of a durable ingestion queue (`QueueRow` + `QueueHeadRow` + `next_due_ms`).
#[derive(Clone, Debug)]
pub struct QueueView {
    pub id: InvocationId,
    pub due: u64,
    pub row: QueueRow,
    pub head: QueueHeadRow,
}

/// Result of `DELETE [/scope/{scope}]/queues/{name}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueDeleteState {
    NotFound,
    /// Deleted completely inline (`200 OK`).
    Finished {
        /// `true` only on the call that transitioned `deleting: false -> true`.
        newly_marked: bool,
        freed_bytes: u64,
    },
    /// Marked `deleting = true` with `Index::QueueDue` armed for `queue_feeder_loop` (`202 Accepted`).
    Pending {
        /// `true` only on the call that transitioned `deleting: false -> true`.
        newly_marked: bool,
        freed_bytes: u64,
    },
}

/// Answer returned from [`run`].
#[derive(Debug)]
pub enum QueueAnswer {
    Put {
        view: QueueView,
        created: bool,
        changed: bool,
    },
    View(Option<QueueView>),
    Prepared {
        view: Option<QueueView>,
        idempotency: Option<QueueIdempRow>,
    },
    Deleted(QueueDeleteState),
    Idempotency(Option<QueueIdempRow>),
    Appended(AppendChunkOutcome),
    Advanced(AdvanceChunkOutcome),
    Page {
        rows: Vec<QueueView>,
        next: Option<(u64, InvocationId)>,
    },
    Counts {
        by_tenant: BTreeMap<String, (u64, u64)>,
        next: Option<(u64, InvocationId)>,
    },
    /// Refused because the tenant's state blocks this operation (`limited` / `suspended` / `deleting`).
    TenantRefused(TenantState),
    /// Refused before writing: HTTP `status`, optional machine `code`, human `message`.
    Refused {
        status: u16,
        code: Option<&'static str>,
        message: String,
    },
}

fn refused(status: u16, code: Option<&'static str>, message: impl Into<String>) -> QueueAnswer {
    QueueAnswer::Refused {
        status,
        code,
        message: message.into(),
    }
}

/// Validates target & shaping configuration for `PUT [/scope/{scope}]/queues/{name}`.
fn check_put(ctx: &turn::Ctx<'_>, p: &PutQueue) -> Option<QueueAnswer> {
    if p.max_in_flight > 0 && p.scope.is_none() {
        return Some(refused(
            400,
            None,
            "max_in_flight requires a scoped queue (/scope/{scope}/queues/{name})",
        ));
    }
    if p.batch_size == 0 || p.batch_size > MAX_BATCH_SIZE {
        return Some(refused(
            400,
            None,
            format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"),
        ));
    }
    let Some(d) = ctx.deployments.current(p.tenant.as_str(), &p.service) else {
        return Some(refused(
            404,
            None,
            format!("no deployment declares service {:?} yet", p.service),
        ));
    };
    if d.handler(&p.service, &p.handler).is_none() {
        return Some(refused(
            404,
            None,
            format!("service {:?} has no handler {:?}", p.service, p.handler),
        ));
    }
    let kind = d.kind(&p.service, &p.handler);
    if kind == cairn_engine::InvocationKind::WorkflowRun && p.batch_size > 1 {
        return Some(refused(
            400,
            None,
            "WorkflowRun target cannot use batch_size > 1 (each workflow key runs once)",
        ));
    }
    let is_object = d
        .service(&p.service)
        .is_some_and(|s| s.ty == crate::discovery::ServiceType::VirtualObject);
    if is_object && p.batch_size > 1 && p.default_key.is_empty() {
        return Some(refused(
            400,
            None,
            "virtual object target with batch_size > 1 requires default_key",
        ));
    }
    None
}

/// Executes `op` on the owning range's engine.
pub(crate) async fn run(
    engine: &mut Lease,
    ctx: &turn::Ctx<'_>,
    op: QueueOp,
) -> Result<QueueAnswer, ActorError> {
    let now = engine.clock().now().wall_ms();
    let writes = !matches!(
        op,
        QueueOp::Get(_)
            | QueueOp::PrepareEnqueue { .. }
            | QueueOp::CheckIdempotency { .. }
            | QueueOp::Page { .. }
            | QueueOp::Counts { .. }
            | QueueOp::Advance { apply: false, .. }
    );
    if writes && !engine.queues() {
        return Ok(refused(
            409,
            Some(QUEUES_DISABLED),
            "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`",
        ));
    }

    // Config mutations and `advance --apply` write `Table::Audit` in the same commit via
    // `take_audit_for`; data-plane `AppendChunk` and reads are exempt.
    let audit_entity = match &op {
        QueueOp::Put(p) => Some(cairn_store::queue_id(&p.tenant, p.scope.as_ref(), &p.name)),
        QueueOp::Delete(id)
        | QueueOp::Pause(id)
        | QueueOp::Resume(id)
        | QueueOp::Advance {
            id, apply: true, ..
        } => Some(*id),
        QueueOp::Get(_)
        | QueueOp::PrepareEnqueue { .. }
        | QueueOp::CheckIdempotency { .. }
        | QueueOp::AppendChunk { .. }
        | QueueOp::Advance { apply: false, .. }
        | QueueOp::Page { .. }
        | QueueOp::Counts { .. } => None,
    };
    let audit = match audit_entity {
        Some(e) => ctx.audit_begin(engine, e).await,
        None => None,
    };
    let res = run_op(engine, ctx, op, now).await?;
    if let Some(e) = &audit_entity {
        let outcome = match &res {
            QueueAnswer::Put { changed: false, .. } => "noop",
            QueueAnswer::Deleted(QueueDeleteState::NotFound) | QueueAnswer::View(None) => {
                "not_found"
            }
            QueueAnswer::Refused { .. } | QueueAnswer::TenantRefused(_) => "refused",
            QueueAnswer::Advanced(AdvanceChunkOutcome::NotFound) => "not_found",
            QueueAnswer::Advanced(
                AdvanceChunkOutcome::Deleting
                | AdvanceChunkOutcome::TenantRefused(_)
                | AdvanceChunkOutcome::ChunkNotFound
                | AdvanceChunkOutcome::ChunkMismatch { .. },
            ) => "refused",
            _ => "noop",
        };
        turn::audit_end(engine, ctx, audit, e, outcome).await?;
    }
    Ok(res)
}

async fn run_op(
    engine: &mut Lease,
    ctx: &turn::Ctx<'_>,
    op: QueueOp,
    now: u64,
) -> Result<QueueAnswer, ActorError> {
    match op {
        QueueOp::Put(p) => {
            if let Some(no) = check_put(ctx, &p) {
                return Ok(no);
            }
            let id = cairn_store::queue_id(&p.tenant, p.scope.as_ref(), &p.name);
            let spec = QueueUpsert {
                name: p.name,
                tenant: (!p.tenant.is_default()).then(|| p.tenant.as_str().to_string()),
                scope: p.scope.map(|s| s.as_str().to_string()),
                service: p.service,
                handler: p.handler,
                default_key: p.default_key,
                limit_key: p.limit_key,
                rate_per_sec: p.rate_per_sec,
                burst: p.burst,
                rate_unit: p.rate_unit,
                batch_size: p.batch_size,
                batch_window_ms: p.batch_window_ms,
                max_in_flight: p.max_in_flight,
                max_backlog_bytes: p.max_backlog_bytes,
                paused: p.paused,
                dead_letter_queue: p.dead_letter_queue,
                on_failure: p.on_failure,
            };
            match engine.queue_upsert(id, spec, now).await? {
                QueueUpsertOutcome::Disabled => Ok(refused(
                    409,
                    Some(QUEUES_DISABLED),
                    "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`",
                )),
                QueueUpsertOutcome::DlqDisabled => Ok(refused(
                    409,
                    Some(QUEUES_DLQ_DISABLED),
                    "gate queues/dlq is not enabled — `cairn-ctl cluster enable-queues-dlq`",
                )),
                QueueUpsertOutcome::Deleting => Ok(refused(
                    409,
                    Some(QUEUE_DELETING),
                    "queue is currently being deleted",
                )),
                QueueUpsertOutcome::TenantRefused(state) => Ok(QueueAnswer::TenantRefused(state)),
                QueueUpsertOutcome::Created(row, head) => {
                    let due = engine.queue_head(&id).await?.map_or(u64::MAX, |(d, _)| d);
                    Ok(QueueAnswer::Put {
                        view: QueueView { id, due, row, head },
                        created: true,
                        changed: true,
                    })
                }
                QueueUpsertOutcome::Updated(row, head) => {
                    let due = engine.queue_head(&id).await?.map_or(u64::MAX, |(d, _)| d);
                    Ok(QueueAnswer::Put {
                        view: QueueView { id, due, row, head },
                        created: false,
                        changed: true,
                    })
                }
                QueueUpsertOutcome::Unchanged(row, head) => {
                    let due = engine.queue_head(&id).await?.map_or(u64::MAX, |(d, _)| d);
                    Ok(QueueAnswer::Put {
                        view: QueueView { id, due, row, head },
                        created: false,
                        changed: false,
                    })
                }
            }
        }
        QueueOp::Get(id) => {
            let view = engine
                .queue_with_head(&id)
                .await?
                .map(|(row, due, head)| QueueView { id, due, row, head });
            Ok(QueueAnswer::View(view))
        }
        QueueOp::PrepareEnqueue { id, key_hash } => {
            let view = engine
                .queue_with_head(&id)
                .await?
                .map(|(row, due, head)| QueueView { id, due, row, head });
            let idempotency = match (&view, key_hash) {
                (Some(v), Some(hash)) if !v.row.deleting => engine
                    .queue_idempotency(&id, v.row.queue_epoch, &hash)
                    .await?
                    .filter(|r| r.expires_at_ms > now),
                _ => None,
            };
            Ok(QueueAnswer::Prepared { view, idempotency })
        }
        QueueOp::Delete(id) => {
            let (newly_marked, freed_bytes) = match engine.queue_mark_deleting(&id, now).await? {
                MarkDeletingOutcome::NotFound => {
                    return Ok(QueueAnswer::Deleted(QueueDeleteState::NotFound));
                }
                MarkDeletingOutcome::NewlyMarked { backlog_bytes } => (true, backlog_bytes),
                MarkDeletingOutcome::AlreadyDeleting => (false, 0),
            };
            cairn_store::failpoint!("queue::delete::after_mark", err);
            // Run up to 2 bounded chunks inline so small queues finish synchronously (`200 OK`);
            // large backlogs return `202 Accepted` and finish via `queue_feeder_loop`.
            for _ in 0..2 {
                match engine.queue_delete_step(&id, DELETE_CHUNK_LIMIT).await? {
                    DeleteStepOutcome::Finished { .. } | DeleteStepOutcome::NotFound => {
                        return Ok(QueueAnswer::Deleted(QueueDeleteState::Finished {
                            newly_marked,
                            freed_bytes,
                        }));
                    }
                    DeleteStepOutcome::More { .. } => {}
                }
            }
            Ok(QueueAnswer::Deleted(QueueDeleteState::Pending {
                newly_marked,
                freed_bytes,
            }))
        }
        QueueOp::Pause(id) => match engine.queue_pause(&id, now).await? {
            QueueToggleOutcome::Disabled => Ok(refused(
                409,
                Some(QUEUES_DISABLED),
                "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`",
            )),
            QueueToggleOutcome::NotFound => Ok(QueueAnswer::View(None)),
            QueueToggleOutcome::Deleting => Ok(refused(
                409,
                Some(QUEUE_DELETING),
                "queue is currently being deleted",
            )),
            QueueToggleOutcome::TenantRefused(state) => Ok(QueueAnswer::TenantRefused(state)),
            QueueToggleOutcome::Updated(row, head) => Ok(QueueAnswer::View(Some(QueueView {
                id,
                due: u64::MAX,
                row: *row,
                head,
            }))),
        },
        QueueOp::Resume(id) => match engine.queue_resume(&id, now).await? {
            QueueToggleOutcome::Disabled => Ok(refused(
                409,
                Some(QUEUES_DISABLED),
                "gate queues/table is not enabled — `cairn-ctl cluster enable-queues`",
            )),
            QueueToggleOutcome::NotFound => Ok(QueueAnswer::View(None)),
            QueueToggleOutcome::Deleting => Ok(refused(
                409,
                Some(QUEUE_DELETING),
                "queue is currently being deleted",
            )),
            QueueToggleOutcome::TenantRefused(state) => Ok(QueueAnswer::TenantRefused(state)),
            QueueToggleOutcome::Updated(row, head) => {
                let due = engine.queue_head(&id).await?.map_or(u64::MAX, |(d, _)| d);
                Ok(QueueAnswer::View(Some(QueueView {
                    id,
                    due,
                    row: *row,
                    head,
                })))
            }
        },
        QueueOp::CheckIdempotency {
            id,
            epoch,
            key_hash,
        } => {
            let row = engine.queue_idempotency(&id, epoch, &key_hash).await?;
            let valid = row.filter(|r| r.expires_at_ms > now);
            Ok(QueueAnswer::Idempotency(valid))
        }
        QueueOp::AppendChunk { id, req } => {
            cairn_store::failpoint!("queue::enqueue::before_commit", err);
            let now = engine.clock().now().wall_ms();
            let outcome = engine.queue_append_chunk(id, *req, now).await?;
            Ok(QueueAnswer::Appended(outcome))
        }
        QueueOp::Advance {
            id,
            start_seq,
            apply,
        } => {
            let outcome = engine
                .queue_advance_past_chunk(&id, start_seq, apply, now)
                .await?;
            Ok(QueueAnswer::Advanced(outcome))
        }
        QueueOp::Page {
            after,
            limit,
            tenant,
            scope,
        } => {
            let (rows, next) = engine.list_queues_page(after, limit).await?;
            let rows = rows
                .into_iter()
                .filter(|(_, _, row, _)| row.tenant == tenant)
                .filter(|(_, _, row, _)| scope.is_none() || row.scope == scope)
                .map(|(due, id, row, head)| QueueView { id, due, row, head })
                .collect();
            Ok(QueueAnswer::Page { rows, next })
        }
        QueueOp::Counts { after, limit } => {
            let (by_tenant, next) = engine.queue_counts_page(after, limit).await?;
            Ok(QueueAnswer::Counts { by_tenant, next })
        }
    }
}
