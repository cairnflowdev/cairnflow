// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Strictly read-only durable ingestion queue checks for `cairn-ctl verify` (RFC 0001 §7.5):
//!
//! - `queue_orphan` (`heals = "queue sweep"`): a `queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`
//!   object with no `Table::QueueChunkRefs` holder, older than [`MIN_AGE_MS`], and not yet in
//!   the trash.
//! - `queue_dangling`: a `Table::QueueChunkRefs` row whose S3 object is missing; a
//!   `ChunkStorage::Segment` row in `Table::QueueChunks` lacking a matching `QueueChunkRefs`
//!   holder; or an unreadable `Queues` / `QueueHead` / `QueueChunks` row (reported with `heals`
//!   when the tenant is in `deleting`).
//! - `queue_inflight_drift` (`heals = "queue feeder"`): a `Table::QueueInFlight` row whose
//!   invocation is already terminal or missing, or `QueueHeadRow.in_flight` disagreeing with
//!   the live `Table::QueueInFlight` count.

use {
    super::{Finding, VerifyReport},
    cairn_engine::{
        queue::{ChunkStorage, QueueChunkRow, QueueHeadRow, QueueRow},
        InvocationStatus,
    },
    cairn_store::{
        id_hex,
        keys::{self, Table},
        queue_chunk::{QueueChunkRef, QueueChunkStore},
        trash::{Subject, Trash},
        InvocationId, PartitionKey, PartitionReader,
    },
    slatedb::object_store::{path::Path, ObjectStore},
    std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    },
};

pub const ORPHAN: &str = "queue_orphan";
pub const DANGLING: &str = "queue_dangling";
pub const INFLIGHT_DRIFT: &str = "queue_inflight_drift";

/// Age below which an unreferenced queue chunk object is not yet considered an orphan
/// (matching `queue_sweep::DEFAULT_MIN_AGE`).
pub const MIN_AGE_MS: u64 = 3_600_000;

#[derive(Default)]
pub(super) struct Facts {
    /// `(queue_id) -> (tenant, pk, range, deleting)`
    queues: BTreeMap<InvocationId, (String, PartitionKey, u32, bool)>,
    /// `(queue_id) -> (range, epoch, in_flight)`
    heads: BTreeMap<InvocationId, (u32, u64, u32)>,
    /// `Table::QueueChunkRefs` rows: `(queue_id, epoch, chunk_gen) -> range`
    refs: BTreeMap<(InvocationId, u64, u64), u32>,
    /// Segment chunks in `Table::QueueChunks`: `(queue_id, epoch, start_seq, chunk_gen, range)`
    segment_chunks: Vec<(InvocationId, u64, u64, u64, u32)>,
    /// `Table::QueueInFlight` rows: `(queue_id, epoch) -> Vec<(inv_id, range)>`
    in_flight: BTreeMap<(InvocationId, u64), Vec<(InvocationId, u32)>>,
    /// Invocation statuses seen in the same range(s) as `QueueInFlight`: `inv_id -> is_terminal`
    inv_terminal: BTreeMap<InvocationId, bool>,
    /// Unreadable rows: `(range, detail)`
    bad: Vec<(u32, String)>,
}

/// Scans one range Db read-only and collects queue table facts into `facts`.
pub(super) async fn collect(
    reader: &PartitionReader,
    range: u32,
    facts: &mut Facts,
) -> cairn_store::Result<()> {
    let mut local_in_flight: Vec<InvocationId> = Vec::new();
    reader
        .scan_fold(&[], |k, v| {
            match keys::table_of(k) {
                Some(Table::Queues) => {
                    let (Some(id), Some(pk)) = (keys::parse_queue(k), keys::owner_of(k)) else {
                        facts.bad.push((range, "Queues key is unreadable".into()));
                        return true;
                    };
                    match QueueRow::decode(v) {
                        Ok(row) => {
                            let tenant = row
                                .tenant
                                .unwrap_or_else(|| cairn_store::TenantId::DEFAULT.to_string());
                            facts.queues.insert(id, (tenant, pk, range, row.deleting));
                        }
                        Err(e) => facts.bad.push((
                            range,
                            format!("queue {} row is unreadable: {e}", id_hex(&id)),
                        )),
                    }
                }
                Some(Table::QueueHead) => {
                    let Some(id) = keys::parse_queue_head(k) else {
                        facts
                            .bad
                            .push((range, "QueueHead key is unreadable".into()));
                        return true;
                    };
                    let Some((_, body)) = keys::decode_due(v) else {
                        facts.bad.push((
                            range,
                            format!("queue {} QueueHead due prefix is unreadable", id_hex(&id)),
                        ));
                        return true;
                    };
                    match QueueHeadRow::decode(body) {
                        Ok(head) => {
                            facts
                                .heads
                                .insert(id, (range, head.queue_epoch, head.in_flight));
                        }
                        Err(e) => facts.bad.push((
                            range,
                            format!("queue {} QueueHead row is unreadable: {e}", id_hex(&id)),
                        )),
                    }
                }
                Some(Table::QueueChunks) => {
                    let Some((id, epoch, start_seq)) = keys::parse_queue_chunk(k) else {
                        facts
                            .bad
                            .push((range, "QueueChunks key is unreadable".into()));
                        return true;
                    };
                    match QueueChunkRow::decode(v) {
                        Ok(row) => {
                            if let ChunkStorage::Segment { chunk_gen, .. } = row.storage {
                                facts
                                    .segment_chunks
                                    .push((id, epoch, start_seq, chunk_gen, range));
                            }
                        }
                        Err(e) => facts.bad.push((
                            range,
                            format!(
                                "queue {} chunk {start_seq} row is unreadable: {e}",
                                id_hex(&id)
                            ),
                        )),
                    }
                }
                Some(Table::QueueChunkRefs) => {
                    let Some((id, epoch, chunk_gen)) = keys::parse_queue_chunk_ref(k) else {
                        facts
                            .bad
                            .push((range, "QueueChunkRefs key is unreadable".into()));
                        return true;
                    };
                    facts.refs.insert((id, epoch, chunk_gen), range);
                }
                Some(Table::QueueInFlight) => {
                    let Some((id, epoch, inv)) = keys::parse_queue_in_flight(k) else {
                        facts
                            .bad
                            .push((range, "QueueInFlight key is unreadable".into()));
                        return true;
                    };
                    facts
                        .in_flight
                        .entry((id, epoch))
                        .or_default()
                        .push((inv, range));
                    local_in_flight.push(inv);
                }
                _ => {}
            }
            true
        })
        .await?;

    // Point-GET only the InvocationStatus rows referenced by `Table::QueueInFlight` in this
    // range (scoped queues always co-locate queue and invocation under the same owner_pk),
    // keeping memory O(in_flight) instead of O(all historical invocations).
    for inv in local_in_flight {
        if facts.inv_terminal.contains_key(&inv) {
            continue;
        }
        if let Some((raw, _)) = reader.get_meta(&keys::invocation_status(&inv)).await? {
            let term = InvocationStatus::decode(raw).is_some_and(|s| s.is_terminal());
            facts.inv_terminal.insert(inv, term);
        }
    }
    Ok(())
}

/// Compares collected queue facts against `queues/` objects and trash entries, emitting
/// strictly read-only findings into `rep`.
pub(super) async fn findings(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
    facts: &Facts,
    deleting: &BTreeSet<String>,
    now_ms: u64,
    rep: &mut VerifyReport,
) -> cairn_store::Result<()> {
    let chunks = QueueChunkStore::new(Arc::clone(store), prefix);
    let mut objects: BTreeMap<QueueChunkRef, u64> = BTreeMap::new();
    let mut after = None;
    loop {
        let (dirs, next) = chunks.list_page(after.as_ref(), 1000).await?;
        for d in dirs {
            for (chunk_gen, ms) in d.chunks {
                objects.insert(
                    QueueChunkRef {
                        tenant: d.tenant.clone(),
                        pk: d.pk,
                        queue_id: d.queue_id,
                        epoch: d.epoch,
                        chunk_gen,
                    },
                    ms,
                );
            }
        }
        match next {
            Some(p) => after = Some(p),
            None => break,
        }
    }
    rep.items += objects.len();

    let in_trash: BTreeSet<QueueChunkRef> = Trash::new(Arc::clone(store), prefix)
        .entries()
        .await?
        .into_iter()
        .filter_map(|e| match e.subject {
            Some(Subject::QueueChunk(c)) => Some(c),
            _ => None,
        })
        .collect();

    compare(&chunks, &objects, &in_trash, facts, deleting, now_ms, rep);
    Ok(())
}

fn compare(
    chunks: &QueueChunkStore,
    objects: &BTreeMap<QueueChunkRef, u64>,
    in_trash: &BTreeSet<QueueChunkRef>,
    facts: &Facts,
    deleting: &BTreeSet<String>,
    now_ms: u64,
    rep: &mut VerifyReport,
) {
    for (range, what) in &facts.bad {
        rep.findings
            .push(Finding::new(DANGLING, Some(*range), what.clone()));
    }

    // 1. Orphan S3 chunk objects: present on S3 past MIN_AGE_MS, no QueueChunkRefs holder, not in trash.
    for (r, ms) in objects {
        if facts.refs.contains_key(&(r.queue_id, r.epoch, r.chunk_gen))
            || in_trash.contains(r)
            || ms.saturating_add(MIN_AGE_MS) > now_ms
        {
            continue;
        }
        rep.findings.push(
            Finding::new(
                ORPHAN,
                None,
                format!("{}: queue chunk object has no holder", chunks.path(r)),
            )
            .heals("queue sweep"),
        );
    }

    // Build lookup set of object `(queue_id, epoch, chunk_gen)` present on S3.
    let present_keys: BTreeSet<(InvocationId, u64, u64)> = objects
        .keys()
        .map(|r| (r.queue_id, r.epoch, r.chunk_gen))
        .collect();

    let is_deleting_tenant = |id: &InvocationId| {
        facts
            .queues
            .get(id)
            .is_some_and(|(t, _, _, q_del)| *q_del || deleting.contains(t.as_str()))
    };

    // 2. Dangling QueueChunkRefs rows (S3 object missing).
    for (&(id, epoch, chunk_gen), &range) in &facts.refs {
        if !present_keys.contains(&(id, epoch, chunk_gen)) {
            let f = Finding::new(
                DANGLING,
                Some(range),
                format!(
                    "queue {} epoch {epoch:016x} chunk {chunk_gen:016x}: QueueChunkRefs points at a missing object",
                    id_hex(&id)
                ),
            );
            rep.findings.push(if is_deleting_tenant(&id) {
                f.heals("tenant purge or queue delete")
            } else {
                f
            });
        }
    }

    // 3. Segment QueueChunks rows missing their QueueChunkRefs holder.
    for &(id, epoch, start_seq, chunk_gen, range) in &facts.segment_chunks {
        if !facts.refs.contains_key(&(id, epoch, chunk_gen)) {
            let f = Finding::new(
                DANGLING,
                Some(range),
                format!(
                    "queue {} chunk {start_seq} (gen {chunk_gen:016x}): QueueChunks segment has no QueueChunkRefs holder",
                    id_hex(&id)
                ),
            );
            rep.findings.push(if is_deleting_tenant(&id) {
                f.heals("tenant purge or queue delete")
            } else {
                f
            });
        }
    }

    // 4. QueueInFlight consistency against InvocationStatus and QueueHeadRow.in_flight.
    for (&id, &(range, epoch, head_in_flight)) in &facts.heads {
        if facts.queues.get(&id).is_some_and(|(_, _, _, del)| *del) {
            continue;
        }
        let rows = facts
            .in_flight
            .get(&(id, epoch))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut live = 0u32;
        let mut stale = 0u32;
        for &(inv, _) in rows {
            match facts.inv_terminal.get(&inv) {
                Some(false) => live = live.saturating_add(1),
                Some(true) | None => stale = stale.saturating_add(1),
            }
        }
        if stale > 0 || head_in_flight != live {
            rep.findings.push(
                Finding::new(
                    INFLIGHT_DRIFT,
                    Some(range),
                    format!(
                        "queue {} epoch {epoch:016x}: QueueHead.in_flight={head_in_flight}, live_rows={live}, stale_rows={stale}",
                        id_hex(&id)
                    ),
                )
                .heals("queue feeder"),
            );
        }
    }
}
