// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Periodic sweep for unreferenced queue chunk objects (`queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`).
//!
//! Mirrors [`crate::value_sweep`] with two RFC 0001 extensions:
//! 1. **O(1) reference checks in bounded batches (`REF_CHECK_BATCH = 64`):** `queue_chunks_referenced`
//!    performs point GETs on `Table::QueueChunkRefs` (`0x23`), releasing the engine lock between
//!    batches of 64 candidates so a queue with 200,000+ live chunks never stalls the engine.
//! 2. **`GcBarrier` protection before permanent deletion:** before calling `Trash::purge_in_place`,
//!    checks [`cairn_store::gc_barrier::list_barriers`] (deferring permanent deletion while any
//!    active or unreadable barrier protects the range, such as `cairn-ctl backup`).

use {
    crate::partitions::Partitions,
    cairn_store::{
        gc_barrier::{self, StoredBarrier},
        proof::DeleteProof,
        queue_chunk::{QueueChunkRef, QueueChunkStore},
        trash::{EntryId, Subject, Trash},
        ClusterConfig, PartitionId, StoreError,
    },
    futures::stream::{self, StreamExt as _},
    slatedb::object_store::path::Path,
    std::{collections::BTreeMap, time::Duration},
};

/// Default interval between sweep rounds.
pub const DEFAULT_EVERY: Duration = Duration::from_secs(3600);
/// Minimum age of a chunk object before the sweep touches it (2 × `UPLOAD_FRESHNESS_MS`).
pub const DEFAULT_MIN_AGE: Duration = Duration::from_secs(3600);
/// Floor for `--queue-trash-keep-s` when non-zero (1 hour, preserving rule 5 / SM-16).
pub const MIN_TRASH_KEEP: Duration = Duration::from_secs(3600);
/// Objects per S3 LIST page.
pub const PAGE: usize = 1000;
/// Maximum pages per sweep round; the next round resumes from the cursor.
pub const MAX_PAGES: usize = 100;
/// Maximum candidate `chunk_gen` values checked per engine hold (O(1) point GETs each).
pub const REF_CHECK_BATCH: usize = 64;
/// Bounded concurrent S3 operations (`HEAD`/`PUT`/`DELETE`) per candidate batch.
const SWEEP_CONCURRENCY: usize = 16;
/// Bound on one engine question.
const ASK_BOUND: Duration = Duration::from_secs(5);

/// Result of one queue chunk sweep round — for tests and logs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Round {
    pub held: usize,
    pub purged: usize,
    /// Entries removed because the chunk is still referenced or cannot be proven (tripwire).
    pub released: usize,
    /// Entries removed because the chunk object is already gone.
    pub cleared: usize,
    /// Expired trash entries whose permanent delete was deferred by an active `GcBarrier`.
    pub barrier_deferred: usize,
}

pub struct Sweep<'a> {
    pub chunks: &'a QueueChunkStore,
    pub prefix: &'a Path,
    pub trash: &'a Trash,
    pub cluster: &'a ClusterConfig,
    pub handles: &'a Partitions,
    pub min_age: Duration,
    pub keep: Duration,
    pub now_ms: u64,
}

impl Sweep<'_> {
    /// Executes one bounded sweep round, updating `cursor`.
    pub async fn once(&self, cursor: &mut Option<Path>) -> Result<Round, StoreError> {
        let full_scan_start = cursor.is_none();
        let mut held: BTreeMap<QueueChunkRef, EntryId> = BTreeMap::new();
        for (id, subject) in self.trash.held_entries().await? {
            if let Subject::QueueChunk(c) = subject {
                // Only track trash entries for ranges this node currently leads so multi-node
                // sweeps do not duplicate HEAD/restore work on other leaders' ranges.
                let range = self.cluster.partition_of_key(c.pk);
                if self.handles.get(range).is_some() {
                    held.insert(c, id);
                }
            }
        }
        // Snapshot active `GcBarrier`s once per round (unreadable/failed list blocks all purges).
        let barriers: Option<Vec<StoredBarrier>> = match gc_barrier::list_barriers(
            self.chunks.store(),
            self.prefix,
        )
        .await
        {
            Ok(b) => Some(b),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "queue_sweep: could not list gc-barriers; deferring permanent purges this round"
                );
                None
            }
        };

        let mut round = Round::default();
        let min_age_ms = self.min_age.as_millis() as u64;
        for _ in 0..MAX_PAGES {
            let (dirs, next) = self.chunks.list_page(cursor.as_ref(), PAGE).await?;
            for d in dirs {
                let mut candidates = Vec::with_capacity(d.chunks.len());
                for (chunk_gen, ms) in d.chunks {
                    let r = QueueChunkRef {
                        tenant: d.tenant.clone(),
                        pk: d.pk,
                        queue_id: d.queue_id,
                        epoch: d.epoch,
                        chunk_gen,
                    };
                    let entry = held.remove(&r);
                    if entry.is_some() || ms.saturating_add(min_age_ms) <= self.now_ms {
                        candidates.push((r, entry));
                    }
                }
                if !candidates.is_empty() {
                    self.decide(candidates, barriers.as_deref(), &mut round)
                        .await?;
                }
            }
            *cursor = next;
            if cursor.is_none() {
                break;
            }
        }

        // Only clear stale trash entries after a complete prefix scan (`None -> None`), and
        // only for ranges this node leads (already filtered above). Partial scans leave entries
        // on unvisited pages untouched instead of issuing an S3 HEAD per unvisited entry.
        if full_scan_start && cursor.is_none() && !held.is_empty() {
            let mut results = stream::iter(held.into_iter().map(|(r, entry)| async move {
                if self.chunks.head(&r).await?.is_none() {
                    self.trash.restore(&entry).await?;
                    Ok::<bool, StoreError>(true)
                } else {
                    Ok(false)
                }
            }))
            .buffered(SWEEP_CONCURRENCY);
            while let Some(res) = results.next().await {
                if res? {
                    round.cleared += 1;
                }
            }
        }
        Ok(round)
    }

    fn blocked_by_barrier(&self, barriers: Option<&[StoredBarrier]>, range: PartitionId) -> bool {
        match barriers {
            None => true,
            Some(list) => list.iter().any(|b| b.blocks(range, self.now_ms)),
        }
    }

    /// Processes candidates belonging to one `(tenant, pk, queue_id, epoch)` in `REF_CHECK_BATCH` chunks.
    async fn decide(
        &self,
        candidates: Vec<(QueueChunkRef, Option<EntryId>)>,
        barriers: Option<&[StoredBarrier]>,
        round: &mut Round,
    ) -> Result<(), StoreError> {
        let first = &candidates[0].0;
        let range = self.cluster.partition_of_key(first.pk);
        let Some(h) = self.handles.get(range) else {
            return Ok(());
        };
        let min_age_ms = self.min_age.as_millis() as u64;
        let keep_ms = self.keep.as_millis() as u64;

        for batch in candidates.chunks(REF_CHECK_BATCH) {
            let gens: Vec<u64> = batch.iter().map(|(r, _)| r.chunk_gen).collect();
            let asked = tokio::time::timeout(
                ASK_BOUND,
                h.queue_chunks_referenced(first.tenant.clone(), first.queue_id, first.epoch, gens),
            )
            .await;
            let token = match asked {
                Ok(Ok(Ok(token))) => token,
                // Temporarily unprovable (e.g., range splitting/merging or table moved): defer
                // without deleting or firing the `queue::delete_live` tripwire (Rule 5: keep).
                Ok(Ok(Err(why))) => {
                    tracing::debug!(
                        reason = %why,
                        "queue_sweep: deferring batch while chunk ref state is unprovable"
                    );
                    continue;
                }
                // Not leader, range changing, or timeout: keep everything in this batch.
                Ok(Err(_)) | Err(_) => continue,
            };

            enum Action {
                Hold(QueueChunkRef),
                Purge(QueueChunkRef, EntryId),
            }
            let mut actions: Vec<Action> = Vec::new();
            for (r, entry) in batch {
                if !token.unreferenced().contains(&r.chunk_gen) {
                    if let Some(entry) = entry {
                        self.release(r, entry, "queue chunk still referenced", round)
                            .await?;
                    }
                    continue;
                }
                match entry {
                    None => actions.push(Action::Hold(r.clone())),
                    // Skip S3 HEAD completely while inside retention window or blocked by GcBarrier.
                    Some(entry) if entry.created_ms().saturating_add(keep_ms) > self.now_ms => {}
                    Some(_) if self.blocked_by_barrier(barriers, range) => {
                        round.barrier_deferred += 1;
                    }
                    Some(entry) => actions.push(Action::Purge(r.clone(), entry.clone())),
                }
            }

            if actions.is_empty() {
                continue;
            }
            let token = &token;
            enum OpOutcome {
                Skipped,
                Held,
                Purged,
            }
            let mut results = stream::iter(actions.into_iter().map(|act| async move {
                match act {
                    Action::Hold(r) => {
                        let Ok(proof) = DeleteProof::queue_chunk_unreferenced(
                            token,
                            self.chunks,
                            &r,
                            min_age_ms,
                            self.now_ms,
                        )
                        .await?
                        else {
                            return Ok::<OpOutcome, StoreError>(OpOutcome::Skipped);
                        };
                        self.trash
                            .hold_in_place(
                                &EntryId::new(self.now_ms),
                                &proof,
                                "queue chunk: no QueueChunkRefs holder left (drained, deleted, or orphan)",
                            )
                            .await?;
                        Ok(OpOutcome::Held)
                    }
                    Action::Purge(r, entry) => {
                        let Ok(proof) = DeleteProof::queue_chunk_unreferenced(
                            token,
                            self.chunks,
                            &r,
                            min_age_ms,
                            self.now_ms,
                        )
                        .await?
                        else {
                            return Ok(OpOutcome::Skipped);
                        };
                        let path = self.chunks.path(&r);
                        let n = self.trash.purge_in_place(&entry, proof, &[path]).await?;
                        tracing::info!(
                            chunk = ?r,
                            objects = n,
                            "queue: really deleting an unreferenced chunk past its retention time"
                        );
                        Ok(OpOutcome::Purged)
                    }
                }
            }))
            .buffered(SWEEP_CONCURRENCY);

            while let Some(res) = results.next().await {
                match res? {
                    OpOutcome::Skipped => {}
                    OpOutcome::Held => round.held += 1,
                    OpOutcome::Purged => round.purged += 1,
                }
            }
        }
        Ok(())
    }

    async fn release(
        &self,
        chunk: &QueueChunkRef,
        entry: &EntryId,
        why: &str,
        round: &mut Round,
    ) -> Result<(), StoreError> {
        cairn_store::failpoint!("queue::delete_live");
        tracing::error!(
            chunk = ?chunk,
            reason = %why,
            "queue: in-place hold entry has lost its grounds — removing the entry"
        );
        self.trash.restore(entry).await?;
        round.released += 1;
        Ok(())
    }
}
