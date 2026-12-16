// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! SlateDB parameters: poll periods, flush, compaction, GC, the shared block cache.

use {
    super::*,
    async_trait::async_trait,
    slatedb::db_cache::{CacheFetch, CacheLoader, CacheLookup, CachedEntry, CachedKey},
    std::sync::atomic::{AtomicU64, Ordering},
};

/// Node-wide in-memory `DbCache` hit/miss totals across every range Db and reader.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DbCacheSnapshot {
    pub block_hits: u64,
    pub block_misses: u64,
    pub index_hits: u64,
    pub index_misses: u64,
    pub filter_hits: u64,
    pub filter_misses: u64,
    pub stats_hits: u64,
    pub stats_misses: u64,
}

#[derive(Default)]
struct KindCounters {
    hits: AtomicU64,
    misses: AtomicU64,
}

impl KindCounters {
    fn record_opt(&self, found: bool) {
        if found {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_lookup(&self, lookup: CacheLookup) {
        match lookup {
            CacheLookup::Hit => {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
            CacheLookup::Miss => {
                self.misses.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Wrapper around any [`DbCache`] that aggregates node-wide hit/miss counters across every
/// range `Db` and `DbReader` sharing the cache.
pub struct CountedDbCache {
    inner: Arc<dyn DbCache>,
    block: KindCounters,
    index: KindCounters,
    filter: KindCounters,
    stats: KindCounters,
}

impl CountedDbCache {
    pub fn new(inner: Arc<dyn DbCache>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            block: KindCounters::default(),
            index: KindCounters::default(),
            filter: KindCounters::default(),
            stats: KindCounters::default(),
        })
    }

    pub fn snapshot(&self) -> DbCacheSnapshot {
        let r = |a: &AtomicU64| a.load(Ordering::Relaxed);
        DbCacheSnapshot {
            block_hits: r(&self.block.hits),
            block_misses: r(&self.block.misses),
            index_hits: r(&self.index.hits),
            index_misses: r(&self.index.misses),
            filter_hits: r(&self.filter.hits),
            filter_misses: r(&self.filter.misses),
            stats_hits: r(&self.stats.hits),
            stats_misses: r(&self.stats.misses),
        }
    }
}

#[async_trait]
impl DbCache for CountedDbCache {
    async fn get_block(
        &self,
        key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        let res = self.inner.get_block(key).await?;
        self.block.record_opt(res.is_some());
        Ok(res)
    }

    async fn get_index(
        &self,
        key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        let res = self.inner.get_index(key).await?;
        self.index.record_opt(res.is_some());
        Ok(res)
    }

    async fn get_filter(
        &self,
        key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        let res = self.inner.get_filter(key).await?;
        self.filter.record_opt(res.is_some());
        Ok(res)
    }

    async fn get_stats(
        &self,
        key: &CachedKey,
    ) -> std::result::Result<Option<CachedEntry>, slatedb::Error> {
        let res = self.inner.get_stats(key).await?;
        self.stats.record_opt(res.is_some());
        Ok(res)
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.inner.insert(key, value).await;
    }

    async fn remove(&self, key: &CachedKey) {
        self.inner.remove(key).await;
    }

    fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }

    async fn close(&self) -> std::result::Result<(), slatedb::Error> {
        self.inner.close().await
    }

    async fn flush_scope(&self, db_cache_id: u64) -> std::result::Result<(), slatedb::Error> {
        self.inner.flush_scope(db_cache_id).await
    }

    async fn flush_to_disk(&self) -> std::result::Result<(), slatedb::Error> {
        self.inner.flush_to_disk().await
    }

    async fn fetch_block(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> std::result::Result<CacheFetch, slatedb::Error> {
        let fetched = self.inner.fetch_block(key, loader).await?;
        self.block.record_lookup(fetched.lookup);
        Ok(fetched)
    }

    async fn fetch_index(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> std::result::Result<CacheFetch, slatedb::Error> {
        let fetched = self.inner.fetch_index(key, loader).await?;
        self.index.record_lookup(fetched.lookup);
        Ok(fetched)
    }

    async fn fetch_filter(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> std::result::Result<CacheFetch, slatedb::Error> {
        let fetched = self.inner.fetch_filter(key, loader).await?;
        self.filter.record_lookup(fetched.lookup);
        Ok(fetched)
    }

    async fn fetch_stats(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> std::result::Result<CacheFetch, slatedb::Error> {
        let fetched = self.inner.fetch_stats(key, loader).await?;
        self.stats.record_lookup(fetched.lookup);
        Ok(fetched)
    }
}

/// Time bound on one in-memory SST metadata warm-up after taking leadership of a range.
pub const WARM_MEM_DEADLINE: std::time::Duration = std::time::Duration::from_secs(2);
const WARM_MEM_MAX_L0: usize = 8;
const WARM_MEM_MAX_SR: usize = 32;

/// Warms the node-wide in-memory `DbCache` for `db` after range takeover, bounded by `deadline`:
/// - newest L0 SSTs (up to 8): hot + derived data blocks (`0x00..0x02`), indexes, and filters;
/// - sorted run SSTs (up to 32): indexes and filters only.
///
/// Reads the SST list directly from the Db's in-memory manifest (zero extra manifest GETs).
/// Stops immediately once `deadline` elapses or the Db closes; returns the count of SSTs warmed.
pub async fn warm_sst_metadata(db: &slatedb::Db, deadline: std::time::Duration) -> usize {
    use slatedb::{CacheTarget, DbCacheManagerOps};
    let manifest = db.subscribe().borrow().current_manifest.clone();
    let l0_ids: Vec<_> = manifest
        .l0()
        .iter()
        .take(WARM_MEM_MAX_L0)
        .map(|v| v.sst.id)
        .collect();
    let sr_ids: Vec<_> = manifest
        .compacted()
        .iter()
        .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id))
        .take(WARM_MEM_MAX_SR)
        .collect();
    let l0_targets = [
        CacheTarget::data(
            crate::keyspace::HOT_AND_DERIVED_START..crate::keyspace::HOT_AND_DERIVED_END,
        ),
        CacheTarget::Index,
        CacheTarget::Filters,
    ];
    let sr_targets = [CacheTarget::Index, CacheTarget::Filters];
    let mut warmed = 0usize;
    let _ = tokio::time::timeout(deadline, async {
        for id in l0_ids {
            if db.subscribe().borrow().close_reason.is_some() {
                break;
            }
            if db.warm_sst(id, &l0_targets).await.is_ok() {
                warmed += 1;
            }
        }
        for id in sr_ids {
            if db.subscribe().borrow().close_reason.is_some() {
                break;
            }
            if db.warm_sst(id, &sr_targets).await.is_ok() {
                warmed += 1;
            }
        }
    })
    .await;
    warmed
}

/// Builds the counted node-wide cache ([`shared_db_cache`] wrapped in [`CountedDbCache`]).
pub(crate) fn counted_shared_db_cache() -> Arc<CountedDbCache> {
    CountedDbCache::new(shared_db_cache())
}

/// Block and SST metadata cache for the **whole node**, shared by every Db.
///
/// By default SlateDB builds, for **each** `Db`, a 512 MiB block cache and a 128 MiB
/// metadata cache (`DEFAULT_BLOCK_CACHE_CAPACITY`, `..._META_...`): the memory cap grows
/// with the number of ranges, 256 hot ranges is ~160 GiB. The shared cache keeps exactly
/// those two numbers but for the whole node — a node with one range costs the same as
/// before, a node with 256 ranges costs no more. Each Db keeps its own keys in the cache
/// via `db_cache_id` = range id ([`ObjectStores::open_db`]), so two ranges never read
/// each other's blocks by mistake; a hot range takes most of the cache by itself, idle
/// ranges give it back.
///
/// SlateDB 0.17 already has this API (`DbBuilder::with_db_cache`): the shared cache is a
/// matter of *using* it, not of patching.
pub fn shared_db_cache() -> Arc<dyn DbCache> {
    use slatedb::db_cache::{DEFAULT_BLOCK_CACHE_CAPACITY, DEFAULT_META_CACHE_CAPACITY};
    shared_db_cache_split(DEFAULT_BLOCK_CACHE_CAPACITY, DEFAULT_META_CACHE_CAPACITY)
}

/// Builds a node-wide shared `DbCache` sized to `total_bytes`, split 80% block cache /
/// 20% SST metadata cache (matching SlateDB's 4:1 ratio).
pub fn shared_db_cache_sized(total_bytes: u64) -> Arc<dyn DbCache> {
    let total = total_bytes.max(8 << 20);
    let meta = (total / 5).max(1 << 20);
    let block = total.saturating_sub(meta).max(4 << 20);
    shared_db_cache_split(block, meta)
}

fn shared_db_cache_split(block_bytes: u64, meta_bytes: u64) -> Arc<dyn DbCache> {
    use slatedb::db_cache::{
        foyer::{FoyerCache, FoyerCacheOptions},
        SplitCache,
    };
    let foyer = |max_capacity| -> Arc<dyn DbCache> {
        Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
            max_capacity,
            ..Default::default()
        }))
    };
    Arc::new(
        SplitCache::new()
            .with_block_cache(Some(foyer(block_bytes)))
            .with_meta_cache(Some(foyer(meta_bytes)))
            .build(),
    )
}

/// Block-cache insertion policy shared by every range Db.
///
/// On L0 flush, cache only data blocks overlapping [`crate::keyspace::Region::Hot`] (`0x00`)
/// and [`crate::keyspace::Region::Derived`] (`0x01`) together with SST indexes and filters:
/// bulk journal/state blocks (`0x02`) are written once and would otherwise evict hot status,
/// outbox, timer, and index blocks from the node-wide 512 MiB block cache. Compaction output
/// inserts only indexes and filters.
pub fn block_cache_policy() -> slatedb::BlockCachePolicy {
    use slatedb::{BlockCachePolicy, CacheTarget};
    BlockCachePolicy::default()
        .with_flush_targets(&[
            CacheTarget::data(
                crate::keyspace::HOT_AND_DERIVED_START..crate::keyspace::HOT_AND_DERIVED_END,
            ),
            CacheTarget::Index,
            CacheTarget::Filters,
        ])
        .with_compaction_output_targets(&[CacheTarget::Index, CacheTarget::Filters])
}

/// Minimum key count in an SST before SlateDB builds bloom filters (SlateDB default: 1000).
/// 64 keys × 10 bits × 2 filters is only ~160 B, so medium flushes (takeover/seal/periodic)
/// still get whole-key and prefix bloom filters while tiny 1–10 key barrier flushes skip them.
pub const MIN_FILTER_KEYS: u32 = 64;

/// Extracts the `(region, owner_pk, table)` prefix (10 bytes for `0x00`/`0x02`) or
/// `(region, index)` prefix (2 bytes for `0x01`) for SlateDB prefix bloom filters (WP-09).
///
/// Satisfies both [`slatedb::PrefixExtractor`] invariants:
/// - `Point(k)` depends only on byte 0 and `len >= n`;
/// - `Prefix(p)` returns `Some(n)` only when `p.len() >= n` so every extension `q` of `p`
///   produces the exact same `n`-byte prefix, and `None` for shorter prefixes (whole-region
///   or whole-range scans safely bypass the prefix filter with zero false negatives).
pub struct CairnPrefixExtractor;

impl slatedb::PrefixExtractor for CairnPrefixExtractor {
    fn name(&self) -> &str {
        "cairn_pk_tbl"
    }

    fn prefix_len(&self, target: &slatedb::PrefixTarget) -> Option<usize> {
        let bytes = match target {
            slatedb::PrefixTarget::Point(b) | slatedb::PrefixTarget::Prefix(b) => b.as_ref(),
        };
        match bytes.first().copied()? {
            0x00 | 0x02 if bytes.len() >= 10 => Some(10),
            0x01 if bytes.len() >= 2 => Some(2),
            _ => None,
        }
    }
}

/// Filter policies registered on every range Db, compactor, and reader:
/// 1. Default whole-key bloom filter (`"_bf"`, 10 bits/key) for point lookups and full
///    backward compatibility with SSTs written before prefix bloom filters existed.
/// 2. Prefix bloom filter (`"_bf:p=cairn_pk_tbl:wh=0"`, 10 bits/key) so `scan_prefix` on a
///    single owner's journal/state/timers/outbox skips SSTs that hold no keys for that
///    `(region, owner_pk, table)` prefix.
pub fn filter_policies() -> Vec<Arc<dyn slatedb::FilterPolicy>> {
    vec![
        Arc::new(slatedb::BloomFilterPolicy::new(10)),
        Arc::new(
            slatedb::BloomFilterPolicy::new(10)
                .with_prefix_extractor(Arc::new(CairnPrefixExtractor))
                .with_whole_key_filtering(false),
        ),
    ]
}

/// L0 view and per-key overlap caps for every range Db (paired with LZ4 SST compression
/// and the node-wide compaction concurrency semaphore).
pub const L0_MAX_SSTS: usize = 16;
pub const L0_MAX_SSTS_PER_KEY: usize = 16;

/// Per-range compaction worker concurrency limits, bounded node-wide by
/// [`default_compaction_semaphore`] so a single hot range can burst to 4 subcompactions
/// without causing multi-range OOM.
pub const COMPACTION_MAX_SUBCOMPACTIONS: usize = 4;
pub const COMPACTION_MAX_FETCH_TASKS: usize = 4;
pub const COMPACTION_BYTES_TO_FETCH: usize = 2 << 20;

/// Node-wide semaphore capping total concurrent subcompactions across all ranges on a node.
pub fn default_compaction_semaphore() -> Arc<tokio::sync::Semaphore> {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    Arc::new(tokio::sync::Semaphore::new((cores * 2).max(4)))
}

/// Periods of SlateDB's **background poll** loops on a partition that is leading.
///
/// This is most of the cost of an **idle** partition: with no writes there is no WAL
/// flush, but SlateDB still reads the manifest and the compaction queue periodically —
/// each one a paid request to the object store, multiplied by the number of partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PollIntervals {
    /// The writer's `Settings::manifest_poll_interval`.
    pub manifest: std::time::Duration,
    /// `CompactorOptions::poll_interval`: the coordinator reads the manifest and decides
    /// whether compaction is needed.
    pub compactor: std::time::Duration,
    /// `CompactionWorkerOptions::compactions_poll_interval`: the in-process worker reads
    /// `.compactions` looking for work.
    pub compaction_worker: std::time::Duration,
    /// SlateDB's GC period for each Db (all directories) — see [`DEFAULT_GC_INTERVAL`].
    pub gc: std::time::Duration,
    /// The longest an idle Db's GC may skip its turn (fork: `idle_skip_max`) — see
    /// [`DEFAULT_GC_INTERVAL`].
    pub gc_idle_skip_max: std::time::Duration,
    /// GC's `min_age`: objects younger than this are not deleted. SlateDB's default
    /// (5 minutes); only changed when measuring with divided periods.
    pub gc_min_age: std::time::Duration,
}

impl PollIntervals {
    /// SlateDB 0.17's defaults — kept for comparison measurements.
    pub const SLATEDB: Self = Self {
        manifest: std::time::Duration::from_secs(1),
        compactor: std::time::Duration::from_secs(5),
        compaction_worker: std::time::Duration::from_secs(5),
        gc: std::time::Duration::from_secs(600),
        gc_idle_skip_max: std::time::Duration::ZERO,
        gc_min_age: std::time::Duration::from_secs(300),
    };

    /// Every period divided by `factor` — to **measure** the long-term cost of the safety
    /// nets (hourly, daily periods) in a window of a few dozen seconds and then multiply
    /// back. For measurement only; never run for real with divided periods.
    pub fn scaled(self, factor: u32) -> Self {
        let f = factor.max(1);
        Self {
            manifest: self.manifest / f,
            compactor: self.compactor / f,
            compaction_worker: self.compaction_worker / f,
            gc: self.gc / f,
            gc_idle_skip_max: self.gc_idle_skip_max / f,
            gc_min_age: self.gc_min_age / f,
        }
    }
}

/// Default WAL flush period.
///
/// **This is the latency floor of every commit**, so it is a number worth understanding
/// rather than an anonymous constant. `PartitionWriter::commit` waits for
/// `await_durable()`, and a write is only durable once the WAL is flushed; SlateDB
/// flushes periodically, so a commit costs half a period on average and a full period at
/// worst. SlateDB's default is 100ms, and with a few commits per invocation that is half
/// a second per call — measurable, and the largest part of the measured number
/// (`harness/bench`).
///
/// 10ms is the opposite trade-off: flushing more often means **batching less**, i.e.
/// more, smaller WAL objects on the store. On `file://` that part is almost free; on S3
/// they are paid requests (`docs/benchmarks.md` lists the drivers that measure it). Anyone
/// running production on a real object store should tune `--flush-interval-ms` after
/// reading their own numbers, not trust this one.
pub const DEFAULT_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// Cairn's default background poll periods: **every safety net of a range at 1 hour**,
/// an idle Db's GC skipping its turn for up to 24 hours — the long-term marginal cost of
/// an idle range is ~0.002 request/s.
///
/// Every background job of a range already has an **event-driven** path; polling only
/// catches what no event reports — things done by **another process**, which cairn does
/// not have:
///
/// - **Writer manifest — 1 h.** Compaction results arrive through the F2 signal. The
///   remaining job of this period used to be: an old writer standing still **detecting
///   by itself that it was fenced** when both layer 1 (clock-based validity) and layer 2
///   (the session renewal loop) fall short. That job now belongs to the session's
///   **owner-record watch** (`session/`, [`crate::LeaseConfig::with_owner_watch`]): the
///   notice from whoever takes the range, the coordinator's `view`, plus a
///   conditional-GET net every 1 minute (before that, a LIST of `owners/` every TTL);
///   when it sees the range has moved to another session it revokes the grant — as soon
///   as it is told (`failover.rs`) and without polling per range. In a single process
///   nobody else writes the Db, and the old writer's writes always fail the CAS
///   (`writer_epoch`). The writer's reads see a manifest up to 1 h late only when
///   **another** process changes the manifest — which does not happen in cairn; GC keeps
///   replaced SSTs for at least `min_age` + the compactor's checkpoint age (15 minutes),
///   and in-process compaction tells the writer at once.
/// - **Compaction coordinator — 1 h.** New L0 arrives through the signal; jobs of a dead
///   worker are reclaimed in the 1 s `commit_compacted` loop (F2). Polling only catches
///   compactions submitted by another process.
/// - **Compaction worker — 1 h.** New work arrives through the signal; polling only
///   catches work released by another worker — cairn only has the embedded worker.
/// - **GC — 1 h, skipping its turn when the Db has not changed** (fork `idle_skip_max`):
///   see [`DEFAULT_GC_INTERVAL`].
///
/// Cost per round (measured): manifest poll ~2 requests, coordinator ~3.4, worker ~1.9,
/// one GC pass ~23. An idle range, long term: (2 + 3.4 + 1.9)/3600 + 23/86 400 ≈ 0.0023
/// request/s — instead of ~0.064 at periods of 60 s / 300 s / 300 s / GC 1 h.
pub const DEFAULT_POLLS: PollIntervals = PollIntervals {
    manifest: std::time::Duration::from_secs(3600),
    compactor: std::time::Duration::from_secs(3600),
    compaction_worker: std::time::Duration::from_secs(3600),
    gc: DEFAULT_GC_INTERVAL,
    gc_idle_skip_max: std::time::Duration::from_secs(24 * 3600),
    gc_min_age: std::time::Duration::from_secs(300),
};

/// Heartbeat period of the in-process compaction worker: **2 s** (SlateDB: 10 s).
///
/// A compaction job of a process that died stays in `Running` until its heartbeat is
/// older than [`COMPACTION_HEARTBEAT_TIMEOUT`]; meanwhile the coordinator refuses every
/// other L0 compaction of the tree. A range reopened after failover whose L0 has already
/// hit the cap has **writes stalled** for that whole time (F2: reclaiming runs in the
/// 1 s `commit_compacted` loop, no longer waiting for the 300 s poll — but it still waits
/// for the heartbeat to expire). The heartbeat only runs while the worker holds a job:
/// a GET + CAS of `.compactions` every 2 s while compacting, nothing when idle.
pub const COMPACTION_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(2);

/// Heartbeat expiry of a compaction job: **10 s** (SlateDB: 30 s) — the bound of the
/// write stall after failover described above. Five heartbeat periods: an engine thread
/// busy for a few seconds (several ranges share a thread) does not get a live worker's
/// job wrongly reclaimed; and a wrong reclaim only wastes work anyway — the worker loses
/// ownership, its result is dropped, the job runs again; no data is wrong.
pub const COMPACTION_HEARTBEAT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// SlateDB's GC period for each Db: **1 hour** instead of the default 10 minutes — and an
/// **idle** Db **skips its turn** for up to 24 hours.
///
/// One GC pass of a Db costs **~23 requests** (~9 manifest GETs, ~10 other GETs, ~4
/// LISTs; measured) even with nothing to delete. At 1 hour that is ~0.006 request/s per
/// range — the largest of the remaining background loops. The fork
/// (`GarbageCollectorOptions::idle_skip_max`) lets a GC running in the same process as
/// the Db skip its turn when the Db's in-memory manifest has not changed since the
/// previous pass, no checkpoint has just expired, and the previous pass ran a full
/// `min_age` after the last change (so it has already deleted the youngest garbage). A
/// busy range still runs GC every hour; an idle range runs two passes after its last
/// change and then one pass every 24 hours: ~23/86 400 ≈ 0.0003 request/s.
///
/// The 1 hour period: garbage (SSTs replaced by compaction, WAL already in L0) lingers
/// at most an hour longer — negligible storage cost, the total number of delete requests
/// does not change. `min_age` keeps its default of 5 minutes.
pub const DEFAULT_GC_INTERVAL: std::time::Duration = std::time::Duration::from_secs(3600);

/// SlateDB's default GC options, every enabled task running every `polls.gc`, an idle Db
/// skipping its turn for up to `polls.gc_idle_skip_max` (see [`DEFAULT_GC_INTERVAL`]),
/// and an initial startup delay staggered deterministically per range in
/// `[min(gc/4, 5m), min(gc/4, 5m) + min(gc/4, 10m))`.
pub(super) fn gc_options(
    polls: &PollIntervals,
    range: u32,
) -> slatedb::config::GarbageCollectorOptions {
    let every = polls.gc;
    let initial_delay = (!every.is_zero()).then(|| {
        let base = (every / 4).min(std::time::Duration::from_secs(300));
        let spread = (every / 4).min(std::time::Duration::from_secs(600));
        // Deterministic Knuth multiplicative hash spreads ranges evenly without touching
        // any RNG state (preserves deterministic simulation traces).
        let frac = u64::from(range.wrapping_mul(2_654_435_761)) % 1024;
        base + spread.mul_f64(frac as f64 / 1024.0)
    });
    let mut o = slatedb::config::GarbageCollectorOptions {
        idle_skip_max: (!polls.gc_idle_skip_max.is_zero()).then_some(polls.gc_idle_skip_max),
        initial_delay,
        ..Default::default()
    };
    for dir in [
        &mut o.manifest_options,
        &mut o.wal_options,
        &mut o.compacted_options,
        &mut o.compactions_options,
    ]
    .into_iter()
    .flatten()
    {
        dir.min_age = polls.gc_min_age;
    }
    for dir in [
        &mut o.manifest_options,
        &mut o.wal_options,
        &mut o.wal_fence_options,
        &mut o.compacted_options,
        &mut o.compactions_options,
    ]
    .into_iter()
    .flatten()
    {
        dir.interval = Some(every);
    }
    if let Some(detach) = &mut o.detach_options {
        detach.interval = Some(every);
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cairn_prefix_extractor_matches_keyspace_regions() {
        use slatedb::{PrefixExtractor, PrefixTarget};
        let ext = CairnPrefixExtractor;
        let hot_key = Bytes::from_static(&[0x00, 1, 2, 3, 4, 5, 6, 7, 8, 0x01, 0xAA]);
        let bulk_key = Bytes::from_static(&[0x02, 1, 2, 3, 4, 5, 6, 7, 8, 0x02, 0xBB]);
        let derived_key = Bytes::from_static(&[0x01, 0x05, 0xCC]);
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Point(hot_key.clone())),
            Some(10)
        );
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Prefix(hot_key.slice(..10))),
            Some(10)
        );
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Prefix(hot_key.slice(..9))),
            None
        );
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Point(bulk_key.clone())),
            Some(10)
        );
        assert_eq!(ext.prefix_len(&PrefixTarget::Prefix(bulk_key)), Some(10));
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Point(derived_key.clone())),
            Some(2)
        );
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Prefix(derived_key.slice(..2))),
            Some(2)
        );
        assert_eq!(
            ext.prefix_len(&PrefixTarget::Prefix(derived_key.slice(..1))),
            None
        );
        assert_eq!(ext.prefix_len(&PrefixTarget::Prefix(Bytes::new())), None);
    }

    #[test]
    fn block_cache_policy_keeps_hot_and_derived_only_on_flush() {
        let p = block_cache_policy();
        assert_ne!(p, slatedb::BlockCachePolicy::default());
        assert_eq!(
            p,
            slatedb::BlockCachePolicy::default()
                .with_flush_targets(&[
                    slatedb::CacheTarget::data(b"\x00".as_slice()..b"\x02".as_slice()),
                    slatedb::CacheTarget::Index,
                    slatedb::CacheTarget::Filters,
                ])
                .with_compaction_output_targets(&[
                    slatedb::CacheTarget::Index,
                    slatedb::CacheTarget::Filters,
                ])
        );
    }

    #[tokio::test]
    async fn counted_db_cache_tracks_misses_by_kind() {
        let cache = counted_shared_db_cache();
        let key = CachedKey::from((
            slatedb::manifest::SsTableId::from(ulid::Ulid::from(1u128)),
            0u64,
        ));
        assert!(cache.get_block(&key).await.unwrap().is_none());
        assert!(cache.get_index(&key).await.unwrap().is_none());
        assert!(cache.get_filter(&key).await.unwrap().is_none());
        assert!(cache.get_stats(&key).await.unwrap().is_none());
        let snap = cache.snapshot();
        assert_eq!(
            snap,
            DbCacheSnapshot {
                block_misses: 1,
                index_misses: 1,
                filter_misses: 1,
                stats_misses: 1,
                ..Default::default()
            }
        );
    }
}
