# RFC 0007: `Index::Running` (`0x82`), Fast `restore_flow`, and Safe Open Parallelism

- **Status:** Accepted (Wave 4 / WP-14)
- **Date:** 2026-12-16
- **Affects:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-cloud` (`GATES`)

---

## 1. Problem

When a node takes leadership of a range (after failover, rebalance, or split/merge), two
background startup scans currently scale with the **total retained invocation history** (`H`,
potentially millions of `Completed`/`Failed` rows across a 7-day retention window) rather than
with **live concurrency** (`R`):

1. **`recover` (`Engine::runnable_chunk`)** scans `Index::Invocations` (`0x01 || 0x09`), which
   keeps a live row for every `Completed` and `Failed` invocation until retention purge.
   Compaction never drops those rows because they are live; every failover walks all `H` rows
   in 1,024-row chunks just to find the `R << H` invocations whose status tag is `Running` (`0`).
2. **`restore_flow` (`Engine::restore_chunk`)** also walks `Index::Invocations` (`0x01 || 0x09`)
   across all `H` retained rows to find unfinished invocations, and then issues one point-GET
   of `Table::VQueueIndex` (`0x00 || pk || 0x12 || id`) per unfinished invocation. Because
   the scheduler grant gate stays closed until `restore_flow` finishes, first-turn latency after
   takeover grows linearly with `H`.
3. **Range open (`node/spawner.rs`)** performs two independent read-only object-store GETs
   sequentially (`cluster.reload()` followed by `migrate::ensure_known()`), and delays
   background SST metadata/disk cache warm-up by an artificial `WARM_DELAY = 5 s`.

---

## 2. Design

### 2.1 `Index::Running` (`0x82`) in `Region::Derived`

Add a new derived index in `cairn-store::keyspace::Index`:

```text
0x01 || 0x82 || id[24]  ->  (empty)
```

- **Membership:** Contains **only** invocations whose current `Table::InvocationStatus` tag is
  `STATUS_RUNNING` (`0`). Both `Suspended` (`2`), `Paused` (`4`), `Completed` (`1`/`5`/`6`), and
  `Failed` (`3`) invocations are absent.
- **Maintenance:** Maintained atomically in `Mutations::set_invocation_status` and
  `Mutations::clear_invocation_status`:
  - `tag == STATUS_RUNNING` ⇒ `put(ix_running(id), &[])`
  - any other tag (or `clear_invocation_status`) ⇒ `delete(ix_running(id))`
  - Maintained unconditionally by new binaries (even while gate 17 is still off during a
    rolling upgrade) so `0x82` is already warm when the operator flips the gate.
- **Compaction-friendly:** Because finished invocations delete their `0x82` row, normal L0/L1
  compaction drops those tombstones; the steady-state size of `Index::Running` is `O(live_running)`.
- **Derived rebuild:** Added to `Index::REBUILT` so `PartitionWriter::rebuild_derived` (after
  split/merge) populates `Index::Running` from `Table::InvocationStatus` rows with tag `0`.

### 2.2 Dedicated Ready Marker `0x01 || 0xFB` (`Index::RunningReady`)

**Why NOT bump `0x01 || 0xFF` (`Index::Ready`):**
`PartitionWriter::ensure_derived` checks `derived_marker() == Some(marker)`. Changing the
`0x01 || 0xFF` marker format would force a **full `rebuild_derived`** (scanning the entire
`Region::Hot` and deleting/rewriting all 13 existing derived indexes) on every existing range
during an upgrade.

Instead, introduce a dedicated derived range marker:

```text
0x01 || 0xFB  ->  <same (range_id, gen) marker bytes as 0x01 || 0xFF>
```

- Because `0x01 || 0xFB` lives in `Region::Derived`, SlateDB multi-range projection/union
  filters it out on split/merge just like `0x01 || 0xFF`.
- Writing and trusting `0x01 || 0xFB` is **strictly gated on gate 17 (`running_index_on`)**
  via `PartitionWriter::ensure_derived_with_running_index(marker, running_index_on)` and
  `rebuild_derived_with_running_index(marker, running_index_on)`:
  - **While gate 17 is OFF (`running_index_on == false`):** `ensure_derived_with_running_index`
    and `rebuild_derived_with_running_index` do **not** write `0x01 || 0xFB` (and delete any
    stale `0x01 || 0xFB` found on disk), and leave `running_index_ready == false`. This
    prevents an older pre-17 binary that later takes leadership during a rolling upgrade from
    leaving a stale `0x01 || 0xFB` behind that would cause a post-gate-17 open to skip
    backfilling `Index::Running`.
  - **Once gate 17 is ON (`running_index_on == true`, `min_binary >= 17`):**
    - `rebuild_derived_with_running_index` deletes `0x01 || 0xFB` in step 1 alongside
      `0x01 || 0xFF`, populates `Index::Running`, and writes both `0x01 || 0xFF` and
      `0x01 || 0xFB` atomically in step 4.
    - On an existing range where `0x01 || 0xFF` already matches `marker` but `0x01 || 0xFB`
      does **not** match `marker` (a range last rebuilt before gate 17 was enabled):
      `ensure_derived_with_running_index` runs a lightweight **one-pass backfill**
      (`backfill_running_index`):
      1. Delete any stale `Index::Running` rows.
      2. Scan `Index::Invocations` (`0x01 || 0x09`, already small derived region — never
         `Region::Hot`) and write `ix_running(id)` in 1,024-row batches for every row with
         tag `STATUS_RUNNING`.
      3. Write `0x01 || 0xFB = marker`.
      4. Never touch `0x01 || 0xFF` or any of the other 13 derived indexes.

### 2.3 One-Way Migration Gate Step 17 (`index/running`)

Add `MIGRATIONS` step 17:

- `RUNNING_INDEX: u32 = 17`, `RUNNING_INDEX_NAME: &str = "index/running"`, `Run::Gate`.
- `cluster-version` line: `running_index=on`.
- `ClusterVersion::running_index_on(&self) -> bool`: `self.running_index && self.min_binary >= RUNNING_INDEX`.
- Fresh clusters auto-enable `running_index=on` and `min_binary >= 17` in `run_cluster_with`.
- Existing clusters enable via `cairn-ctl cluster enable-running-index --apply` (failpoint
  `ctl::enable_running_index::raised`, `lower_min_binary` floor pinned at 17, exposed as
  `"runningIndex"` in `GET /admin/cluster-version` and synced in `cairn-cloud`'s `GATES`).

**Why a gate is mandatory:**
During a rolling upgrade, an older binary (knowing up to step 16) that takes leadership of a
range will **not** maintain `Index::Running` (`0x82`) while leaving `0x01 || 0xFB` intact from
an earlier new-binary term. If a new binary trusted `0x82` merely because `0x01 || 0xFB` was
present, invocations started by the older binary would be invisible to `recover`!

Therefore, `Engine::running_index_active()` is true **if and only if BOTH hold**:
1. Gate 17 (`index/running`) was on at range open (`self.running_index == true`, which
   guarantees `min_binary >= 17` so no pre-17 binary can start or lead any range); **AND**
2. `PartitionWriter::running_index_ready()` is true (`0x01 || 0xFB` matched or was backfilled/rebuilt
   at open).

When either condition is false, `runnable_chunk` falls back to scanning `Index::Invocations`
(`0x09`) exactly as before.

### 2.4 Fast `restore_flow` via Direct `Index::VQueue` Scan

When `Engine::running_index_active()` is true, `restore_flow` scans `Index::VQueue`
(`0x01 || 0x08`) directly in bounded chunks (`Engine::restore_flow_chunk` with `RestoreCursor::VQueue(Option<Vec<u8>>)`):

- Each `Index::VQueue` key already encodes `(queue, stage, seq, id)` (`parse_ix_vqueue`), so
  `restore_flow` decodes `VQueueRow` directly with **zero `Table::VQueueIndex` point-GETs**
  and skips all `Completed`/`Failed` history in `Index::Invocations`.
- Preserves the exact M4 (`Action::RestoreOne`) concurrency contract: each chunk asks the
  lifecycle core `Event::LeaderUp`, commits stage changes (`apply_stages`) and restores VO
  locks (`Scheduler::restore_lock`) within the same engine hold, then releases the engine
  between chunks.
- When `running_index_active()` is false, `restore_flow_chunk` falls back to `restore_chunk`
  over `Index::Invocations` (`RestoreCursor::ById(Option<InvocationId>)`).

### 2.5 Safe Range-Open Parallelism (Preserving NW-4 / C6 / C7)

In `crates/cairn-server/src/node/spawner.rs`:

1. Parallelize the two independent read-only metadata GETs on range open via
   `tokio::try_join!(cluster.reload(), migrate::ensure_known(...))` on the first `Need::Entry`
   step (discarding `cv` if the range is `Plan::Gone`). Keep `run_range_db` strictly before
   `adopt_shared_wal`, and keep `flush_through` + `prune_wal_segments` strictly before serving
   so **NW-4, C6, and C7** (`docs/design/decisions.md:394–515`, model M3) remain untouched.
2. Lower `WARM_DELAY` from `5 s` to `0 s` so `warm_sst_metadata` and `warm_disk_cache` start
   immediately on the background runtime without competing with the open critical path.

---

## 3. Compatibility and Verification

- **Format 10 compatibility:** Opening the frozen format-10 fixture (`format_fixture`) works
  without error; its `cluster-version` has `running_index` off, so `recover` and `restore_flow`
  safely use the fallback path while `ensure_derived` backfills `0x01 || 0xFB` in one pass
  without triggering a full `rebuild_derived`.
- **Mixed-binary safety:** Gate off ⇒ `0x82` is written on transitions, never trusted for
  recovery. Gate on (`min_binary >= 17`) ⇒ pre-17 binaries refuse to start; `recover` scans
  only `0x82` and `restore_flow` scans only `0x08`.
- **M3 & M4 invariants:** No change to shared-WAL takeover fencing (`flush_through` +
  `prune_wal_segments` before serving) or lifecycle state transitions.

---

## 4. Deviations from the accepted version

- **`0x01 || 0xFB` is written only when gate 17 (`running_index_on`) is ON:** Originally §2.2
  proposed writing `0x01 || 0xFB` unconditionally on every range open. If a pre-17 binary took
  leadership during a rolling upgrade after a new binary had already written `0x01 || 0xFB`,
  enabling gate 17 later would see the stale marker and skip `backfill_running_index`, missing
  invocations created by the pre-17 binary. `ensure_derived_with_running_index` and
  `rebuild_derived_with_running_index` therefore write `0x01 || 0xFB` strictly when gate 17 is
  enabled (and delete any stale `0x01 || 0xFB` while gate 17 is off).
- **`WARM_DELAY` set to `2 s` instead of `0 s`:** Running `warm_sst_metadata` at `t = 0` raced
  with `restore_flow`, `recover`, and the first post-takeover turns, causing concurrent duplicate
  SST block GETs (`cairn-server::open_cost::opening_a_range_reads_each_sst_block_once` caught
  `1/17` repeated block GETs). Setting `WARM_DELAY = Duration::from_secs(2)` (down from `5 s`)
  still starts warm-up 2.5× earlier while keeping takeover free of duplicate SST reads.
