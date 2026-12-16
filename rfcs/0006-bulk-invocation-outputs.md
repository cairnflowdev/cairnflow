# RFC 0006: Bulk Invocation Outputs (`Table::InvocationOutput = 0x29`)

- **Status:** Accepted
- **Date:** 2026-12-16
- **Gate:** `MIGRATIONS` step 16 (`outputs/bulk`, `Run::Gate`)
- **Affected crates:** `cairn-store`, `cairn-engine`, `cairn-query`, `cairn-server`

## 1. Motivation

`Table::InvocationStatus` (`0x01`) lives in `Region::Hot` (`0x00`) because `PartitionWriter::rebuild_derived` scans the entire hot region to reconstruct `Index::Invocations` and query indexes after a split or merge, and `cairn-query` / lifecycle paths point-read `Table::InvocationStatus` for status tags, completion timestamps, and failure messages.

Before this change, `InvocationStatus::Completed(InvocationOutput::Inline(bytes))` stored the entire inline output payload directly inside `Table::InvocationStatus` (up to `seal_bytes = 256 KiB` when `values/segmented` is enabled, or up to `max-payload` otherwise). Under workloads with 8–256 KiB outputs retained for hours or days, `Region::Hot` bloats with multi-kilobyte response payloads:

- `rebuild_derived` during range split/merge must stream all those output bytes even though it only inspects the 1-byte status tag and 8-byte timestamp.
- Hot-region SSTs grow much larger, increasing compaction write amplification and evicting small metadata/status/queue blocks from the block cache.
- Point reads that only inspect status (`is_terminal`, `status_at`, `cairn-query` `sys_invocation`, `admit` dedupe) decode and copy the full output payload unnecessarily.

## 2. Design

### 2.1 Keyspace layout

Introduce `Table::InvocationOutput = 0x29` placed in **`Region::Bulk` (`0x02`)** via `region_of`:

```text
Key:   0x02 || owner_pk(u64 BE) || 0x29 || invocation_id(24B)
Value: raw output bytes (identical to Inline(Bytes))
```

Because `owner_pk = partition_key_of(id)`, `Table::InvocationOutput` rows follow their invocation across range splits and merges via SlateDB's multi-range projection (`owned_ranges`), while remaining completely outside `Region::Hot` scans (`rebuild_derived`).

### 2.2 Hot status pointer (`COMPLETED_BULK = 6`)

Add status tag `COMPLETED_BULK = 6` to `InvocationStatus`:

```text
0x00 || owner_pk || 0x01 || id  ->  6u8 || at_ms(u64 BE) || output_len(u32 BE)   (13 bytes)
```

`InvocationOutput` gains a third variant:

```rust
pub enum InvocationOutput {
    Inline(Bytes),
    Segmented(SegmentedOutput),
    /// Stored in `Table::InvocationOutput` (`0x29`, `Region::Bulk`).
    Bulk { len: u32 },
}
```

- `InvocationStatus::decode` stays synchronous and zero-I/O, returning `Completed(InvocationOutput::Bulk { len })`.
- `is_settled_tag`, `decode_at`, `tag_class`, `tag_name`, and `tag_is_finished` treat `COMPLETED_BULK` identically to `COMPLETED` / `COMPLETED_SEGMENTED`.
- Status-only paths (`status_at`, `cairn-query` `sys_invocation`, `rebuild_derived`, `admit` existence checks, `purge`, `ctl verify` query-index check) never touch `Region::Bulk`.
- Payload-reading paths (`Engine::status`, `Engine::status_meta`, `Engine::archive_snapshot`, `apply_finish` terminal safety net, `FollowerCache::status`/`status_times`) resolve `InvocationOutput::Bulk { len }` asynchronously into `InvocationOutput::Inline(bytes)` by reading `Table::InvocationOutput`.

### 2.3 Inline threshold & `block_cache_policy` trade-off

`cairn-store/src/config/tuning.rs` configures `block_cache_policy` so `Region::Bulk` (`0x02`) blocks are **not** inserted into `FoyerCache` during L0 flush (protecting the cache from journal/state flush churn). Moving *all* outputs to `0x02` would therefore cause an extra cold S3 GET when an `/invoke` waiter or `attach` reads a small RPC output right after an L0 flush.

To eliminate that regression while still keeping `Region::Hot` compact:

1. **`INLINE_OUTPUT_CAP = 4 KiB` (`4096` bytes):** Outputs `<= 4 KiB` stay inline in `Table::InvocationStatus` (`0x00`), keeping small RPC results single-read and flush-cached. Only inline outputs `> 4 KiB` (and below `seal_bytes`, where `values/segmented` already moves them to segment objects) spill to `Table::InvocationOutput` (`0x02`).
2. **Selective read-side caching (`BULK_OUTPUT_CACHE_MAX = 64 KiB`):** When `RangeStore::get_with_cache(key, cache_blocks)` reads `Table::InvocationOutput`, it passes `ReadOptions { cache_blocks: len <= 64 KiB, .. }`. Repeat `attach` / retry / follower reads of medium outputs (4–64 KiB) hit `FoyerCache` after the first read, while large outputs (> 64 KiB) never pollute the block cache.

### 2.4 Purge, tenant purge, archive, and verification

- **`Engine::purge`:** Deletes `Table::InvocationOutput` (`clear_invocation_output(id)`) in the same commit as `clear_invocation_status(id)`.
- **`tenant_purge`:** `Table::InvocationOutput` is non-resolver (`is_resolver = false`) in `Area::Bulk`, resolved to its tenant via `parse_invocation_output(key)` → `tenant_of_id` in pass 1 while `Table::InvocationStatus`/`Table::InvocationMeta` are still present.
- **`Engine::archive_snapshot`:** If the stored status is `COMPLETED_BULK`, resolves `Table::InvocationOutput` and re-encodes the archived status as self-contained `COMPLETED` inline bytes so archive readers remain decoupled from live DB tables.
- **`cairn-ctl verify`:** Verifies that every `COMPLETED_BULK` status row has a matching `Table::InvocationOutput` row of the declared byte length, and reports orphan `Table::InvocationOutput` rows without a live status row (respecting `deleting` tenants).

## 3. Rolling Upgrade Plan (`MIGRATIONS` step 16)

- Add `OUTPUTS_BULK = 16`, name `"outputs/bulk"`, `Run::Gate`, `cluster-version` line `outputs_bulk=on`.
- While the gate is **off** (rolling upgrade with binaries knowing `< 16`): new binaries **never** write `COMPLETED_BULK` or `Table::InvocationOutput` (all inline outputs stay in `Table::InvocationStatus`), while already knowing how to read and purge `Table::InvocationOutput`.
- Once every node reports `knows >= 16`, `cairn-ctl cluster enable-outputs-bulk --apply` raises `min_binary = 16` (blocking older binaries that would fail to decode tag `6` or leak `0x29` on purge) and sets `outputs_bulk=on`.
- Newly created clusters enable `outputs_bulk=on` at initialization (`run_cluster`), matching all prior one-way gates.
- One-way gate: `lower-min-binary` refuses to drop below `16` while `outputs_bulk=on`.
- No data migration is required for pre-existing `COMPLETED` rows; they remain readable forever alongside new `COMPLETED_BULK` rows.

## 4. Deviations from the accepted version

None.
