# RFC 0004: Opt-In Keyed Debounce and Singleton Coalescing for Durable Queues

- **Status:** Accepted
- **Scope:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, SDKs (`typescript`, `python`, `go`), CLI (`cairn`), Console UI (`ui/`)
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen). Introduces one-way migration gate `queues/coalesce` (step 15 of `MIGRATIONS`) gating `QueueRow` v3, `QueueHeadRow` v2, and three `Region::Bulk` entity tables: `Table::QueueDebounce` (`0x26`), `Table::QueueDebounceDue` (`0x27`), and `Table::QueueKeyInFlight` (`0x28`).

## 1. Summary

High-frequency producers (document editors, webhook bursts, RAG re-indexing pipelines, billing syncs, and AI agent drafts) often enqueue dozens of updates for the same entity key (`doc-42`, `user-7`) within a few seconds. Processing every intermediate event wastes LLM tokens and external API quota, and can cause stale work to overwrite newer state.

This RFC adds two composable, strictly opt-in coalescing primitives to durable queues (RFC 0001):

1. **Keyed Trailing-Edge Debounce (`debounceMs`, optional `debounceMaxWaitMs`):** holds at most one pending message per `(queue, key)` until `debounceMs` elapses without a newer enqueue for that key (or `debounceMaxWaitMs` elapses since the first message in the burst). Newer messages for the same key replace the pending payload (*latest-wins*) and extend the deadline.
2. **Keyed Singleton Execution (`singletonMode: "skip" | "cancel"` on scoped queues):** ensures at most one live invocation spawned by this queue runs per `key` at a time:
   - `"skip"`: if a live invocation for `(queue, key)` already exists when a new message is ready to fire, drop the duplicate trigger without spawning a second run.
   - `"cancel"`: if a live invocation for `(queue, key)` already exists when a new message is ready to fire, admit the new invocation and atomically stage an `OutboxEntry::Cancel` (hard cancel `572`, executed via `cairn_lifecycle::step` in `turn/life.rs`) against the older invocation.

Both features pay **zero overhead** on queues that do not configure them, preserve all Cairnflow durability, lifecycle, and split/merge invariants (INV-3: all pending debounce state lives in SlateDB state tables owned by `queue_pk`, never in leader RAM; all lifecycle transitions go through `turn/life.rs`), and integrate cleanly with `ratePerSec`, `maxInFlight`, `deadLetterQueue`, and `onFailure` (RFC 0003).

## 2. Non-Goals

- Adding a general-purpose CEL expression evaluator or dynamic event-bus router. Coalescing keys use the existing per-message `key` field (falling back to `target.key`).
- Debouncing across multiple distinct queues or across different tenants/scopes.
- Combining `debounceMs > 0` or `singletonMode` with `batchSize > 1`, or combining `debounceMs > 0` with `batchWindowMs > 0` (rejected with `400`).
- Combining `singletonMode: "cancel"` with `maxInFlight > 0` in v1 (rejected with `400`, preventing saturation deadlocks and temporary `in_flight` overshoot — see §4.2).
- Supporting `singletonMode` on `WorkflowRun` targets (rejected with `400` — see §4.2).
- Changing `DATA_FORMAT`.

## 3. Migration Gate and Row Formats

### 3.1 Migration Gate: `queues/coalesce` (Step 15)

A new `Run::Gate` entry is appended to `MIGRATIONS` (`crates/cairn-store/src/migrate.rs`):

- `QUEUES_COALESCE = 15`, `QUEUES_COALESCE_NAME = "queues/coalesce"`
- `cluster-version` line: `queues_coalesce=on` (absent ≡ off)
- `ClusterVersion::queues_coalesce_on()` returns `self.queues_coalesce && self.min_binary >= QUEUES_COALESCE`
- Fresh buckets enable `queues/coalesce` automatically alongside `queues/table` and `queues/dlq`; existing clusters enable it via `cairn-ctl cluster enable-queues-coalesce --apply` after rolling out binaries with `knows >= 15` (the command requires `cv.queues_on()` to be enabled first).
- Setting `debounceMs > 0`, `debounceMaxWaitMs > 0`, or `singletonMode` on `PUT /queues/{name}` while `queues_coalesce_on()` is `false` returns `409 Conflict` (`queues_coalesce_disabled`).
- **Rolling upgrade floor (`crates/cairn-server/src/ctl.rs` `lower_min_binary`):** when `cv.queues_coalesce` is `true`, the minimum binary floor is pinned to `>= QUEUES_COALESCE` (`15`) so a `knows <= 14` binary can never boot on a cluster containing `QueueRow` v3, `QueueHeadRow` v2, or tables `0x26..0x28`.
- `GET /cluster` (`ingress/admin.rs`), `cairn-ctl cluster version` (`ctl.rs`), and range startup (`node/spawner.rs`) expose and propagate `queuesCoalesce` / `cv.queues_coalesce_on()`.

### 3.2 `QueueRow` v3 (`crates/cairn-engine/src/queue.rs`)

Three optional fields are added to `QueueRow`:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SingletonMode {
    /// Drop a new fire when an invocation for `(queue, key)` is already live.
    Skip = 1,
    /// Admit the replacement and stage `OutboxEntry::Cancel` for the older live invocation.
    Cancel = 2,
}

// Appended to QueueRow:
pub debounce_ms: u64,                  // 0 = off
pub debounce_max_wait_ms: u64,         // 0 = auto: min(debounce_ms * 4, MAX_DEBOUNCE_MS)
pub singleton_mode: Option<SingletonMode>,
```

- **Encoding compatibility:**
  - When `debounce_ms == 0`, `debounce_max_wait_ms == 0`, and `singleton_mode.is_none()`, `QueueRow::encode()` continues to emit `ROW_VERSION = 1` (or `ROW_VERSION_V2 = 2` when `dead_letter_queue` or `on_failure` is set) verbatim, and `QueueRow::config_hash()` is unchanged.
  - Otherwise `QueueRow::encode()` emits `ROW_VERSION_V3 = 3` appending the three fields after the v2 fields (and `config_hash()` appends them under a domain separator).
  - `QueueRow::decode()` accepts v1, v2 (`ver >= ROW_VERSION_V2`), and v3 (`ver >= ROW_VERSION_V3`) strictly, followed by `check_eof`.

### 3.3 `QueueHeadRow` v2 (`crates/cairn-engine/src/queue.rs`)

Two `u64` fields are appended to `QueueHeadRow` so queue emptiness, backlog reporting, and `MAX_DEBOUNCE_KEYS_PER_QUEUE` enforcement stay strictly O(1) without scanning `Table::QueueDebounce`:

```rust
// Appended to QueueHeadRow:
pub chunk_backlog: u64,        // remaining items in Table::QueueChunks (for v1: tail_seq - cursor_seq)
pub active_debounce_keys: u64, // live pending keys in Table::QueueDebounce
```

- **Encoding compatibility:** When `active_debounce_keys == 0 && chunk_backlog == tail_seq.saturating_sub(cursor_seq)`, `QueueHeadRow::encode()` continues to emit `ROW_VERSION = 1` verbatim (zero change to existing queues or `format_fixture`). Otherwise (when debounced enqueues have diverged `tail_seq - cursor_seq` from `chunk_backlog` or `active_debounce_keys > 0`), it emits `ROW_VERSION_V2 = 2` gated on `queues/coalesce`.
- **Lifetime counters stay in Prometheus, not SlateDB:** Monotonic counters (`coalesced`, `singleton_skipped`, `singleton_replaced`) are exported as Prometheus metrics (§5) rather than stored in `QueueHeadRow`, avoiding extra hot-row bytes and extra WAL writes on skipped items (matching RFC 0001 and RFC 0003).

### 3.4 New Entity Tables (`crates/cairn-store/src/keyspace.rs`)

All three tables are keyed by `owner_pk = queue_pk` so every row moves atomically with the queue across range splits and merges, and **all three live in `Region::Bulk`** so `PartitionWriter::rebuild_derived` on split/merge stays O(queues) and never scans per-key rows (the same rationale as `Table::QueueIdempExpiry` `0x25`):

| Table | Code | Region | Key Layout | Value |
|---|---|---|---|---|
| `Table::QueueDebounce` | `0x26` | `Bulk` | `queue_id[24] ‖ epoch(u64 BE) ‖ key_hash[16]` | `DebounceRow` (strict v1): `first_seen_ms(u64)`, `due_ms(u64)`, `coalesced_count(u64)`, `last_seq(u64)`, `encoded_bytes(u64)`, `event_ts_ms(Option<u64>)`, plus one embedded `cairn_store::queue_chunk::ChunkItem` (reusing the existing strict item codec for `key`, `headers`, `encoding`, `body`) |
| `Table::QueueDebounceDue` | `0x27` | `Bulk` | `queue_id[24] ‖ epoch(u64 BE) ‖ due_ms(u64 BE) ‖ key_hash[16]` | empty |
| `Table::QueueKeyInFlight` | `0x28` | `Bulk` | `queue_id[24] ‖ epoch(u64 BE) ‖ key_hash[16]` | `invocation_id[24]` (scoped queues only) |

Why `Table::QueueDebounceDue` needs **no** new derived index:

- `Table::QueueHead` (`Region::Hot`) stores `encode_due(next_due_ms, head_row)`, where `next_due_ms` is the minimum of the chunk feed schedule and the earliest pending debounce deadline.
- `Index::QueueDue` (already rebuilt from `Table::QueueHead` in `Region::Hot`) automatically wakes the queue feeder at the exact earliest debounce deadline, including after leader failover or range splits.

Additional keyspace and storage wiring required:

- `keyspace::row_owner`: all three table keys start with `queue_id[24]`, resolving ownership through `Table::Queues` via `by_id(Cursor(body).id())`.
- `engine/tenant_purge.rs` (`is_resolver`): all three return `false` (they are owned data rows deleted alongside the tenant's queues, never tenant resolvers).
- `cairn-query/src/catalog.rs` (`TABLE_COVERAGE`): register all three tables cleanly.
- `cairn-store/src/testkit/range_model.rs`: mirror any new `RangeStore` scan/helper methods in the reference model.

## 4. Semantics and Invariants

### 4.1 Keyed Trailing-Edge Debounce (`debounceMs > 0`)

#### Key hashing and sequence accounting
- **Key hash:** `key_hash = sha256(b"cairnflow-queue-coalesce-key/1" ‖ key)[..16]` (reusing existing `sha2`, domain-separated from `Table::QueueIdempotency`'s `b"cairnflow-queue-idem/1"`).
- **Sequence monotonicity (`tail_seq`, `matchSeq`, `fire_idempotency_key`):**
  - Every enqueue request (chunk OR debounced) advances `head.tail_seq` by `items.len()`, so `POST /queues/{name}/messages` continues returning accurate `{ startSeq, endSeq, tailSeq, deduplicated }`, `matchSeq` optimistic concurrency stays exact, and `QueueIdempRow { start_seq, end_seq }` works identically.
  - Each debounced item carries its unique assigned `item_seq` in `DebounceRow.last_seq`. When that key later fires, the engine derives `fire_idempotency_key(&queue_id, epoch, last_seq, last_seq + 1)` and `cairnflow-queue-seq: "{last_seq}..{last_seq + 1}"` (and `queue_run_id(&queue_id, epoch, last_seq)` when unscoped+unkeyed), guaranteeing globally unique idempotency keys that never collide in `Table::Idempotency`.
- **Emptiness and backlog invariants:**
  - Total queue backlog is `head.chunk_backlog + head.active_debounce_keys`.
  - Every emptiness / wake-up check (`queue_plan_feed`, `queue_reconcile_inflight`, `stage_queue_inflight_done`, `compute_due_after_config`, `turn/queue.rs`) checks `head.chunk_backlog == 0 && head.active_debounce_keys == 0` instead of `cursor_seq >= tail_seq`.
  - `head.backlog_bytes` is only zeroed as a self-healing clamp when **both** `chunk_backlog == 0` and `active_debounce_keys == 0`.

#### Enqueue path
1. Request-level `idempotencyKey` (`Table::QueueIdempotency`) is checked first as usual, so retried HTTP requests never double-count `coalesced_count` or re-extend `due_ms`.
2. Every item must resolve a non-empty coalescing key (`item.key` or `row.target.key`); an item with no key is rejected with `400 missing_debounce_key`.
3. A single debounced enqueue request is capped at `MAX_DEBOUNCE_BATCH_ITEMS = 128` (`400` above cap) to bound engine-lock hold time.
4. Before touching SlateDB, duplicate keys within the same HTTP batch are pre-collapsed in memory (retaining the winning `ChunkItem`, winning `event_ts_ms`, latest `item_seq`, and `batch_count` per distinct `key_hash`), avoiding double-reads of uncommitted writes.
5. **Optional out-of-order event timestamp guard (`eventTimestampMs`):** each enqueue item may carry an optional `eventTimestampMs` (`u64`, Unix ms). When both the stored `DebounceRow` (or earlier in-batch item) and the incoming item carry `eventTimestampMs` and `incoming.event_ts_ms < stored.event_ts_ms`, the stale out-of-order message does **not** overwrite the newer `ChunkItem` or `event_ts_ms` (preventing delayed webhook retries from regressing state); it still increments `coalesced_count` and preserves `first_seen_ms` / `due_ms`. When `eventTimestampMs` is absent on either side, latest-enqueued wins.
6. Each item's size is measured as full encoded `ChunkItem` bytes (`headers + key + body`), capped at `min(MAX_DEBOUNCE_INLINE_BYTES (256 KiB), tenant.max_payload)`.
7. Inside the engine commit, for each distinct key in the pre-collapsed batch:
   - **New key:** enforces `active_debounce_keys + 1 <= MAX_DEBOUNCE_KEYS_PER_QUEUE` (default `10_000`) and `backlog_bytes + encoded_bytes <= max_backlog_bytes` (returns `429 queue_backlog_full` on overflow). Writes `DebounceRow { first_seen_ms: now, due_ms: now + debounce_ms, coalesced_count: batch_count, last_seq, encoded_bytes, event_ts_ms, item }` to `Table::QueueDebounce` and inserts `(due_ms, key_hash)` into `Table::QueueDebounceDue`; increments `active_debounce_keys`.
   - **Existing key:** if the out-of-order guard (§4.1 step 5) rejects overwrite, only increments `coalesced_count` in place (zero byte delta, zero `due_ms` change). Otherwise deletes `(old.due_ms, key_hash)` from `Table::QueueDebounceDue`, computes `new_due_ms = min(now + debounce_ms, old.first_seen_ms + effective_max_wait_ms)` (clamped to `>= now`), computes exact signed byte delta `delta = new_encoded_bytes as i64 - old.encoded_bytes as i64`, checks `backlog_bytes + delta <= max_backlog_bytes`, writes updated `DebounceRow` (`coalesced_count = old.coalesced_count + batch_count`), and inserts `(new_due_ms, key_hash)` into `Table::QueueDebounceDue`.
8. **O(1) due-time update on enqueue:** sets `head_due = old_due.min(min_new_due_in_batch)` without scanning `Table::QueueDebounceDue`. (If an existing earliest key had its deadline pushed forward, the next wake at `old_due` sees no due entry yet and re-syncs `head_due` via one `limit = 1` scan.)
9. **Accounting and billing:** the non-authoritative ingress `maxBacklogBytes` pre-check is skipped for debounced queues (so in-place replacements near the cap with `delta <= 0` are not falsely rejected); the engine returns exact `net_bytes_delta: i64` to update `st.note_queue_delta(tenant, 0, net_bytes_delta)` and calls `muts.meter_units(tenant, cairn_store::units::of_payload(...))` on the commit.

#### Fire path and live config toggling
1. **Fair 1-fire-per-call execution:** `fire_one_queue` fires **1** due entry per invocation, letting the existing `queue_feeder_loop` (`MAX_FIRES_PER_PASS = 64`) release `Lease` (`sh.engine`) between fires so turns and sibling queues are never starved.
2. **Zero uncommitted-read spin:** when firing a due debounce entry, `fire_one_queue` scans `Table::QueueDebounceDue` with **`limit = 2`** (bounded scan):
   - Entry 0 (`due_ms <= now`) is fired and deleted atomically from `Table::QueueDebounce` and `Table::QueueDebounceDue` in the same commit that stages the invocation (`admit` on Path A or `OutboxEntry::QueueFire` on Path B), decrementing `active_debounce_keys` and `backlog_bytes`.
   - Entry 1 (if present) supplies the exact `next_debounce_due_ms` without reading back the uncommitted delete! If Entry 1 is absent, `next_debounce_due_ms = u64::MAX`.
   - `fire_one_queue` returns `more_due_now = next_due <= now_ms`.
3. **Coalescing header:** entry 0 of the spawned invocation carries `cairnflow-queue-coalesced: <coalesced_count>` (explicitly allowlisted in `QueueStamp` / `engine/entry.rs:input_entry` and propagated across Path B `OutboxEntry::QueueFire` → `StartCall`).
4. **Live `PUT /queues/{name}` toggling (`debounceMs` 0 ↔ >0):** the feeder drains **both** `chunk_backlog > 0` (`Table::QueueChunks`) and `active_debounce_keys > 0` (`Table::QueueDebounceDue`) regardless of the queue's current `row.debounce_ms`. Toggling `debounceMs` on a live queue therefore applies cleanly to future enqueues without stranding existing chunks or pending debounce rows.
5. **Rate limiting (`rateUnit`):** a debounced fire always consumes **1** token (whether `rateUnit` is `"invocations"` or `"messages"`), so collapsing `coalesced_count > burst` messages never permanently stalls the token bucket.

#### Pause and deletion
- Pausing a queue suspends firing due debounce rows without dropping them; resuming recomputes `next_due_ms` from both chunks and `Table::QueueDebounceDue` (`limit = 1`) and fires due rows subject to `ratePerSec` and `maxInFlight`.
- Deleting a queue (`Engine::queue_delete_step`) reclaims `Table::QueueChunks`, `Table::QueueDebounce`, `Table::QueueDebounceDue`, **and** `Table::QueueKeyInFlight` in bounded chunks (`DELETE_CHUNK_LIMIT = 512`) before deleting `Table::Queues`.

### 4.2 Keyed Singleton Execution (`singletonMode`)

Singleton tracking requires colocation between the queue and its spawned invocations, so `singletonMode` is restricted to **scoped queues** (the same colocation invariant as `maxInFlight` in RFC 0001).

#### Validation constraints
- Unscoped queue + `singletonMode` ⇒ `400 singleton_requires_scope`.
- `WorkflowRun` target + `singletonMode` ⇒ `400 invalid_queue_config` (rejected in both `check_put` and `turn/queue.rs`: a `WorkflowRun` already derives a deterministic `InvocationId` from `(pk, tenant, scope, service, key)`, so cancelling leaves `Failed 572` in `Table::InvocationStatus` and a subsequent admit for the same key would attach to the dead run instead of starting a new one).
- `singletonMode: "cancel"` + `maxInFlight > 0` ⇒ `400 invalid_queue_config` in v1 (avoids `FeedPlan::SaturatedInFlight` deadlock where a saturated queue never wakes to replace the in-flight invocation, and avoids temporary `in_flight = max + 1` overshoot while `OutboxEntry::Cancel` drains).
- Every message enqueued to a queue with `singletonMode` set (even when `debounceMs == 0`) must resolve a non-empty key (`item.key` or `row.target.key`); otherwise `400 missing_singleton_key`.

#### Atomic slot tracking and lifecycle integration
1. **Admission:** when a scoped queue with `singleton_mode.is_some()` admits an invocation with key `K`:
   - Entry 0 carries `cairnflow-queue-origin` (stamped whenever `row.max_in_flight > 0 || row.singleton_mode.is_some()`) and `cairnflow-queue-key-hash: <32-hex>` (allowlisted in `input_entry`).
   - `(queue_id, epoch, key_hash(K)) → invocation_id` is written to `Table::QueueKeyInFlight` in the same atomic commit as `InvocationStatus::Submitted`/`Running`.
2. **Completion / failure / cancel / purge cleanup:**
   - On any transition to a terminal status (`Effect::Finish`, `fail_in`, `life::cancel`) or `purge`, `stage_queue_key_inflight_done` runs **independently** of whether `Table::QueueInFlight` exists (so `maxInFlight == 0` queues clean up properly).
   - It performs a compare-and-delete: deletes `Table::QueueKeyInFlight` **only if** the stored `invocation_id` equals the finishing invocation (preventing a superseded older run from clearing its replacement's slot).
3. **`restart_in` interaction (`engine/lifecycle.rs`):**
   - On live restart (`!status.is_terminal()`): transfers `Table::QueueKeyInFlight` from `old_id` to `new_id` (if currently pointing at `old_id`), matching `Table::QueueInFlight` transfer.
   - On terminal restart (`status.is_terminal()`): strips `cairnflow-queue-key-hash` and `cairnflow-queue-coalesced` alongside `cairnflow-queue-origin`, `cairnflow-queue-dlq`, and `cairnflow-queue-on-failure`.

#### Collision handling at fire time
Before spawning an invocation for key `K`, the feeder checks `Table::QueueKeyInFlight` for `(queue_id, epoch, key_hash(K))`:

- If absent (or if a point-GET of `Table::InvocationStatus` shows the referenced invocation is already terminal or purged — self-healing stale slot): admit normally and write `new_invocation_id`.
- If present and live (`old_invocation_id`):
  - **`SingletonMode::Skip`:** consume/advance past the chunk item or debounce entry without spawning an invocation, charge **0** rate-limit tokens, emit a structured log/audit event recording `existingInvocationId = old_invocation_id` (so operators can jump straight to the active blocking run), and increment `cairnflow_queue_singleton_skipped_total`.
  - **`SingletonMode::Cancel`:**
    1. Admit `new_invocation_id` normally, overwrite `Table::QueueKeyInFlight` with `new_invocation_id`, and **in the same atomic SlateDB commit** stage an **`OutboxEntry::Cancel(OutboundCancel)`** targeting `old_invocation_id` (then call `ctx.drainer.nudge()` after commit).
    2. The existing outbox drainer (`turn/outbox.rs`) handles `OutboxEntry::Cancel` locally with non-blocking `try_invocation`, retries automatically if `old_invocation_id` is mid-turn, executes cancellation strictly through `life::cancel` (`cairn_lifecycle::step`, satisfying Check 5, M4, stream sealing, and `life::free_lock` for VO `EXCLUSIVE` locks), and is 100% crash-safe (INV-3).
    3. For VO `EXCLUSIVE` targets, `new_invocation_id` waits safely in `Stage::Inbox` and wakes immediately once `life::cancel(old_invocation_id)` releases the VO lock.
    4. Because hard cancel writes code `572`, RFC 0003 §5.2 guarantees the superseded `old_invocation_id` does **not** route to `deadLetterQueue` or trigger `onFailure`.
    5. Increment `cairnflow_queue_singleton_replaced_total`.

#### Composing `debounceMs` and `singletonMode`
Configuring both `debounceMs: 5000` and `singletonMode: "cancel"` (on a scoped queue with `maxInFlight: 0`) collapses rapid bursts during the 5-second trailing window into one trigger, and if an earlier burst's run is still executing when the new window matures, stages `OutboxEntry::Cancel` for the stale run and starts the fresh one.

### 4.3 Limits, Validation, and Hazards

- `debounceMs`: `0` (off) or `100..=86_400_000` (100 ms to 24 hours).
- `debounceMaxWaitMs`: `0` (auto = `min(debounceMs * 4, 86_400_000)`) or `>= debounceMs` up to `86_400_000`. Rejected (`400`) if `debounceMs == 0`.
- `batchSize`: must be `1` when `debounceMs > 0` or `singletonMode` is set (`400`).
- `batchWindowMs`: must be `0` when `debounceMs > 0` (`400`).
- `singletonMode`: `"skip"` or `"cancel"`, scoped queues only (`400 singleton_requires_scope`), non-`WorkflowRun` targets only (`400`), and `"cancel"` requires `maxInFlight == 0` in v1 (`400`).
- Debounced item encoded size (`ChunkItem`): capped at `min(MAX_DEBOUNCE_INLINE_BYTES (256 KiB), tenant.max_payload)`.
- Debounced enqueue request batch cap: `MAX_DEBOUNCE_BATCH_ITEMS = 128`.
- **Operational note on DLQ targets:** Do not configure a debounced queue as another queue's `deadLetterQueue` — unkeyed failed invocations emit `key: None` (rejected with `400 missing_debounce_key`), and even keyed DLQ entries would coalesce and drop earlier failure records.

## 5. HTTP API, SQL (`sys_queue`), Metrics, CLI, and SDKs

- **`PUT /queues/{name}` / `PUT /scope/{scope}/queues/{name}`:**
  - Optional `debounceMs` (`u64`), `debounceMaxWaitMs` (`u64`), `singletonMode` (`"skip" | "cancel" | null`).
- **`POST /queues/{name}/messages` / `POST /scope/{scope}/queues/{name}/messages`:**
  - Each item accepts optional `eventTimestampMs` (`u64`, Unix ms) for monotonic out-of-order debounce protection (§4.1).
- **`GET /queues`, `GET /queues/{name}`:**
  - Include `debounceMs`, `debounceMaxWaitMs`, `singletonMode`, and `pendingDebounceKeys` (`u64`, from `QueueHeadRow::active_debounce_keys`).
- **Operational debounce & singleton inspection routes (and scoped `/scope/{scope}/...` equivalents):**
  - `GET /queues/{name}/debounce?limit=100&cursor=...` (`view` / `invoke` / `admin`): bounded keyset listing of pending debounce keys (`key`, `firstSeenMs`, `dueMs`, `coalescedCount`, `eventTimestampMs`, `encodedBytes`).
  - `GET /queues/{name}/debounce/{key}` (`view` / `invoke` / `admin`): point-GET one pending debounce entry (`404` if absent).
  - `POST /queues/{name}/debounce/{key}/flush` (`admin`, audited): force-fire a pending debounce key immediately by moving its `due_ms` to `now` in `Table::QueueDebounce` + `Table::QueueDebounceDue` and waking `Index::QueueDue` (normal `ratePerSec`, `maxInFlight`, `singletonMode`, and durability apply; returns `202 { key, dueMs }` or `404`).
  - `DELETE /queues/{name}/debounce/{key}` (`admin`, audited): discard a pending debounce key atomically, decrementing `active_debounce_keys` and `backlog_bytes` (`204` or `404`).
  - `GET /scope/{scope}/queues/{name}/singleton/{key}` (`view` / `invoke` / `admin`): O(1) point-GET of `Table::QueueKeyInFlight` returning `{ key, activeInvocationId }` (`null` if idle) so callers and Console UI can inspect or jump to the active blocking run.
- **`sys_queue` (`cairn-query`):**
  - Add `debounce_ms` (`UInt64`), `debounce_max_wait_ms` (`UInt64`), `singleton_mode` (`Utf8`, nullable), `pending_debounce_keys` (`UInt64`).
- **Prometheus metrics:**
  - `cairnflow_queue_debounce_coalesced_total`
  - `cairnflow_queue_singleton_skipped_total`
  - `cairnflow_queue_singleton_replaced_total`
- **CLI (`cairn queues`):**
  - `cairn queues put`: `--debounce-ms MS`, `--debounce-max-wait-ms MS`, `--singleton skip|cancel`.
  - `cairn queues debounce [ls|get|flush|rm] <name> [<key>] [--scope S]`: inspect, force-flush, or discard pending debounce keys.
- **SDKs (TypeScript, Python, Go):**
  - Add optional `debounceMs` / `debounce_ms` / `Debounce`, `debounceMaxWaitMs` / `debounce_max_wait_ms` / `DebounceMaxWait`, and `singletonMode` / `singleton_mode` / `SingletonMode` fields to queue definition types, plus optional `eventTimestampMs` / `event_timestamp_ms` / `EventTimestampMs` on enqueue items.

## 6. Verification Plan

1. **Migration & format safety:** `cargo test -p cairn-store --test migrate`, `cargo test -p cairn-server --test format_fixture --test upgrade` (including `lower_min_binary` floor pinning), and a `failpoints` test crashing mid-enable of `queues/coalesce`.
2. **Codec, keyspace, & model tests:** `cargo test -p cairn-store --lib keyspace --test range_store`, `cargo test -p cairn-engine --lib queue --test queues_table --test range_model` covering `QueueRow` v1/v2/v3, `QueueHeadRow` v1/v2, `DebounceRow` (`ChunkItem` roundtrip), `Table::QueueDebounce` / `QueueDebounceDue` / `QueueKeyInFlight` in `Region::Bulk`, and `config_hash` stability.
3. **Static invariants:** `scripts/lint-sources.sh` (Check 5 lifecycle boundary, Check 11 bounded scans, `oss-lang`), `cairn-ctl verify` (`queue_check.rs` checking `QueueDebounce` ↔ `QueueDebounceDue` 1:1 pairing, `active_debounce_keys`, and stale `QueueKeyInFlight`), and `tenant_purge` leaving zero `Unattributed` rows.
4. **End-to-end integration (`crates/cairn-server/tests/queues.rs`):**
   - Burst of 10 messages (including intra-batch duplicates) for key `doc-1` within `debounceMs` collapses into 1 invocation receiving the 10th payload and `cairnflow-queue-coalesced: 10`; distinct keys `doc-1` and `doc-2` fire independently; `startSeq`/`endSeq`/`tailSeq`/`matchSeq` remain monotonic.
   - Out-of-order `eventTimestampMs`: an arriving message with `eventTimestampMs < stored.eventTimestampMs` does not overwrite the newer pending payload.
   - Operational debounce APIs: `GET /debounce` lists pending keys, `POST /debounce/{key}/flush` fires a long-window key immediately, `DELETE /debounce/{key}` discards it and decrements `active_debounce_keys` and `backlog_bytes`, and `GET /singleton/{key}` returns the active blocking `invocationId`.
   - Continuous stream triggers on `debounceMaxWaitMs` without starvation; `rateUnit: "messages"` with `burst < coalesced_count` does not stall.
   - Live `PUT /queues/{name}` toggling `debounceMs` 0 ↔ >0 drains both existing chunks and pending debounce rows without stranding or zeroing `backlog_bytes`.
   - Leader crash/restart mid-debounce preserves pending keys and fires on schedule after recovery (INV-3).
   - `singletonMode: "skip"` (with both `maxInFlight = 0` and `maxInFlight > 0`) drops overlapping fires while a key is live and fires again once completed.
   - `singletonMode: "cancel"` stages `OutboxEntry::Cancel` on both plain services and VO `EXCLUSIVE` targets (no VO lock deadlock, no race with mid-turn execution, `572` does not trigger DLQ/`onFailure`, superseded run completion does not delete replacement's `QueueKeyInFlight` slot).
   - `restart_in` transfers `QueueKeyInFlight` on live restart and strips `cairnflow-queue-key-hash` / `cairnflow-queue-coalesced` on terminal restart.
   - Range split while debounce keys and singleton slots are active preserves all state on the owning child range and `rebuild_derived` does not scan `0x26..0x28`.
5. **Control-plane gate sync:** Update `GATES` in downstream control planes when bumping to a binary with `knows >= 15`.

## 7. Phased Rollout

To keep review and verification blast radius small, implementation may proceed in two sequential PRs under this RFC:

1. **Milestone A:** Migration gate `queues/coalesce` (step 15), `QueueRow` v3, `QueueHeadRow` v2, tables `0x26..0x28`, keyed trailing-edge debounce (`debounceMs`, `debounceMaxWaitMs`), `singletonMode: "skip"`, `sys_queue`, `cairn-ctl verify`, CLI, and SDKs.
2. **Milestone B:** `singletonMode: "cancel"` wired through `OutboxEntry::Cancel` + VO `EXCLUSIVE` and mid-turn cancellation integration tests, plus Console UI debounce/singleton controls.

## 8. Deviations from the accepted version

- **Debounce listing page cap and metadata-only decode:** `GET [/scope/{scope}]/queues/{name}/debounce` caps `limit` at `100` (`DEFAULT_DEBOUNCE_LIST_LIMIT = MAX_DEBOUNCE_LIST_LIMIT = 100`) and decodes only `DebounceMeta` (header fields + key, skipping payload/headers) under the engine lock to bound per-request memory and lock hold time.
- **Hot-path singleton skip logging:** `turn/queue.rs` is marked `#[hot-path]` (no `info!` logging on normal firing paths), so `SingletonMode::Skip` increments `cairnflow_queue_singleton_skipped_total` and emits a structured `tracing::debug!` log with `existing_invocation_id`.
- **Singleton cancel sentinel and failure reason:** `Engine::create` stages `OutboxEntry::Cancel` with `id_completion = SINGLETON_CANCEL_COMPLETION` (`u32::MAX - 2`, avoiding any collision with wire-client completion IDs including `0`, matching `u32::MAX - 1` for `QueueDlq` and `u32::MAX` for `onFailure`), and `turn/outbox.rs` cancels the superseded invocation with reason `"superseded by singleton queue replacement"` (code `572`, no wire-format change).
- **Milestone A → Milestone B rolling-upgrade window:** Milestone A binaries decode `SingletonMode::Cancel = 2` in `QueueRow` v3, but their feeder only matches `SingletonMode::Skip`. If a cluster enables `singletonMode: "cancel"` during a mixed Milestone A/B rollout, a Milestone A leader admits the replacement and overwrites `Table::QueueKeyInFlight` without staging `OutboxEntry::Cancel` for the older run (data-safe, no corruption; full replacement cancellation takes effect once all leaders run Milestone B).
