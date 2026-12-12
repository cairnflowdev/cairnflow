# RFC 0004: Opt-In Keyed Debounce and Singleton Coalescing for Durable Queues

- **Status:** Draft
- **Scope:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, SDKs (`typescript`, `python`, `go`), CLI (`cairn`), Console UI (`ui/`)
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen). Introduces one-way migration gate `queues/coalesce` (step 15 of `MIGRATIONS`) gating `QueueRow` v3 and entity tables `Table::QueueDebounce` (`0x26`), `Table::QueueDebounceDue` (`0x27`), and `Table::QueueKeyInFlight` (`0x28`).

## 1. Summary

High-frequency producers (document editors, webhook bursts, RAG re-indexing pipelines, billing syncs, and AI agent drafts) often enqueue dozens of updates for the same entity key (`doc-42`, `user-7`) within a few seconds. Processing every intermediate event wastes LLM tokens and external API quota, and can cause stale work to overwrite newer state.

This RFC adds two composable, strictly opt-in coalescing primitives to durable queues (RFC 0001):

1. **Keyed Trailing-Edge Debounce (`debounceMs`, optional `debounceMaxWaitMs`):** holds at most one pending message per `(queue, key)` until `debounceMs` elapses without a newer enqueue for that key (or `debounceMaxWaitMs` elapses since the first message in the burst). Newer messages for the same key replace the pending payload (*latest-wins*) and extend the deadline.
2. **Keyed Singleton Execution (`singletonMode: "skip" | "cancel"` on scoped queues):** ensures at most one live invocation spawned by this queue runs per `key` at a time:
   - `"skip"`: if a live invocation for `(queue, key)` already exists when a new message is ready to fire, drop the duplicate trigger without spawning a second run.
   - `"cancel"`: if a live invocation for `(queue, key)` already exists when a new message is ready to fire, cancel the older invocation (cooperative `signal` cancel or hard cancel `572` — see §4.2) and admit the newer run.

Both features pay **zero overhead** on queues that do not configure them, preserve all Cairnflow durability and split/merge invariants (INV-3: all pending debounce state lives in SlateDB state tables owned by `queue_pk`, never in leader RAM), and integrate cleanly with `ratePerSec`, `maxInFlight`, `deadLetterQueue`, and `onFailure` (RFC 0003).

## 2. Non-Goals

- Adding a general-purpose CEL expression evaluator or dynamic event-bus router. Coalescing keys use the existing per-message `key` field (falling back to `target.key`).
- Debouncing across multiple distinct queues or across different tenants/scopes.
- Combining `debounceMs > 0` or `singletonMode` with `batchSize > 1` in v1 (rejected with `400 invalid_queue_config` to keep semantics unambiguous).
- Changing `DATA_FORMAT`.

## 3. Migration Gate and Row Formats

### 3.1 Migration Gate: `queues/coalesce` (Step 15)

A new `Run::Gate` entry is appended to `MIGRATIONS` (`crates/cairn-store/src/migrate.rs`):

- `QUEUES_COALESCE = 15`, `QUEUES_COALESCE_NAME = "queues/coalesce"`
- `cluster-version` line: `queues_coalesce=on` (absent ≡ off)
- `ClusterVersion::queues_coalesce_on()` returns `self.queues_coalesce && self.min_binary >= QUEUES_COALESCE`
- Fresh buckets enable `queues/coalesce` automatically alongside `queues/table` and `queues/dlq`; existing clusters enable it via `cairn-ctl cluster enable-queues-coalesce --apply` after rolling out binaries with `knows >= 15`.
- Setting `debounceMs > 0`, `debounceMaxWaitMs > 0`, or `singletonMode` on `PUT /queues/{name}` while `queues_coalesce_on()` is `false` returns `409 Conflict` (`queues_coalesce_disabled`).

### 3.2 `QueueRow` v3 (`crates/cairn-engine/src/queue.rs`)

Three optional fields are added to `QueueRow`:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SingletonMode {
    /// Drop a new fire when an invocation for `(queue, key)` is already live.
    Skip = 1,
    /// Cancel the currently live invocation for `(queue, key)` and admit the newer one.
    Cancel = 2,
}

// Appended to QueueRow:
pub debounce_ms: u64,                  // 0 = off
pub debounce_max_wait_ms: u64,         // 0 = default (min(debounce_ms * 4, MAX_DEBOUNCE_MS))
pub singleton_mode: Option<SingletonMode>,
```

- **Encoding compatibility:**
  - When `debounce_ms == 0`, `debounce_max_wait_ms == 0`, and `singleton_mode.is_none()`, `QueueRow::encode()` continues to emit v1 (or v2 when DLQ/`onFailure` is set) verbatim and `QueueRow::config_hash()` is unchanged.
  - Otherwise `QueueRow::encode()` emits `ROW_VERSION_V3 = 3` appending the three fields after the v2 fields, and `QueueRow::decode()` accepts v1, v2, and v3 strictly.

### 3.3 New Entity Tables (`crates/cairn-store/src/keyspace.rs`)

All three tables are keyed by `owner_pk = queue_pk`, so every row moves atomically with the queue across range splits and merges:

| Table | Code | Region | Key Layout | Value |
|---|---|---|---|---|
| `Table::QueueDebounce` | `0x26` | `Bulk` | `queue_id[24] ‖ epoch(u64 BE) ‖ key_hash[16]` | `DebounceRow` (strict v1): `first_seen_ms`, `due_ms`, `coalesced_count`, `last_seq`, `key`, `headers`, `encoding`, `payload` (inline up to `MAX_DEBOUNCE_INLINE_BYTES = 256 KiB`) |
| `Table::QueueDebounceDue` | `0x27` | `Hot` | `queue_id[24] ‖ epoch(u64 BE) ‖ due_ms(u64 BE) ‖ key_hash[16]` | empty |
| `Table::QueueKeyInFlight` | `0x28` | `Hot` | `queue_id[24] ‖ epoch(u64 BE) ‖ key_hash[16]` | `invocation_id[24]` (scoped queues only) |

Why `Table::QueueDebounceDue` needs **no** new derived index:

- Every write to `Table::QueueDebounce` / `Table::QueueDebounceDue` recomputes `QueueHeadRow.next_due_ms = min(head_next_due_ms, earliest_debounce_due_ms)` in the same atomic commit.
- `Index::QueueDue` (already rebuilt from `Table::QueueHead` in `Region::Hot`) automatically wakes the queue feeder at the exact earliest debounce deadline, including after a leader crash or range split.

## 4. Semantics and Invariants

### 4.1 Trailing-Edge Debounce (`debounceMs > 0`)

1. **Enqueue path:**
   - Every item in an enqueue request to a debounced queue must resolve a non-empty coalescing key (`item.key` or `row.target.key`); items with no key are rejected with `400 missing_debounce_key`.
   - `key_hash = blake3_or_sha256_16(key)` (128-bit domain-separated SHA-256 prefix matching `Table::QueueIdempotency`).
   - Instead of appending a `QueueChunkRow` when `debounce_ms > 0`, the engine upserts `Table::QueueDebounce` for `(queue_id, epoch, key_hash)` inside the enqueue commit:
     - **New key:** enforces `active_debounce_keys < MAX_DEBOUNCE_KEYS_PER_QUEUE` (default `10_000`) and `backlog_bytes + payload_len <= max_backlog_bytes` (returns `429 queue_backlog_full` on overflow). Sets `first_seen_ms = now`, `due_ms = now + debounce_ms`, `coalesced_count = 1`, inserts `(due_ms, key_hash)` into `Table::QueueDebounceDue`.
     - **Existing key:** deletes the previous `(old_due_ms, key_hash)` from `Table::QueueDebounceDue`, computes `new_due_ms = min(now + debounce_ms, first_seen_ms + effective_max_wait_ms)`, replaces payload/headers with the latest message, increments `coalesced_count`, updates `backlog_bytes` delta, and inserts `(new_due_ms, key_hash)` into `Table::QueueDebounceDue`.
   - Request-level `idempotencyKey` (`Table::QueueIdempotency`) is checked first as usual, so retried HTTP enqueue requests do not double-count `coalesced_count` or re-extend `due_ms`.
2. **Fire path:**
   - When the queue feeder runs at `now`, it scans at most `MAX_DEBOUNCE_FIRE_PER_TICK` (`64`) due entries (`due_ms <= now`) from `Table::QueueDebounceDue`, respecting the queue's token bucket (`ratePerSec` / `burst`) and `maxInFlight`.
   - Each fired entry is deleted atomically from `Table::QueueDebounce` and `Table::QueueDebounceDue` in the same commit that stages the invocation (`OutboxEntry::QueueFire` or local `admit`), decrementing `backlog_bytes` and `active_debounce_keys`.
   - Entry 0 of the spawned invocation carries `cairnflow-queue-coalesced: <coalesced_count>` so handlers can observe how many events were collapsed into this run.
3. **Pause and deletion:**
   - Pausing a queue suspends firing due debounce rows without dropping them; resuming fires all rows whose `due_ms <= now` subject to `ratePerSec` and `maxInFlight`.
   - Deleting a queue reclaims `Table::QueueDebounce` and `Table::QueueDebounceDue` rows in bounded chunks (`DELETE_CHUNK_LIMIT = 512`) alongside `Table::QueueChunks`.

### 4.2 Keyed Singleton Execution (`singletonMode`)

Singleton tracking requires colocation between the queue and its spawned invocations, so `singletonMode` is restricted to **scoped queues** (the same colocation invariant as `maxInFlight` in RFC 0001). Configuring `singletonMode` on an unscoped queue returns `400 singleton_requires_scope`.

1. **Tracking (`Table::QueueKeyInFlight`):**
   - When a scoped queue with `singleton_mode.is_some()` admits an invocation with key `K`, it writes `(queue_id, epoch, key_hash(K)) → invocation_id` into `Table::QueueKeyInFlight` in the same atomic commit as `InvocationStatus::Running`/`Submitted` (and stamps `cairnflow-queue-key-hash` on entry 0).
   - When that invocation reaches any terminal status (`Completed`, `Failed`, `Cancelled`), the engine deletes the `Table::QueueKeyInFlight` row **only if** the stored `invocation_id` still equals the finishing invocation (preventing a superseded older run from deleting the slot of its replacement).
2. **Collision handling at fire time:**
   - Before spawning an invocation for key `K`, the feeder looks up `Table::QueueKeyInFlight` for `(queue_id, epoch, key_hash(K))`:
     - If absent (or if self-healing check sees the referenced invocation is already terminal/missing), admit normally and write the new `invocation_id`.
     - If present and live:
       - `SingletonMode::Skip`: advance past the message/debounce entry without spawning an invocation and increment metric `cairnflow_queue_singleton_skipped_total`.
       - `SingletonMode::Cancel`: atomically request cancellation of the live `old_invocation_id` (hard cancel `572`, which by RFC 0003 §5.2 does **not** trigger DLQ or `onFailure`), overwrite `Table::QueueKeyInFlight` with `new_invocation_id`, admit the new invocation, and increment `cairnflow_queue_singleton_replaced_total`.
3. **Composable with `debounceMs`:**
   - Configuring both `debounceMs: 5000` and `singletonMode: "cancel"` collapses bursts during the 5-second trailing window into one trigger, and if an earlier burst's run is still in progress when the new window matures, cancels the stale run and starts the fresh one.

### 4.3 Limits and Validation

- `debounceMs`: `0` (off) or `100..=86_400_000` (100 ms to 24 hours).
- `debounceMaxWaitMs`: `0` (auto = `min(debounceMs * 4, 86_400_000)`) or `>= debounceMs` up to `86_400_000`. Rejected if `debounceMs == 0`.
- `batchSize`: must be `1` when `debounceMs > 0` or `singletonMode` is set (`400`).
- `singletonMode`: `"skip"` or `"cancel"`, scoped queues only (`400 singleton_requires_scope` on unscoped queues).
- Debounced payload size: capped at `min(MAX_DEBOUNCE_INLINE_BYTES (256 KiB), tenant.max_payload)`.

## 5. HTTP API, SQL (`sys_queue`), Metrics, CLI, and SDKs

- **`PUT /queues/{name}` / `PUT /scope/{scope}/queues/{name}`:**
  - Optional `debounceMs` (`u64`), `debounceMaxWaitMs` (`u64`), `singletonMode` (`"skip" | "cancel" | null`).
- **`GET /queues`, `GET /queues/{name}`:**
  - Include `debounceMs`, `debounceMaxWaitMs`, `singletonMode`, `pendingDebounceKeys`, `coalescedTotal`, `singletonSkippedTotal`, `singletonReplacedTotal`.
- **`sys_queue` (`cairn-query`):**
  - Add `debounce_ms` (`UInt64`), `debounce_max_wait_ms` (`UInt64`), `singleton_mode` (`Utf8`, nullable), `pending_debounce_keys` (`UInt64`).
- **Metrics:**
  - `cairnflow_queue_debounce_coalesced_total`
  - `cairnflow_queue_singleton_skipped_total`
  - `cairnflow_queue_singleton_replaced_total`
- **CLI (`cairn queues put`):**
  - `--debounce-ms MS`, `--debounce-max-wait-ms MS`, `--singleton skip|cancel`.
- **SDKs (TypeScript, Python, Go):**
  - Add optional `debounceMs` / `debounce_ms` / `Debounce`, `debounceMaxWaitMs` / `debounce_max_wait_ms` / `DebounceMaxWait`, and `singletonMode` / `singleton_mode` / `SingletonMode` fields to queue definition types.

## 6. Verification Plan

1. **Migration & format safety:** `cargo test -p cairn-store --test migrate`, `cargo test -p cairn-server --test format_fixture --test upgrade`, and a `failpoints` test crashing mid-enable of `queues/coalesce`.
2. **Codec & keyspace unit tests:** `cargo test -p cairn-store --lib keyspace` and `cargo test -p cairn-engine --lib queue --test queues_table` covering `QueueRow` v1/v2/v3 compatibility, `Table::QueueDebounce` / `QueueDebounceDue` / `QueueKeyInFlight` roundtrips, and `config_hash` stability.
3. **End-to-end integration (`crates/cairn-server/tests/queues.rs`):**
   - Burst of 10 messages for key `doc-1` within `debounceMs` collapses into 1 invocation receiving the 10th payload and `cairnflow-queue-coalesced: 10`; distinct keys `doc-1` and `doc-2` fire independently.
   - Continuous stream triggers on `debounceMaxWaitMs` without starvation.
   - Leader crash/restart mid-debounce preserves pending keys and fires on schedule after recovery (INV-3).
   - `singletonMode: "skip"` drops overlapping fires while a key is live and fires again once completed.
   - `singletonMode: "cancel"` cancels the older live invocation (`572`, no DLQ/onFailure) and runs the newer payload.
   - Range split while debounce keys and singleton slots are active preserves all state on the owning child range.
4. **Control-plane gate sync:** Update `GATES` in downstream control planes when bumping to a binary with `knows >= 15`.
