# RFC 0001: Durable Ingestion Queues (Segment-Backed)

- **Status:** Draft
- **Target format:** `DATA_FORMAT = 10` (frozen; gated behind migration step 13 `queues/table` plus one lenient `OBJECT_POLICIES` entry)
- **Crates touched:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, `sdk/*`

---

## 1. Summary

This RFC adds **Durable Ingestion Queues** to Cairnflow: high-throughput, object-storage-backed queues that absorb bursts of tasks (hundreds of thousands to millions of items, tens of gigabytes of backlog) with **O(1) leader RAM** and drain them gradually into workflows, services, or virtual objects according to configurable **rate limits**, **batching**, and **scope-colocated in-flight bounds**.

Instead of writing individual queued payloads into SlateDB — which would push producer bursts through the shared `nodewal`, cause LSM tombstone storms, and evict hot SSTs from `disk_cache` — queues follow Cairnflow's **segment-backed storage pattern** (matching `SegmentedValues` and `Artifacts`):

- **On enqueue:** Bulk payloads (`> 4 KiB`) are zstd-compressed and written as **immutable chunk objects directly to object storage outside the engine lock** (`&Released`, `D16`, `AP-1`). Only one thin index row (~64–128 bytes) per chunk passes through SlateDB and the shared `nodewal`.
- **On drain:** Drained payloads still traverse `nodewal` on the normal execution path (`Outbox` → `Inbound` → target journal entry 0), so WAL traffic is **not** zero during draining — rather, it is strictly bounded by `rate_per_sec × item_size` and completely decoupled from upstream burst spikes.
- **On reclamation:** Unreferenced chunk objects are reclaimed through Cairnflow's `DeleteProof` + `Trash::hold_in_place` sweep — never deleting unprovable objects (rule 5).

---

## 2. Motivation

### 2.1 The workload gap

A common production pattern for durable workflows and AI agents is **burst-ingest, smooth-drain**:

- Ingesting 500,000 customer records or documents for gradual LLM enrichment without triggering upstream `429` rate limits.
- Absorbing webhook storms (billing, commerce, repository events) with durable `200 OK` responses while protecting downstream APIs and databases.
- Buffering large fan-outs or re-indexing jobs and grouping small tasks into batched workflow runs.

### 2.2 Why existing primitives are not enough

Cairnflow routes every invocation through `vqueue` (`Table::VQueueIndex` / `Index::VQueue`) with flow-control scopes, rate tokens, and exclusive virtual-object locks (`D-F4`). However, `vqueue` is optimized for **live execution scheduling**, not multi-million-item backlogs:

1. **Leader RAM scales with backlog:** On becoming leader, a range runs `all_vqueues_unbounded()` and materializes every queued entry in `flow::Core` memory. Holding millions of pending items in `vqueue` exhausts RAM and slows failover.
2. **High per-item creation cost:** Creating an invocation eagerly writes status, journal entry 0, metadata, query indexes, vqueue rows, and idempotency rows, and counts immediately against `live_invocations_limit` (1,000 live invocations on Cloud Beta).
3. **Why storing raw queue rows directly inside SlateDB fails at scale:**
   - **Shared-WAL burst amplification:** Multiple ranges share `--wal-stripes` (default 2). Pushing a 50 MiB/s producer burst through `nodewal` inflates WAL object sizes and degrades latency for interactive turns sharing the same stripe.
   - **LSM tombstone storm & write amplification:** Writing and deleting millions of individual queue rows inside the same SlateDB that holds long-lived `State`/`Journal` data causes 3–5× S3 write amplification and evicts hot SSTs from `disk_cache`.
   - **Single-`owner_pk` auto-split ceiling:** Under `autosplit.rs` (`HOT_OWNER_SHARE = 0.8`), a single hot queue shares one `owner_pk` and cannot be split in half. Keeping heavy payloads out of the range DB prevents a large backlog from bloating the range's SlateDB.

### 2.3 Design thesis

```text
[Burst Producers: 100k – 10M tasks]
       │  POST /queues/{name}/messages (1..1000 items / request, optional Idempotency-Key)
       │
       ├── 1. Outside Engine lock (&Released, parallel across requests):
       │      zstd-compress + PUT immutable chunk to object storage:
       │      queues/<tenant>/<pk:016x>/<queue_id>/<epoch>/<chunk_gen>
       │      (Burst bytes bypass shared NodeWAL and SlateDB compaction!)
       │
       ├── 2. Inside Engine lock (1 thin commit):
       │      Verify upload freshness (< ORPHAN_MIN_AGE / 2)
       │      Write 1 index row (~64–128 B) into Table::QueueChunks
       │      + advance QueueHead.tail_seq (+ optional QueueIdempotency row)
       ▼
┌───────────────────────────────────────────────────────────────────┐
│  Feeder Loop (bounded, O(1) leader RAM)                           │
│  - Point-GETs active chunk row via QueueHead.cursor_chunk_start   │
│  - Reads chunk bytes from S3 outside Engine lock (&Released)      │
│  - Drains gradually via Outbox::QueueFire (rate_per_sec, burst,   │
│    batch_size, batch_window_ms, scope-colocated max_in_flight)    │
│  - When cursor passes a chunk: deletes 1 QueueChunks row in Db;   │
│    periodic sweep holds/purges unreferenced S3 chunks (DeleteProof)│
└───────────────────────────────┬───────────────────────────────────┘
                                ▼
┌───────────────────────────────────────────────────────────────────┐
│  Cairnflow Workflows & vqueue (live execution)                    │
│  - Invocations created just-in-time; drain WAL load bounded by    │
│    rate_per_sec rather than burst rate                            │
│  - live_invocations stays bounded; full durable execution         │
└───────────────────────────────────────────────────────────────────┘
```

---

## 3. Non-goals

- **General-purpose multi-consumer streaming broker / log replay:** V1 queues are single-feeder FIFO ingestion buffers. Chunks are dereferenced as soon as the feeder's cursor passes them; post-drain retention (`retention_ms`), multi-consumer replay, and timestamp-seek indexes are out of scope for V1.
- **Per-item deduplication inside batches:** V1 provides **request-level** idempotency (`Idempotency-Key` on `POST /queues/{name}/messages`) rather than per-item `dedup_key`s (which behave inconsistently under `batch_size > 1` and across retention windows).
- **Unbounded in-engine scans:** No queue path may introduce an O(backlog) scan while holding the engine lock (`D16`, `lint-sources.sh` check 11).
- **`DATA_FORMAT` bump:** Format 10 remains frozen (`D27`). Rollout uses `MIGRATIONS` gate #13 plus one lenient `OBJECT_POLICIES` entry.
- **Cross-range `QueueAck` state machine in V1:** `max_in_flight` is enforced strictly locally via `scope` colocation (`D-F1`, §5.4). Unscoped cross-range `max_in_flight` is refused in V1.
- **Changing `ctx.stream()`:** Per-invocation streams remain untouched; agent conversation history continues to live in virtual-object state (`SegmentedState`).

---

## 4. Architecture & Storage Layout

### 4.1 Queue Identity, Placement & Scope Colocation

Following `Table::Schedules` (`0x1A`), each queue has a deterministic 24-byte `QueueId`:

```text
queue_id[24] = queue_pk(u64 BE) ‖ H16(DOMAIN_QUEUE ‖ tenant ‖ scope ‖ name)
```

- **Placement (`queue_pk`):**
  - If the queue specifies a `scope`, `queue_pk` **reuses that scope's partition key** (`D-F1`). This colocates the queue on the **exact same range** as the scope's `vqueue` entries, enabling zero-network `max_in_flight` checks (§5.4).
  - If unscoped, `queue_pk` is derived by hashing `(tenant, name)`.
- All tables of a queue share `owner_pk = queue_pk`, so range split and merge (`D24`) move the queue atomically as one unit.
- **Epoch isolation:** Every queue creation draws a fresh `queue_epoch: u64` from `cairn_store::entropy`. Deleting and recreating a queue with the same name yields a distinct `queue_epoch`, preventing any stale sweep or chunk reference from colliding with the new incarnation.

### 4.2 Object Storage Layout (`queues/` prefix)

Chunk objects live in the main object store under a new lenient prefix:

```text
<prefix>/queues/<tenant>/<pk:016x>/<queue_id_hex>/<epoch:016x>/<chunk_gen:016x>
```

- **OBJECT_POLICIES (`crates/cairn-store/src/format.rs`):** One new lenient entry (`queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`, header `cairnflow-qchunk/1`, absent = no chunk). No `DATA_FORMAT` bump.
- **Immutability & Rule 7:** Written once with `PutMode::Create` through `cas::put_resolving`. Because `chunk_gen` is freshly allocated from `entropy` per upload attempt, an `AlreadyExists` with identical bytes proves our own retried PUT; any unreferenced orphan chunk whose commit never landed is collected by the periodic sweep once older than `ORPHAN_MIN_AGE`.
- **Chunk binary layout (zstd-compressed body after header):**
  ```text
  cairnflow-qchunk/1\n
  flags(u8) ‖ count(u32 BE) ‖ count × (
      enqueued_ms(u64 BE) ‖ item_flags(u8)
      ‖ len(object_key)(u16) ‖ object_key
      ‖ headers_bytes
      ‖ len(payload)(u32)    ‖ payload
  )
  ```
  `item_flags` records whether `payload` was submitted as UTF-8 JSON (`FLAG_JSON = 0x01`) or raw binary bytes (`0x00`) so batched delivery (§5.2) preserves arbitrary binary payloads without corruption.
- **Small-write inline optimization:** When an enqueue batch is small (total uncompressed payload ≤ `INLINE_THRESHOLD`, default `4 KiB`, e.g., a single webhook event), the engine stores the compressed chunk **inline** inside the `Table::QueueChunks` value (`Storage::Inline(bytes)`) instead of performing a separate S3 PUT. Larger batches (`> 4 KiB` or ≥ 32 items) spill to object storage (`Storage::Segment { chunk_gen, stored_bytes, sha256 }`).

### 4.3 Range Keyspace Tables (`crates/cairn-store/src/keyspace.rs`)

Cairnflow partitions each range DB into three regions (`D21`):
- `0x00 ‖ owner_pk ‖ table ‖ <key>` — **Hot** (small entity rows, scanned to rebuild `0x01`)
- `0x01 ‖ index ‖ <key>` — **Derived** (rebuilt from `0x00` after split/merge)
- `0x02 ‖ owner_pk ‖ table ‖ <key>` — **Bulk** (`Journal`, `State`, `SegmentedState`, `Streams` — never scanned during derived-index rebuild)

Four new tables and one derived index are added:

| Symbol | Code | Region | Key (after region + `owner_pk` + table) | Value |
|---|---|---|---|---|
| `Table::Queues` | `0x1F` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueRow` (v1): tenant, scope, name, `queue_epoch`, target `(service, handler, default_key, limit_key)`, `rate_per_sec`, `burst`, `rate_unit`, `batch_size`, `batch_window_ms`, `max_in_flight`, `paused`, `deleting`, `last_error`, `created_ms`, `updated_ms` |
| `Table::QueueHead` | `0x20` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueHeadRow` (v1): `queue_epoch(u64)`, `tail_seq(u64)`, `cursor_seq(u64)`, `cursor_chunk_start(Option<u64>)`, `next_due_ms(u64)`, `tokens_milli(u64)`, `last_refill_ms(u64)`, `fire_seq(u32)`, `backlog_bytes(u64)`, `chunk_count(u64)` |
| `Table::QueueChunks` | `0x21` | **Bulk (`0x02`)** | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ start_seq(u64 BE)` | Strict versioned `QueueChunkRow` (v1): `count(u32)`, `first_enqueued_ms(u64)`, `last_enqueued_ms(u64)`, `raw_bytes(u64)`, `storage: Inline(Bytes) \| Segment { chunk_gen(u64), stored_bytes(u64), sha256([u8;32]) }` |
| `Table::QueueIdempotency` | `0x22` | Hot (`0x00`) | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ key_hash[16]` | Strict versioned `QueueIdempRow` (v1): `start_seq(u64)`, `end_seq(u64)`, `expires_at_ms(u64)` |
| `Index::QueueDue` | **`0x81`** | Derived (`0x01`) | `next_due_ms(u64 BE) ‖ queue_id[24]` | empty |

**Alignment with `keyspace.rs` conventions:**
- **`Index::QueueDue = 0x81`:** Placed immediately after `Index::Audit = 0x80`, staying outside `0x0D..=0x7F` (reserved for `query_index::QUERY_CODES`) and `0xFD..=0xFF` (reserved for `Floors`, `SealBarrier`, `Ready`).
- **Listing without Hot-region scans (matching `Index::ScheduleDue`):** Every live queue — including idle (`cursor_seq == tail_seq`) and paused queues — maintains a row in `Index::QueueDue` with `next_due_ms = u64::MAX` when not scheduled to fire. `Index::QueueDue` thus serves as both the feeder schedule and the range's complete queue list for `GET /queues`, exactly like `Index::ScheduleDue`.
- **No `Index::QueueSweep`:** Unreferenced chunk reclamation uses the same periodic node-level sweep pattern as `crates/cairn-server/src/value_sweep.rs` (§5.3), avoiding an extra derived index.
- **`cursor_chunk_start` for O(1) active-chunk lookup:** `QueueHeadRow` tracks the exact `start_seq` of the chunk containing `cursor_seq` (`None` when backlog is empty). Reading the active chunk is a single point GET on `Table::QueueChunks` — no reverse seek required. When `cursor_seq` exhausts the current chunk, a bounded 1-key forward scan (`> current_start_seq`) advances `cursor_chunk_start` to the next chunk (or `None`).
- **`region_of`:** `Table::QueueChunks` (`0x21`) is added to `Region::Bulk` in `keyspace::region_of` (and `region_of_puts_journal_and_state_in_bulk` updated). `Table::Queues`, `Table::QueueHead`, and `Table::QueueIdempotency` live in `Region::Hot`.
- **Holder row invariant (`AP-1`):** `Table::QueueChunks` doubles as the holder row for `DeleteProof::queue_chunk_unreferenced`. A chunk object on S3 is live if and only if a `Table::QueueChunks` row points to `(queue_id, queue_epoch, chunk_gen)`.

### 4.4 Migration Gate (`crates/cairn-store/src/migrate.rs`)

Add migration step 13 as a `Run::Gate`:

```rust
pub const QUEUES_TABLE: u32 = 13;
pub const QUEUES_TABLE_NAME: &str = "queues/table";
```

- **Why a gate:** An older binary leading a range with queues would neither run the feeder loop nor sweep/purge queue chunks, silently stalling queued work and leaking S3 objects on tenant purge. Setting `min_binary ≥ 13` once `queues=on` blocks older binaries, matching `SCHEDULES_TABLE` (step 7) and `VALUES` (step 12).
- When the gate is off, queue HTTP routes reject requests and background queue loops stay idle.

---

## 5. Core Operations & Engine Behavior

All state mutations execute on the range's single-threaded `Engine` (`D10`, `INV-4`). No network I/O occurs while holding the engine lock (`D16`, `FL-1`). Every client acknowledgement waits for a `Committed` ticket (`D11`, `INV-5`).

### 5.1 Bulk Enqueue (`POST /queues/{name}/messages`)

Accepts `1..=1000` messages per request (batch payload capped by tenant `max_queue_batch_bytes`, e.g., `4 MiB`), with an optional `Idempotency-Key` header (or JSON field `idempotency_key`) and optional `match_seq`.

1. **Ingress backpressure (before any S3 PUT or engine lock):**
   - Acquire permits from a node-wide `append_inflight_bytes` semaphore. If saturated, return `429 Too Many Requests` (`code: queue_overloaded`) + `Retry-After` immediately (`N3`).
2. **Idempotency pre-check & parallel S3 upload (`&Released`, outside engine lock):**
   - If `idempotency_key` is supplied, check `Table::QueueIdempotency` first (point GET); if an unexpired entry already exists, return the stored `{ start_seq, end_seq, tail_seq }` immediately without uploading a new chunk.
   - Check cached queue existence / tenant active state / rough byte budget.
   - If the batch exceeds `INLINE_THRESHOLD`:
     - Record `upload_started_ms = clock.now_ms()`.
     - Allocate `chunk_gen` from `cairn_store::entropy`, serialize + zstd-compress the chunk, compute SHA-256, and PUT `queues/<tenant>/<pk>/<queue_id>/<epoch>/<chunk_gen>` via `cas::put_resolving` (`PutMode::Create`).
     - Multiple concurrent enqueue requests upload chunks to S3 **in parallel**, bypassing the range's engine thread and shared `nodewal`.
3. **Engine commit (one atomic `Mutations` batch):**
   - Load `QueueRow` and `QueueHeadRow`. Verify queue exists, `!deleting`, `queue_epoch` matches, and tenant allows new work.
   - **Idempotency check (authoritative inside engine lock):** If `idempotency_key` is present in `Table::QueueIdempotency` and unexpired, commit nothing and return the original `{ start_seq, end_seq, tail_seq }`.
   - **Orphan-sweep freshness guard (prevents sweep-vs-commit race):** For segment-backed uploads, verify:
     ```text
     now_ms.saturating_sub(upload_started_ms) < ORPHAN_MIN_AGE / 2
     ```
     (e.g., with `ORPHAN_MIN_AGE = 10 min`, reject any upload started more than 5 min ago with a retryable internal error so ingress retries with a fresh `chunk_gen`). Because an object's S3 mtime is `≥ upload_started_ms`, the sweep (§5.3) can **never** observe an in-flight chunk as older than `ORPHAN_MIN_AGE` before the commit rejects it.
   - Verify optional `match_seq == head.tail_seq` (else `409 seq_mismatch`) and `backlog_bytes + raw_bytes <= max_queue_bytes` (else `429 queue_bytes_limit`).
   - Assign `start_seq = head.tail_seq`, `end_seq = start_seq + count`.
   - Write **one** `Table::QueueChunks` row (`0x21`) at `(queue_id, queue_epoch, start_seq)` referencing the uploaded `chunk_gen` (`AP-1`) or inline bytes.
   - If `idempotency_key` was supplied, write `Table::QueueIdempotency` (`0x22`) with `expires_at_ms = now_ms + IDEMP_TTL_MS` (default 24 hours).
   - Update `QueueHeadRow`: `tail_seq = end_seq`, `backlog_bytes += raw_bytes`, `chunk_count += 1`, and if `cursor_chunk_start.is_none()`, set `cursor_chunk_start = Some(start_seq)`.
   - If `!paused` and `next_due_ms == u64::MAX`, update `Index::QueueDue` to `now_ms` (if `batch_size == 1` or `tail_seq - cursor_seq >= batch_size`) or `now_ms + batch_window_ms`.
   - Commit to SlateDB / `NodeWAL` (~64–128 B through `NodeWAL` for a segment-backed chunk).
   - Release engine lock, await `Committed` ticket (`D11`), signal `queue_wake`, and reply `{ start_seq, end_seq, tail_seq }`.

**Expected enqueue latency:**
- **Segment-backed path (`> 4 KiB`):** One S3 chunk PUT followed sequentially by one `NodeWAL` commit PUT (e.g., ~120–150 ms p50 on Tigris, ~50–60 ms on S3 Standard, ~12–20 ms on S3 Express). Throughput scales with concurrent requests because chunk PUTs execute in parallel outside the engine lock and index commits group-commit in `NodeWAL`.
- **Inline path (`≤ 4 KiB`):** One `NodeWAL` commit PUT only (matching standard `send` latency).

### 5.2 Feeder Loop (`queue_feeder_loop` → `OutboxEntry::QueueFire`)

A dedicated per-range background task (`actor/background.rs`, using `cairn_store::pace`) drains due queues:

1. **Wait:** Sleep until the earliest `next_due_ms < u64::MAX` in `Index::QueueDue` or an in-memory `queue_wake` signal.
2. **Locate active chunk (inside engine lock, O(1)):**
   - Read `QueueRow` and `QueueHeadRow`. If `paused`, `deleting`, or `cursor_seq == tail_seq`, set `Index::QueueDue` to `u64::MAX` and return.
   - Refill token bucket (`tokens_milli`) from `last_refill_ms` to `now_ms`. If `< 1000` milli-tokens, update `Index::QueueDue` to the exact refill instant and return.
   - If `max_in_flight > 0` (only allowed when `scope` is set, §5.4), read the range's live `vqueue` count for that scope directly in RAM (0 network I/O). If `live_vqueue_entries >= max_in_flight`, defer `Index::QueueDue` briefly (and wake immediately when a vqueue entry of that scope completes).
   - Point-GET `Table::QueueChunks` at `(queue_id, queue_epoch, head.cursor_chunk_start.unwrap())`. If `batch_size > 1` and the remaining items in this chunk are fewer than `batch_size`, also read at most 1–2 subsequent chunk rows (bounded) to fill the batch.
3. **Fetch chunk bytes (outside engine lock, `&Released`):**
   - Look up `(tenant, pk, queue_id, queue_epoch, chunk_gen)` in a bounded per-node **Active Chunk LRU Cache** (e.g., 64 MiB default; keyed by full object path, matching the `ValueStore` cache security invariant).
   - On cache miss (for `Storage::Segment`), GET the chunk object from S3 while holding `&Released`, verify header + SHA-256, decompress, and insert into the cache. (A 500-item chunk is fetched **once** and serves all subsequent fires until exhausted.)
   - **Missing or corrupt chunk (fail closed):** If S3 returns `404 NotFound` or SHA-256 verification fails (e.g., after an inconsistent restore or storage corruption), **never skip the chunk silently**. Re-acquire the engine lock, set `QueueRow.paused = true`, record `last_error = "missing_chunk:<chunk_gen>"`, move `Index::QueueDue` to `u64::MAX`, and increment the `cairnflow_invariant_violations_total{check="queue_missing_chunk"}` tripwire metric. An operator can investigate or explicitly advance past the gap via `cairn-ctl`.
4. **Atomic fire commit (inside engine lock):**
   - Re-verify `QueueHeadRow.cursor_seq`, `queue_epoch`, and `!paused` (in case leadership changed or the queue was paused/deleted while fetching S3).
   - Slice up to `batch_size` items (and ≤ `MAX_FIRE_BYTES`) starting at `cursor_seq`. If `slice.len() < batch_size` and `first_enqueued_ms + batch_window_ms > now_ms`, update `Index::QueueDue` to `first_enqueued_ms + batch_window_ms` and return.
   - Write an `Outbox` row at **`VERSION_QUEUE = 9`** (`OutboxEntry::QueueFire`, gated by `queues/table`), mirroring `OutboxEntry::Fire` (`OutboundFire` in `crates/cairn-engine/src/outbox.rs`):
     - **Row key:** `(queue_id, fire_seq)` in the `(id, completion_id: u32)` columns of `Table::Outbox`. `fire_seq` is a `u32` incremented with `wrapping_add(1)` (safe because delivered outbox rows are deleted promptly, keeping undelivered rows per queue far below `2^32`).
     - **Deterministic idempotency key:** `queue/<queue_id_hex>/<epoch>/<from_seq>-<to_seq>` (uses monotonic `u64` sequence numbers, so idempotency never wraps).
     - **Headers:** `cairnflow-queue: <name>`, `cairnflow-queue-seq: <from>..<to>`.
     - **Payload:**
       - `batch_size == 1`: raw message payload passed directly to the target handler (zero wrapper boilerplate).
       - `batch_size > 1`: JSON batch envelope `{ queue, start_seq, end_seq, items: [{ seq, enqueued_ms, key?, headers, encoding, body }] }` where `encoding` is `"json"` (valid JSON embedded directly in `body`) or `"base64"` (arbitrary binary bytes base64-encoded as a JSON string in `body`).
     - *(Note on large payloads: drained payloads ≥ 256 KiB pass through Cairnflow's existing segmented-value path at the target range once `values/segmented` is enabled; WAL load during drain remains bounded by `rate_per_sec`.)*
   - Advance `QueueHeadRow`: `cursor_seq = to_seq`, `fire_seq = fire_seq.wrapping_add(1)`, deduct tokens.
   - **Chunk retirement:** For every chunk whose `end_seq <= cursor_seq`, delete its single `Table::QueueChunks` row in the same commit, decrement `chunk_count` and `backlog_bytes`, and advance `cursor_chunk_start` via a 1-key forward scan (or `None` when `cursor_seq == tail_seq`).
   - Update `Index::QueueDue` to the next due instant (or `u64::MAX` when `cursor_seq == tail_seq`).
   - Release engine lock. Existing `Outbox` drainer (`Sender`, 64-msg inter-range batching, `SendTicket` `LF-1`, `Inbound` dedup `IR-*`) delivers `QueueFire` to the target range reliably across crashes and splits.

**Exactly-once handoff:** Advancing `cursor_seq` and writing `OutboxEntry::QueueFire` share one SlateDB commit. Crashing before commit re-reads the same items; crashing after commit preserves the `Outbox` row, and duplicate HTTP delivery is deduplicated at the destination by the deterministic idempotency key.

### 5.3 Safe Chunk Garbage Collection (`DeleteProof` + `Trash`)

Reclaiming S3 chunk objects follows `crates/cairn-server/src/value_sweep.rs` verbatim (rule 5, `SM-16`):

1. **New `Trash::Subject` & `DeleteProof`:**
   - Add `Subject::QueueChunk(QueueChunkRef)` (held in place via `Trash::hold_in_place`, purged via `Trash::purge_in_place`).
   - Add `DeleteProof::queue_chunk_unreferenced(...)`: combines (a) a range-leader check `EngineHandle::queue_chunks_referenced(queue_id)` proving no `Table::QueueChunks` row references `(queue_epoch, chunk_gen)` and (b) an S3 `HEAD` outside the engine lock confirming the object is older than `ORPHAN_MIN_AGE` (default 10 minutes).
2. **Periodic node-level sweep round (`queue_sweep.rs`):**
   - Lists `Trash` entries of `Subject::QueueChunk`.
   - Lists `queues/` page by page (`MAX_PAGES × PAGE`), continuing from the previous round's cursor, skipping any queue directory whose `pk` this node does not currently lead.
   - For each owned directory with objects older than `ORPHAN_MIN_AGE` or existing trash entries:
     - Calls `EngineHandle::queue_chunks_referenced` (bounded scan of `Table::QueueChunks` for that queue; if the range is not led, changing, corrupt, or over scan cap, skips the directory and keeps everything).
     - Unreferenced & older than `ORPHAN_MIN_AGE` → `Trash::hold_in_place` (one PUT); past trash retention → `Trash::purge_in_place` (delete object, then remove trash entry).
     - Still referenced while holding a trash entry → tripwire `queue::delete_live` and remove trash entry (restore, `SM-16`).
3. **Terminal deletion (`DELETE /queues/{name}`):**
   - Marks `QueueRow.deleting = true`, sets `Index::QueueDue` to `u64::MAX`, deletes `Table::QueueChunks` and `Table::QueueIdempotency` rows in bounded chunks (512 rows/commit, releasing the engine between chunks per `D16` and `lint-sources.sh` check 11), and finally deletes `QueueRow`, `QueueHeadRow`, and `Index::QueueDue`.
   - The periodic `queue_sweep` reclaims all dereferenced S3 chunk objects under `<epoch>`. Recreating the queue immediately with the same name uses a fresh `queue_epoch` from `entropy` and never collides.
4. **Expired `QueueIdempotency` cleanup:** A bounded background pass removes expired `Table::QueueIdempotency` rows (`expires_at_ms < now_ms`) in small chunks so the Hot table stays bounded by 24 hours of enqueue requests.

### 5.4 Concurrency Control (`max_in_flight`) via Scope Colocation

- **Why NOT `flow::Core` concurrency counters:** Per `docs/guides/flow.md`, `flow::Core` releases concurrency permits whenever an invocation suspends (`ctx.sleep`, promise, or child call). Those counters track *active turns*, not *live workflows* — a queue spawning workflows that sleep for an hour would see active turns drop to 0 and keep flooding `vqueue`.
- **Correct V1 mechanism (live `vqueue` count + `scope` colocation):**
  1. When a queue configures `scope`, `queue_pk` maps to the **exact same range** as that scope's `vqueue` (`D-F1`).
  2. Each range maintains an O(1) in-memory map `scope_live_vqueue: HashMap<(TenantId, Scope), u32>` counting all live `vqueue` entries (**Inbox + Running + Suspended**) belonging to that scope — initialized during leader-up from `all_vqueues` and updated synchronously on `push_vqueue` / `pop_vqueue`.
  3. Before firing, the feeder checks `scope_live_vqueue[(tenant, scope)] < max_in_flight` in RAM with **0 network hops** and **0 risk of lost cross-range acks**. When a live invocation of that scope completes and pops from `vqueue`, the range wakes `queue_wake`.
  4. **Validation rule:** Setting `max_in_flight > 0` **without** `scope` is rejected by `PUT /queues/{name}` with `400 Bad Request` (`max_in_flight requires scope`). Unscoped queues use `rate_per_sec`, `burst`, `batch_size`, and `batch_window_ms` (and may still target handlers with their own flow-control rules).

---

## 6. HTTP API, Query & SDK Surface

### 6.1 HTTP Endpoints (`crates/cairn-server/src/ingress/queues.rs`)

All routes enforce tenant auth, roles, and automatic leader forwarding (`ingress/forward.rs`):

| Method & Path | Role | Behavior |
|---|---|---|
| `PUT /queues/{name}` | Admin | Create or update queue config & target binding (idempotent by config hash; rejects `max_in_flight > 0` without `scope`) |
| `GET /queues` | Admin / Viewer | List tenant's queues across ranges via `Index::QueueDue` (matching `GET /schedules`) |
| `GET /queues/{name}` | Admin / Viewer | Inspect config, `tail_seq`, `cursor_seq`, `backlog`, `backlog_bytes`, `chunk_count`, `paused`, `last_error` |
| `POST /queues/{name}/pause` | Admin | Pause feeding (enqueue continues absorbing bursts) |
| `POST /queues/{name}/resume` | Admin | Clear `last_error` if appropriate, resume feeding, and arm `Index::QueueDue` |
| `DELETE /queues/{name}` | Admin | Mark deleting, clear chunk/idempotency rows in bounded chunks; periodic sweep reclaims S3 objects |
| `POST /queues/{name}/messages` | Invoke / Admin | Bulk enqueue `1..=1000` messages; supports `Idempotency-Key` and `match_seq`; replies `{ start_seq, end_seq, tail_seq }` only after `Committed` |

Example request:
```json
{
  "idempotency_key": "import-job-42-page-7",
  "match_seq": 10420,
  "messages": [
    { "key": "user-123", "body": { "action": "enrich" } },
    { "key": "user-456", "body": { "action": "enrich" } }
  ]
}
```

### 6.2 Operational SQL (`crates/cairn-query`)

Expose `sys_queue` (mirroring `sys_schedule`):

| Column | Type | Meaning |
|---|---|---|
| `name`, `scope` | `Utf8` | Queue identity |
| `service`, `handler` | `Utf8` | Target handler |
| `paused` | `Boolean` | Feeder pause state |
| `last_error` | `Utf8` | Nullable error (e.g., `missing_chunk:...`) |
| `tail_seq`, `cursor_seq` | `Int64` | Log positions |
| `backlog` | `Int64` | `tail_seq - cursor_seq` |
| `backlog_bytes`, `chunk_count` | `Int64` | Stored payload bytes and live chunk rows |
| `rate_per_sec`, `batch_size`, `max_in_flight` | `Int64` | Shaping configuration |

### 6.3 SDK Surface (`sdk/typescript`, `sdk/python`, `sdk/go`)

```ts
await client.queue("enrich-users").enqueue(
  [
    { key: "user-123", body: { email: "a@example.com" } },
    { key: "user-456", body: { email: "b@example.com" } },
  ],
  { idempotencyKey: "import-job-42-page-7" },
);
```

---

## 7. Multi-tenancy, Limits, Metering, Backup & Security

1. **Tenant Isolation:** Every chunk path is prefixed `queues/<tenant>/...`, every `QueueId` hashes `(tenant, scope, name)`, and `sys_queue` / HTTP routes enforce `TenantScope` (verified in `crates/cairn-server/tests/tenant_isolation.rs`).
2. **Tenant Limits (`crates/cairn-engine/src/tenant_limits.rs`):**
   - `max-queues=` (count of queues per tenant; `409 queues_limit`).
   - `max-queue-bytes=` (total backlog bytes per tenant; `429 queue_bytes_limit`).
   - `max-queue-batch-bytes=` (max single enqueue request body; `413 payload_too_large`).
   - Queued items do **not** consume `live_invocations_limit`; only invocations spawned by the feeder count as live.
3. **Metering (`cairn-store/src/units.rs` & `cairn-engine/src/units.rs`):**
   - Attach batch enqueue units to the `Mutations` batch of `queue_append_chunk`, counted only once `Committed`.
4. **Tenant Purge (`crates/cairn-store/src/tenant_purge.rs`):**
   - Delete `Table::Queues`, `Table::QueueHead`, `Table::QueueChunks`, and `Table::QueueIdempotency` rows for the purged tenant, and add `queues/<tenant>/` to object-store prefix purge (`Subject::TenantPrefix`), honoring Cloud's 60-day permanent deletion guarantee.
5. **Backup & Restore (`crates/cairn-store/src/backup.rs` & `cairn-ctl`):**
   - Range backups copy SlateDB checkpoints (L0/SSTs only, excluding unflushed shared WAL). `cairn-ctl backup` must copy `queues/` objects **after** taking range checkpoints (so every chunk referenced by a checkpoint already exists in the store due to `AP-1`, and `Trash` retention prevents deletion during the backup window), and `cairn-ctl verify` checks for dangling/orphan queue chunks (matching `ctl/value_check.rs` checks `(m)` and `(n)`).
   - If a restored cluster ever encounters a missing chunk (e.g., from a partial or external restore), the feeder fails closed (§5.2) by pausing the queue and raising the `queue_missing_chunk` tripwire.
6. **Audit:** Queue config mutations (`PUT`, `DELETE`, `pause`, `resume`) write `Table::Audit` rows in the same commit, identical to `Schedules`.
7. **Cache safety:** The active chunk cache is keyed by the full object path `(tenant, pk, queue_id, epoch, chunk_gen)`, never by content hash alone (matching the `ValueStore` cache security invariant).

---

## 8. Failure Modes & Invariant Analysis

| Failure Scenario | Behavior | Invariant |
|---|---|---|
| Node crashes after S3 chunk PUT, before SlateDB commit | Client receives error and retries (safely with `Idempotency-Key`); unreferenced S3 chunk has no `QueueChunks` row and is swept after `ORPHAN_MIN_AGE` | `D11`, `INV-5`, `AP-1` |
| Commit delayed longer than `ORPHAN_MIN_AGE / 2` after S3 chunk PUT | Engine refuses commit (`upload_started_ms` freshness guard); ingress re-uploads under a fresh `chunk_gen`. Sweep can never trash a chunk that later commits | `AP-1`, rule 5 |
| Node crashes after WAL commit, before HTTP `200` reaches client | Chunk, index row, and `QueueIdempotency` row are durable; client retry with the same `Idempotency-Key` returns the exact original `{ start_seq, end_seq }` (or `match_seq` returns `409 seq_mismatch`) | `D11`, rule 7 |
| Leader crashes after `QueueFire` commit, before `Outbox` sent | New leader scans `Outbox` and delivers `QueueFire`; `cursor_seq` already advanced | `INV-3`, `LF-1` |
| `Outbox` HTTP delivery succeeds on receiver, ack lost | Sender retries `QueueFire`; receiver deduplicates by deterministic idempotency key `queue/<id>/<epoch>/<from>-<to>` | `IR-*` |
| Referenced chunk missing or corrupt on S3 (e.g., bad restore) | Feeder fails closed: pauses queue, records `last_error`, fires `queue_missing_chunk` tripwire; never skips silently | Rule 5 |
| Range splits while queue holds 100 GB (200k chunks) | Projected clone shares existing SSTs via `external_dbs` with **zero row copying**; `0x01` rebuild scans only `0x00` (`QueueHead`) in milliseconds; S3 chunks remain untouched | `D21`, `D24`, `SM-*` |
| Queue deleted and recreated with the same name | Fresh `queue_epoch` from `entropy` isolates the new `<epoch>` prefix, `QueueChunks`, and `QueueIdempotency` keys from the old epoch's sweep | Rule 5 |
| Tenant bursts 100 MiB/s into a queue on a shared cell | Chunk PUTs run in parallel outside engine lock; only ~64–128 B/chunk hits `nodewal` on enqueue; drain WAL load is capped by `rate_per_sec`; `append_inflight_bytes` sheds excess with `429` | `D16`, `N3` |
| Chunk mistakenly targeted for deletion | Held in place via `Trash::hold_in_place` + `DeleteProof::queue_chunk_unreferenced`; restorable until trash retention expires | Rule 5, `SM-16` |
| Old binary attempts to open range after `queues/table` enabled | `min_binary = 13` refuses startup loudly with `StoreError::NewerFormat` | `D27` |

---

## 9. Rollout & Implementation Milestones

Each behavior change follows the `test:` (marked `#[ignore = "red until ..."]`) → `fix:` commit pair discipline in `AGENTS.md`.

### Milestone 1: Store keyspace, chunk store, `DeleteProof` & migration gate
- Add `Table::Queues` (`0x1F`), `Table::QueueHead` (`0x20`), `Table::QueueChunks` (`0x21`, `Region::Bulk`), `Table::QueueIdempotency` (`0x22`), and `Index::QueueDue` (`0x81`, with `u64::MAX` sentinel for idle/paused queues) in `crates/cairn-store/src/keyspace.rs`; update `region_of` and `region_of_puts_journal_and_state_in_bulk`.
- Add `crates/cairn-store/src/queue_chunk.rs` (chunk encoder/decoder with `FLAG_JSON` binary support, zstd, SHA-256, `cas::put_resolving`, bounded path-keyed LRU cache), `OBJECT_POLICIES` entry in `format.rs`, `Subject::QueueChunk` in `trash.rs`, and `DeleteProof::queue_chunk_unreferenced` in `proof.rs`.
- Add `QUEUES_TABLE = 13` (`"queues/table"`) in `crates/cairn-store/src/migrate.rs`.
- Add bounded chunk-lookup helpers to `RangeStore` (`writer/read.rs`) and `cairn-store/src/testkit/range_model.rs`.
- **Checks:** `cargo test -p cairn-store --test migrate --test range_store --test proof --test trash`, `cargo test -p cairn-server --test format_fixture --test upgrade`, `scripts/lint-sources.sh`.

### Milestone 2: Engine queue state machine & `OutboxEntry::QueueFire`
- Implement `crates/cairn-engine/src/queue.rs`: strict v1 row codecs, `queue_upsert`, `queue_append_chunk` (with `Idempotency-Key` check and `upload_started_ms` freshness guard), `queue_plan_feed` / `queue_commit_feed` (with `cursor_chunk_start` O(1) lookup and fail-closed `queue_pause_error`), `queue_delete` (chunked), `queue_pause`, `queue_resume`, and bounded expired-idempotency cleanup.
- Add `OutboxEntry::QueueFire` at `VERSION_QUEUE = 9` in `crates/cairn-engine/src/outbox.rs` (mirroring `OutboundFire`, `fire_seq: u32` wrapping) and wire into `interpartition.rs` and `turn/admit.rs`.
- **Checks:** `cargo test -p cairn-engine --test range_model` (including random crash interleavings), `CAIRNFLOW_TEST_FAULTS=each-once`.

### Milestone 3: Server loops, HTTP ingress, sweep, backup & isolation
- Track `scope_live_vqueue` (Inbox + Running + Suspended) per range in `cairn-server` for zero-network `max_in_flight` enforcement on scoped queues.
- Add `queue_feeder_loop` in `crates/cairn-server/src/actor/background.rs` (using `cairn_store::pace`) and periodic `queue_sweep.rs` (mirroring `value_sweep.rs`).
- Add `crates/cairn-server/src/ingress/queues.rs` with leader forwarding, parallel S3 chunk upload (`&Released`), inline fast-path (`≤ 4 KiB`), `Idempotency-Key` pre-check, and `append_inflight_bytes` semaphore.
- Wire `tenant_limits.rs`, `tenant_purge.rs`, `Table::Audit`, `backup` (`queues/` prefix copy + `cairn-ctl verify` orphan/dangling checks), and `cairn-query` (`sys_queue`).
- Add failpoint tests covering: crash after chunk PUT before commit, delayed commit past `ORPHAN_MIN_AGE / 2`, retry with `Idempotency-Key`, crash between feed commit and outbox send, missing chunk fail-closed pause, split mid-backlog, delete+recreate epoch isolation, and mistaken-delete trash restore (`SM-16`).
- **Checks:** `split_crash_at_every_step`, `shared_wal_survives_crash_at_every_step`, `cargo test -p cairn-server --test backup --test tenant_purge --test tenant_isolation`, `cargo test -p cairn-server --features failpoints --test failpoints`, `CARGO_TARGET_DIR=target/sim-unstable RUSTFLAGS="--cfg tokio_unstable" CAIRN_SIM_SEEDS=50 cargo test -p cairn-server --features testkit --test sim_cluster`.

### Milestone 4: SDKs, Console & Saturation Benchmarks
- Add `client.queue(name).enqueue([...], { idempotencyKey })` helpers to TypeScript, Python, and Go SDKs, plus console Queue view and documentation.
- Run saturation & noisy-neighbor benchmark:
  - Burst-enqueue 1,000,000 tasks (500 items/batch) into a queue while draining at 50 workflows/sec across a 4-partition cluster with forced splits and leader kills, **concurrently with an interactive AI chat workload on the same cell**.
  - Verify: p99 latency of interactive turns during enqueue burst stays within baseline, O(1) leader RSS, 0 lost tasks, 0 duplicate executions, and failover < 2 s.

---

## 10. Open Questions

1. **Ingress micro-batching for single-item webhooks:** Should V1 rely purely on the inline fast-path (`≤ 4 KiB` stored inline in `Table::QueueChunks`) for single-item requests, or also include a 5–10 ms per-queue ingress micro-batcher that coalesces concurrent 1-item webhook calls into one S3 chunk before committing?
2. **Per-item vs per-batch rate token accounting:** Default `rate_unit` to `"invocations"` (directly bounding downstream workflow starts / API QPS) with an optional `"messages"` mode when users want item-level pacing.
3. **Target-missing / dead-letter behavior:** When the target service/handler is undeployed at `QueueFire` time, should the spawned invocation follow normal retry/pause rules (matching `Schedules`), or should the queue support an optional `pause_on_target_error` toggle?
4. **Admin recovery CLI for `missing_chunk`:** Confirm the exact `cairn-ctl queue advance <name> --past-chunk <start_seq>` escape hatch for operators recovering from a partial external restore.

---

## Deviations from the accepted version

*(None yet — RFC is currently in Draft.)*
