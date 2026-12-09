# RFC 0001: Durable Ingestion Queues (Segment-Backed)

- **Status:** Draft
- **Target format:** `DATA_FORMAT = 10` (frozen; gated behind migration step 13 `queues/table` plus one lenient `OBJECT_POLICIES` entry)
- **Crates touched:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, `sdk/*`

---

## 1. Summary

This RFC adds **Durable Ingestion Queues** to Cairnflow: high-throughput, object-storage-backed queues that absorb massive bursts of tasks (hundreds of thousands to millions of items, tens of gigabytes of backlog) with **O(1) leader RAM**, **zero noisy-neighbor impact on interactive workflows**, and smooth draining into workflows, services, or virtual objects according to configurable **rate limits**, **batching**, and **scope concurrency**.

Instead of writing individual queued payloads into SlateDB — which would congest the shared `nodewal`, cause LSM tombstone storms, and pollute `disk_cache` for interactive runs — queues follow Cairnflow's proven **segment-backed storage pattern** (matching `SegmentedValues` and `Artifacts`):

- **Bulk payloads** are zstd-compressed and written as **immutable chunk objects directly to S3 outside the engine lock** (`&Released`, `D16`, `AP-1`).
- **Range SlateDB** stores only **one thin chunk-index row (~64 bytes) per chunk** alongside `QueueHead`, keeping LSM size, `nodewal` traffic, and compaction overhead flat even under a 100 GB backlog.
- **Chunk reclamation** goes through Cairnflow's existing `DeleteProof` + `Trash::hold_in_place` sweep — never deleting unprovable objects (rule 5).

---

## 2. Motivation

### 2.1 The workload gap

A common production pattern for durable workflows and AI agents is **burst-ingest, smooth-drain**:

- Ingesting 500,000 customer records or documents for gradual LLM enrichment without triggering upstream `429` rate limits.
- Absorbing webhook storms (billing, commerce, repository events) with fast durable `200 OK` responses while protecting downstream APIs and databases.
- Buffering large fan-outs or re-indexing jobs and grouping small tasks into batched workflow runs.

### 2.2 Why existing primitives are not enough

Cairnflow already routes every invocation through `vqueue` (`Table::VQueueIndex` / `Index::VQueue`) with flow-control scopes, rate tokens, and exclusive virtual-object locks (`D-F4`). However, `vqueue` is optimized for **live execution scheduling**, not multi-million-item backlogs:

1. **Leader RAM scales with backlog:** On becoming leader, a range runs `all_vqueues_unbounded()` and materializes every queued entry in `flow::Core` memory. Holding millions of pending items in `vqueue` exhausts RAM and slows failover.
2. **High per-item creation cost:** Creating an invocation eagerly writes status, journal entry 0, metadata, query indexes, vqueue rows, and idempotency rows, and counts immediately against `live_invocations_limit` (1,000 live invocations on Cloud Beta).
3. **Why storing raw queue rows directly inside SlateDB fails at scale:**
   - **Shared-WAL noisy neighbor:** Multiple ranges share `--wal-stripes` (default 2). Pushing 50 MiB/s of queue payloads through `nodewal` inflates WAL object sizes and slows down interactive AI chat turns on the same node.
   - **LSM tombstone storm & write amplification:** Writing and deleting millions of individual queue rows inside the same SlateDB that holds long-lived `State`/`Journal` data causes 3–5× S3 write amplification and evicts hot SSTs from `disk_cache`.
   - **Single-`owner_pk` auto-split ceiling:** Under `autosplit.rs` (`HOT_OWNER_SHARE = 0.8`), a single hot queue shares one `owner_pk` and cannot be split in half. Keeping heavy payloads out of the range DB prevents a single large backlog from bloating the range's SlateDB.

### 2.3 Design thesis

```text
[Burst Producers: 100k – 10M tasks]
       │  POST /queues/{name}/messages (1..1000 items / request)
       │
       ├── 1. Outside Engine lock (&Released, parallel across requests):
       │      zstd-compress + PUT immutable chunk to object storage:
       │      queues/<tenant>/<pk:016x>/<queue_id>/<epoch>/<chunk_gen>
       │      (Bypasses shared NodeWAL and SlateDB compaction!)
       │
       ├── 2. Inside Engine lock (microseconds, 1 thin commit):
       │      Write 1 small index row (~64 B) into Table::QueueChunks
       │      + advance QueueHead.tail_seq (64 B through NodeWAL!)
       ▼
┌───────────────────────────────────────────────────────────────────┐
│  Feeder Loop (bounded, O(1) leader RAM)                           │
│  - Reads 1 active chunk from S3 outside Engine lock (&Released)   │
│  - Drains gradually via Outbox::QueueFire (rate_per_sec, burst,   │
│    batch_size, batch_window_ms, or colocation with target scope)  │
│  - When cursor passes a chunk: deletes 1 QueueChunks row in Db    │
│    and lets the sweep hold/delete the S3 chunk via DeleteProof    │
└───────────────────────────────┬───────────────────────────────────┘
                                ▼
┌───────────────────────────────────────────────────────────────────┐
│  Cairnflow Workflows & vqueue (live execution)                    │
│  - Invocations created just-in-time as capacity opens             │
│  - live_invocations stays bounded; AI chat latency stays flat     │
│  - Full durable steps, retries, timers, VO locks, observability   │
└───────────────────────────────────────────────────────────────────┘
```

---

## 3. Non-goals

- **General-purpose multi-consumer streaming broker:** Queues are not a Kafka replacement with arbitrary independent consumer groups or secondary timestamp-seek indexes.
- **Unbounded in-engine scans:** No queue path may introduce an O(backlog) scan while holding the engine lock (`D16`, `lint-sources.sh` check 11).
- **`DATA_FORMAT` bump:** Format 10 remains frozen (`D27`). Rollout uses `MIGRATIONS` gate #13 plus one lenient `OBJECT_POLICIES` entry.
- **Cross-range `QueueAck` state machine in V1:** V1 avoids fragile cross-range ack counters that risk permanent in-flight leaks on manual purge or partial failure. Concurrency bounding uses target `scope`/`limit` colocation (`D-F1`) and rate/batch shaping (see §5.4).
- **Changing `ctx.stream()`:** Per-invocation ephemeral/durable streams remain untouched; agent conversation history continues to live in virtual-object state (`SegmentedState`).

---

## 4. Architecture & Storage Layout

### 4.1 Queue Identity, Placement & Scope Colocation

Following `Table::Schedules` (`0x1A`), each queue has a deterministic 24-byte `QueueId`:

```text
queue_id[24] = queue_pk(u64 BE) ‖ H16(DOMAIN_QUEUE ‖ tenant ‖ scope ‖ name)
```

- **Placement (`queue_pk`):**
  - If the queue specifies a `scope`, `queue_pk` **reuses that scope's partition key** (`D-F1`). This colocates the queue on the **exact same range** as the scope's `flow::Core` concurrency counters, enabling zero-network backpressure checks against `max_in_flight` (§5.4).
  - If unscoped, `queue_pk` is derived by hashing `(tenant, name)`.
- All tables of a queue share `owner_pk = queue_pk`, so range split and merge (`D24`) move the queue atomically as one unit.
- **Epoch isolation:** Every queue creation draws a fresh `queue_epoch: u64` from `cairn_store::entropy`. Deleting and recreating a queue with the same name yields a distinct `queue_epoch`, preventing any stale sweep or chunk reference from colliding with the new incarnation.

### 4.2 Object Storage Layout (`queues/` prefix)

Chunk objects live in the main object store under a new lenient prefix:

```text
<prefix>/queues/<tenant>/<pk:016x>/<queue_id_hex>/<epoch:016x>/<chunk_gen:016x>
```

- **OBJECT_POLICIES (`crates/cairn-store/src/format.rs`):** One new lenient entry (`queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`, header `cairnflow-qchunk/1`, absent = no chunk). No `DATA_FORMAT` bump.
- **Immutability & Rule 7:** Written once with `PutMode::Create` through `cas::put_resolving`. Because `chunk_gen` is freshly allocated from `entropy` per upload attempt, an `AlreadyExists` with identical bytes proves our own retried PUT; any unreferenced orphan chunk whose commit never landed is safely collected by the chunk sweep once older than the grace window.
- **Chunk binary layout (zstd-compressed after header):**
  ```text
  cairnflow-qchunk/1\n
  flags(u8) ‖ count(u32 BE) ‖ count × (
      enqueued_ms(u64 BE) ‖ item_flags(u8)
      ‖ len(object_key)(u16) ‖ object_key
      ‖ len(dedup_key)(u16)  ‖ dedup_key
      ‖ headers_bytes
      ‖ len(payload)(u32)    ‖ payload
  )
  ```
- **Small-write inline optimization:** When an enqueue batch is small (e.g., total uncompressed payload ≤ `INLINE_THRESHOLD`, default `4 KiB`, such as a single webhook event), the engine may store the compressed chunk **inline** inside the `Table::QueueChunks` value (`Storage::Inline(bytes)`) instead of performing a separate S3 PUT. Larger batches (`> 4 KiB` or ≥ 32 items) always spill to S3 (`Storage::Segment { chunk_gen, raw_bytes, stored_bytes }`). An optional short ingress micro-batcher (5–10 ms window per queue) can further coalesce concurrent single-item webhooks into a single S3 chunk before committing.

### 4.3 Range Keyspace Tables (`crates/cairn-store/src/keyspace.rs`)

Cairnflow partitions each range DB into three regions (`D21`):
- `0x00 ‖ owner_pk ‖ table ‖ <key>` — **Hot** (small entity rows, scanned to rebuild `0x01`)
- `0x01 ‖ index ‖ <key>` — **Derived** (rebuilt from `0x00` after split/merge)
- `0x02 ‖ owner_pk ‖ table ‖ <key>` — **Bulk** (never scanned during derived-index rebuild)

Three new tables and two derived indexes are added:

| Symbol | Code | Region | Key (after region + `owner_pk` + table) | Value |
|---|---|---|---|---|
| `Table::Queues` | `0x1F` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueRow` (v1): tenant, scope, name, `queue_epoch`, target `(service, handler, default_key, limit_key)`, `rate_per_sec`, `burst`, `rate_unit`, `batch_size`, `batch_window_ms`, `max_in_flight`, `retention_ms`, `paused`, `deleting`, `created_ms`, `updated_ms` |
| `Table::QueueHead` | `0x20` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueHeadRow` (v1): `queue_epoch(u64)`, `tail_seq(u64)`, `cursor_seq(u64)`, `trim_seq(u64)`, `next_due_ms(u64)`, `tokens_milli(u64)`, `last_refill_ms(u64)`, `fire_seq(u64)`, `backlog_bytes(u64)`, `chunk_count(u64)` |
| `Table::QueueChunks` | `0x21` | **Bulk (`0x02`)** | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ start_seq(u64 BE)` | Strict versioned `QueueChunkRow` (v1): `count(u32)`, `first_enqueued_ms(u64)`, `last_enqueued_ms(u64)`, `raw_bytes(u64)`, `storage: Inline(Bytes) \| Segment { chunk_gen(u64), stored_bytes(u64), sha256([u8;32]) }` |
| `Index::QueueDue` | new | Derived (`0x01`) | `next_due_ms(u64 BE) ‖ queue_id[24]` | empty |
| `Index::QueueSweep` | new | Derived (`0x01`) | `queue_id[24]` | `queue_epoch(u64 BE) ‖ trim_seq(u64 BE)` |

**Why this layout scales cleanly:**
- **1,000,000 queued items** at 500 items/chunk = only **2,000 rows** in `Table::QueueChunks` (~128 KiB total in SlateDB!), regardless of whether the payloads total 100 MB or 100 GB on S3.
- `Table::QueueChunks` doubles as the **holder row** for `AP-1` and `DeleteProof::queue_chunk_unreferenced` (exact same invariant as `Table::ValueRefs` `0x1E` and `Table::Artifacts` `0x19`): a chunk object is live if and only if a `QueueChunks` row in the range DB points to `(queue_id, queue_epoch, chunk_gen)`.
- Rebuilding `0x01` after split/merge scans only `0x00` (`Queues` and `QueueHead` — O(number of queues), never touching `QueueChunks` or S3).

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

Accepts `1..=1000` messages per request (batch payload capped by tenant `max_queue_batch_bytes`, e.g., `4 MiB`).

1. **Ingress backpressure (before any S3 PUT or engine lock):**
   - Acquire permits from a node-wide `append_inflight_bytes` semaphore. If saturated, return `429 Too Many Requests` (`code: queue_overloaded`) + `Retry-After` immediately (`N3`).
2. **Pre-check & parallel S3 upload (`&Released`, outside engine lock):**
   - Check cached queue existence / tenant active state / rough byte budget.
   - If the batch exceeds `INLINE_THRESHOLD`:
     - Allocate `chunk_gen` from `cairn_store::entropy`, serialize + zstd-compress the chunk, compute SHA-256, and PUT `queues/<tenant>/<pk>/<queue_id>/<epoch>/<chunk_gen>` via `cas::put_resolving` (`PutMode::Create`).
     - Multiple concurrent enqueue requests upload chunks to S3 **in parallel**, never blocking the range's engine thread or shared `nodewal`.
3. **Engine commit (microseconds, one atomic `Mutations` batch):**
   - Load `QueueRow` and `QueueHeadRow`. Verify queue exists, `!deleting`, `queue_epoch` matches, tenant allows new work, optional `match_seq == head.tail_seq` (else `409 seq_mismatch`), and `backlog_bytes + raw_bytes <= max_queue_bytes` (else `429 queue_bytes_limit`).
   - Assign `start_seq = head.tail_seq`, `end_seq = start_seq + count`.
   - Write **one** `Table::QueueChunks` row (`0x21`) at `(queue_id, queue_epoch, start_seq)` referencing the uploaded `chunk_gen` (satisfying `AP-1`: segment durable before holder commit) or inline bytes.
   - Update `QueueHeadRow`: `tail_seq = end_seq`, `backlog_bytes += raw_bytes`, `chunk_count += 1`.
   - If `!paused` and no `Index::QueueDue` entry is armed, arm `next_due_ms` (`now_ms` if ready to fire, or `now_ms + batch_window_ms` when waiting to fill a batch).
   - Commit to SlateDB / `NodeWAL` (**only ~64–128 bytes enter the shared WAL** for a segment-backed chunk!).
   - Release engine lock, await `Committed` ticket (`D11`), signal `queue_wake`, and reply `{ start_seq, end_seq, tail_seq }`.
   - *(If the commit fails or `match_seq` conflicts after the S3 chunk was uploaded, the unreferenced chunk has no holder row and is safely cleaned up by the orphan chunk sweep after the grace period — never deleting live chunks.)*

### 5.2 Feeder Loop (`queue_feeder_loop` → `Outbox::QueueFire`)

A dedicated per-range background task (`actor/background.rs`, using `cairn_store::pace`) drains queues smoothly:

1. **Wait:** Sleep until the earliest `next_due_ms` in `Index::QueueDue` or an in-memory `queue_wake` signal.
2. **Locate active chunk (inside engine lock, O(1)):**
   - Read `QueueRow` and `QueueHeadRow`. If `paused`, `deleting`, or `cursor_seq == tail_seq`, clear `Index::QueueDue` and return.
   - Refill token bucket (`tokens_milli`) from `last_refill_ms` to `now_ms`. If `< 1000` milli-tokens, re-arm `Index::QueueDue` at the exact refill instant and return.
   - If colocated with a `scope` and `max_in_flight > 0`, check `flow::Core` active count for that scope directly in RAM (0 network I/O, §5.4). If full, back off briefly until a turn permit releases.
   - Seek the single `Table::QueueChunks` row whose range `[start_seq, start_seq + count)` contains `cursor_seq` (a bounded lookup of 1–2 rows; never unbounded).
3. **Fetch chunk bytes (outside engine lock, `&Released`):**
   - Look up `(queue_id, queue_epoch, chunk_gen)` in a bounded per-node **Active Chunk LRU Cache** (e.g., 64 MiB default; keyed by full object path, matching the `ValueStore` cache invariant).
   - On cache miss (and for `Storage::Segment`), GET the chunk object from S3 while holding `&Released`, verify header + SHA-256, decompress, and insert into the active chunk cache. (A single 500-item chunk is fetched **once** and serves all subsequent batches until exhausted.)
4. **Atomic fire commit (inside engine lock):**
   - Re-verify `QueueHeadRow.cursor_seq` and `queue_epoch` (in case leadership changed or queue was paused/deleted while fetching S3).
   - Slice up to `batch_size` items (and ≤ `MAX_FIRE_BYTES`) starting at `cursor_seq` (spanning into the next cached chunk if needed, or waiting until `first_enqueued_ms + batch_window_ms` if the batch is partial and the window has not elapsed).
   - Write an `Outbox` row at **`VERSION_QUEUE = 9`** (`OutboxKind::QueueFire`, gated by `queues/table`):
     - **Deterministic idempotency key:**
       - Single item with user `dedup_key`: `q:<queue_id_hex>:<epoch>:k:<dedup_key>`
       - Otherwise: `q:<queue_id_hex>:<epoch>:<from_seq>-<to_seq>`
     - **Headers:** `cairnflow-queue: <name>`, `cairnflow-queue-seq: <from>..<to>`.
     - **Payload:**
       - `batch_size == 1`: raw message payload passed directly to the handler (no wrapper boilerplate).
       - `batch_size > 1`: structured batch envelope `{ queue, start_seq, end_seq, items: [{ seq, enqueued_ms, key?, headers, body }] }`.
   - Advance `QueueHeadRow`: `cursor_seq = to_seq`, `fire_seq += 1`, deduct tokens.
   - **Chunk retirement:** For every chunk whose `end_seq <= cursor_seq` (and `retention_ms == 0`, or past retention):
     - Delete its **single** `Table::QueueChunks` row in the same commit, decrement `chunk_count` and `backlog_bytes`, advance `trim_seq`, and arm `Index::QueueSweep` if any segment object was dereferenced.
   - Update `Index::QueueDue` for the next due instant (or remove when `cursor_seq == tail_seq`).
   - Release engine lock. Existing `Outbox` drainer (`Sender`, 64-msg inter-range batching, `SendTicket` `LF-1`, `Inbound` dedup `IR-*`) delivers `QueueFire` to the target range reliably across crashes and splits.

**Exactly-once handoff:** Advancing `cursor_seq` and writing `OutboxKind::QueueFire` share one SlateDB commit. Crashing before commit re-reads the same items; crashing after commit preserves the `Outbox` row, and duplicate HTTP delivery is deduplicated at the destination by the deterministic idempotency key.

### 5.3 Safe Chunk Garbage Collection (`DeleteProof` + `Trash`)

Reclaiming S3 chunk objects follows Cairnflow's exact delete-proof discipline (rule 5, `SM-16`, mirroring `ValueRefs` / `Artifacts`):

1. **New `Trash::Subject` & `DeleteProof`:**
   - Add `Subject::QueueChunk(QueueChunkRef)` (held in place via `Trash::hold_in_place`, purged via `Trash::purge_in_place`).
   - Add `DeleteProof::queue_chunk_unreferenced(...)`: proves that the range leader holds a valid lease and that no `Table::QueueChunks` row exists for `(queue_id, queue_epoch, chunk_gen)` (plus, for orphan uploads that never committed, object mtime is older than the orphan grace window, e.g., 10 minutes).
2. **Sweep loop (`queue_sweep_loop`):**
   - Triggered by `Index::QueueSweep` (or periodically on idle ranges) outside the engine lock for S3 `LIST` and `Trash` ops.
   - Lists `queues/<tenant>/<pk>/<queue_id>/` in bounded pages, checks the range DB's `Table::QueueChunks` rows for live `(epoch, chunk_gen)` pairs, holds unreferenced chunks in place in `Trash` (`Subject::QueueChunk`), and purges expired trash entries after retention.
3. **Terminal deletion (`DELETE /queues/{name}`):**
   - Marks `QueueRow.deleting = true`, clears `Index::QueueDue`, deletes `Table::QueueChunks` rows in bounded chunks (e.g., 512 rows/commit — typically just 1–4 commits even for a million-item queue!), arms `Index::QueueSweep`, and deletes `QueueRow` + `QueueHeadRow`.
   - Because `queue_epoch` is unique per creation, recreating the queue immediately with the same name writes under a new `<epoch>` prefix and is completely isolated from the previous epoch's sweep.

### 5.4 Concurrency Control Without Cross-Range Ack Deadlocks

- **Primary (V1, zero extra distributed state):**
  1. **Rate & batch shaping at the queue:** `rate_per_sec`, `burst`, `batch_size`, `batch_window_ms`.
  2. **Scope colocation (`D-F1`):** When a queue sets `scope` (matching the target handler's flow-control scope), `queue_pk` lands on the **same range** as that scope's `flow::Core` counters. The feeder reads `flow::Core::scope_active(scope)` directly in RAM before firing: if `active >= max_in_flight`, the feeder pauses without creating excess invocations in `vqueue` and wakes automatically when a permit is released!
  3. **Target flow control:** Even for unscoped/cross-range targets, Cairnflow's existing `scope`/`limit_key` rules enforce downstream concurrency caps safely.
- **Future extension (Phase 2, if unscoped cross-range `max_in_flight` is needed):** Use lease-bounded tracking (with automatic TTL expiry + periodic reconciliation) rather than unbounded manual refcounts so a lost ack can never permanently deadlock a queue.

---

## 6. HTTP API, Query & SDK Surface

### 6.1 HTTP Endpoints (`crates/cairn-server/src/ingress/queues.rs`)

All routes enforce tenant auth, roles, and automatic leader forwarding (`ingress/forward.rs`):

| Method & Path | Role | Behavior |
|---|---|---|
| `PUT /queues/{name}` | Admin | Create or update queue config & target binding (idempotent by config hash) |
| `GET /queues` | Admin / Viewer | List tenant's queues across ranges (matching `GET /schedules`) |
| `GET /queues/{name}` | Admin / Viewer | Inspect config, `tail_seq`, `cursor_seq`, `backlog`, `backlog_bytes`, `chunk_count`, `paused` |
| `POST /queues/{name}/pause` | Admin | Pause feeding (enqueue continues absorbing bursts) |
| `POST /queues/{name}/resume` | Admin | Resume feeding and arm `Index::QueueDue` |
| `DELETE /queues/{name}` | Admin | Mark deleting, clear chunk rows, schedule chunk sweep |
| `POST /queues/{name}/messages` | Invoke / Admin | Bulk enqueue `1..=1000` messages; replies `{ start_seq, end_seq, tail_seq }` only after `Committed` |

Example request:
```json
{
  "match_seq": 10420,
  "messages": [
    { "key": "user-123", "dedup_key": "evt-987", "body": { "action": "enrich" } },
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
| `tail_seq`, `cursor_seq`, `trim_seq` | `Int64` | Log positions |
| `backlog` | `Int64` | `tail_seq - cursor_seq` |
| `backlog_bytes`, `chunk_count` | `Int64` | Stored payload bytes and live chunk rows |
| `rate_per_sec`, `batch_size`, `max_in_flight` | `Int64` | Shaping configuration |

### 6.3 SDK Surface (`sdk/typescript`, `sdk/python`, `sdk/go`)

```ts
await client.queue("enrich-users").enqueue([
  { key: "user-123", body: { email: "a@example.com" } },
  { key: "user-456", body: { email: "b@example.com" } },
]);
```

---

## 7. Multi-tenancy, Limits, Metering & Security

1. **Tenant Isolation:** Every chunk path is prefixed `queues/<tenant>/...`, every `QueueId` hashes `(tenant, scope, name)`, and `sys_queue` / HTTP routes enforce `TenantScope` (verified in `crates/cairn-server/tests/tenant_isolation.rs`).
2. **Tenant Limits (`crates/cairn-engine/src/tenant_limits.rs`):**
   - `max-queues=` (count of queues per tenant; `409 queues_limit`).
   - `max-queue-bytes=` (total backlog bytes per tenant; `429 queue_bytes_limit`).
   - `max-queue-batch-bytes=` (max single enqueue request body; `413 payload_too_large`).
   - Queued items do **not** consume `live_invocations_limit`; only active invocations spawned by the feeder count as live.
3. **Metering (`cairn-store/src/units.rs` & `cairn-engine/src/units.rs`):**
   - Attach batch enqueue units to the `Mutations` batch of `queue_append_batch`, counted only once `Committed`.
4. **Tenant Purge (`crates/cairn-store/src/tenant_purge.rs`):**
   - Delete `Table::Queues`, `Table::QueueHead`, and `Table::QueueChunks` rows for the purged tenant, and add `queues/<tenant>/` to object-store prefix purge (`Subject::TenantPrefix`), honoring Cloud's 60-day permanent deletion guarantee.
5. **Audit:** Queue config mutations (`PUT`, `DELETE`, `pause`, `resume`) write `Table::Audit` rows in the same commit, identical to `Schedules`.
6. **Cache safety:** The active chunk cache is keyed by the full object path `(tenant, pk, queue_id, epoch, chunk_gen)`, never by content hash alone (matching the `ValueStore` cache security invariant).

---

## 8. Failure Modes & Invariant Analysis

| Failure Scenario | Behavior | Invariant |
|---|---|---|
| Node crashes after S3 chunk PUT, before SlateDB commit | Client receives error and retries; unreferenced S3 chunk has no `QueueChunks` row and is swept after orphan grace period | `D11`, `INV-5`, `AP-1` |
| Node crashes after WAL commit, before HTTP `200` reaches client | Chunk and index row are durable; client retry with `match_seq` sees `409 seq_mismatch` or `dedup_key` prevents duplicate run | `D11`, rule 7 |
| Leader crashes after `QueueFire` commit, before `Outbox` sent | New leader scans `Outbox` and delivers `QueueFire`; `cursor_seq` already advanced | `INV-3`, `LF-1` |
| `Outbox` HTTP delivery succeeds on receiver, ack lost | Sender retries `QueueFire`; receiver deduplicates by deterministic idempotency key `q:<id>:<epoch>:<from>-<to>` | `IR-*` |
| Range splits while queue holds 100 GB (200k chunks) | Metadata clone copies `0x00` + `0x02` (~12 MB index rows); `0x01` rebuild scans only `0x00` (`QueueHead`) in milliseconds; S3 chunks stay untouched at their paths | `D21`, `D24`, `SM-*` |
| Queue deleted and recreated with the same name | Fresh `queue_epoch` from `entropy` isolates the new `<epoch>` prefix and `QueueChunks` keys from the old epoch's sweep | Rule 5 |
| Tenant bursts 100 MiB/s into a queue on a shared cell | Chunk PUTs run in parallel outside engine lock; only ~64 B/chunk hits shared `nodewal` and SlateDB; `append_inflight_bytes` sheds excess with `429` | `D16`, `N3` |
| Chunk mistakenly targeted for deletion | Held in place via `Trash::hold_in_place` + `DeleteProof::queue_chunk_unreferenced`; restorable until trash retention expires | Rule 5, `SM-16` |
| Old binary attempts to open range after `queues/table` enabled | `min_binary = 13` refuses startup loudly with `StoreError::NewerFormat` | `D27` |

---

## 9. Rollout & Implementation Milestones

Each behavior change follows the `test:` (marked `#[ignore = "red until ..."]`) → `fix:` commit pair discipline in `AGENTS.md`.

### Milestone 1: Store keyspace, chunk store, `DeleteProof` & migration gate
- Add `Table::Queues` (`0x1F`), `Table::QueueHead` (`0x20`), `Table::QueueChunks` (`0x21`), `Index::QueueDue`, `Index::QueueSweep`, and `region_of` mapping in `crates/cairn-store/src/keyspace.rs`.
- Add `crates/cairn-store/src/queue_chunk.rs` (chunk encoder/decoder, zstd, SHA-256, `cas::put_resolving`, bounded LRU cache), `OBJECT_POLICIES` entry in `format.rs`, `Subject::QueueChunk` in `trash.rs`, and `DeleteProof::queue_chunk_unreferenced` in `proof.rs`.
- Add `QUEUES_TABLE = 13` (`"queues/table"`) in `crates/cairn-store/src/migrate.rs`.
- Add bounded chunk-lookup helpers to `RangeStore` (`writer/read.rs`) and `cairn-store/src/testkit/range_model.rs`.
- **Checks:** `cargo test -p cairn-store --test migrate --test range_store --test proof --test trash`, `cargo test -p cairn-server --test format_fixture --test upgrade`, `scripts/lint-sources.sh`.

### Milestone 2: Engine queue state machine & `Outbox::QueueFire`
- Implement `crates/cairn-engine/src/queue.rs`: strict v1 row codecs, `queue_upsert`, `queue_append_chunk`, `queue_plan_feed` / `queue_commit_feed`, `queue_delete`, `queue_pause`, `queue_resume`.
- Add `OutboxKind::QueueFire` at `VERSION_QUEUE = 9` in `crates/cairn-engine/src/outbox.rs` and wire into `interpartition.rs` and `turn/admit.rs`.
- **Checks:** `cargo test -p cairn-engine --test range_model` (with random crash interleavings), `CAIRNFLOW_TEST_FAULTS=each-once`.

### Milestone 3: Server loops, HTTP ingress, chunk sweep & isolation
- Add `queue_feeder_loop` (with `scope` colocation check against `flow::Core` for `max_in_flight`) and `queue_sweep_loop` in `crates/cairn-server/src/actor/background.rs` using `cairn_store::pace`.
- Add `crates/cairn-server/src/ingress/queues.rs` with leader forwarding, parallel S3 chunk upload (`&Released`), inline fast-path for small batches, and `append_inflight_bytes` semaphore.
- Wire `tenant_limits.rs`, `tenant_purge.rs`, `Table::Audit`, `backup.rs` (ensure `queues/` prefix is included in backups!), and `cairn-query` (`sys_queue`).
- Add failpoint tests covering crash after chunk PUT before commit, crash between feed commit and outbox send, split mid-backlog, delete+recreate epoch isolation, and mistaken-delete trash restore (`SM-16`).
- **Checks:** `split_crash_at_every_step`, `shared_wal_survives_crash_at_every_step`, `cargo test -p cairn-server --test backup --test tenant_purge --test tenant_isolation`, `cargo test -p cairn-server --features failpoints --test failpoints`, `CARGO_TARGET_DIR=target/sim-unstable RUSTFLAGS="--cfg tokio_unstable" CAIRN_SIM_SEEDS=50 cargo test -p cairn-server --features testkit --test sim_cluster`.

### Milestone 4: SDKs, Console & Saturation Benchmarks
- Add `client.queue(name).enqueue([...])` helpers to TypeScript, Python, and Go SDKs, plus console Queue view and documentation.
- Run saturation & noisy-neighbor benchmark:
  - Burst-enqueue 1,000,000 tasks (500 items/batch) into a queue while draining at 50 workflows/sec across a 4-partition cluster with forced splits and leader kills, **concurrently with an interactive AI chat workload on the same cell**.
  - Verify: p99 latency of interactive turns stays within baseline (no WAL noisy neighbor), O(1) leader RSS, 0 lost tasks, 0 duplicate executions, and failover < 2 s.

---

## 10. Open Questions

1. **Ingress micro-batching for single-item webhooks:** Should V1 rely purely on the inline fast-path (`≤ 4 KiB` stored inline in `Table::QueueChunks`) for single-item requests, or also include a 5–10 ms per-queue ingress micro-batcher that coalesces concurrent 1-item webhook calls into one S3 chunk before committing?
2. **Per-item vs per-batch rate token accounting:** Default `rate_unit` to `"invocations"` (directly bounding downstream workflow starts / API QPS) with an optional `"messages"` mode when users want item-level pacing.
3. **Target-missing / dead-letter behavior:** When the target service/handler is undeployed at `QueueFire` time, should the spawned invocation follow normal retry/pause rules (matching `Schedules`), or should the queue support an optional `pause_on_target_error` toggle?
4. **Backup inclusion & restore:** Confirm whether `queues/<tenant>/...` chunks are copied in scheduled cell backups (`crates/cairn-store/src/backup.rs`) using the same prefix-walk mechanism as `values/` and `artifacts/`.

---

## Deviations from the accepted version

*(None yet — RFC is currently in Draft.)*
