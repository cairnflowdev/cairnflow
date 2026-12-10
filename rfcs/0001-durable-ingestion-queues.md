# RFC 0001: Durable Ingestion Queues (Segment-Backed)

- **Status:** Draft
- **Target format:** `DATA_FORMAT = 10` (frozen; gated behind migration step 13 `queues/table` with `queues=on` in `cluster-version`, plus one lenient `OBJECT_POLICIES` entry)
- **Crates touched:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, `sdk/*`

---

## 1. Summary

This RFC adds **Durable Ingestion Queues** to Cairnflow: high-throughput, object-storage-backed queues that absorb bursts of tasks (hundreds of thousands to millions of items, tens of gigabytes of backlog) with **O(1) leader RAM** and drain them gradually into workflows, services, or virtual objects according to configurable **rate limits**, **batching**, and **exact per-queue in-flight bounds**.

Instead of writing bulk queued payloads into SlateDB — which would push producer bursts through the shared `nodewal`, increase LSM compaction write amplification, and evict hot SSTs from `disk_cache` — queues follow Cairnflow's **segment-backed storage pattern** (matching `SegmentedValues` and `Artifacts`):

- **On bulk enqueue (`> 4 KiB` or `≥ 32` items):** Payloads are zstd-compressed and written by the range leader as **immutable chunk objects directly to object storage outside the engine lock** (`&Released`, `D16`, `AP-1`). Only two small metadata rows (`Table::QueueChunks` + `Table::QueueChunkRefs`, ~128–192 bytes total per chunk) pass through SlateDB and the shared `nodewal`.
- **On small enqueue (`≤ 4 KiB` and `< 32` items):** An optional inline fast-path writes the compressed chunk directly inside `Table::QueueChunks` in a single `nodewal` commit (zero extra S3 PUT RTT). Because inline writes still traverse `nodewal`, unbatched single-item webhook storms only bypass `nodewal` when batched at the producer/edge (or via optional ingress micro-batching; see §10).
- **On drain:** Drained payloads still traverse `nodewal` on the normal execution path (either a single local `admit` commit for same-range targets, or `Outbox::QueueFire` → `Inbound` → target journal entry 0 for cross-range targets), so WAL traffic is **not** zero during draining — rather, it is strictly bounded by `rate_per_sec × item_size` and decoupled from upstream burst spikes.
- **On reclamation:** Unreferenced chunk objects are proven via O(1) point lookups on `Table::QueueChunkRefs` and reclaimed through Cairnflow's `DeleteProof` + `Trash::hold_in_place` sweep — never deleting unprovable objects (rule 5) and never stalling on large backlogs.

---

## 2. Motivation

### 2.1 The workload gap

A common production pattern for durable workflows and AI agents is **burst-ingest, smooth-drain**:

- Ingesting 500,000 customer records or documents for gradual LLM enrichment without triggering upstream `429` rate limits.
- Absorbing batched event/webhook spikes with durable `200 OK` responses while protecting downstream APIs and databases.
- Buffering large fan-outs or re-indexing jobs and grouping small tasks into batched workflow runs.

### 2.2 Why existing primitives are not enough

Cairnflow routes every invocation through `vqueue` (`Table::VQueueIndex` / `Index::VQueue`) with flow-control scopes, rate tokens, and exclusive virtual-object locks (`D-F4`). However, `vqueue` is optimized for **live execution scheduling**, not multi-million-item backlogs:

1. **Failover scan scales with live-invocation backlog:** On becoming leader, `actor::restore_flow` runs a chunked scan (`restore_chunk`) over `Index::Invocations` (`invocation_tags_after`), skipping finished tags and point-reading `Table::VQueueIndex` (`vqueue_of`) to clean stale rows, requeue `Running` entries, and rebuild virtual-object locks before opening the slot-granting gate. While `flow::Core` only retains VO locks in RAM (not every queued entry), holding millions of pending invocations in `Index::Invocations` and `Table::VQueueIndex` bloats the range DB and directly lengthens failover (`restore_ms`).
2. **High per-item creation cost & `max-live=` pressure:** Creating an invocation eagerly writes status, journal entry 0, metadata, query indexes, vqueue rows, and idempotency rows, and counts immediately against the tenant's `max-live=` cap (default `1,000` in `--profile saas`, `crates/cairn-server/src/main.rs`, answering `429 live_invocations_limit`).
3. **Why storing raw bulk queue rows directly inside SlateDB fails at scale:**
   - **Shared-WAL burst amplification:** Multiple ranges share `--wal-stripes` (default 2). Pushing a multi-tens-of-MiB/s producer burst through `nodewal` inflates WAL object sizes and degrades latency for interactive turns sharing the same stripe.
   - **LSM tombstone churn & cache eviction:** Writing and deleting millions of individual queue rows inside the same SlateDB that holds long-lived `State`/`Journal` data causes repeated LSM compaction write amplification and evicts hot SSTs from `disk_cache`.
   - **Single-`owner_pk` auto-split ceiling:** Under `autosplit.rs` (`HOT_OWNER_SHARE = 0.8`), a single hot queue shares one `owner_pk` and cannot be split in half. Keeping heavy payloads out of the range DB prevents a large backlog from bloating the range's SlateDB.

### 2.3 Design thesis

```text
[Burst Producers: 100k – 10M tasks]
       │  POST [/scope/{scope}]/queues/{name}/messages
       │  (1..1000 items / request, optional Idempotency-Key)
       │  (follower forwards raw request to leader before any S3 PUT)
       │
       ├── 1. On leader, outside Engine lock (&Released, parallel):
       │      zstd-compress + PUT immutable chunk to object storage:
       │      queues/<tenant>/<pk:016x>/<queue_id>/<epoch>/<chunk_gen>
       │      (Bulk burst bytes bypass shared NodeWAL & SlateDB!)
       │
       ├── 2. On leader, inside Engine lock (1 thin commit):
       │      Verify upload freshness (< DEFAULT_MIN_AGE / 2)
       │      Write 1 Table::QueueChunks row + 1 Table::QueueChunkRefs
       │      + advance QueueHead.tail_seq (+ optional QueueIdempotency)
       ▼
┌───────────────────────────────────────────────────────────────────┐
│  Feeder Loop (bounded, O(1) leader RAM)                           │
│  - Point-GETs active chunk row via QueueHead.cursor_chunk_start   │
│  - Reads chunk bytes from S3 outside Engine lock (&Released)      │
│  - Respects tenant_refusal (FL-24 / max-live=), rate_per_sec,     │
│    batch_size, batch_window_ms, and durable QueueHead.in_flight   │
│  - Same-range target: 1-commit local admit (+ Table::QueueInFlight│
│    for scoped queues); cross-range target: Outbox::QueueFire      │
│  - On chunk drain: deletes QueueChunks + QueueChunkRefs rows;     │
│    periodic sweep proves unreferenced via O(1) point GETs         │
└───────────────────────────────┬───────────────────────────────────┘
                                ▼
┌───────────────────────────────────────────────────────────────────┐
│  Cairnflow Workflows & vqueue (live execution)                    │
│  - Invocations created just-in-time; drain WAL load bounded by    │
│    rate_per_sec rather than burst rate                            │
│  - max-live= stays bounded; full durable execution                │
└───────────────────────────────────────────────────────────────────┘
```

---

## 3. Non-goals

- **General-purpose multi-consumer streaming broker / log replay:** V1 queues are single-feeder FIFO ingestion buffers. Chunks are dereferenced as soon as the feeder's cursor passes them; post-drain retention (`retention_ms`), multi-consumer replay, and timestamp-seek indexes are out of scope for V1.
- **Per-item deduplication inside batches:** V1 provides **request-level** idempotency (`Idempotency-Key` on `POST .../messages`) rather than per-item `dedup_key`s (which behave inconsistently under `batch_size > 1` and across retention windows).
- **Unbounded in-engine scans:** No queue path — including enqueue, feed, delete, or sweep proof — may introduce an O(backlog) scan while holding the engine lock (`D16`, `lint-sources.sh` check 11).
- **`DATA_FORMAT` bump:** Format 10 remains frozen (`D27`). Rollout uses `MIGRATIONS` gate #13 plus one lenient `OBJECT_POLICIES` entry.
- **Cross-range `QueueAck` state machine in V1:** `max_in_flight` is enforced strictly locally via `scope` colocation (`D-F1`, §5.4). Unscoped cross-range `max_in_flight` is refused in V1.
- **Changing `ctx.stream()`:** Per-invocation streams remain untouched; agent conversation history continues to live in virtual-object state (`SegmentedState`).

---

## 4. Architecture & Storage Layout

### 4.1 Queue Identity, Placement & Scope Colocation

Following `Table::Schedules` (`0x1A`), each queue is uniquely identified by `(tenant, scope, name)` and has a deterministic 24-byte `QueueId`:

```text
queue_id[24] = queue_pk(u64 BE) ‖ H16(DOMAIN_QUEUE ‖ tenant ‖ scope ‖ name)
```

where `scope` comes from the URL path (`/scope/{scope}/queues/{name}` vs unscoped `/queues/{name}`, matching `ingress/mod.rs` for schedules) and `tenant` comes from the authenticated API key.

- **Immutable identity:** Because `(tenant, scope, name)` determines both `queue_pk` and `queue_id`, `PUT` cannot rename a queue or move it across scopes — `PUT` updates only mutable configuration fields (target, shaping, `max_in_flight`, `paused`). Moving a queue to another scope requires creating a new queue under the new path and deleting the old one.
- **Placement (`queue_pk`):**
  - If the queue is scoped (`/scope/{scope}/queues/{name}`), `queue_pk` **reuses that scope's partition key** via `partition_key_for_target` / `Scope::partition_key` (`D-F1`). Because `scope` beats `object_key` and `idempotency_key` in `partition_key_for_target`, every invocation spawned by a scoped queue lives on the **exact same `owner_pk` and range** as the queue itself — enabling 1-commit local admission and zero-network exact `max_in_flight` tracking (§5.4).
  - If unscoped (`/queues/{name}`), `queue_pk` is derived by hashing `(tenant, name)` under a dedicated `"queue"` / `"tenant-queue"` hash family (matching `partition_key_for_schedule`).
- All tables of a queue share `owner_pk = queue_pk`, so range split and merge (`D24`) move the queue — and, for scoped queues, every invocation it has in flight — atomically as one unit.
- **Epoch isolation:** Every queue creation draws a fresh `queue_epoch: u64` from `cairn_store::entropy`. Deleting and recreating a queue with the same `(tenant, scope, name)` yields a distinct `queue_epoch`, preventing any stale sweep, chunk reference, or still-running `QueueInFlight` decrement from colliding with the new incarnation.

### 4.2 Object Storage Layout (`queues/` prefix) & Frozen Chunk Format

Chunk objects live in the main object store under a new lenient prefix:

```text
<prefix>/queues/<tenant>/<pk:016x>/<queue_id_hex>/<epoch:016x>/<chunk_gen:016x>
```

- **OBJECT_POLICIES (`crates/cairn-store/src/format.rs`):** One new lenient entry (`queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`, header `cairnflow-qchunk/1`, absent = no chunk). No `DATA_FORMAT` bump.
- **Immutability & Rule 7:** Written once with `PutMode::Create` through `cas::put_resolving`. Because `chunk_gen` is freshly allocated from `entropy` per upload attempt, an `AlreadyExists` with identical bytes proves our own retried PUT; any unreferenced orphan chunk whose commit never landed is collected by the periodic sweep once older than `DEFAULT_MIN_AGE` (§5.3).
- **Frozen v1 chunk binary layout:** Every integer is unsigned **big-endian (BE)**.
  ```text
  ── Uncompressed envelope (stored verbatim in S3 object / Inline bytes) ──
  magic[19]         = b"cairnflow-qchunk/1\n"
  flags(u8)         = bit 0: 0x01 = zstd-compressed body, 0x00 = raw body
                      bits 1..7: reserved, must be 0 (any unknown bit ⇒ corrupt)
  body[..]          = zstd frame (level 3) if (flags & 0x01) != 0, else raw bytes

  ── Decoded body ──
  count(u32 BE)     = number of items (1..=1000)
  items[count]:
    enqueued_ms(u64 BE)      = leader timestamp when upload/encode started
    item_flags(u8)           = bit 0: 0x01 = FLAG_JSON (UTF-8 JSON), 0x00 = raw binary
                               bits 1..7: reserved, must be 0
    object_key_len(u16 BE)   ‖ object_key[object_key_len] (UTF-8)
    header_count(u16 BE)     ‖ header_count × (
        key_len(u16 BE)      ‖ key[key_len] (UTF-8)
      ‖ val_len(u16 BE)      ‖ val[val_len] (UTF-8)
    )
    payload_len(u32 BE)      ‖ payload[payload_len] (raw bytes)
  ```
  - Trailing bytes after decoding `count` items, truncated fields, invalid UTF-8 in `object_key`/headers, or unknown flag bits are rejected as corrupt.
  - **User header validation (enforced at ingress):** Any item header whose name starts with `cairnflow-` (case-insensitive) is rejected with `400 Bad Request` (`reserved header prefix`) so stored items cannot collide with or spoof internal entry-0 headers (`cairnflow-tenant`, `cairnflow-scope`, `cairnflow-deployment`, `cairnflow-state-lock`, `cairnflow-queue*`, etc.). Per-item headers are capped at 32 entries, key ≤ 128 B, value ≤ 4 KiB.
  - `stored_bytes(u64)` and `sha256([u8; 32])` in `Storage::Segment` are computed over the **exact stored S3 object bytes** (`magic ‖ flags ‖ body`).
- **Inline vs segment-backed threshold:**
  - When an enqueue request is small (total uncompressed payload `≤ INLINE_THRESHOLD`, default `4 KiB`, **and** `count < 32`), the leader stores the encoded `cairnflow-qchunk/1` bytes **inline** inside `Table::QueueChunks` (`Storage::Inline(Bytes)`) with no S3 chunk PUT and no `Table::QueueChunkRefs` row.
  - Larger batches (`> 4 KiB` or `≥ 32` items) spill to object storage (`Storage::Segment { chunk_gen, stored_bytes, sha256 }`).
  - **Honest trade-off:** The inline path optimizes 1-RTT latency for low-rate small requests, but inline bytes **do** traverse `nodewal` and SlateDB. Workloads with high-rate small events (e.g., webhook storms) bypass `nodewal` only when producers/edge proxies batch items above `INLINE_THRESHOLD` (or when optional ingress micro-batching is enabled; see §10).

### 4.3 Range Keyspace Tables (`crates/cairn-store/src/keyspace.rs`)

Cairnflow partitions each range DB into three regions (`D21`):
- `0x00 ‖ owner_pk ‖ table ‖ <key>` — **Hot** (small entity rows, scanned to rebuild `0x01`)
- `0x01 ‖ index ‖ <key>` — **Derived** (rebuilt from `0x00` after split/merge)
- `0x02 ‖ owner_pk ‖ table ‖ <key>` — **Bulk** (`Journal`, `State`, `SegmentedState`, `Streams` — never scanned during derived-index rebuild)

Six new tables and one derived index are added:

| Symbol | Code | Region | Key (after region + `owner_pk` + table) | Value |
|---|---|---|---|---|
| `Table::Queues` | `0x1F` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueRow` (v1): tenant, scope, name, `queue_epoch`, target `(service, handler, default_key, limit_key)`, `rate_per_sec`, `burst`, `rate_unit`, `batch_size`, `batch_window_ms`, `max_in_flight`, `max_backlog_bytes`, `paused`, `deleting`, `last_error`, `created_ms`, `updated_ms` |
| `Table::QueueHead` | `0x20` | Hot (`0x00`) | `queue_id[24]` | Strict versioned `QueueHeadRow` (v1): `queue_epoch(u64)`, `tail_seq(u64)`, `cursor_seq(u64)`, `cursor_chunk_start(Option<u64>)`, `next_due_ms(u64)`, `tokens_milli(u64)`, `last_refill_ms(u64)`, `fire_seq(u32)`, `in_flight(u32)`, `backlog_bytes(u64)`, `chunk_count(u64)` |
| `Table::QueueChunks` | `0x21` | **Bulk (`0x02`)** | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ start_seq(u64 BE)` | Strict versioned `QueueChunkRow` (v1): `count(u32)`, `committed_ms(u64)`, `raw_bytes(u64)`, `storage: Inline(Bytes) \| Segment { chunk_gen(u64), stored_bytes(u64), sha256([u8;32]) }` |
| `Table::QueueIdempotency` | `0x22` | **Bulk (`0x02`)** | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ key_hash[16]` | Strict versioned `QueueIdempRow` (v1): `start_seq(u64)`, `end_seq(u64)`, `expires_at_ms(u64)` |
| `Table::QueueChunkRefs` | `0x23` | **Bulk (`0x02`)** | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ chunk_gen(u64 BE)` | `start_seq(u64 BE)` (8 bytes; O(1) holder truth for `DeleteProof::queue_chunk_unreferenced`) |
| `Table::QueueInFlight` | `0x24` | Hot (`0x00`) | `queue_id[24] ‖ queue_epoch(u64 BE) ‖ invocation_id[24]` | empty (live same-range jobs belonging to a queue; prefix-scannable per queue for O(`max_in_flight`) self-healing) |
| `Index::QueueDue` | **`0x81`** | Derived (`0x01`) | `next_due_ms(u64 BE) ‖ queue_id[24]` | empty |

**Alignment with `keyspace.rs` conventions:**
- **`Index::QueueDue = 0x81`:** Placed immediately after `Index::Audit = 0x80`, staying outside `0x0D..=0x7F` (reserved for `query_index::QUERY_CODES`) and `0xFD..=0xFF` (reserved for `Floors`, `SealBarrier`, `Ready`).
- **Listing without Hot-region scans (matching `Index::ScheduleDue`):** Every live queue — including idle (`cursor_seq == tail_seq`) and paused queues — maintains a row in `Index::QueueDue` with `next_due_ms = u64::MAX` when not scheduled to fire. `Index::QueueDue` thus serves as both the feeder schedule and the range's complete queue list for `GET /queues`, exactly like `Index::ScheduleDue`.
- **O(1) derived-index rebuild after split/merge:** Only `Table::Queues`, `Table::QueueHead`, and `Table::QueueInFlight` (bounded by `max_in_flight`) live in `Region::Hot`. All backlog-proportional tables — `Table::QueueChunks`, `Table::QueueIdempotency`, and `Table::QueueChunkRefs` — live in **`Region::Bulk` (`0x02`)**, so `0x01` rebuild after a split never scans queued chunks, chunk refs, or 24-hour idempotency rows. `region_of` and `region_of_puts_journal_and_state_in_bulk` are updated accordingly.
- **`cursor_chunk_start` for O(1) active-chunk lookup:** `QueueHeadRow` tracks the exact `start_seq` of the chunk containing `cursor_seq` (`None` when backlog is empty). Reading the active chunk is a single point GET on `Table::QueueChunks`. When `cursor_seq` exhausts the current chunk, a bounded 1-key forward scan (`> current_start_seq`) advances `cursor_chunk_start` to the next chunk (or `None`).
- **O(1) holder row invariant (`AP-1`):** `Table::QueueChunkRefs` (`0x23`) is the authoritative holder table for `DeleteProof::queue_chunk_unreferenced`, keyed directly by `(queue_id, queue_epoch, chunk_gen)`. Every segment-backed `Table::QueueChunks` row commits and deletes atomically with its matching `Table::QueueChunkRefs` row. Proving a chunk object is unreferenced is a single O(1) point GET — never an O(backlog) scan.

### 4.4 Migration Gate (`crates/cairn-store/src/migrate.rs`)

Add migration step 13 as a one-way `Run::Gate`, matching `SCHEDULES_TABLE` (step 7) and `VALUES` (step 12):

```rust
pub const QUEUES_TABLE: u32 = 13;
pub const QUEUES_TABLE_NAME: &str = "queues/table";
```

- **`cluster-version` line & `min_binary`:** Adds `queues=on` to `ClusterVersion` (parsed leniently; `queues_on()` requires `self.queues && self.min_binary >= QUEUES_TABLE`). Newly created clusters enable `queues=on` and `min_binary >= 13` automatically in `run_cluster`. Once enabled, the gate is one-way (`lower-min-binary` refuses to go below 13 while `queues=on`).
- **Why a gate:** An older binary leading a range with queues would neither run the feeder loop nor decrement `Table::QueueInFlight` on terminal commits nor sweep/purge queue chunks, silently stalling queued work and leaking S3 objects. Setting `min_binary >= 13` forces old binaries to refuse startup with `StoreError::NewerFormat`.
- **Enable command:** `cairn-ctl cluster enable-queues [--apply]` verifies every live node in the cluster knows step 13, CASes `min_binary = max(min_binary, 13)`, and then sets `queues=on` (matching `enable-schedules` and `enable-values`, with a failpoint test for crashing between the two writes).
- **Refusal when gate is off:** Every mutating queue route rejects with **`409 Conflict`** and `code: "queues_disabled"` (message naming `cairn-ctl cluster enable-queues`, matching `409 schedules_disabled` in `crates/cairn-server/src/schedules.rs`), and background queue loops stay idle.

---

## 5. Core Operations & Engine Behavior

All state mutations execute on the range's single-threaded `Engine` (`D10`, `INV-4`). No network I/O occurs while holding the engine lock (`D16`, `FL-1`). Every client acknowledgement waits for a `Committed` ticket (`D11`, `INV-5`).

### 5.1 Bulk Enqueue (`POST [/scope/{scope}]/queues/{name}/messages`)

Accepts `1..=1000` messages per request (body capped by tenant `max-queue-batch-bytes=`, default **`2 MiB`** to match axum's `DefaultBodyLimit` and `ingress/forward.rs::BODY_MAX`; raising the tenant limit above `2 MiB` requires raising the per-route `DefaultBodyLimit` and `forward::BODY_MAX` within `auth::MAX_INTERNAL_BODY`), with an optional `Idempotency-Key` header (or JSON field `idempotency_key`) and optional `match_seq`.

1. **Leader check first (before any S3 PUT):**
   - Compute `(queue_pk, queue_id)` from `(tenant, scope, name)`.
   - Verify this node currently leads the range owning `queue_pk`. If not, return `NotLeaderAt` immediately with **zero S3 upload**. Under `x-cairn-forward: leader`, `ingress/forward.rs` forwards the raw HTTP request verbatim to the leader so **only the leader** uploads the chunk and timestamps `upload_started_ms` on its own clock.
2. **Ingress backpressure (before S3 PUT or engine lock):**
   - Acquire permits from both a node-wide `append_inflight_bytes` semaphore (`--max-queue-inflight-bytes`) and a **per-tenant** cap (default ¼ of node cap in `--profile saas`, matching `--max-turns-per-tenant` and `TenantSlot`) so a single bursting tenant cannot starve other tenants. If either is saturated, return `429 Too Many Requests` (`code: queue_overloaded`) + `Retry-After` immediately (`N3`).
3. **Tenant state & soft-limit pre-check, idempotency pre-check, and parallel S3 upload (`&Released`, outside engine lock):**
   - Check tenant state (`limited` ⇒ `429 tenant_limited`, `suspended` ⇒ `403 tenant_suspended`; `max-live=` does **not** block enqueue because queued items are not live invocations), soft tenant-wide `max-queue-bytes=` from `TenantUsage` (`429 queue_bytes_limit`), and per-item header rules (reject any `cairnflow-*` header name case-insensitively with `400`, enforce count/size caps).
   - If `idempotency_key` is supplied, point-GET `Table::QueueIdempotency`; if an unexpired entry already exists, return the stored `{ start_seq, end_seq, tail_seq }` immediately without uploading a new chunk.
   - Verify cached queue existence / `!deleting` / rough per-queue `max_backlog_bytes` budget.
   - If the batch exceeds `INLINE_THRESHOLD` (`> 4 KiB` or `≥ 32` items):
     - Record `upload_started_ms = clock.now_ms()`.
     - Allocate `chunk_gen` from `cairn_store::entropy`, encode + zstd-compress the `cairnflow-qchunk/1` payload, compute `sha256` and `stored_bytes`, and PUT `queues/<tenant>/<pk>/<queue_id>/<epoch>/<chunk_gen>` via `cas::put_resolving` (`PutMode::Create`).
     - Multiple concurrent enqueue requests on the leader upload chunks to S3 **in parallel**, bypassing the range's engine thread and shared `nodewal`.
4. **Engine commit (one atomic `Mutations` batch):**
   - Load `QueueRow` and `QueueHeadRow`. Verify queue exists, `!deleting`, `queue_epoch` matches, and tenant state is neither `limited` nor `suspended` (`FL-24`).
   - **Idempotency check (authoritative inside engine lock):** If `idempotency_key` is present in `Table::QueueIdempotency` and unexpired (`expires_at_ms > now_ms`), commit nothing and return the original `{ start_seq, end_seq, tail_seq }`. (Any chunk uploaded by a racing duplicate request stays unreferenced and is reaped by the sweep.)
   - **Orphan-sweep freshness guard (prevents sweep-vs-commit race):** For segment-backed uploads, verify:
     ```text
     now_ms.saturating_sub(upload_started_ms) < DEFAULT_MIN_AGE / 2
     ```
     With `DEFAULT_MIN_AGE = 1 hour` (matching `value_sweep.rs::DEFAULT_MIN_AGE`), any upload started more than 30 minutes ago is rejected with a retryable internal error so ingress re-uploads under a fresh `chunk_gen`. Assuming clock skew between Cairnflow nodes and the object store's `Last-Modified` clock is strictly `< DEFAULT_MIN_AGE / 2` (30 minutes), the sweep (§5.3) can **never** observe an in-flight chunk as older than `DEFAULT_MIN_AGE` before the commit rejects it.
   - Verify optional `match_seq == head.tail_seq` (else `409 seq_mismatch`) and optional per-queue `backlog_bytes + raw_bytes <= row.max_backlog_bytes` (else `429 queue_bytes_limit`).
   - Assign `start_seq = head.tail_seq`, `end_seq = start_seq + count`.
   - Write **one** `Table::QueueChunks` row (`0x21`, `committed_ms = now_ms`) at `(queue_id, queue_epoch, start_seq)`. For `Storage::Segment`, also write **one** `Table::QueueChunkRefs` row (`0x23`) at `(queue_id, queue_epoch, chunk_gen) → start_seq` in the same commit (`AP-1`).
   - If `idempotency_key` was supplied, write `Table::QueueIdempotency` (`0x22`) with `expires_at_ms = now_ms + IDEMP_TTL_MS` (default 24 hours).
   - Update `QueueHeadRow`: `tail_seq = end_seq`, `backlog_bytes += raw_bytes`, `chunk_count += 1`, and if `cursor_chunk_start.is_none()`, set `cursor_chunk_start = Some(start_seq)`.
   - If `!paused` and `next_due_ms == u64::MAX`, update `Index::QueueDue` to `now_ms` (if `batch_size == 1` or `tail_seq - cursor_seq >= batch_size`) or `now_ms + batch_window_ms`.
   - Attach enqueue billing units to the `Mutations` batch (§7.3) and commit to SlateDB / `NodeWAL`.
   - Release engine lock, await `Committed` ticket (`D11`), signal `queue_wake`, and reply `{ start_seq, end_seq, tail_seq }`.

**Ordering under concurrent enqueues:** Because segment uploads run in parallel outside the engine lock, `start_seq` is assigned in **commit order**, not HTTP arrival order (and item `enqueued_ms` inside chunks may be slightly non-monotonic across concurrent uploads; `QueueChunkRow.committed_ms` is monotonic). Callers requiring strict producer ordering use `match_seq` (optimistic CAS) or serialize batches per producer.

**Enqueue cost model:**
- **Segment-backed path (`> 4 KiB` or `≥ 32` items):** 1 S3 chunk PUT followed sequentially by 1 `NodeWAL` commit PUT (~128–192 B per chunk in `NodeWAL`). Throughput scales with concurrent requests because chunk PUTs run in parallel and `NodeWAL` group-commits index rows.
- **Inline path (`≤ 4 KiB` and `< 32` items):** 1 `NodeWAL` commit PUT only (no separate S3 chunk PUT). Actual latency and write amplification across stores will be measured in Milestone 4.

### 5.2 Feeder Loop (`queue_feeder_loop` → Local `admit` or `OutboxEntry::QueueFire`)

A dedicated per-range background task (`actor/background.rs`, using `cairn_store::pace`) drains due queues:

1. **Wait:** Sleep until the earliest `next_due_ms < u64::MAX` in `Index::QueueDue` or an in-memory `queue_wake` signal (triggered by enqueue, resume, same-range `QueueInFlight` completion, or tenant state/usage updates).
2. **Pre-check & locate active chunk (inside engine lock, O(1)):**
   - Read `QueueRow` and `QueueHeadRow`. If absent, `paused`, `deleting`, or `cursor_seq == tail_seq`, set `Index::QueueDue` to `u64::MAX` and return.
   - **Tenant refusal (`FL-24` & `max-live=`):** Check `engine.tenant_refusal(&tenant)` (covers `limited`, `suspended`, and `max-live=`). Unlike `Schedules` (which skips the mark), a durable queue **holds/defers**: do **not** advance `cursor_seq`, do **not** drop messages, do **not** write `Outbox`, and **do not rewrite `Index::QueueDue` in SlateDB**. Record the retry deadline in an in-RAM per-feeder backoff map (exponential 1 s → 30 s, cleared immediately on `queue_wake` from tenant state/usage updates) so blocked queues produce **0 WAL commits** while waiting.
   - **Per-queue `max_in_flight` check (§5.4):** If `row.max_in_flight > 0` and `head.in_flight >= row.max_in_flight`, defer `Index::QueueDue` to `u64::MAX` (woken immediately when a job of this queue finishes and decrements `head.in_flight`; also triggers a bounded reconciliation if stuck past a safety interval, §5.4) and return.
   - Refill token bucket (`tokens_milli`) from `last_refill_ms` to `now_ms`. If `< 1000` milli-tokens, update `Index::QueueDue` to the exact refill instant and return.
   - Point-GET `Table::QueueChunks` at `(queue_id, queue_epoch, head.cursor_chunk_start.unwrap())`. If `batch_size > 1` and the remaining items in this chunk are fewer than `batch_size`, continue with a bounded forward scan of subsequent `Table::QueueChunks` rows until reaching `batch_size` items, `MAX_FIRE_BYTES`, `MAX_INLINE_CHUNKS_PER_FIRE` (default `256`, allowing `batch_size` to be filled across single-item inline chunks with zero S3 GETs), or `MAX_SEGMENT_CHUNKS_PER_FIRE` (default `8`, bounding distinct S3 chunk GETs per fire).
3. **Fetch chunk bytes (outside engine lock, `&Released`):**
   - Look up `(tenant, pk, queue_id, queue_epoch, chunk_gen)` in a bounded per-node **Active Chunk LRU Cache** (e.g., 64 MiB default; keyed by full object path, matching the `ValueStore` cache security invariant).
   - On cache miss (for `Storage::Segment`), GET the chunk object from S3 while holding `&Released`, verify `stored_bytes`, `sha256`, magic header, flags, and decode, then insert into the cache. (A 500-item chunk is fetched **once** and serves all subsequent fires until exhausted.)
   - **Missing or corrupt chunk (grace retry, then fail closed):** On `404 NotFound` or SHA-256 / format verification failure, first evict any cached entry and retry the S3 GET with bounded backoff (e.g., 3 attempts over ~5 s) to rule out transient object-store errors or cache corruption. If still missing or corrupt after retries, **never skip the chunk silently**: re-acquire the engine lock, set `QueueRow.paused = true`, record `last_error = "missing_chunk:<chunk_gen>"` (or `"corrupt_chunk:<chunk_gen>"`), move `Index::QueueDue` to `u64::MAX`, and increment `cairnflow_invariant_violations_total{check="queue_missing_chunk"}`. An operator can investigate or explicitly advance past the gap via `cairn-ctl`.
4. **Atomic fire commit (inside engine lock):**
   - **Re-verify:** Confirm `QueueRow` still exists, `!deleting`, `!paused`, `queue_epoch` matches, `QueueHeadRow.cursor_seq` is unchanged, `engine.tenant_refusal(&tenant).is_none()`, and (if `max_in_flight > 0`) `head.in_flight < row.max_in_flight`.
   - Slice up to `batch_size` items (and `≤ MAX_FIRE_BYTES`) starting at `cursor_seq`.
   - **Batch window check:** Let `oldest_ms = slice[0].enqueued_ms.min(first_chunk.committed_ms)` (unambiguously anchored to the oldest undrained item in `slice`, clamped to `committed_ms` so clock jitter cannot stall draining). If `slice.len() < batch_size` and `oldest_ms.saturating_add(batch_window_ms) > now_ms`, update `Index::QueueDue` to `oldest_ms.saturating_add(batch_window_ms)` and return.
   - Build the fire payload and metadata:
     - **Headers:** System headers `cairnflow-queue: <name>` and `cairnflow-queue-seq: <from>..<to>` (plus `cairnflow-queue-origin: <queue_id_hex>@<epoch>` on scoped queues with `max_in_flight > 0`). When `batch_size == 1`, validated user item headers (never `cairnflow-*`) are also attached to entry 0.
     - **Payload:**
       - `batch_size == 1`: raw message payload passed directly to the target handler (zero wrapper boilerplate).
       - `batch_size > 1`: JSON batch envelope `{ queue, start_seq, end_seq, items: [{ seq, enqueued_ms, key?, headers, encoding, body }] }` where `encoding` is `"json"` (valid JSON embedded directly in `body`) or `"base64"` (arbitrary binary bytes base64-encoded as a JSON string in `body`).
     - *(Note on large payloads: drained payloads ≥ 256 KiB pass through Cairnflow's existing segmented-value path at the target range once `values/segmented` is enabled; WAL load during drain remains bounded by `rate_per_sec`.)*
   - **Target admission — two paths, mirroring `turn/schedule.rs`:**
     - **Path A — Same-range target (1 atomic commit):** Applies in two cases:
       1. **Scoped queue (`scope = Some(...)`):** `D-F1` (`partition_key_for_target` level 0) guarantees `target_pk == queue_pk` even when `object_key` and `idempotency_key` are set. Passes `idempotency_key = Some("queue/<queue_id_hex>/<epoch>/<from_seq>-<to_seq>")` and deterministic `idempotent_invocation_id(...)`.
       2. **Unscoped + unkeyed target (`scope = None`, `object_key = ""`):** Because `partition_key_for_target` routes an unscoped unkeyed call with an `idempotency_key` to `H("idem", service, idem) != queue_pk`, this case mirrors `turn/schedule.rs` (`schedule_run_id`, `idempotency_key: None`): it assigns a **deterministic `run_id = queue_run_id(queue_id, queue_epoch, from_seq)` carrying `queue_pk`** and passes **`idempotency_key: None`**. Deduplication is guaranteed by deterministic `run_id` (`Admission::Attached`, matching CG-10) in the same commit without writing `Table::Idempotency`.

       In both Path A cases, call `admit::admit` directly with `admit::Source::Queue` and a `QueueStamp` carrying the updated `QueueHeadRow`, retired `QueueChunks`/`QueueChunkRefs` deletes, updated `Index::QueueDue`, and (when `row.max_in_flight > 0`) the `Table::QueueInFlight(queue_id, queue_epoch, run_id)` row plus `head.in_flight += 1` — all in **one SlateDB commit** (zero outbox hop, zero `max_in_flight` overshoot window). Handle every `Admission` outcome explicitly (mirroring `turn/schedule.rs`):
       - `Admission::Created { held, .. }` ⇒ if `held.is_none()`, enqueue `ctx.runner.queue(run)`.
       - `Admission::Attached { .. }` ⇒ deterministic run already exists (e.g., crash right after creation); commit only the `QueueHeadRow` / chunk retirement advance without incrementing `in_flight` a second time.
       - `Admission::Shed | Admission::NotYet | Admission::Refused(_)` ⇒ leave `cursor_seq` untouched and back off in RAM (zero WAL writes).
       - `Admission::Rejected(msg)` (or permanent `KeyTooLong` / `Ident` error) ⇒ never spin forever; fail closed by pausing the queue (`paused = true`, `last_error = msg`, `Index::QueueDue = u64::MAX`), unless configured otherwise (see Open Question #3).
       - `Admission::Answered(_) | Admission::Admitted` ⇒ `unreachable!` for `admit::Source::Queue`.
     - **Path B — Cross-range target (`OutboxEntry::QueueFire` at `VERSION_QUEUE = 9`):** Applies to **unscoped queues targeting a keyed service/virtual object (`object_key != ""`)** whose `target_pk = H("object", service, object_key)` may live on another range. Uses deterministic `idempotency_key = "queue/<queue_id_hex>/<epoch>/<from_seq>-<to_seq>"` (monotonic `u64` sequence numbers, never wraps) and writes an `Outbox` row (`VERSION_QUEUE = 9`, gated by `queues/table`) keyed by `(queue_id, fire_seq)` (`fire_seq: u32` incremented with `wrapping_add(1)`) in the same commit as advancing `QueueHeadRow`, deleting retired chunks/refs, and updating `Index::QueueDue`. The existing `Outbox` drainer (`Sender`, 64-msg inter-range batching, `SendTicket` `LF-1`, `Inbound` dedup `IR-*`) delivers it via `InterPartition::StartCall` (extended with a leniently read `queue: Option<QueueHeader>` field carrying `cairnflow-queue` and `cairnflow-queue-seq`, matching `StartCall.schedule` and `StartCall.lineage` in `crates/cairn-engine/src/interpartition.rs`).
   - **Chunk retirement (same commit as Path A or Path B):** For every chunk whose `end_seq <= cursor_seq`, delete both its `Table::QueueChunks` row and (for `Storage::Segment`) its `Table::QueueChunkRefs` row, decrement `chunk_count` and `backlog_bytes`, and advance `cursor_chunk_start` via a bounded 1-key forward scan (or `None` when `cursor_seq == tail_seq`).
   - Update `Index::QueueDue` to the next due instant (or `u64::MAX` when `cursor_seq == tail_seq` or `in_flight >= max_in_flight`).

**Delivery guarantee:** Advancing `cursor_seq` and admitting the target invocation (Path A) or writing `OutboxEntry::QueueFire` (Path B) share one SlateDB commit. Crashing before commit re-reads the same items; crashing after commit preserves the invocation or `Outbox` row, and duplicate delivery is deduplicated by the deterministic idempotency key **within the invocation retention / idempotency dedupe window** (`cairn-engine/src/engine/mod.rs` — purging a finished invocation removes its idempotency row; request-level enqueue dedupe holds within `IDEMP_TTL_MS`, default 24 hours).

### 5.3 Safe Chunk Garbage Collection (`DeleteProof` + `Trash`)

Reclaiming S3 chunk objects follows `crates/cairn-server/src/value_sweep.rs` (rule 5, `SM-16`), but uses **O(1) per-chunk point lookups** against `Table::QueueChunkRefs` so arbitrarily large backlogs never stall reclamation:

1. **New `Trash::Subject` & `DeleteProof`:**
   - Add `Subject::QueueChunk(QueueChunkRef)` (held in place via `Trash::hold_in_place`, purged via `Trash::purge_in_place`).
   - Add `proof::queue_chunks_referenced(writer, cluster, queue_id, queue_epoch, candidates: &[u64])` under the engine lock: verifies `writer` leads `partition_key_of(queue_id)` with no split/merge intent, then performs **one point GET on `Table::QueueChunkRefs` (`0x23`) per candidate `chunk_gen`**. To avoid holding the engine lock across an entire 1,000-object LIST page, the sweep splits candidates into small chunks (`REF_CHECK_BATCH = 64` per engine hold, releasing the engine between chunks) and never scans `Table::QueueChunks`. Any unreadable row, wrong range, or split/merge intent returns `Err(why)` (keep). Returns a typed `QueueChunksChecked` token recording the exact subset of `candidates` proven absent.
   - Add `DeleteProof::queue_chunk_unreferenced(&token, chunk_store, &chunk_ref, min_age_ms, now_ms)`: combines the `QueueChunksChecked` token with an S3 `HEAD` outside the engine lock confirming the object exists and its S3 `Last-Modified` age is `>= DEFAULT_MIN_AGE` (default **1 hour**, `Duration::from_secs(3600)`, matching `value_sweep.rs::DEFAULT_MIN_AGE`).
2. **Periodic node-level sweep round (`queue_sweep.rs`) & space model:**
   - Lists `Trash` entries of `Subject::QueueChunk`.
   - Lists `queues/` page by page (`MAX_PAGES × PAGE`, `PAGE = 1000`, `MAX_PAGES = 100`), continuing from the previous round's cursor, skipping any queue directory whose `pk` this node does not currently lead.
   - For each owned `(queue_id, queue_epoch)` group on the page having objects older than `DEFAULT_MIN_AGE` or existing trash entries:
     - Calls `EngineHandle::queue_chunks_referenced(queue_id, queue_epoch, batch)` in batches of `REF_CHECK_BATCH = 64` (O(1) per candidate — works identically whether the queue holds 10 or 10,000,000 live chunks).
     - Proven unreferenced & older than `DEFAULT_MIN_AGE` ⇒ `Trash::hold_in_place` (one PUT); past trash retention ⇒ `Trash::purge_in_place` (delete object, then remove trash entry).
     - Still referenced while holding a trash entry ⇒ tripwire `queue::delete_live` and remove trash entry (restore, `SM-16`).
   - **Space model & `--trash-keep-s`:** Under default settings (`--trash-keep-s = 604800`, 7 days, `cairn_store::trash::DEFAULT_KEEP`), drained chunk bytes remain on object storage for `DEFAULT_MIN_AGE` (1 h) + `trash_keep` (7 d) ≈ **7 days** before permanent deletion (roughly ~7× daily drained volume in steady state). Matching `artifact_sweep` and `value_sweep` (`node/start.rs`), setting `--trash-keep-s 0` sets `trash_keep = None` and **disables `queue_sweep` completely** (nothing is deleted). An optional `--queue-trash-keep-s` flag (defaulting to `--trash-keep-s`, still disabled whenever `--trash-keep-s 0`) lets operators of high-volume queues tune chunk trash retention (e.g., 24 h) independently of range-DB trash retention without weakening rule 5 / `SM-16`.
3. **Terminal deletion (`DELETE [/scope/{scope}]/queues/{name}`):**
   - Marks `QueueRow.deleting = true`, sets `Index::QueueDue` to `u64::MAX`, deletes `Table::QueueChunks`, `Table::QueueChunkRefs`, and `Table::QueueIdempotency` rows in bounded chunks (512 rows/commit, releasing the engine between chunks per `D16` and `lint-sources.sh` check 11), and finally deletes `QueueRow`, `QueueHeadRow`, and `Index::QueueDue`.
   - Any already-spawned invocations finish normally and delete their own `Table::QueueInFlight` rows without touching a recreated queue (isolated by `queue_epoch`).
   - The periodic `queue_sweep` reclaims all dereferenced S3 chunk objects under `<epoch>`.
4. **Expired `QueueIdempotency` cleanup:** Because `Table::QueueIdempotency` is keyed by `key_hash[16]` rather than `expires_at_ms`, cleanup cannot scan in expiry order. Instead, a low-frequency background scrubber runs a **bounded key-order cursor scan** per queue (e.g., inspecting at most 256 keys per tick from an in-RAM cursor, deleting entries with `expires_at_ms < now_ms`, releasing the engine between chunks, and wrapping around at the end of the queue's prefix) so the Bulk table stays bounded by ~24 hours of enqueue requests with bounded per-tick work.

### 5.4 Exact Concurrency Control (`max_in_flight`) via Scope Colocation

- **Why NOT `flow::Core` concurrency counters or `vqueue` counts:**
  - Per `docs/guides/flow.md`, `flow::Core` releases concurrency permits whenever an invocation suspends (`ctx.sleep`, promise, or child call) — those track *active turns*, not *live workflows*.
  - Counting `vqueue` rows by `(tenant, scope)` is also wrong: `vqueue` holds **every** unfinished invocation in the scope (including child calls spawned by queue jobs, other services, and other queues), so a single workflow spawning child calls would prematurely exhaust `max_in_flight`.
- **Correct V1 mechanism (durable per-queue `in_flight` + `Table::QueueInFlight`):**
  1. When a queue is scoped (`/scope/{scope}/queues/{name}`), `queue_pk = H(scope)` (`D-F1`), so the queue and every invocation it spawns share the **exact same `owner_pk` and range** — even when `object_key` is set.
  2. `QueueHeadRow` persists `in_flight: u32`, and `Table::QueueInFlight` (`0x24`, Hot) stores key `queue_id[24] ‖ queue_epoch(u64 BE) ‖ invocation_id[24]` → empty.
  3. **Increment (atomic on Path A fire):** In the single same-range commit that admits the target invocation, `Engine` writes `Table::QueueInFlight(queue_id, queue_epoch, run_id)` (plus entry-0 header `cairnflow-queue-origin: <queue_id_hex>@<epoch>`) and increments `QueueHeadRow.in_flight += 1`. Zero overshoot window.
  4. **Decrement (atomic on terminal retirement):** At the **four live-invocation retirement sites** — `Effect::Finish` (`engine/effects.rs`), `Engine::cancel`, manual purge while unfinished, and `Engine::restart_in` retiring `old` (`engine/lifecycle.rs`) — if entry 0 carries `cairnflow-queue-origin` (so ordinary non-queue invocations pay **zero** extra DB reads), `Engine` point-GETs `Table::QueueInFlight(queue_id, queue_epoch, id)`. If present, in the **same terminal commit**, it deletes that `Table::QueueInFlight` row, and if `QueueHeadRow` exists with matching `queue_epoch`, decrements `in_flight = in_flight.saturating_sub(1)` and wakes `queue_wake`.
     - **Explicit exclusion (`Engine::migrate`):** `unpin_deployment` has a fifth call site in `engine/lifecycle.rs` (`Engine::migrate`, which re-pins a live invocation to a new deployment). `migrate` is **not** a retirement and must **not** touch `Table::QueueInFlight` or `in_flight`.
     - **Safe under `restart_in`:** `restart_in` copies entry-0 headers to `new_id` (matching `HDR_SCHEDULE`), but `new_id` has no `Table::QueueInFlight` row — so `old_id` decrements `in_flight` once when retired and `new_id`'s eventual finish sees `Table::QueueInFlight` absent (zero double-decrement).
  5. **Self-healing & auditability:** Because `Table::QueueInFlight` is prefixed by `(queue_id, queue_epoch)` and bounded by `max_in_flight`, both `cairn-ctl verify --repair` and a bounded reconciliation pass (triggered if a queue remains blocked at `in_flight >= max_in_flight` for a safety interval, e.g., 60 s, with no completion) can scan only that queue's `Table::QueueInFlight` prefix, verify each `invocation_id` is non-terminal, prune any stale row, reconcile `QueueHeadRow.in_flight`, and increment a `cairnflow_invariant_violations_total{check="queue_inflight_drift"}` tripwire if any drift was healed.
  6. **Properties & scaling ceiling:**
     - Counts **only jobs spawned by this queue** (never child calls, never other services or queues) across all four live `Stage` values (`Inbox`, `Running`, `Suspended`, `Paused`).
     - **O(1) leader RAM & zero leader-up scan:** `in_flight` is durable in `QueueHeadRow` — no `all_vqueues` scan, no `HashMap` in RAM, deterministic under `sim_cluster`.
     - **Single-range ceiling (`D-F1`):** Because `max_in_flight` requires a `scope` and a `scope` always maps to a single range, a single scoped queue's execution throughput is bounded by one range. Workloads requiring multi-range execution scale either shard across multiple scoped queues (e.g., `scope: "enrich-0"..="enrich-7"`) or use an unscoped queue with `rate_per_sec` and handler-level flow control.
  7. **Validation rule:** Setting `max_in_flight > 0` on an **unscoped** queue (`/queues/{name}`) is rejected by `PUT` with `400 Bad Request` (`max_in_flight requires a scoped queue (/scope/{scope}/queues/{name})`). Unscoped queues use `rate_per_sec`, `burst`, `batch_size`, and `batch_window_ms` (and may still target handlers with their own flow-control rules).

---

## 6. HTTP API, Query & SDK Surface

### 6.1 HTTP Endpoints (`crates/cairn-server/src/ingress/queues.rs`)

All routes exist in both **unscoped** (`/queues/...`) and **scoped** (`/scope/{scope}/queues/...`) forms (mirroring `schedules` in `crates/cairn-server/src/ingress/mod.rs`), and enforce tenant auth, `auth::declared_caps` capabilities, and automatic leader forwarding (`ingress/forward.rs`):

| Method & Path (also under `/scope/{scope}`) | Capability (Roles) | Behavior |
|---|---|---|
| `PUT /queues/{name}` | `Operate` (`admin`) | Create or update mutable config & target binding (idempotent by config hash; rejects `max_in_flight > 0` on unscoped path; `409 queues_disabled` if gate off) |
| `GET /queues` | `Read \| Invoke` (`view`, `invoke`, `admin`) | List tenant's queues across ranges via `Index::QueueDue` (matching `GET /schedules`) |
| `GET /queues/{name}` | `Read \| Invoke` (`view`, `invoke`, `admin`) | Inspect config, `tail_seq`, `cursor_seq`, `in_flight`, `backlog`, `backlog_bytes`, `chunk_count`, `paused`, `last_error` |
| `POST /queues/{name}/pause` | `Operate` (`admin`) | Pause feeding (enqueue continues absorbing bursts) |
| `POST /queues/{name}/resume` | `Operate` (`admin`) | Clear `last_error` if appropriate, resume feeding, and arm `Index::QueueDue` |
| `DELETE /queues/{name}` | `Operate` (`admin`) | Mark deleting, clear chunk/ref/idempotency rows in bounded chunks; periodic sweep reclaims S3 objects |
| `POST /queues/{name}/messages` | `Invoke` (`invoke`, `admin`) | Bulk enqueue `1..=1000` messages; supports `Idempotency-Key` and `match_seq`; replies `{ start_seq, end_seq, tail_seq }` only after `Committed` |

*Capability note vs `schedules`:* In `crates/cairn-server/src/auth.rs`, `schedules` allows `Invoke` on `PUT`/`DELETE`/`pause`/`resume` so apps can declare schedules at startup. For queues, `GET` matches `schedules` (`READ_OR_INVOKE`) and `POST .../messages` uses `INVOKE`, while config mutation and `DELETE` require `OPERATE` (`admin`) because deleting a queue destroys tens of GB of queued backlog. (If self-provisioning by `invoke` keys is desired later, `PUT` can be relaxed independently in `declared_caps`.)

Example enqueue request (`POST /scope/enrichment/queues/enrich-users/messages`):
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

Expose `sys_queue` (mirroring `sys_schedule`), documented in `docs/api/query-tables.md` and registered in `cairn-query`'s catalog tests:

| Column | Type | Meaning |
|---|---|---|
| `name`, `scope` | `Utf8` | Queue identity (`scope` nullable) |
| `service`, `handler` | `Utf8` | Target handler |
| `paused` | `Boolean` | Feeder pause state |
| `last_error` | `Utf8` | Nullable error (e.g., `missing_chunk:...`) |
| `tail_seq`, `cursor_seq` | `Int64` | Log positions |
| `backlog` | `Int64` | `tail_seq - cursor_seq` |
| `in_flight` | `Int64` | Current live jobs spawned by this queue |
| `backlog_bytes`, `chunk_count` | `Int64` | Stored payload bytes and live chunk rows |
| `rate_per_sec`, `batch_size`, `max_in_flight` | `Int64` | Shaping configuration |

### 6.3 SDK Surface (`sdk/typescript`, `sdk/python`, `sdk/go`)

```ts
await client.queue("enrich-users", { scope: "enrichment" }).enqueue(
  [
    { key: "user-123", body: { email: "a@example.com" } },
    { key: "user-456", body: { email: "b@example.com" } },
  ],
  { idempotencyKey: "import-job-42-page-7" }, // optional: SDK auto-generates a UUID when omitted
);
```

Because a forwarded request (`ingress/forward.rs`) can fail with an ambiguous `504` after the leader commits, `enqueue()` generates a fresh UUID `idempotencyKey` automatically whenever the caller does not pass one, making SDK retries on `503`/`504`/network errors duplicate-free by default.

---

## 7. Multi-tenancy, Limits, Metering, Backup & Security

1. **Tenant Isolation:** Every chunk path is prefixed `queues/<tenant>/...`, every `QueueId` hashes `(tenant, scope, name)`, and `sys_queue` / HTTP routes enforce `TenantScope` and `auth::declared_caps` (verified in `crates/cairn-server/tests/tenant_isolation.rs::MATRIX`).
2. **Tenant Limits (`crates/cairn-engine/src/tenant_limits.rs`, `crates/cairn-server/src/tenants.rs`, `tenant_usage.rs`, `apply_saas`):**
   - `max-queues=` (total queues per tenant across ranges; `409 queues_limit`) and `max-queue-bytes=` (total backlog bytes per tenant across all ranges; `429 queue_bytes_limit`): counted together chunk-by-chunk across ranges via `GET /internal/queues/counts` (`queue_counts(&st)` in `tenant_usage.rs`, mirroring `/internal/schedules/counts` + `schedule_counts(&st)` for `max-schedules=`, with zero dependency on the query layer) plus local pending deltas (`queues_in_use` / `queue_bytes_in_use`, reset when each tick applies). Individual queues may additionally configure an optional strict per-queue `max_backlog_bytes` checked synchronously inside the engine commit (`429 queue_bytes_limit`).
   - `max-queue-batch-bytes=` (max single enqueue request body, default `2 MiB` matching axum's `DefaultBodyLimit` and `ingress/forward.rs::BODY_MAX`; `413 payload_too_large`).
   - Queued items do **not** consume `max-live=`; only invocations spawned by the feeder count against `max-live=`, and the feeder holds in RAM (zero WAL commits) when `engine.tenant_refusal` reports `max-live=`, `limited`, or `suspended` (§5.2).
3. **Metering (`cairn-store/src/units.rs` & `cairn-engine/src/units.rs`):**
   - Attach batch enqueue units to the `Mutations` batch of `queue_append_chunk`, counted only once `Committed`.
4. **Tenant Purge (`crates/cairn-store/src/tenant_purge.rs` & `keyspace::row_owner`):**
   - Classify all 6 new tables (`0x1F`–`0x24`) and `Index::QueueDue` (`0x81`) in `keyspace::row_owner` (exhaustive `match`), delete their rows during `Engine::purge_tenant_rows`, and add `PrefixKind::Queues` (`queues/<tenant>/`) to object-store prefix purge (`Subject::TenantPrefix`).
5. **Backup, Restore & Fork (`crates/cairn-store/src/backup.rs`, `crates/cairn-server/src/ctl.rs`, `ctl/backup.rs`):**
   - `cairn-ctl backup` already checkpoints every range DB before listing and copying non-DB prefixes under `main.prefix()` (so `queues/` objects referenced by any checkpoint already exist due to `AP-1`, and `Trash` retention protects them during the backup window). Because a large queue backlog can contain hundreds of thousands of chunk objects, `ctl/backup.rs` should stream/page `queues/` object listings rather than buffering every `queues/` path in memory at once.
   - `cairn-ctl fork` adds `fork_queues` (mirroring `fork_values` and `fork_artifacts` in `crates/cairn-server/src/ctl.rs`) to copy `queues/` objects into the forked prefix.
   - `cairn-ctl verify` adds checks for dangling/orphan queue chunks (matching `ctl/value_check.rs` checks `(m)` and `(n)`), `Table::QueueInFlight` consistency with `QueueHeadRow.in_flight`, and `ctl/restore_check.rs::RangeFacts` accounts for in-flight cross-range `OutboxEntry::QueueFire` rows so restore verification reports no false losses.
   - If a restored cluster ever encounters a missing chunk after grace retries, the feeder fails closed (§5.2) by pausing the queue and raising the `queue_missing_chunk` tripwire.
6. **Audit:** Queue config mutations (`PUT`, `DELETE`, `pause`, `resume`) write `Table::Audit` rows in the same commit via `take_audit_for`, and every new write route gets a line in `audit::CLASSES` (`every_mutation_is_audited`).
7. **Cache safety:** The active chunk cache is keyed by the full object path `(tenant, pk, queue_id, epoch, chunk_gen)`, never by content hash alone (matching the `ValueStore` cache security invariant).

---

## 8. Failure Modes & Invariant Analysis

| Failure Scenario | Behavior | Invariant |
|---|---|---|
| Follower receives `POST .../messages` with `x-cairn-forward: leader` | Returns `NotLeaderAt` before any S3 PUT; `forward.rs` relays raw request to leader, which uploads chunk with its own `upload_started_ms` | `D16`, rule 5 |
| Node crashes after S3 chunk PUT, before SlateDB commit | Client receives error and retries (safely with `Idempotency-Key`); unreferenced S3 chunk has no `QueueChunkRefs` row and is swept after `DEFAULT_MIN_AGE` (1 h) | `D11`, `INV-5`, `AP-1` |
| Commit delayed longer than `DEFAULT_MIN_AGE / 2` (30 min) after S3 chunk PUT | Engine refuses commit (`upload_started_ms` freshness guard); ingress re-uploads under a fresh `chunk_gen`. Sweep can never trash a chunk that later commits (assuming node/S3 clock skew `< 30 min`) | `AP-1`, rule 5 |
| Node crashes after WAL commit, before HTTP `200` reaches client | Chunk, `QueueChunks`, `QueueChunkRefs`, and `QueueIdempotency` rows are durable; client retry within `IDEMP_TTL_MS` returns original `{ start_seq, end_seq }` (or `match_seq` returns `409 seq_mismatch`) | `D11`, rule 7 |
| Queue holds 200k live chunks (100 GB) when sweep runs | `queue_chunks_referenced` executes O(candidates) point GETs on `Table::QueueChunkRefs` (never scans `QueueChunks`); retired & orphan chunks are still reclaimed every round | `D16`, rule 5 |
| Scoped queue spawns workflow that creates 100 child calls in same scope | Only the queue's own invocation writes `Table::QueueInFlight`; `QueueHeadRow.in_flight` counts 1 (not 101), across `Inbox`/`Running`/`Suspended`/`Paused` until terminal | `D-F1` |
| Leader crashes after Path A fire commit | Target invocation, `QueueInFlight`, `QueueHead.in_flight`, and `cursor_seq` committed atomically; new leader resumes cleanly with zero overshoot and zero leader-up scan | `D11`, `INV-3` |
| Leader crashes after Path B (`QueueFire`) commit, before `Outbox` sent | New leader scans `Outbox` and delivers `QueueFire`; `cursor_seq` already advanced; duplicate delivery deduped within invocation retention window | `INV-3`, `LF-1`, `IR-*` |
| Tenant is `limited`, `suspended`, or at `max-live=` | Enqueue rejects `limited`/`suspended` (`429`/`403`); feeder holds/defers in RAM (0 WAL commits) without advancing `cursor_seq` or writing `Outbox` | `FL-24` |
| Referenced chunk missing or corrupt on S3 (e.g., bad restore) | Feeder evicts cache and runs bounded grace retries; if still missing/corrupt, fails closed: pauses queue, records `last_error`, fires `queue_missing_chunk` tripwire | Rule 5 |
| Range splits while queue holds 100 GB (200k chunks) | Projected clone shares existing SSTs via `external_dbs`; `0x01` rebuild scans only `Region::Hot` (skipping Bulk `QueueChunks`, `QueueChunkRefs`, `QueueIdempotency`); scoped `QueueInFlight` rows move with `owner_pk` | `D21`, `D24`, `SM-*` |
| Queue deleted and recreated with same `(tenant, scope, name)` | Fresh `queue_epoch` from `entropy` isolates the new `<epoch>` prefix, `QueueChunks`, `QueueChunkRefs`, `QueueIdempotency`, and `QueueInFlight` decrements | Rule 5 |
| Tenant bursts into a queue on a shared cell | Chunk PUTs run in parallel outside engine lock; only ~128–192 B/chunk hits `nodewal` on bulk enqueue; per-tenant + node `append_inflight_bytes` semaphores prevent noisy-neighbor starvation | `D16`, `N3` |
| Chunk mistakenly targeted for deletion | Held in place via `Trash::hold_in_place` + `DeleteProof::queue_chunk_unreferenced`; restorable until trash retention expires | Rule 5, `SM-16` |
| Old binary attempts to open range after `queues/table` enabled | `min_binary = 13` refuses startup loudly with `StoreError::NewerFormat` | `D27` |

---

## 9. Rollout & Implementation Milestones

Each behavior change follows the `test:` (marked `#[ignore = "red until ..."]`) → `fix:` commit pair discipline in `AGENTS.md`.

### Milestone 1: Store keyspace, chunk store, `DeleteProof` & migration gate
- Add `Table::Queues` (`0x1F`, Hot), `Table::QueueHead` (`0x20`, Hot), `Table::QueueChunks` (`0x21`, Bulk), `Table::QueueIdempotency` (`0x22`, Bulk), `Table::QueueChunkRefs` (`0x23`, Bulk), `Table::QueueInFlight` (`0x24`, Hot), and `Index::QueueDue` (`0x81`, Derived, `u64::MAX` sentinel) in `crates/cairn-store/src/keyspace.rs`; update `Table::ALL`, `region_of`, `region_of_puts_journal_and_state_in_bulk`, and `keyspace::row_owner`.
- Add `crates/cairn-store/src/queue_chunk.rs` (frozen v1 encoder/decoder with `FLAG_JSON` binary support, zstd, SHA-256, `cas::put_resolving`, bounded path-keyed LRU cache), `OBJECT_POLICIES` entry in `format.rs`, `Subject::QueueChunk` in `trash.rs`, `PrefixKind::Queues` in `tenant_purge.rs`, and `proof::queue_chunks_referenced` / `DeleteProof::queue_chunk_unreferenced` in `proof.rs`.
- Add `QUEUES_TABLE = 13` (`"queues/table"`, `queues=on` in `ClusterVersion`, enabled on new clusters in `run_cluster`) in `crates/cairn-store/src/migrate.rs` and `cairn-ctl cluster enable-queues [--apply]` in `ctl.rs` / `bin/cairn-ctl.rs` / `ctl/report.rs`.
- Add bounded point-GET / 1-key-next helpers to `RangeStore` (`writer/read.rs`) and `cairn-store/src/testkit/range_model.rs`.
- **Checks:** `cargo test -p cairn-store --test migrate --test range_store --test proof --test trash`, `cargo test -p cairn-server --test format_fixture --test upgrade`, `scripts/lint-sources.sh`.

### Milestone 2: Engine queue state machine, `QueueInFlight` & `OutboxEntry::QueueFire`
- Implement `crates/cairn-engine/src/queue.rs`: strict v1 row codecs, `queue_upsert`, `queue_append_chunk` (with `Idempotency-Key` check, `upload_started_ms < DEFAULT_MIN_AGE / 2` guard, `Table::QueueChunkRefs`, and metering units), `queue_plan_feed` / `queue_commit_feed` (Path A 1-commit local `admit` + `QueueInFlight` increment; Path B `OutboxEntry::QueueFire`; `cursor_chunk_start` O(1) lookup; fail-closed `queue_pause_error`), `queue_delete` (chunked), `queue_pause`, `queue_resume`, and bounded expired-idempotency cleanup.
- Wire `Table::QueueInFlight` cleanup + `QueueHeadRow.in_flight` decrement into the four live-invocation retirement sites (`Effect::Finish`, `Engine::cancel`, manual purge while unfinished, `Engine::restart_in` retiring `old` — explicitly **excluding** `Engine::migrate`), guarded by the entry-0 `cairnflow-queue-origin` header so non-queue invocations pay zero extra DB reads.
- Add `queue_run_id` in `cairn-store` (for deterministic same-range unscoped+unkeyed Path A runs with `idempotency_key: None`, matching `schedule_run_id`), `OutboxEntry::QueueFire` at `VERSION_QUEUE = 9` in `crates/cairn-engine/src/outbox.rs` (mirroring `OutboundFire`, `fire_seq: u32` wrapping), extend `StartCall` in `crates/cairn-engine/src/interpartition.rs` with a leniently read `queue` header field, and wire `admit::Source::Queue` in `turn/admit.rs`.
- **Checks:** `cargo test -p cairn-engine --test range_model --test tenant_purge`, `CAIRNFLOW_TEST_FAULTS=each-once`.

### Milestone 3: Server loops, HTTP ingress, sweep, backup/fork & repository invariants
- Add `queue_feeder_loop` in `crates/cairn-server/src/actor/background.rs` (using `cairn_store::pace`, honoring `tenant_refusal` / `FL-24` via in-RAM backoff with 0 WAL commits, grace retries on missing/corrupt chunk, bounded `QueueInFlight` self-healing reconciliation) and periodic `queue_sweep.rs` (mirroring `value_sweep.rs` with `DEFAULT_MIN_AGE = 1 h`, `REF_CHECK_BATCH = 64` point-GET batches on `Table::QueueChunkRefs`, wired via `queue_sweep.zip(trash_keep)` in `node/start.rs` / `node/config.rs` with optional `--queue-trash-keep-s`).
- Add `crates/cairn-server/src/ingress/queues.rs` with both `/queues/...` and `/scope/{scope}/queues/...` routes plus `GET /internal/queues/counts`, leader-check-before-upload forwarding (`ingress/forward.rs`), parallel S3 chunk upload (`&Released`), inline fast-path (`≤ 4 KiB` and `< 32` items), `Idempotency-Key` pre-check, reserved `cairnflow-*` item-header rejection, and node-wide + per-tenant `append_inflight_bytes` semaphores (`--max-queue-inflight-bytes`).
- Wire all mandatory `AGENTS.md` integration points:
  - `auth::declared_caps` and `tests/tenant_isolation.rs::MATRIX` (`every_route_has_a_row`, `every_route_declares_capability`),
  - `ui::RESERVED` (`"queues"`, `ui_serving`),
  - `audit::CLASSES` (`every_mutation_is_audited`),
  - `tenant_limits.rs`, `tenants.rs`, `tenant_usage.rs` (`queue_counts`), `apply_saas` / `saas_tenant_defaults` (`main.rs`), and `docs/self-hosting.md` §8,
  - `tenant_purge.rs`, `ctl/backup.rs` (paged `queues/` listing), `ctl.rs::fork_queues`, `ctl/verify` (orphan/dangling chunk checks + `QueueInFlight` reconciliation/repair), and `ctl/restore_check.rs::RangeFacts`,
  - `cairn-query` (`sys_queue`, `every_table_is_queryable_or_excluded`, `QUERY_ENDPOINTS`, `docs/api/query-tables.md`),
  - `cairn-store/src/failpoint.rs::NAMES` (every new `failpoint!` site), `cairn-store/src/retry.rs` (`retry::ops::ALL` if a new retry op is added), and verify zero new entries in `scripts/lint-scan.allow` or `scripts/lint-delete.allow`,
  - `english_text` / `cli_text` (`SCOPE`), `ops_pack` (metrics), `docs/api/openapi.json` (`npm run gen:api`), and `scripts/oss/manifest.toml`.
- Add failpoint tests covering: crash after chunk PUT before commit, delayed commit past `DEFAULT_MIN_AGE / 2`, follower forward without orphan upload, retry with `Idempotency-Key`, crash between Path A/Path B feed commit and delivery (including unscoped+unkeyed deterministic `queue_run_id`), `FL-24` in-RAM hold while `limited`/`suspended`/`max-live=`, `max_in_flight` unaffected by child calls / `Engine::migrate` / `restart_in` & across `Paused`, `QueueInFlight` drift self-healing, missing chunk grace retry → fail-closed pause, split mid-backlog, delete+recreate epoch isolation, `enable-queues` mid-crash, and mistaken-delete trash restore (`SM-16`).
- **Checks:** `split_crash_at_every_step`, `shared_wal_survives_crash_at_every_step`, `cargo test -p cairn-server --test backup --test tenant_purge --test tenant_isolation --test tenant_limits --test tenant_state --test audit --test query_api --test ui_serving --test ctl --test english_text --test cli_text --test ops_pack`, `cargo test -p cairn-query --test catalog`, `cargo test -p cairn-server --features failpoints --test failpoints`, `CARGO_TARGET_DIR=target/sim-unstable RUSTFLAGS="--cfg tokio_unstable" CAIRN_SIM_SEEDS=50 cargo test -p cairn-server --features testkit --test sim_cluster`.

### Milestone 4: SDKs, Console & Saturation Benchmarks
- Add `client.queue(name, { scope? }).enqueue([...], { idempotencyKey? })` helpers (with auto-generated UUID `idempotencyKey` by default) to TypeScript, Python, and Go SDKs, plus console Queue view (`ui/src/data/{api.gen.ts,tables.gen.ts,queries.ts}` via `npm run gen:api`, `npm run gen:tables`, and `ui_question_<n>`) and documentation.
- Run saturation & noisy-neighbor benchmark:
  - Burst-enqueue 1,000,000 tasks (500 items/batch) into a queue while draining at 50 workflows/sec across a 4-partition cluster with forced splits and leader kills, **concurrently with an interactive AI chat workload on the same cell**.
  - Measure and verify: enqueue p50/p99 latency and S3 write amplification, interactive turn p99 latency during enqueue burst stays within baseline, O(1) leader RSS, 0 lost tasks, 0 duplicate executions (within retention), and failover < 2 s.

---

## 10. Open Questions

1. **Ingress micro-batching for single-item webhooks:** Should V1 rely purely on the inline fast-path (`≤ 4 KiB` and `< 32` items stored inline in `Table::QueueChunks`, accepting `nodewal` traffic for unbatched 1-item webhooks), or also include a 5–10 ms per-queue ingress micro-batcher that coalesces concurrent 1-item webhook calls into one S3 chunk before committing?
2. **Per-item vs per-batch rate token accounting:** Default `rate_unit` to `"invocations"` (directly bounding downstream workflow starts / API QPS) with an optional `"messages"` mode when users want item-level pacing.
3. **Target-missing / dead-letter behavior:** When the target service/handler is undeployed at feed time, should the feeder hold the queue item until deployed (matching `NotYet` in `turn/admit.rs`) or support an optional `pause_on_target_error` toggle?
4. **Admin recovery CLI for `missing_chunk`:** Confirm the exact `cairn-ctl queue advance <name> [--scope <scope>] --past-chunk <start_seq>` escape hatch for operators recovering from a partial external restore.
5. **Raising `max-queue-batch-bytes=` above `2 MiB`:** Confirm whether `2 MiB` is sufficient for V1 (matching `ingress/forward.rs::BODY_MAX` with zero forwarding changes) or whether `forward.rs` should gain a per-route body cap override for `/messages`.

---

## Deviations from the accepted version

*(None yet — RFC is currently in Draft.)*
