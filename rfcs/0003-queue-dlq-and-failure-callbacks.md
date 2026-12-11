# RFC 0003: Opt-In Physical Dead-Letter Queues and Failure Callbacks for Durable Queues

- **Status:** Accepted
- **Scope:** `cairn-store`, `cairn-engine`, `cairn-server`, `cairn-query`, SDKs (`typescript`, `python`, `go`), CLI (`cairn`), Console UI (`ui/`)
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen). Introduces one-way migration gate `queues/dlq` (step 14 of `MIGRATIONS`) gating `QueueRow` v2 and `OutboxEntry::QueueDlq` (v10).

## 1. Summary

Durable ingestion queues (RFC 0001) already retain every failed or paused invocation in `sys_invocation` (Virtual DLQ), allowing operators to inspect, resume, or restart failed work. Many production workflows also need **automated programmatic failure handling**:

1. **Physical Dead-Letter Queue (`deadLetterQueue`):** automatically enqueue a structured failure envelope into a designated secondary durable queue when a queue-spawned invocation reaches terminal `InvocationStatus::Failed`.
2. **Failure Callback (`onFailure`):** automatically fire a one-way durable handler (for example, `Alerts.onFailed`) with the failed invocation metadata, error code/message, and original input when a queue-spawned invocation reaches terminal `InvocationStatus::Failed`.

Both features are strictly **opt-in per queue**, pay **zero overhead** on queues that do not configure them and **zero extra reads/writes** on successful invocations, preserve all Cairnflow durability invariants (crash-safe atomic commit with `InvocationStatus::Failed`, deterministic idempotency keys, no segmented-value assembly in the engine), and guarantee **no infinite DLQ loops**.

## 2. Non-Goals

- Replacing Cairnflow's journaled invocation inspection (`sys_invocation` / Virtual DLQ). `deadLetterQueue` and `onFailure` complement it.
- Automatic routing for `InvocationStatus::Paused` (paused invocations are waiting for operator intervention or deployment fixes and are not terminal) or manual `cancel` (code `572` — see §5.2).
- Chained DLQs (a DLQ forwarding into a second DLQ). Routing is strictly single-hop (§5.3).
- Changing `DATA_FORMAT`.

## 3. Migration Gate and Row Formats

### 3.1 Migration Gate: `queues/dlq` (Step 14)

A new `Run::Gate` entry is appended to `MIGRATIONS` (`crates/cairn-store/src/migrate.rs`):

- `QUEUES_DLQ = 14`, `QUEUES_DLQ_NAME = "queues/dlq"`
- `cluster-version` line: `queues_dlq=on` (absent ≡ off)
- `ClusterVersion::queues_dlq_on()` returns `self.queues_dlq && self.min_binary >= QUEUES_DLQ`
- Fresh buckets enable `queues/dlq` automatically alongside `queues/table`; existing clusters enable it via `cairn-ctl cluster enable-queues-dlq --apply` after rolling out binaries with `knows >= 14`.
- Setting `deadLetterQueue` or `onFailure` on `PUT /queues/{name}` while `queues_dlq_on()` is `false` returns `409 Conflict` (`queues_dlq_disabled`).

### 3.2 `QueueRow` v2 (`crates/cairn-engine/src/queue.rs`)

Two optional fields are added to `QueueRow`:

```rust
pub struct FailureTarget {
    pub service: String,
    pub handler: String,
    pub key: String, // empty for plain services
}

// Appended to QueueRow:
pub dead_letter_queue: Option<String>,
pub on_failure: Option<FailureTarget>,
```

- **Encoding compatibility:** When both `dead_letter_queue` and `on_failure` are `None`, `QueueRow::encode()` continues to emit `ROW_VERSION = 1` bytes verbatim and `QueueRow::config_hash()` hashes the exact v1 byte sequence (zero change to existing queues or `format_fixture`). When either field is `Some`, `QueueRow::encode()` emits `ROW_VERSION = 2` with the two optional fields appended after `updated_ms` (and `config_hash()` appends them under a domain separator).
- **Decoding:** `QueueRow::decode()` accepts both v1 (both fields `None`) and v2 (reads both fields, then `check_eof`).

### 3.3 `OutboxEntry::QueueDlq` (`crates/cairn-engine/src/outbox.rs`)

A new outbox variant `OutboxEntry::QueueDlq(Box<OutboundQueueDlq>)` is added at `VERSION_QUEUE_DLQ = 10`, `KIND_QUEUE_DLQ = 8`:

```rust
pub struct OutboundQueueDlq {
    /// Deterministic source id (the failed invocation id).
    pub failed_invocation: InvocationId,
    pub tenant: Option<String>,
    pub scope: Option<String>,
    pub source_queue: String,
    pub dlq_queue: String,
    /// Optional target key preserved from the failed invocation.
    pub key: Option<String>,
    /// JSON failure envelope bytes (bounded by `MAX_DLQ_ENVELOPE_BYTES = 512 KiB`).
    pub payload: Bytes,
}
```

`OutboxEntry::QueueDlq` is written **only** when `queues_dlq_on()` is `true` and the failed invocation carried `cairnflow-queue-dlq`. Old binaries that know up to v9 return `UnknownVersion(10)` and leave the row untouched.

## 4. Entry-0 Failure-Routing Headers

At queue fire time (`crates/cairn-server/src/turn/queue.rs`), when `row.dead_letter_queue` or `row.on_failure` is configured, `QueueStamp` attaches compact reserved headers to entry 0 of the spawned invocation:

| Header | Format | Purpose |
|---|---|---|
| `cairnflow-queue-dlq` | `<dlq_queue_name>` | Target queue in the same tenant (and scope, if scoped) |
| `cairnflow-queue-on-failure` | JSON `{"service":"...","handler":"...","key":"..."}` | Failure callback target in the same tenant (and scope) |
| `cairnflow-dlq-origin` | `<source_queue_name>` | Loop-prevention marker stamped on every DLQ message and `onFailure` invocation |

Carrying the routing policy on entry 0 guarantees:
1. Cross-range invocations know their failure policy without an extra cross-range lookup to `Table::Queues`.
2. Queues without DLQ or `onFailure` pay **0 bytes** on entry 0 and **0 reads/writes** on failure.
3. Successful invocations pay **0 extra work** at completion.

## 5. Failure Routing Semantics and Invariants

### 5.1 Atomic Commit on Terminal Failure

When an invocation transitions from a non-terminal status to `InvocationStatus::Failed(err)` (in `Engine::apply` / `effects.rs` or `lifecycle.rs` terminal failure paths) and `self.queues_dlq_on()` is true:

1. If entry 0 carries `cairnflow-dlq-origin`, **do nothing** (loop-prevention invariant, §5.3).
2. If entry 0 carries neither `cairnflow-queue-dlq` nor `cairnflow-queue-on-failure`, **do nothing**.
3. If the failure code is `572` (hard `cancel`), **do nothing** (explicit operator cancellation is not a processing failure).
4. Otherwise, construct the structured JSON failure envelope:

```json
{
  "queue": "orders",
  "scope": null,
  "invocationId": "0000...abcd",
  "target": { "service": "OrderProcessor", "handler": "handle", "key": "ord-42" },
  "seq": "10..11",
  "error": { "code": 500, "message": "card declined" },
  "failedAtMs": 1793600000000,
  "input": { "orderId": "ord-42" },
  "inputTruncated": false
}
```

- **Segmented/large inputs:** The engine never assembles segmented values (see `AGENTS.md`). If entry 0's input is a segmented value or exceeds `MAX_DLQ_INPUT_BYTES` (`256 KiB`), `input` is `null` and `inputTruncated` is `true` (with `invocationId` preserved so consumers can fetch full details if needed).
- **Physical DLQ (`cairnflow-queue-dlq`):** Stage `OutboxEntry::QueueDlq` in the **same** atomic commit as `InvocationStatus::Failed`. The outbox drainer (`crates/cairn-server/src/turn/outbox.rs`) enqueues the envelope into `dlq_queue` via `QueueIngress::enqueue` with:
  - deterministic `idempotency_key = format!("dlq/{}", id_hex(&failed_invocation))`
  - header `cairnflow-dlq-origin: <source_queue>`
  - transient errors (`429`, `503`) retry via standard outbox backoff; permanent errors (`404` deleted DLQ, `400`) log a warning and drop the outbox row so the partition never stalls.
- **Failure callback (`cairnflow-queue-on-failure`):** Stage a one-way `OutboxEntry::QueueFire` (with deterministic `idempotency_key = format!("dlq-cb/{}", id_hex(&failed_invocation))`, `user_headers = [("cairnflow-dlq-origin", source_queue)]`, `parameter = envelope_bytes`) in the **same** atomic commit as `InvocationStatus::Failed`.

### 5.2 Interaction with `restart`, `paused`, and `max_in_flight`

- **`Paused`:** Not terminal; never triggers DLQ or `onFailure`.
- **`restart`:** If an operator restarts a failed invocation, `cairnflow-queue-dlq` and `cairnflow-queue-on-failure` are dropped on the successor when restarting from a terminal status (matching `cairnflow-queue-origin`) so manual replays do not double-fire alerts.
- **`max_in_flight`:** Released normally on terminal failure in the same commit; `dlq_queue` and `on_failure` run independently and do not hold the source queue's `max_in_flight` slots.

### 5.3 Loop-Prevention Invariant

- `PUT /queues/{name}` rejects `deadLetterQueue == name` with `400 invalid_dlq`.
- Every message enqueued by `OutboxEntry::QueueDlq` and every callback fired by `onFailure` carries `cairnflow-dlq-origin`.
- Any invocation whose entry 0 contains `cairnflow-dlq-origin` never triggers a downstream DLQ or `onFailure`, guaranteeing at most 1 failure hop regardless of queue graph cycles (`A -> B -> A`).

## 6. HTTP API, SQL (`sys_queue`), SDKs, and CLI

- **`PUT /queues/{name}` / `PUT /scope/{scope}/queues/{name}`:**
  - Optional `deadLetterQueue`: string (valid queue name, `!= name`; validated at `PUT` time; target queue does not need to exist yet so circular/out-of-order IaC deploys work, or may be created before/after).
  - Optional `onFailure`: `{ "service": "...", "handler": "...", "key"?: "..." }`.
- **`GET /queues`, `GET /queues/{name}`:** Include `"deadLetterQueue"` (string or `null`) and `"onFailure"` (object or `null`).
- **`sys_queue` (`cairn-query`):** Add columns `dead_letter_queue` (`Utf8`, nullable), `on_failure_service` (`Utf8`, nullable), `on_failure_handler` (`Utf8`, nullable).
- **CLI (`cairn queues put`):** Add `--dlq <queue>` and `--on-failure <service/handler[:key]>`.
- **SDKs (TS, Python, Go):** Add optional `deadLetterQueue` / `dead_letter_queue` and `onFailure` / `on_failure` fields to queue definition types.

## 7. Verification Plan

1. **Migration & format safety:** `cargo test -p cairn-store --test migrate`, `cargo test -p cairn-server --test format_fixture --test upgrade`, and a `failpoints` test verifying crash mid-enable of `queues/dlq`.
2. **Codec & unit tests:** `cargo test -p cairn-engine --lib queue outbox --test queues_table` verifying v1/v2 `QueueRow` decode, backward-compatible `config_hash`, and `OutboxEntry::QueueDlq` v10 roundtrip.
3. **End-to-end integration (`crates/cairn-server/tests/queues.rs`):**
   - `TerminalError` on queue `orders` routes envelope to `orders-dlq` AND fires `Alerts.onFailed` durably.
   - Retryable errors exhaust retries before routing; successful retry routes nothing.
   - Explicit `cancel` (`572`) and `Paused` do NOT trigger DLQ/`onFailure`.
   - Loop prevention: `orders-dlq` configured with `deadLetterQueue: "orders"` stops after 1 hop.
   - Deleted DLQ target (`404`) drops the outbox entry gracefully without stalling the partition.
4. **Control-plane gate sync:** Update `GATES` in downstream control planes when bumping to a binary with `knows >= 14`.

---

## 8. Deviations from the accepted version

1. **`cairnflow-queue-on-failure` header wire encoding (§4):** Uses a compact length-prefixed encoding (`<service_len>:<service>:<handler_len>:<handler>:<key>`) rather than JSON inside entry-0 headers, avoiding escaping overhead and delimiter ambiguity.
2. **Cooperative signal cancel exclusion (§5.2):** In addition to hard `cancel` (`572`), cooperative `?mode=signal` cancellation (`409` with `BuiltInSignal::Cancel` settled in the invocation's journal) does not trigger DLQ or `onFailure`.
3. **Non-JSON / binary inputs in the DLQ envelope (§5.1):** Valid RFC 8259 JSON inputs (without lone UTF-16 surrogates, <= `MAX_DLQ_INPUT_BYTES`) are spliced under `"input"`; non-JSON or non-UTF-8 inputs (<= `MAX_DLQ_INPUT_BYTES`) are base64-encoded under `"inputBase64"` so the envelope is always strictly valid JSON. If the full envelope exceeds `MAX_DLQ_ENVELOPE_BYTES` (512 KiB) or the tenant's `max-payload` returns `413`, the envelope falls back to `"input": null, "inputTruncated": true` (and caps `error.message` to 1 KiB on `413` retry).
4. **Permanent `OutboxEntry::QueueDlq` drop codes & metrics (§5.1):** In addition to `404` and `400`, permanent rejections `409` (e.g. DLQ currently deleting) and `413` (after one retry with `inputTruncated: true`) drop the outbox row with a warning log and increment `cairnflow_queue_dlq_total{outcome="dropped"}` (alongside `routed` and `retried`). Cross-node DLQ delivery forwards over HMAC-signed `POST /internal/queues/dlq`.
5. **Validation error code & `GET /queues` omission (§5.3, §6):** `PUT /queues/{name}` rejects `deadLetterQueue == name` with standard `400 Bad Request` rather than a custom `invalid_dlq` code; `GET /queues` omits `deadLetterQueue` and `onFailure` when unset (matching `scope`, `limitKey`, and `lastError`), while `sys_queue` returns `NULL`.
6. **SDK ergonomics (§6):** Engine, HTTP API, OpenAPI, `sys_queue`, CLI (`cairn queues put --dlq / --on-failure`), and Console UI (`QueueForm` / `QueueDetailDialog`) land in this PR; typed SDK queue-definition fields (`deadLetterQueue` / `onFailure` in TS/Python/Go) follow in a dedicated SDK release PR.
