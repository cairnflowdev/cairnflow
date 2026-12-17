# RFC 0008: CairnKV — Extracting a Dual-Mode (Embedded + Server) Diskless Distributed KV Engine

- **Status:** Draft (Rev 3 — adds split-group co-location boundaries and `crates.io` publication via `cairnkv-slatedb`)
- **Date:** 2026-12-17
- **Scope:** `cairn-split`, `cairn-model`, `cairn-store`, `cairn-server`, `vendor/slatedb`, new `cairnkv-*` Apache-2.0 crates
- **Format impact:** None for Cairnflow (`DATA_FORMAT = 10` remains frozen and `format_10_fixture_still_opens` stays byte-identical). Standalone CairnKV clusters use a new `cairnkv-format` (version 1) and byte-range partition table (`cairnkv-cluster/1`).

---

## 1. Summary

This RFC defines the architecture and phased extraction plan for **CairnKV**, an **Apache-2.0**,
diskless, horizontally scalable ordered key-value engine built on **SlateDB** and **S3-compatible
object storage** — with **no local disks, no Raft consensus group, and no separate coordinator
cluster (etcd/PD)** — backed by Stateright formal models, deterministic cluster simulation,
ambiguous-PUT fault injection, and a compile-time delete-proof gate.

CairnKV serves two deployment models from **one shared runtime (`cairnkv-node`)**:

1. **Embedded mode (`cairnkv` Rust crate, zero `tonic`/`axum` dependency by default):**
   - **High-level `CairnKv` API:** Drop-in horizontally scalable ordered KV for Rust services
     (point ops, batches, ordered forward/reverse scans across ranges, single-range atomic
     `WriteBatch`, linearizable `CompareAndSwap` and etcd-style single-range conditional `Txn`,
     24-bit keyspaces, native SlateDB TTL, bounded-staleness follower reads, and explicit
     `open_local` / `in_memory` / `close().await` lifecycle). A single process runs with zero
     network ports; multiple processes pointed at the same bucket form a cluster automatically.
   - **Low-level `RangeHost<H>` API:** Hosts a custom `!Send` single-threaded state machine
     directly on top of each range's `RangeWriter` with zero serialization overhead and
     compile-time enforcement of single-writer exclusivity (INV-4), commit-before-ack (INV-5), and
     no-network-while-holding-engine (D16). **Cairnflow is Consumer #1** on this seam.
2. **Server mode (`cairnkv-server`, `cairnkv-client`, `cairnkv-ctl`):**
   - A thin gRPC (`tonic`) and HTTP/JSON (`axum`) server wrapping the exact same `cairnkv-node`
     runtime, providing a **TiKV-inspired RawKV v0.1 API** (with API V2–style keyspace isolation
     reserved from day one for v0.2 Percolator MVCC transactions), a range-table-caching smart
     client, transparent 1-hop leader forwarding, and a `tikv-ctl`-grade operator CLI
     (`cairnkv-ctl`).

Cairnflow (BUSL-1.1) remains the flagship application built on CairnKV — mirroring the
**TiDB ↔ TiKV** relationship — dogfooding 100% of CairnKV's storage, split/merge, shared WAL,
leasing, GC, and verification layers with zero format break.

---

## 2. Motivation, Target Users, and Non-Goals

### 2.1 Motivation

SlateDB provides an excellent embedded LSM-tree over object storage, but is fundamentally a
**single-writer embedded database**. Teams building stateful systems on object storage repeatedly
hit the same distributed-systems wall:

- How to shard across nodes without operating Raft or an etcd/PD metadata cluster.
- How to avoid exploding S3 PUT costs when one node leads hundreds of ranges (solved by
  `nodewal` per-node shared WAL multiplexing).
- How to split and merge ranges online without copying data (solved by SlateDB projected clones
  and an intent/CAS protocol verified in Stateright).
- How to guarantee zombie leaders cannot corrupt state or serve stale reads, and that GC cannot
  lose customer data on ambiguous S3 responses (solved by CAS sessions, `writer_epoch`, read
  fences, ambiguous-PUT read-back resolution, typed `DeleteProof`, and a 7-day undoable trash).

Cairnflow already implements, tests, and formally verifies this entire distributed storage stack.
An audit of the repository shows that ~85% of the storage and cluster layers are already decoupled
from Cairnflow's durable-execution domain. Extracting this layer into **CairnKV (Apache-2.0)**
accomplishes two goals simultaneously:

1. **Broad developer utility:** Gives the Rust, SlateDB, and cloud-native communities a rigorous,
   formally verified distributed KV over S3 usable both embedded and as a standalone server.
2. **Clean engineering modularity & ecosystem halo:** Isolates Cairnflow's storage invariants into
   independently verifiable crates while establishing Cairnflow's engineering credibility on top of
   an open, auditable foundation.

### 2.2 Target Users (Serving Many Workloads)

| Persona | Mode | Primary Need | Key CairnKV Capabilities |
|---|---|---|---|
| **Rust systems & engine builders** (durable runtimes like Cairnflow, queues, schedulers, custom DBs) | Embedded (`RangeHost<H>`) | Sharded S3 state with custom in-process state machine, zero extra network hop | `!Send` `RangeWriter`, `Committed` ticket, `EngineLock<E>`, `KeyLayout`, custom `VerifyPlugin` / `TrashSubjectCodec` |
| **Rust backend & AI service developers** | Embedded (`CairnKv`) | Upgrade path past single-writer SlateDB without running a separate DB cluster | Ordered KV, auto-split, shared WAL, single-range CAS / conditional `Txn` / `WriteBatch`, zero-port single-node or S3-coordinated multi-node |
| **Polyglot cloud-native teams** (Go, TypeScript, Python) | Server (`cairnkv-server` + SDKs) | Zero-disk, low-idle-cost distributed KV over S3/R2/GCS (metadata, sessions, feature stores, agent memory) | TiKV-style RawKV gRPC + HTTP/JSON API, keyspaces, native TTL, smart client + LB forwarding, `cairnkv-ctl` |
| **Future SQL / transactional layers** (TiDB-style stateless query engines) | Server / Embedded (v0.2+) | Multi-range ACID transactions & ordered range scans | Arbitrary byte ranges `[start, end)`, forward/reverse scans, reserved `b'x'` TxnKV keyspace mode, Percolator 2PC roadmap |

### 2.3 Architectural Lessons Adopted from TiKV and TiDB

Reviewing TiKV (`components/{engine_traits,tikv_kv,api_version,keys,txn_types}`, `src/storage`,
`src/server/service/kv.rs`) and TiDB (`pkg/kv`, `pkg/store/driver`) informs four concrete design
choices:

1. **Strict layered decoupling:** Separate local storage engine traits (`RangeStore`), range
   cluster runtime (`cairnkv-node`), command/API encoding (`cairnkv` / RawKV / future TxnKV), and
   network transport (`cairnkv-server`).
2. **API V2 Keyspaces from day one** (learned from TiKV's V1 → V2 migration): Every user key in
   standalone CairnKV carries a 4-byte prefix `[mode: 1B] || [keyspace_id: 3B BE] || user_key`:
   - `b'r'` (`0x72`): RawKV user keys (v0.1).
   - `b'x'` (`0x78`): Transactional MVCC keys (reserved for v0.2 Percolator 2PC).
   - `0xFF`: **Reserved system namespace** (strictly above every user mode and outside every
     range's projection — Section 5.1 & 6.1).
3. **Complete ordered-KV contract for upper engines (TiDB-grade):** Support arbitrary
   lexicographical `Bytes` ranges `[start_key, end_key)` in encoded key space, both **forward and
   reverse iterators** (`scan`, `reverse_scan`), `key_only` scans, bounded stateless cursor
   pagination, linearizable leader reads vs bounded-staleness follower reads, single-range atomic
   `WriteBatch` / `CompareAndSwap` / conditional `Txn`, native SlateDB TTL, and checksums.
4. **What CairnKV deliberately omits from TiKV:**
   - **No Raft, no local disks, no separate PD/etcd cluster:** S3 conditional PUT (`cluster.conf`,
     `sessions/`, `owners/`), SlateDB `writer_epoch`, and `nodewal` replace both Raft groups and
     PD metadata storage.
   - **No dynamic `dylib` coprocessor plugins:** Embedded Rust `RangeHost<H>` provides stronger
     safety (`!Send`, `Committed`, `Released`) with zero ABI fragility.

### 2.4 Non-Goals (for Initial Extraction & v0.1)

- Multi-range ACID transactions (Percolator MVCC 2PC + S3-leased TSO) — designed for via the
  reserved `b'x'` mode prefix, implemented in **v0.2** (Section 10).
- SQL query execution (DataFusion/query layer stays in Cairnflow).
- Breaking or migrating Cairnflow's `DATA_FORMAT = 10` bucket layout.
- Multi-cloud active-active replication across independent object stores.

---

## 3. Workspace and Crate Architecture

All CairnKV crates are licensed **Apache-2.0**. Extraction happens inside the existing workspace
first (keeping all Cairnflow tests green at every commit), then publishes to a standalone
`github.com/cairnflowdev/cairnkv` repository that Cairnflow consumes as a dependency (Section 9).

```text
                       ┌──────────────────────────────────────────┐
                       │         Applications & Clients           │
                       └───────────┬──────────────────┬───────────┘
                                   │                  │
            ┌──────────────────────▼───────┐  ┌───────▼────────────────────────┐
            │  Embedded Mode (in-process)  │  │  Server Mode (TiKV-style)      │
            │  • cairnkv::CairnKv (RawKV)  │  │  • cairnkv-server (gRPC+HTTP)  │
            │  • RangeHost<H> (Cairnflow,  │  │  • cairnkv-proto / -client     │
            │    custom Rust engines)      │  │  • cairnkv-ctl (operator CLI)  │
            └──────────────┬───────────────┘  └───────────────┬────────────────┘
                           └────────────────┬─────────────────┘
                                            ▼
  ┌────────────────────────────────────────────────────────────────────────────┐
  │  cairnkv-node  (Shared Cluster Runtime — Embedded & Server, no axum/tonic) │
  │  RangeSpawner · RangeHost<H> · RangeThreadPool · EngineLock<E>/Lease<E> ·  │
  │  Split/Merge exec · AutoSplit · Balancer · Retired-DB GC & OrphanRetirer · │
  │  Lineage · Scrubber · Control/Heartbeat · FollowerPool · L0Throttle        │
  └─────────────────────────────────────────┬──────────────────────────────────┘
                                            ▼
  ┌────────────────────────────────────────────────────────────────────────────┐
  │  cairnkv-storage  (Single-Writer Storage Core on SlateDB)                  │
  │  RangeWriter<S> (!Clone/!Send) · Committed · RangeReader · NodeWal ·       │
  │  CAS Session/Owner/ReadFence · RangeTable · KeyLayout · FormatPolicy ·     │
  │  MigrationRunner · DeleteProof + Trash · DiskCache · Testkit + Failpoints  │
  └──────────────────────┬──────────────────────────────────┬──────────────────┘
                         ▼                                  ▼
         ┌──────────────────────────────┐    ┌────────────────────────────────┐
         │  cairnkv-split  (0-dep core) │    │  cairnkv-model  (Stateright)   │
         │  Pure Split/Merge state      │    │  M1 Lease/Session/Table        │
         │  machine + `mutations`       │    │  M2 Split/Merge/GC/Fork        │
         └──────────────────────────────┘    │  M3 Shared WAL & Follower      │
                         │                   └────────────────────────────────┘
                         ▼
         ┌────────────────────────────────────────────────────────────────────┐
         │  vendor/slatedb (Apache-2.0) + object_store (S3 / GCS / local)     │
         └────────────────────────────────────────────────────────────────────┘
```

### 3.1 Crate Inventory

| Crate | License | Role | Extracted From |
|---|---|---|---|
| `cairnkv-split` | Apache-2.0 | Zero-dependency, `#![forbid(unsafe_code)]` pure split/merge state machine (`Op`, `Phase`, `View`, `Event`, `Plan`, `step`, `Bugs`). Already 100% key-type agnostic (`Range = u32`). | `crates/cairn-split` (verbatim) |
| `cairnkv-model` | Apache-2.0 | Stateright protocol models **M1** (lease/session/table), **M2** (split/merge/GC/fork), **M3** (shared WAL) and their bug-mutation regression matrices. | `crates/cairn-model` (`m1.rs`, `m2.rs`, `m3.rs`; `m4.rs` stays in Cairnflow) |
| `cairnkv-storage` | Apache-2.0 | Core single-writer SlateDB storage, `nodewal`, CAS `session`/`owner`/`cluster`, `RangeTable`, `DeleteProof`, `Trash`, `DiskCache`, `MigrationRunner`, `split_forward` recovery helpers, `testkit` (`FaultyStore`, `RangeModel`, S3 latency profiles), `failpoints`. | Pure + decoupled core of `crates/cairn-store` |
| `cairnkv-node` | Apache-2.0 | Transport-agnostic cluster runtime (zero `axum`/`tonic` dependencies): `RangeSpawner`, `RangeHost<H>`, `RangeThreadPool`, `EngineLock<E>`/`Lease<E>`, `split/`, `autosplit`, `balance`, `gc`, `lineage`, `scrub`, `control`, `follower`, `l0`, `clock_rate`, `owner_notice`, `routing`, `windows`, `slow`, `store_check`, `PeerRpc`. | Storage-generic subsystems of `crates/cairn-server` |
| `cairnkv` | Apache-2.0 | Ergonomic embedded facade crate: high-level `CairnKv` ordered KV API (API V2 keyspaces, RawKV ops, native TTL, cross-range scan, single-range `WriteBatch`/`CAS`/`Txn`, `open_local`/`in_memory`/`close`) plus re-export of `RangeHost` for low-level embedders. Optional `peer-http` feature enables multi-node peer RPC. | New (thin layer over `cairnkv-node`) |
| `cairnkv-proto` & `cairnkv-client` | Apache-2.0 | Thin Protobuf/gRPC schema crate (`cairnkv.rawkv.v1`, `cairnkv.cluster.v1`) and smart Rust client with cached range table, leader routing, backoff/retry on `NotLeader`/`WrongRange`. | New |
| `cairnkv-server` & `cairnkv-ctl` | Apache-2.0 | Standalone stateless KV server binary (gRPC + HTTP/JSON + 1-hop forwarding) and operator CLI (`verify` 9 core checks, `ranges`, `table restore`, `trash`, `backup`/`restore`, `fork`, `gc`, `barrier`, `wal`, `bench`). Note: `cairnkv-ctl` depends only on `cairnkv-storage` and `cairnkv-split` (not `cairnkv-node`). | New thin server + core `ctl` extracted from `crates/cairn-server/src/ctl*` |

### 3.2 What Remains in Cairnflow (`BUSL-1.1`)

- **`crates/cairn-store`:** Thin domain adapter wrapping `cairnkv-storage`: `keyspace.rs` (3-region `Hot`/`Derived`/`Bulk`, 36 `Table` + 18 `Index` codes), `PartitionWriter` (`Mutations`, `Floors`, `SendTicket`, `Rider`, `ScanCounts`, `ensure_derived`/`rebuild_derived`), `PartitionReader` domain queries, `ThreeZoneKeyLayout`, `DATA_FORMAT = 10` `FormatPolicy` + `MIGRATIONS` registry, Cairnflow `CustomDeleteProof`/`TrashSubjectCodec` domain subjects, `scope.rs`, `rules.rs`, `deployments.rs`, `archive.rs`, `artifact*.rs`, `audit.rs`, `query_index.rs`, `queue_chunk.rs`, `tenant_purge.rs`, `units.rs`, `value.rs`.
- **`crates/cairn-model`:** `m4.rs` (invocation lifecycle model over `cairn-lifecycle`).
- **`crates/cairn-engine`, `cairn-lifecycle`, `cairn-protocol`, `cairn-runtime`, `cairn-query`, `cairn-schedule`, `cairn-ui`:** Unchanged.
- **`crates/cairn-server`:** Implements `cairnkv_node::RangeHost` to host `cairn_engine::Engine`, registers Cairnflow's 10 domain `VerifyPlugin` checks in `cairn-ctl` and `scrub`, and keeps all workflow/agent runtime, SDK turns, flow control, ingress/forwarding, auth, tenants, streams, queues, schedules, artifacts, segmented values, query, and console code.

---

## 4. Exact Module Extraction Map

Based on a line-by-line audit of `crates/cairn-store/src` and `crates/cairn-server/src`:

### 4.1 `crates/cairn-store/src` → `cairnkv-storage`

**Moves with minimal/zero domain coupling** (header prefixes parameterized via `FormatPolicy::headers()`, Section 5.3):
`backup.rs`, `cas.rs`, `clock.rs` (plus pure `utc_date` moved from `archive.rs`), `cluster_history.rs`,
`config/gate.rs`, `config/location.rs`, `disk_cache.rs`, `entropy.rs`, `failstop.rs`,
`gc_barrier.rs`, `gc_swept.rs`, `health.rs`, `inspect.rs`, `io_source.rs`, `ledger.rs`, `local.rs`,
`metered.rs`, `nodewal/{acquire,admin,format,gc,init,inspect,log,mod,stats,stripe,sweep,tailer,wals}.rs`,
`ops_report.rs`, `owner.rs`, `pace.rs`, `probe.rs`, `session/*` (all 12 files, with `knows: u32`
passed via `SessionConfig` instead of `migrate::KNOWS`), `store_clock.rs`, `store_probe.rs`,
`testkit/{failpoints,latency,profile,range_model,slowdown}.rs`, `writer/store.rs` (moving pure
`small_scan`/`bulk_scan` `ScanOptions` helpers from `writer/read.rs` and extending `RangeStore` +
`RangeModel` for `reverse_scan`, `(Bound<Bytes>, Bound<Bytes>)`, and per-put `ttl`),
`writer/validity.rs`, `writer_clock.rs`.

**Moves to `cairnkv-storage` after decoupling specific seams (Section 5):**

| File | Exact Coupling Points to Decouple | Decoupling Mechanism |
|---|---|---|
| `ids.rs` | `InvocationId`/`ID_LEN` mixed with `PartitionId(u32)` | Move `RangeId`/`PartitionId` to `cairnkv-storage`; keep `InvocationId` helpers in `cairn-store`. |
| `partition_table.rs` | `PartitionKey(u64)`, `u64` arithmetic, `partition_key_for_*` target hashers | Move `RangeTable` to `cairnkv-storage` with `RangeSpan::{Bytes, U64}` methods; keep target hashers in `cairn-store`. Note: `RangeEntry`/`RangeIntent` become `!Copy` (mechanical `.clone()` across `split/*` and `actor/serve.rs`). |
| `cluster.rs` | `partition_of_*`, ID builders, hardcoded `"cairnflow-cluster/3"` | Move `ClusterConfig` to `cairnkv-storage` (driven by `FormatPolicy`); keep ID builders in `cairn-store`. |
| `nodewal/flush.rs` | `keyspace::seal_barrier()` (L169) | Store `seal_barrier_key: Bytes` on `NodeWalConfig` from `KeyLayout`. |
| `config/{mod,open,range_db,sizing,tuning}.rs` | `seal_barrier()`, `owned_ranges()`, `Region::of_key()`, `HOT_AND_DERIVED_*`, `CairnPrefixExtractor`, free-fn `format::ensure`, finite `[lo, hi)` slice in `projected_l0_views`/`view_meets` | Inject `KeyLayout`, `FormatPolicy`, `FilterPolicy`, and `BlockCachePolicy` into `ObjectStores`; generalize `projected_l0_views`/`view_meets` to `(Bound<Bytes>, Bound<Bytes>)`; add SST index-block key sampler for `ByteRangeLayout`. |
| `format.rs` | Free functions `format::ensure`, `OBJECT_POLICIES`, `unlisted_object`; hardcoded `DATA_FORMAT = 10` & `"cairnflow-format"` | Thread `FormatPolicy` through `ObjectStores`, `ClusterConfig`, and `Ctl`, composing `CORE_OBJECT_POLICIES` + consumer `extra_object_policies`. |
| `migrate.rs` & `quiet_lease.rs` | Hardcoded `MIGRATIONS`, `ClusterVersion` booleans, `&mut PartitionWriter`, `migrate::QUIET_LEASE` | Generic `MigrationRunner`, `ClusterVersion.gates: BTreeMap<String, bool>`, `RangeStep<W>`, configurable `quiet_lease_step: u32`. |
| `dbstats.rs` | Cairnflow `SeqSlot` + 12 `HOLDERS` names | Keep pure SlateDB `DbStats` in `cairnkv-storage`; wrap `SeqSlot`/`HOLDERS` in `cairn-store`. |
| `writer/mod.rs` | `Mutations`, `Floors`, `SendTicket`, `Rider`, `ScanCounts`, `query_counts`, `units`, `seal_barrier` | Split into `cairnkv_storage::RangeWriter<S>` (holding `seal_barrier_key` from `open`, with `commit_with_hook` and `seal_with(pre_seal_batch)`) wrapped by `cairn_store::PartitionWriter<S>`. |
| `reader.rs` & `range_read.rs` | Cairnflow table readers & `QueryCounts`/`ArtifactBytes` | Split into `RangeReader` (adding `reverse_scan`) + `RangeReadHandle`/`RangeSnapshot` wrapped by `cairn-store`. |
| `proof.rs` & `trash.rs` | 4 Cairnflow subjects (`Artifacts`, `TenantPrefix`, `Value`, `QueueChunk`) and their proofs; `in_place()` inferred from `kind` | Keep core `DeleteProof` (5 core subjects only) in `cairnkv-storage`; add separate type-safe `CustomDeleteProof` + `TrashSubjectCodec` with fail-safe `in_place = true` default for unknown `Subject::Custom` and `Vec<(String, String)>` field order (Section 5.4). |
| `error.rs`, `failpoint.rs`, `retry.rs`, `testkit.rs` | Domain error variants + `keyspace::check_key`/`MAX_KEY` (`error.rs:328-331`), domain failpoint names, retry op statics, `pending_retries` | Split into `cairnkv_storage::*` core + `cairn-store` domain extensions (`#[from]`). |

### 4.2 `crates/cairn-server/src` → `cairnkv-node` and `cairnkv-ctl`

**Moves to `cairnkv-node` (transport-agnostic — zero `axum`/`tonic`):**
- `split/*` (all 13 files — `split/forward.rs::{prepared, committed_table}` move down to `cairnkv-storage` so `cairnkv-ctl` has zero dependency on `cairnkv-node`; `RangeOps` uses `RangeHandle` + `PeerRpc`).
- `balance.rs` (`RangeHandle::resign()` + `ReadinessGate`).
- `gc.rs` & `lineage.rs` (zero `cairn_engine` imports; `lineage.rs` calls `RangeHandle::wake_compactor()` and reads `LoadBook`).
- `autosplit.rs` (generalize `turn_us`/`handler_us` → `work_us`/`capacity_slots`, add `Bytes` split-key selection via SST index-block sampler).
- `control.rs` (opaque optional `ControlMetadata` piggyback, configurable `quiet_lease_step: u32` replacing hardcoded `migrate::QUIET_LEASE` at L528, `PeerRpc`).
- `clock_rate.rs`, `owner_notice.rs`, `routing.rs`, `windows.rs`, `range_stats.rs`, `partitions.rs`, `l0.rs`, `store_check.rs`, `store_profile.rs`, `netfilter.rs`.
- `slow.rs` (replace `engine_pool::NodeTurns` at L37/L256 with a generic `BusyProbe` trait).
- `engine_pool.rs` → extract pure **`RangeThreadPool`** (dedicated single-threaded range worker pool) into `cairnkv-node`; keep Cairnflow's `TurnBudget`, `TenantBook`, `HandlerStats`, `StreamBook`, `QueryRanges`, `invoker::Clients` in `cairn-server`.
- `lease.rs` → extract generic **`EngineLock<E>` / `Lease<E>` / `Released` / `IoSet`** into `cairnkv-node`, replacing `dbstats::HOLDERS` lookup in `Precedence::class()` (L267–299) with a generic `TaskClass` enum (`Foreground`, `Background`, `Maintenance`) in `task_local!`. Keep `Locks` (`InvocationId`) and `Scheduler` in `cairn-server`.
- `follower.rs` → extract **`FollowerPool`** (lazy `DbReader` pool, `NodeTailers`, `StallDetector`, plus `ClusterConfig` retired-range check & eviction — Section 6.3) into `cairnkv-node`; keep Cairnflow status/journal projections in `cairn-server`.
- `scrub.rs` → extract runner + 2-round persistence into `cairnkv-node`, replacing static `[AtomicU64; CHECKS.len()]` (`scrub.rs:49,105`) with a dynamic findings registry populated by `VerifyPlugin`.
- `node/spawner.rs` & `actor/leadership.rs` → extract **`RangeSpawner`** & **`leadership_loop`** into `cairnkv-node`, driving `RangeHost<H>` through all lifecycle states (Section 5.5).
- `memory_budget.rs` → extract RAM detection + KV-tier cache/memtable budget into `cairnkv-node`; keep Cairnflow's 7-way runtime partition in `cairn-server`.
- **`ingress/forward.rs` stays OUT of `cairnkv-node`:** HTTP/axum forwarding stays in `cairn-server` (for Cairnflow) and `cairnkv-server` (for standalone CairnKV), while multi-node `cairnkv` embedded forwarding uses `PeerRpc` directly.

**Moves to `cairnkv-ctl` (depending only on `cairnkv-storage` + `cairnkv-split`):**
- Split core `verify` (9 storage/cluster checks: `table`, `db`, `external_db`, `orphan_db`,
  `stuck_intent`, `orphan_checkpoint`, `unheld_wal_log`, `retired_unreferenced`, `sst_missing`)
  and core `Ctl` commands (`status`, `table`, `owner`, `intent clear`, `gc`, `barrier`, `trash`,
  `fork`, `wal`, `cluster quiet-lease`) out of the 4,558-line `crates/cairn-server/src/ctl.rs`,
  alongside `ctl/table_restore.rs` (SM-23), core `ctl/backup.rs` (with `BackupPolicy`), and
  `ctl/report.rs`.
- Cairnflow's `cairn-ctl` composes `cairnkv-ctl` and registers its 10 domain `verify` checks and
  domain admin subcommands.

---

## 5. Core Decoupling Seams (Detailed Design)

### 5.1 Seam 1: `RangeSpan`, `RangeTable`, and `KeyLayout`

`cairnkv-split` already operates solely on opaque `Range = u32` IDs — it never inspects keys or
boundaries.

CairnKV represents range boundaries via `RangeSpan`, encapsulating **all** boundary arithmetic
(`contains`, `can_split_at`, `split_at`, `is_adjacent_to`, `merge_with`) so callers never perform
raw `at - 1` or `end.checked_add(1)` math:

```rust
/// Keyspace geometry for a cluster. `RangeTable` always operates in encoded SlateDB key space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangeSpan {
    /// Standalone CairnKV default (TiKV-style): half-open lexicographical byte interval
    /// `[start, end)` in encoded key space, where `start < b"\xFF"` and `end` is either
    /// `Some(b)` (`start < b <= b"\xFF"`) or `None` (representing the upper bound `b"\xFF"`).
    Bytes { start: Bytes, end: Option<Bytes> },
    /// Cairnflow format-10 compatibility: inclusive u64 partition-key interval `[start, end]`.
    U64 { start: u64, end: u64 },
}
```

- **Standalone CairnKV (`cairnkv-cluster/1`):**
  - Range boundaries are encoded SlateDB keys (`[mode: 1B][keyspace_id: 3B][user_key]`),
    serialized in `cluster.conf` as `range=<start_hex>..<end_hex|inf>:<id>:<gen>[:splitting(at=<hex>,...)]`.
  - Initial single range covers `""..inf` (projected onto `[b"", b"\xFF")`).
  - **System keys live strictly at `0xFF`** (`seal_barrier = b"\xFF\xFE"`). Because
    `ByteRangeLayout::projection_ranges(span)` **always clamps** `[start, end)` to
    `[start, min(end, b"\xFF"))`, every range projects to **exactly one contiguous byte span**
    strictly below `0xFF`. Consequently:
    1. `seal_barrier` tombstones are **never** inherited across split/merge clones.
    2. `union_ranges` during merge never sees overlapping `seal_barrier` keys from two sources.
    3. `b"\xFF\xFE"` never intersects user key modes `b'r'` (`0x72`) or reserved `b'x'` (`0x78`).
    4. `projected_l0_views` / `view_meets` (generalized to `(Bound<Bytes>, Bound<Bytes>)`) never
       fan out a single SST into 2 views.
  - **Byte-key split sampling & key-length bound:**
    - Unlike `U64` (which can compute numeric midpoints `(lo + hi) / 2`), `ByteRangeLayout` uses
      an **SST index-block key sampler** (modeled on TiKV's `split_check`) that samples block
      boundary keys across the range's SST views (ignoring `>= 0xFF` system keys) to pick an
      approximate byte-size median split point — even when a range consists of a single large SST
      or overlapping L0 SSTs sharing a small `first_entry`.
    - Candidate split keys are shortened via **shortest-separator truncation** between adjacent
      sampled keys and capped at **`MAX_SPLIT_KEY_BYTES = 256`**. Keys longer than 256 bytes that
      cannot be separated within 256 bytes are skipped as split boundaries (keeping `cluster.conf`
      and `WrongRange` routing payloads compact).
  - **Split-group / Co-location boundaries (`SplitGroupRule`):**
    - To make single-range atomic `WriteBatch` and conditional `Txn` reliable under automatic
      splitting in v0.1 (without waiting for v0.2 multi-range 2PC), each keyspace may declare an
      optional `SplitGroupRule`:
      - `None` (default): split freely at any sampled separator key.
      - `FixedPrefix(usize)`: never split between two user keys sharing the same first `n` bytes
        (e.g., an 8-byte tenant or entity ID prefix).
      - `Delimiter(u8)`: never split between two user keys sharing the same leading segment up to
        and including the first `delim` byte (e.g., `b':'` keeps `acct:42:*` co-located in one
        range).
      - `KeyspaceBoundary`: prefer splitting on 4-byte `[mode][keyspace_id]` boundaries.
    - The SST index-block sampler aligns candidate split keys to the nearest valid group boundary.
      If a single co-location group spans the entire range, the sampler reports `HotGroup`
      (analogous to Cairnflow's `HotOwner`) instead of splitting mid-group and breaking locality.
      Manual `cairnkv-ctl ranges split --at <key>` validates against the active rule unless
      `--force` is explicitly passed.
- **Cairnflow (`cairnflow-cluster/3`):**
  - Continues writing byte-identical `<hex16>-<hex16>` inclusive `u64` spans using
    `RangeSpan::U64`, preserving `DATA_FORMAT = 10` and `format_10_fixture_still_opens` with zero
    migration.

```rust
pub trait KeyLayout: Send + Sync + 'static {
    /// Contiguous SlateDB key ranges owned by `span` (passed to `CloneSourceSpec::projection_ranges`
    /// and `projected_l0_views`).
    /// - CairnKV (`ByteRangeLayout`): 1 span `[start, min(end, b"\xFF"))`.
    /// - Cairnflow (`ThreeZoneLayout`): 2 spans `[0x00||start, 0x00||end+1)` and
    ///   `[0x02||start, 0x02||end+1)` (excluding `0x01` derived indexes).
    fn projection_ranges(&self, span: &RangeSpan) -> Vec<(Bound<Bytes>, Bound<Bytes>)>;

    /// Reserved sentinel key deleted on WAL seal barriers (must lie strictly outside every
    /// range's `projection_ranges`).
    /// - CairnKV: `b"\xFF\xFE"`.
    /// - Cairnflow: `b"\x01\xFE"`.
    fn seal_barrier_key(&self) -> Bytes;

    /// Extract a sortable split-point sample key from a raw SST key, or `None` to skip
    /// (derived indexes in Cairnflow; `>= 0xFF` system keys in CairnKV).
    fn split_sample_key(&self, raw_key: &[u8]) -> Option<SplitKey>;

    /// Optional bloom-filter prefix extractors, block-cache policy, and L0 warm targets.
    fn filter_policies(&self) -> Vec<Arc<dyn FilterPolicy>> { Vec::new() }
    fn block_cache_policy(&self) -> Option<BlockCachePolicy> { None }
    fn warm_l0_targets(&self) -> Vec<CacheTarget> { Vec::new() }
}
```

### 5.2 Seam 2: `RangeWriter<S>`, `RangeStore`, and `RangeReader`

- **`RangeStore` (`writer/store.rs`) and `RangeModel` (`testkit/range_model.rs`):**
  - Extend `Batch` with per-put `ttl: Option<slatedb::config::Ttl>` (native SlateDB `PutOptions`).
  - Extend `scan` to accept `(Bound<Bytes>, Bound<Bytes>)` plus `ScanDirection::{Forward, Reverse}`
    (backed by SlateDB's existing `IterationOrder::Descending`), with full contract test parity
    between `Db` and `RangeModel`.
- **`RangeWriter<S: RangeStore = Db>`** (`!Clone`, `!Send` via `PhantomData<*const ()>`):
  - Stores `seal_barrier_key: Bytes` once at `open(...)` from `KeyLayout` (used consistently by
    `flush_through`, `flush_memtable_fresh`, `send_barrier`, and `seal`).
  - Opened only with a valid `LeadershipGrant` (INV-4).
  - `commit(&mut self, batch: Batch) -> Result<Pending>` and `commit_with_hook` (so Cairnflow
    attaches `Rider` / `UnitMeter` / `SendTicket` on the exact submitted sequence number).
  - `durability(&self) -> Durability` (`Ready(Committed)` | `Wait(Pending)`) + `paused(&self) -> bool`
    (matching existing `writer/mod.rs` semantics, enforcing INV-5 at compile time).
  - `read_fence(&self) -> Result<()>` (batched conditional GET on node session, LS-5).
  - `get`, `scan`, `reverse_scan` (bounded cursor/limit), `scan_unbounded` (suffixed for lint
    Check 11).
  - `flush_memtable`, `flush_memtable_fresh`, `wake_compactor`, `health() -> WriterHealth`.
  - **`seal_with(self, pre_seal_batch: impl FnOnce(&mut Batch)) -> Result<u64>`**: builds a single
    atomic batch containing `delete(seal_barrier_key)` plus any consumer pre-seal writes
    (Cairnflow's `Floors` FL-18 + `StreamRider` AP-15 — zero extra S3 PUT), flushes WAL + memtable,
    closes the DB, and returns `sealed_epoch`.
  - `abandon(self)` (dirty step-down).
- **`RangeReader`** (and `RangeReadHandle` / `RangeSnapshot`):
  - Wraps SlateDB `DbReader` + optional `SharedWalReader` (`nodewal` follower tailer).
  - Exposes `get`, `get_meta` (including native `expire_ts`), `scan`, `reverse_scan`, `scan_fold`,
    `freshness()`, `unexposed_tail_age()`, `StallDetector`, `close()`.
- **Cairnflow's `PartitionWriter<S>`** holds `inner: RangeWriter<S>` plus Cairnflow's `Floors`,
  `SendTicket`, `Rider`, `ScanCounts`, `status_hook`, `query_counts`, `artifact_bytes`, and
  `units`.

### 5.3 Seam 3: `FormatPolicy` and `MigrationRunner`

- `FormatPolicy` is threaded through `ObjectStores`, `ClusterConfig`, `Session`, `NodeWal`,
  `Trash`, and `Ctl` (eliminating global free-function hardcoding of `format::ensure` and
  `OBJECT_POLICIES`):
  - `format_header`: `"cairnkv-format"` (v1) vs `"cairnflow-format"` (v10).
  - `object_header_prefix`: `"cairnkv"` vs `"cairnflow"`, parameterizing all 12+ cluster object
    headers (`cluster`, `cluster-id`, `ledger/op`, `gc-barrier`, `gc-swept`, `owner`, `session`,
    `health`, `trash`, `ops-report`, `store-probe`, `quiet-lease`, `backup`, probe prefixes).
    Cairnflow passes `"cairnflow"` so every existing object header stays byte-identical.
  - Composes `CORE_OBJECT_POLICIES` with consumer `extra_object_policies`.
- `ClusterVersion` stores gate flags in `BTreeMap<String, bool>` (preserving `<name>=on` wire
  format); `SessionConfig` takes `knows: u32` and `ControlConfig` / `QuietLease` take
  `quiet_lease_step: Option<u32>`.
- `MigrationRunner` accepts a consumer `&[Migration]` slice and runs `Run::Cluster`,
  `Run::RangeDb`, `Run::Range`, and `Run::Gate`.

### 5.4 Seam 4: Type-Safe Extensible `DeleteProof` and Fail-Safe `Trash`

- **Core `DeleteProof` stays sealed:** The 5 core storage subjects (`RangeDb`, `Owner`, `WalLog`,
  `Op`, `TableHistory`) can **only** be proven by `cairnkv-storage`'s built-in durable-read proof
  builders (`retired_db`, `abandoned_child_db`, `abandoned_child_owner`, `settled_op`, `dead_log`,
  `rotated_log`, `stale_table_history`). Public Apache-2.0 consumers can never forge a core
  `DeleteProof`.
- **Separate `CustomDeleteProof` for application objects:** Application-owned external prefixes
  (Cairnflow's `Artifacts`, `TenantPrefix`, `Value`, `QueueChunk`) use a distinct
  `CustomDeleteProof` that can **only** hold `trash::Subject::Custom { kind, fields, in_place }`
  and is restricted by source lint Check 4 to consumer `proof.rs` modules.
- **Fail-safe `Trash` decoding (`Rule 5`):**
  - `Subject::Custom` stores `fields: Vec<(String, String)>` (not `BTreeMap`) to preserve exact
    field order for byte-identical `cairnflow-trash/1` entries.
  - `Trash` accepts an optional `TrashSubjectCodec` to classify known custom kinds. If
    `decode_entry` encounters an unknown custom `kind` without a matching codec, it **MUST default
    to `in_place = true`** so the general trash purge loop skips it rather than ever deleting a
    held-in-place customer object.

### 5.5 Seam 5: `RangeHost<H>`, `RangeHandle`, `EngineLock<E>`, and `PeerRpc` (`cairnkv-node`)

`cairnkv-node` owns `RangeSpawner`, `RangeThreadPool`, `leadership_loop`, `Balancer`, `RangeOps`
(split/merge), `AutoSplit`, `Gc`, `Lineage`, `Scrub`, `Control`, `FollowerPool`, `ClockRate`, and
`SlowNode`. To match Cairnflow's exact lifecycle invariants (N3 fail-fast rejection, atomic
pre-seal batch, `sst_lz4` pre-open gate, `seal_failed_open` crash safety, fallible `Lease`
extraction, FL-31 readiness), `RangeHost` exposes the complete lifecycle:

```rust
/// Application state machine hosted on each range led by this node.
/// Runs on the range's dedicated single-threaded runtime (INV-4).
pub trait RangeHost: Send + Sync + 'static {
    /// Application command routed to this range (e.g., Cairnflow `Command`, or RawKV `KvOp`).
    type Command: Send + 'static;
    /// Per-term `!Send` state owned exclusively by one range leader.
    type Term: 'static;

    /// Called BEFORE `Db::open` so consumer gates in `ClusterVersion` (e.g., `sst_lz4_on`)
    /// configure SlateDB options cleanly.
    fn db_options(&self, cv: &ClusterVersion) -> RangeDbOptions {
        RangeDbOptions::default()
    }

    /// Immediate fail-fast rejection (N3) invoked by `cairnkv-node`'s `leadership_loop` whenever
    /// an application command arrives while NOT serving (not leader, opening, stepping down, or
    /// quiesced).
    fn reject_command(&self, cmd: Self::Command, reason: RejectReason);

    /// Called after `cairnkv-node` claims the range, resolves any split/merge intent
    /// (`cairnkv-split`), runs `Run::RangeDb` migrations, adopts the shared WAL, and opens
    /// `RangeWriter<Db>`.
    ///
    /// `cairnkv-node` retains a handle to `opened_db` and `keeper` across this call:
    /// - On `Err`: `cairnkv-node` runs `seal_failed_open` + `keeper.writer_sealed()` so a
    ///   deterministic open failure never forces a dirty handover or node fail-stop.
    /// - On `Ok`: `cairnkv-node` records `keeper.set_data(report.migrated_data_version)` and
    ///   publishes `WriterHealth` / `RangeLoad::lead` before entering `serve`.
    fn on_open(&self, ctx: OpenContext) -> LocalBoxFuture<'_, Result<(Self::Term, OpenReport)>>;

    /// Drives the range, consuming application commands from `cmds` while respecting `control`
    /// (`FlushMemtable`, `Quiesce { grace, hold }`, `Resign`, `Retire`, `Shutdown`,
    /// `StoreFenced`, `LeaseLost`), and signaling `ready` once post-open recovery completes
    /// (FL-31).
    fn serve(
        &self,
        term: &mut Self::Term,
        cmds: &mut mpsc::Receiver<Self::Command>,
        control: &mut TermControl,
    ) -> LocalBoxFuture<'_, TermExit>;

    /// Clean drain before split/merge quiesce or graceful step-down. Consumer drains in-flight
    /// work, unregisters read snapshots, and returns `Some((writer, pre_seal_fn))` so
    /// `cairnkv-node` runs `writer.seal_with(pre_seal_fn)` atomically and records
    /// `sealed_writer_epoch`. Returns `None` if a cancelled task still holds a `Lease`, causing
    /// `cairnkv-node` to fall back to `keeper.note_dirty_yield()` + `keeper.release()` safely.
    fn on_quiesce(
        &self,
        term: Self::Term,
        grace: Duration,
    ) -> LocalBoxFuture<'_, (Option<(RangeWriter<Db>, PreSealFn)>, DrainReport)>;

    /// Dirty step-down on fence/store error; returns `Option<RangeWriter<Db>>` for `abandon()`
    /// + WAL stripe rotation (or `None` → dirty yield).
    fn on_abandon(&self, term: Self::Term) -> LocalBoxFuture<'_, Option<RangeWriter<Db>>>;
}
```

Complete **`RangeHandle`** (Send + Clone, held in `Partitions` for `split`, `balance`, `gc`,
`lineage`, `clock_rate`, `slow`, `spawner`):
- `flush_memtable() -> Result<()>` (executable while serving — `split/ops.rs`, `split/merge.rs`)
- `quiesce_held(grace: Duration, hold: QuiesceHold) -> Result<u64>` (returns `sealed_writer_epoch`)
- `sealed_writer_epoch() -> Option<u64>`
- `wake_compactor() -> Result<()>` (used by `lineage.rs`)
- `is_leader() -> bool` & `is_ready() -> bool` (used by `wait_led_here`, FL-31)
- `writer_health() -> Option<WriterHealth>` (feeds `L0Gauge` & `LoadBook`)
- `resign() -> Result<()>`, `retire() -> Result<()>`, `mark_retiring()`, `is_dead()`, `is_retiring()`

Supporting seams in `cairnkv-node`:
- **`EngineLock<E>` / `Lease<E>` / `Released` / `IoSet`**: generic over any `!Send` `E`, using
  `TaskClass::{Foreground, Background, Maintenance}` in `task_local!` (no `dbstats::HOLDERS`).
- **`PeerRpc`**: transport-agnostic signed node-to-node RPC trait (`/internal/heartbeat`,
  `/internal/session/changed`, `/internal/owner/changed`, `/internal/ranges/{id}/resign`,
  `/internal/ranges/{id}/coordinator`, plus optional `forward_kv` for multi-node embedded).
  Implemented over HTTP/HMAC in production, `LocalNet` in deterministic simulation, and as a no-op
  in single-node embedded mode.
- **`ReadinessGate`**, **`ControlMetadata`**, and **`BusyProbe`**: lightweight hooks for
  `Balancer` admission, heartbeat metadata piggybacking (`RegistryGen`), and `slow.rs` busy checks.

### 5.6 Seam 6: `VerifyPlugin` and `BackupPolicy` (`cairnkv-ctl` / `scrub`)

- `VerifyPlugin` exposes `check_names() -> &[&'static str]`, `on_range_reader(&RangeReader, RangeId)`,
  and `on_bucket_scan(&ObjectStores, &VerifyOptions)` so `cairnkv-ctl verify` and `scrub` run the
  9 core storage checks natively and record findings in a dynamic registry alongside Cairnflow's
  10 domain checks.
- `BackupPolicy` supplies extra cluster/tenant prefixes and skip rules for `backup`/`restore`/`fork`.

---

## 6. CairnKV Keyspace Encoding, Limits, and APIs

### 6.1 Keyspace Prefix Layout (TiKV API V2–Inspired) & Native TTL

Standalone CairnKV (`ByteRangeLayout`) encodes every user key stored in SlateDB as:

```text
┌──────────┬───────────────────────┬──────────────────────────┐
│ mode: 1B │ keyspace_id: 3B (BE)  │ user_key: variable bytes │
└──────────┴───────────────────────┴──────────────────────────┘
```

- `mode = b'r'` (`0x72`): **RawKV** (v0.1). Default keyspace is `KeyspaceId(0)` (`0x00_00_00`).
  `KeyspaceId::try_new(u32)` rejects values `> 0x00FF_FFFF` (strict 24-bit validation).
- `mode = b'x'` (`0x78`): **TxnKV / MVCC** (reserved for v0.2 Percolator 2PC).
- `0xFF`: **Reserved system prefix** (`seal_barrier = b"\xFF\xFE"`), strictly outside every
  range's `[start, min(end, b"\xFF"))` projection (Section 5.1).
- **Native SlateDB TTL (zero value-footer overhead):**
  - Per-key TTL (`ttl_ms`) maps directly to SlateDB's native `PutOptions { ttl: Ttl::ExpireAfterMillis(..) }`
    backed by `FloorClock` (`writer_clock.rs`) for monotonic clocks across failovers.
  - Expired keys are filtered automatically by `Db` / `DbReader` and reclaimed automatically during
    SlateDB compaction (`retention_iterator.rs`) with zero S3 leak and zero per-value encoding
    overhead when `NoExpiry`.
  - `GetKeyTtl` reads `expire_ts` directly from SlateDB row metadata.
- **Explicit size limits** (aligned across SlateDB, `nodewal`, gRPC default 4 MiB, and 1-hop
  forwarding):
  - `MAX_KEY_BYTES = 64 KiB` (user key; split-key separator capped at `MAX_SPLIT_KEY_BYTES = 256 B`).
  - `MAX_VALUE_BYTES = 1 MiB` default (configurable up to 2 MiB; larger blobs belong in an
    external object layer like Cairnflow's segmented values).
  - `MAX_BATCH_BYTES = 2 MiB` (aligned with 1-hop forwarding body cap).

### 6.2 Embedded Mode API (`cairnkv` crate)

```rust
use cairnkv::{
    CairnKv, Compare, Config, KeyspaceId, ReadConsistency, ScanOptions, SplitGroupRule, TxnOp,
    WriteBatch,
};

// 1. Lifecycle: S3/multi-node, single-node local dir, or in-memory (tests)
let kv = CairnKv::open(
    Config::s3("s3://my-bucket/cairnkv")
        .with_node_id("node-1")
        .with_peer_addr("10.0.0.1:7380")   // optional (feature `peer-http`): multi-node RPC
        .with_disk_cache("/var/cache/cairnkv", 4 * GiB)
        .with_auto_split(true)
        .with_split_group(KeyspaceId::DEFAULT, SplitGroupRule::Delimiter(b':')), // keep `acct:42:*` together
).await?;
// Also: CairnKv::open_local("./data").await?  and  CairnKv::in_memory().await?

// 2. Point & batch ops (INV-5: acked only after durable WAL PUT)
kv.put(b"user:001", b"alice").await?;
kv.put_with_ttl(b"sess:abc", b"tok", Duration::from_secs(3600)).await?;
let val: Option<Bytes> = kv.get(b"user:001").await?;                 // leader read fenced (LS-5)
let stale = kv.get_with(b"user:001", ReadConsistency::FollowerBoundedStale).await?;
kv.delete(b"user:001").await?;

// 3. Ordered forward & reverse scans (per-range consistent, stateless key cursor)
let page = kv.scan(b"user:"..b"user;", ScanOptions::default().limit(100)).await?;
let rev  = kv.reverse_scan(b"user:"..b"user;", ScanOptions::default().limit(50).key_only(true)).await?;

// 4. Single-range linearizable atomics (explicit CrossRangeError if keys span ranges)
let mut batch = WriteBatch::new();
batch.put(b"acct:42:bal", b"100");
batch.put(b"acct:42:seq", b"7");
kv.write_batch(batch).await?;

let cas = kv.compare_and_swap(b"lock:job-1", None, Some(b"owner-a")).await?;

// etcd-style single-range conditional Txn (ideal for queues, leases, metadata)
let res = kv.txn(
    vec![Compare::equal(b"acct:42:seq", b"7")],
    vec![TxnOp::put(b"acct:42:bal", b"80"), TxnOp::put(b"acct:42:seq", b"8")],
    vec![TxnOp::get(b"acct:42:seq")],
).await?;

// 5. Keyspace isolation (24-bit validated)
let ns = kv.keyspace(KeyspaceId::try_new(1)?);
ns.put(b"k", b"v").await?;

// 6. Clean shutdown: seals shared WAL & closes session so restarts need no TTL wait / dirty replay
kv.close().await?;
```

### 6.3 Correctness Semantics of RawKV Operations

1. **Linearizable reads, `CompareAndSwap`, and single-range `Txn`:**
   - Every linearizable read (`Get`, `Scan`, `GetKeyTtl`) and **every branch of `CompareAndSwap`
     and conditional `Txn` — including `swapped = false` and read-only `IfFalse` branches** — MUST
     pass `durability()` + `read_fence()` (LS-5) before replying. A partitioned zombie leader can
     never reply `swapped = false` from stale memory.
2. **Cross-range `Scan` / `ReverseScan` consistency & cursor:**
   - In v0.1 (no global TSO), cross-range scans are **per-range consistent**, not globally
     snapshot-consistent across ranges.
   - Pagination uses a **stateless key-based cursor** (the last returned encoded key `K`, so the
     next page resumes at `(Bound::Excluded(K), end)` for forward scan or `(start, Bound::Excluded(K))`
     for reverse scan). Mid-scan splits, merges, and leader failovers resume without skipping or
     duplicating keys.
3. **`DeleteRange` semantics:**
   - Because SlateDB has no native range-tombstone SST entry, `DeleteRange` executes as
     **non-atomic, bounded per-range chunks** (releasing the range lock between chunks so normal
     reads/writes stay responsive).
   - It is idempotent on retry and returns a resume cursor if a timeout/failover interrupts a
     large range delete. Large deletes emit point tombstones reclaimed by subsequent compaction.
4. **`FollowerBoundedStale` semantics (`FollowerPool`):**
   - On every follower read, `FollowerPool` checks the current `ClusterConfig` and returns
     `WrongRange` if the range has retired (split/merge). `FollowerPool` also subscribes to
     `ClusterConfig` table updates to evict retired parent `DbReader`s promptly (preventing stale
     frozen reads from retired DBs).
   - Readers enforce `StallDetector`. On stores with `atomic_put = false` where `unexposed_tail_age`
     exceeds the configured staleness bound (C5), follower reads return `FollowerStale` (or
     transparently fall back to the leader if `fallback_to_leader` is set).

### 6.4 Server Mode (`cairnkv-server`, `cairnkv-proto`, `cairnkv-client`, `cairnkv-ctl`)

**Ports & v0.1 Security Model:**
- `--listen-addr` (default `127.0.0.1:7379`): gRPC (`cairnkv.rawkv.v1.RawKv`,
  `cairnkv.cluster.v1.Cluster`) + HTTP/JSON (`/v1/kv/*`, `/v1/cluster/*`, `/health`, `/metrics`).
  - **Fail-closed auth (matching Cairnflow):** requires `--auth-token` / `CAIRNKV_AUTH_TOKEN`
    (constant-time bearer token check) unless `--no-auth` is explicitly passed for local dev.
    Supports optional `--tls-cert` / `--tls-key` for TLS on both gRPC and HTTP.
- `--peer-addr` (default `127.0.0.1:7380`): Internal signed node-to-node RPCs protected by HMAC
  `ClusterSecret` (and optional TLS).

**gRPC `RawKv` v0.1 RPC Surface (TiKV RawKV–inspired):**

| RPC | Semantics |
|---|---|
| `Get` / `BatchGet` | Linearizable leader read (LS-5) or `FollowerBoundedStale` via `FollowerPool`. |
| `Scan` / `ReverseScan` / `BatchScan` | Ordered `[start_key, end_key)` scan with `limit`, `key_only`, and stateless key cursor. |
| `Put` / `BatchPut` | Durable write (`Committed` before reply, INV-5); optional native `ttl_ms`. |
| `Delete` / `BatchDelete` / `DeleteRange` | Durable delete; `DeleteRange` is bounded chunked & resumable (Section 6.3). |
| `WriteBatch` | Atomic single-range multi-key put/delete (explicit `CrossRange` error otherwise). |
| `CompareAndSwap` / `Txn` | Single-range linearizable CAS and etcd-style conditional `Txn` (`Compare` + `IfTrue`/`IfFalse`), fenced on all branches. |
| `GetKeyTtl` / `Checksum` | Native `expire_ts` inspection; range CRC64-XOR checksum (as in TiKV `raw_checksum`). |
| `GetTopology` / `WatchTopology` | Current versioned `RangeTable` + live node endpoints (`sessions/`) for smart clients. |

**Routing Error Contract (TiKV-grade Smart Client):**
Every RPC carries an optional structured `RegionError`:
- `NotLeader { range_id, leader_hint, table_version }`
- `WrongRange { range_id, current_table_bytes }` (compact because `MAX_SPLIT_KEY_BYTES = 256`)
- `RangeUnavailable { range_id }` (failover in progress; retry with backoff)
- `Overloaded { retry_after_ms }` (L0 backpressure / throttle shed)
- `FollowerStale { range_id }`

Smart clients (`cairnkv-client`) cache the range table and route directly to the leader; thin
clients behind a load balancer use `allow_forward = true` (default) for signed 1-hop forwarding.

**Operator CLI (`cairnkv-ctl`):**
`status`, `ranges list|split|merge|balance`, `verify [--open-dbs]` (all 9 core checks),
`trash list|restore|purge`, `table history|restore` (SM-22/SM-23), `backup|restore|fork`,
`gc|barrier|wal`, and `bench` (including automated `kill -9` failover verification).

---

## 7. Correctness, Verification, and Repository Lints

CairnKV carries over every safety and testing discipline of Cairnflow:

1. **Formal protocol models (`cairnkv-model`):** Stateright models **M1** (lease/session/table),
   **M2** (split/merge/GC/fork), and **M3** (shared WAL/follower) with every historical bug pinned
   as a mutation flag that must turn the model red.
2. **Deterministic cluster simulation:** Whole multi-node CairnKV clusters under seeded `entropy`,
   virtual `clock`/`pace`, `LocalNet` partition/drop injection, and `slatedb_seed()` (verified
   with `RUSTFLAGS="--cfg tokio_unstable"` across 50+ seeds).
3. **Fault & ambiguity injection:** Failpoints at every crash step of split/merge, WAL
   seal/adoption, GC, and `table restore`; `CAIRNKV_TEST_FAULTS=each-once` and
   `each-once+nodewal`; real S3 chaos (SeaweedFS / MinIO) with `kill -9`, auto-split, and
   mandatory post-run `cairnkv-ctl verify`.
4. **Source lints carried into `cairnkv` CI:**
   - Check 1 (no bare `sleep(…).await` — use `pace`).
   - Check 2 (`// #[hot-path]` on write/WAL hot paths).
   - Check 3 (no unbounded SlateDB `.await` — wrap in `admin_io` / `retry::deadline`).
   - Check 4 (no direct deletes outside `DeleteProof` + `Trash`; `DeleteProof::assume*` banned
     outside `proof.rs`/tests; `CustomDeleteProof` audited to consumer `proof.rs`).
   - Check 7 (split/merge irreversible actions only through `cairnkv_split::step`).
   - Check 8 (`Db::create_checkpoint` banned — use `Admin::create_detached_checkpoint`, G16).
   - Check 9 (all SlateDB builders seeded via `entropy::slatedb_seed()`/`slatedb_clock()`).
   - Check 11 (unbounded scan APIs suffixed `_unbounded`).
   - Check 12 (English-only public source, zero internal doc/code references).

---

## 8. SlateDB Fork (`vendor/slatedb`), Upstream Strategy, and crates.io Distribution

All **26 patches** in `vendor/slatedb/CAIRNFLOW.md` (on top of SlateDB `v0.18.1`, Apache-2.0) are
pure storage/LSM/clone/WAL/compaction/GC/simulation patches with zero Cairnflow business logic.
CairnKV inherits this Apache-2.0 fork and its library-contract test suite (`G1..G34`, `DC1..DC5`,
`OS*`, `S3-1..S3-5`).

**Upstream & crates.io distribution (`cargo add cairnkv` out of the box):**
- crates.io forbids publishing crates with git or path dependencies. Because `cairnkv-storage`
  depends on 6 load-bearing patches in `vendor/slatedb` (F1 `wal_name` / shared WAL traits, F3
  WAL-tail clone probe, F4 multi-range clone projection, F6 `estimate_visible_size`, F8
  `ManifestV2.closed`, and `spawn_hook`), relying solely on git dependencies would force every
  Rust user to configure `[patch.crates-io]` and git submodules just to try CairnKV.
- **v0.1 publishing plan:**
  1. Ahead of launch, file upstream PRs/issues on `slatedb/slatedb` for F1, F3, F4, F6, F8, and
     G15 (clone-named final checkpoint).
  2. Publish a temporary, clearly namespaced Apache-2.0 fork crate (**`cairnkv-slatedb`** and
     **`cairnkv-slatedb-common`**, explicitly attributed to upstream SlateDB `v0.18.1` + patch
     delta) to `crates.io` alongside `cairnkv-{split,model,storage,node,proto,client}`, `cairnkv`,
     `cairnkv-server`, and `cairnkv-ctl` so Rust developers can run `cargo add cairnkv` in 30
     seconds with zero submodule or patch boilerplate.
  3. Switch `cairnkv-storage` back to upstream `slatedb` on `crates.io` and deprecate
     `cairnkv-slatedb` as soon as the load-bearing patches land in an upstream SlateDB release.

---

## 9. Phased Extraction and Rollout Plan

Every phase keeps the tree green and obeys the repository commit discipline (behaviour changes
ship as red/green `test:` + `fix:` pairs; pure refactoring/new infrastructure ships with tests).

### Phase 1 — Decouple Seams Inside the Monorepo (Zero Behaviour Change)
- Refactor `crates/cairn-store` and `crates/cairn-server` to implement all 6 seams (`KeyLayout`,
  `RangeWriter<S>`/`RangeReader` with `seal_with` + native `ttl` + `reverse_scan`, `FormatPolicy`
  with unified header prefixes, `CustomDeleteProof` + `TrashSubjectCodec`, full `RangeHost<H>` /
  `RangeHandle` / `RangeThreadPool` / `EngineLock<E>` / `PeerRpc`, `VerifyPlugin` + `BackupPolicy`
  + splitting `ctl.rs` core verify/commands).
- Keep `DATA_FORMAT = 10` and every existing `"cairnflow-*"` object header byte-identical.
- **Exit gate:** Full `cargo test --workspace`, `format_10_fixture_still_opens`,
  `CAIRNFLOW_TEST_FAULTS=each-once`, failpoints, M1–M4, and `scripts/lint-sources.sh` all green.

### Phase 2 — Extract `cairnkv-{split,model,storage,node}` Crates & Add `RangeSpan::Bytes`
- Create Apache-2.0 workspace crates `crates/cairnkv-split`, `crates/cairnkv-model` (M1–M3),
  `crates/cairnkv-storage`, and `crates/cairnkv-node`; rewire `cairn-store`, `cairn-server`, and
  `cairn-model` (M4) to depend on them.
- Update `scripts/lint-sources.sh` (`HOT_ROOTS`, `SPLIT_SHELL`, `ALLOW_*`, Check 4 `proof.rs`
  paths) and `scripts/oss/manifest.toml` in the same commits so CI never breaks.
- Implement `RangeSpan::Bytes`, `cairnkv-cluster/1`, `cairnkv-format/1`, `ByteRangeLayout` (with
  `0xFF` system prefix and `[start, min(end, b"\xFF"))` clamp), SST index-block key sampler +
  256 B shortest-separator cap + `SplitGroupRule` co-location boundary enforcement, `RangeStore`
  `reverse_scan` + `ttl` parity on `RangeModel`, and `FollowerPool` retired-range check/eviction.
- **Exit gate:** Both Cairnflow (format-10 `U64`) and CairnKV (`Bytes`) pass all unit, contract,
  M1–M3, deterministic simulation (`tokio_unstable`, 50 seeds), failpoint, and `each-once` suites.

### Phase 3 — Embedded `cairnkv`, Standalone `cairnkv-server`, `cairnkv-client`, and `cairnkv-ctl`
- Implement the high-level `cairnkv` embedded crate (`CairnKv`, `open`/`open_local`/`in_memory`/
  `close`, API V2 keyspace validation, RawKV ops, native TTL, cross-range forward/reverse scan
  with stateless key cursors, single-range `WriteBatch`/`CompareAndSwap`/`Txn` with LS-5 fencing
  on all branches, bounded chunked `DeleteRange`, follower reads).
- Implement `cairnkv-proto`, `cairnkv-client` (smart leader-caching router), `cairnkv-server`
  (gRPC + HTTP/JSON + fail-closed auth/TLS + 1-hop forwarding), and `cairnkv-ctl` (9 core `verify`
  checks + admin/disaster-recovery/bench commands).
- Run multi-node chaos tests on SeaweedFS/MinIO (`kill -9` + online split/merge + `verify`) and a
  60-second local/Docker quickstart smoke test.
- **Exit gate:** Complete embedded + server + CLI + chaos verification green.

### Phase 4 — Standalone Apache-2.0 Repository, `crates.io` Release, & Public Launch
- Publish the `cairnkv-*` crates, `vendor/slatedb` submodule, lints, chaos harness, prebuilt
  binaries/Docker images, 3-node Docker Compose quickstart (SeaweedFS/MinIO + Grafana dashboard +
  `cairnkv-ctl bench --chaos`), and dedicated docs (`architecture.md`, `irreversible.md`,
  `testing.md`, `benchmarks.md`, `quickstart.md`) to `github.com/cairnflowdev/cairnkv` (100%
  Apache-2.0).
- Publish `cairnkv-slatedb` (temporary upstream-tracking fork, Section 8) and the `cairnkv*`
  crates to `crates.io` so `cargo add cairnkv` works out of the box.
- Point `cairnflow` at `github.com/cairnflowdev/cairnkv` / `crates.io` (real production
  dogfooding).
- File upstream SlateDB PRs (Section 8) and publish launch benchmarks (shared WAL vs 1-WAL-per-DB
  S3 PUT cost, `kill -9` failover time, throughput/latency on S3/R2/SeaweedFS).

---

## 10. Post-v0.1 Roadmap (v0.2+)

Designed for now via the reserved `b'x'` keyspace mode and `RangeSpan::Bytes`, deferred until
after v0.1 ships:

1. **Transactional KV (`TxnKV` — TiKV Percolator MVCC):**
   - `Prewrite`, `Commit`, `PessimisticLock`, `BatchRollback`, `CheckTxnStatus`, `ResolveLock`,
     `TxnGet`, `TxnScan` across multiple ranges.
   - **PD-less Timestamp Oracle (TSO):** A single leased TSO leader allocates timestamp windows
     (e.g., 3-second physical + logical batches) persisted via S3 CAS in `tso/window`, eliminating
     any need for etcd/PD while maintaining monotonic global timestamps across failovers.
2. **Polyglot SDKs:** Thin smart-routing clients in Go, TypeScript, and Python sharing the
   `cairnkv-proto` gRPC contract.
3. **CDC / Changefeed:** Leverage `nodewal` log tailing (already built for `FollowerPool`) to
   stream ordered key-change events to downstream consumers without extra write-path overhead.

---

## 11. Deviations from the Accepted Version

None (Draft).
