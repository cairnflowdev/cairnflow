# RFC 0005: Embedded In-Process Compaction Fast Path

- **Status:** Accepted
- **Scope:** `vendor/slatedb`, `cairn-store`, `cairn-server`
- **Format impact:** None (`DATA_FORMAT = 10` remains frozen; `.compactions` and `.manifest` schemas are unchanged)

## 1. Summary

This RFC defines an opt-in embedded compaction fast path (`CompactorOptions::embedded_fast_path`)
for SlateDB databases whose compactor coordinator and compaction worker always run in the same
process (as in every Cairnflow range DB). Routine scheduler-proposed compactions execute directly
through the in-process `TokioCompactionExecutor` without writing intermediate states to the
`.compactions` object-store ledger, cutting per-compaction object-store traffic from 5–8
`.compactions` PUTs and 4–10 GETs down to **0 `.compactions` PUTs/GETs** (only the final manifest
CAS).

External compaction submissions created through `Admin::submit_compaction` (used by `tenant_purge`
and auto-split `lineage`) remain on the durable `.compactions` ledger so all existing external
contracts (`G23`, `G24`, `G28`, `G30`, `G31`, `G32`, `G33`) continue to hold unchanged.

## 2. Motivation and Non-Goals

SlateDB 0.18 implements distributed compaction coordination (RFC-0025) over `.compactions`:

1. Coordinator writes `Submitted` to `.compactions` (PUT #1).
2. Coordinator validates and promotes to `Scheduled` (PUT #2).
3. Embedded worker polls `.compactions` (GET), claims `Running` (PUT #3), and reads `.manifest`
   (GET).
4. Embedded worker heartbeats every 2 s (GET + PUT) and coordinator polls `CommitCompacted` every
   1 s (GET).
5. Embedded worker writes `Compacted` (GET + PUT #4).
6. Coordinator reads `.compactions` (GET), commits `.manifest` (PUT), and writes `Completed`
   (PUT #5).

Cairnflow never runs standalone remote compaction workers: every range leader owns its range DB's
embedded compactor, worker executor, and in-process GC. Under sustained write load across many
ranges, the distributed state machine multiplies S3 PUT costs and adds 5–7 sequential object-store
round trips of latency to every L0 compaction, delaying L0 drain and triggering L0 throttling.

**Non-goals:**
- Supporting remote standalone `CompactionWorker` processes against a DB with
  `embedded_fast_path = true`. Standalone workers remain supported when `embedded_fast_path = false`
  (the upstream SlateDB default).
- Changing `.compactions` or `.manifest` flatbuffer schemas, or disabling `.compactions` for
  external `Admin::submit_compaction` callers.

## 3. Design

### 3.1 Configuration and Startup

Add two fields to `CompactorOptions` (both opt-in, default off for upstream compatibility):

- `embedded_fast_path: bool` (default `false`): when `true` and `worker: Some(worker_options)` is
  configured, `CompactorEventHandler` owns the in-process `TokioCompactionExecutor` directly instead
  of spawning a separate polling `CompactionWorkerHandler` task.
- `local_job_spill_after: Option<Duration>` (default `None`; Cairnflow sets `min_age / 2` = 150 s):
  if a local in-memory compaction runs longer than this threshold, the coordinator spills it to
  `.compactions` as `Running` so external `Admin::run_gc_once` sees its start watermark (Shield 4).

On DB open, `CompactorStateWriter::fence` still bumps `compactor_epoch` on `.manifest` and ensures
`.compactions` exists and is fenced to `compactor_epoch`, so `Admin::submit_compaction` always finds
an initialized ledger. If no `Scheduled` entries were reset and trimming dropped nothing, startup
skips the redundant `.compactions` CAS write.

### 3.2 Scheduler-Proposed Compactions (Local Fast Path)

`CompactorEventHandler` maintains `local_jobs: BTreeMap<Ulid, Compaction>` for scheduler-proposed
jobs that bypass `.compactions`:

1. **Scheduling:** `maybe_schedule_compactions` builds an effective `CompactorStateView` combining
   persisted `.compactions` entries with `local_jobs` so `CompactionScheduler::propose` never
   double-schedules any L0 view, sorted run, or destination.
2. **Validation and Dispatch:** Each proposed spec is validated against both persisted entries and
   `local_jobs` (respecting `max_concurrent_compactions`, single active L0 compaction per segment,
   and one job per destination). Before dispatching `StartCompactionJobArgs` to
   `TokioCompactionExecutor`, the coordinator inserts the job into `local_jobs` and publishes the
   minimum active ULID timestamp into shared `EmbeddedCompactionState`.
3. **Completion:** When `TokioCompactionExecutor` finishes a local job, it sends the completion
   directly over an in-process channel to `CompactorEventHandler`:
   - On `Ok(output_sr)`: validates against the current manifest, applies the sorted run to the
     in-memory manifest, persists the manifest via `write_manifest_safely()`, signals
     `manifest_compacted`, removes the job from `local_jobs`, and **only then** advances
     `EmbeddedCompactionState`'s active watermark. If the job had been spilled to `.compactions`
     (Shield 4), it is also marked `Completed` in `.compactions`.
   - On `Err(e)`: logs the error, removes the job from `local_jobs`, advances the watermark (and
     marks `Failed` in `.compactions` if previously spilled).
   - Finally, immediately invokes `maybe_schedule_compactions()` and
     `maybe_validate_submitted_compactions()` so back-to-back L0 compactions or deferred external
     submissions proceed without waiting for a poll tick.

### 3.3 External Submissions (`tenant_purge` and `lineage`)

Both `tenant_purge` (`crates/cairn-server/src/tenant_purge.rs`) and auto-split lineage cleanup
(`crates/cairn-server/src/lineage.rs::tick`) submit full compactions through
`ObjectStores::submit_full_compaction` → `Admin::submit_compaction`, wake the compactor via
`Db::wake_compactor`, and poll `ObjectStores::full_compaction_done` against `.compactions`:

1. `Db::wake_compactor` raises a dedicated `external_wake` signal (separate from `l0_flushed`,
   which skips `.compactions`), triggering `handle_ticker()` to refresh `.compactions` and
   `.manifest`.
2. `maybe_validate_submitted_compactions` checks `Submitted` (and any reclaimed/unclaimed
   `Scheduled`) entries from `.compactions`. Destination and L0-segment conflict checks span **both**
   `.compactions` and `local_jobs`: if a local job owns the destination, the external job stays
   `Submitted` until the local job finishes (`G30`).
3. Once valid and within capacity, the coordinator marks the external job `Running` in
   `.compactions`, persists `.compactions` (`write_compactions_safely()`), and dispatches it to the
   in-process `TokioCompactionExecutor`.
4. When the external job finishes:
   - On `Ok(output_sr)`: validates, applies to manifest, calls `write_manifest_safely()`, signals
     `manifest_compacted`, transitions the entry to `Completed` (or `Failed` if validation failed),
     and persists `.compactions` via `write_compactions_safely()` (preserving `outgoing_compactions`
     for `G31`).
   - On `Err(e)`: transitions the entry back to `Scheduled` (matching upstream worker release) or
     `Failed` if unrecoverable, and persists `.compactions`.
5. No `CommitCompacted` 1 s polling ticker or 2 s S3 heartbeat ticker runs for embedded jobs.

## 4. GC Safety Threat Model and Four-Shield Defense

Bypassing `.compactions` for local jobs removes the persisted watermark that `CompactedGcTask`
historically relied on. A naive bypass introduces three hazards:

1. **Infinite SST leak (`UNIX_EPOCH` trap):** Upstream `CompactedGcTask::compaction_low_watermark_dt`
   returns `DateTime::<Utc>::UNIX_EPOCH` whenever `.compactions` has zero entries. A fresh DB that
   only runs local compactions would never write to `.compactions`, causing `cutoff_dt = UNIX_EPOCH`
   and leaking every old SST forever.
2. **In-flight output deletion race:** If GC reads the manifest before a local job commits, then
   observes the local job watermark after the job finishes, GC could delete newly produced SSTs.
3. **Zombie-GC failover deletion:** Node A (holding `compactor_epoch = 1`) pauses. Node B claims the
   range (`compactor_epoch = 2` written to `.manifest` by `FenceableManifest::init_compactor`),
   starts a local compaction (absent from `.compactions`) that runs longer than `min_age`, and writes
   output SSTs. Node A wakes up and its in-process `CompactedGcTask` runs with Node A's empty local
   watermark; without an epoch fence, Node A could treat Node B's uncommitted SSTs as garbage and
   delete them.

Four shields close all three hazards plus external `Admin::run_gc_once`:

### Shield 1 — Non-Leaking Watermark in In-Process `CompactedGcTask`
When `DbBuilder` wires an in-process `CompactedGcTask` alongside an embedded fast-path compactor,
it shares `Arc<EmbeddedCompactionState>` carrying `(expected_compactor_epoch, local_active_watermark)`.
`CompactedGcTask` computes:
- `stored_active_dt`: minimum ULID timestamp of **active** entries (`Submitted | Scheduled |
  Running | Compacted`) in `.compactions`, if any (`None` when `.compactions` has no active jobs).
- `local_active_dt`: minimum ULID timestamp of in-flight `local_jobs` from
  `EmbeddedCompactionState`, if any (`None` when idle).
- `cutoff_dt = min(utc_now - min_age, newest_l0_dt, stored_active_dt?, local_active_dt?)`.

When `.compactions` is empty and no local job is running, `cutoff_dt = min(utc_now - min_age,
newest_l0_dt)`, so old unreferenced SSTs are collected normally after `min_age`.

### Shield 2 — Strict Sample-Before-Manifest-Read Ordering
`CompactedGcTask::collect(utc_now)` samples `local_active_dt` **before** calling
`CompactorStateReader::read_view()` (which reads `.compactions` then `.manifest`).
`CompactorEventHandler` updates `local_active_watermark` **after** `write_manifest_safely()`
returns `Ok(())`.
- Any local job still running at sample time bounds `cutoff_dt <= job_id.datetime()`. Every output
  SST of that job carries a ULID generated after `job_id`, so `sst.datetime() >= cutoff_dt` and it
  cannot be deleted (`< cutoff_dt` is strict).
- Any local job that cleared its watermark before sample time already persisted its manifest before
  `read_view()`, so its output SSTs are in `active_ssts` and cannot be deleted.
- Any local job started after `utc_now` generates output SSTs with `datetime >= utc_now >=
  configured_min_age_dt >= cutoff_dt`, so it cannot be deleted.

### Shield 3 — Zombie-GC Fencing (`compactor_epoch`)
`CompactedGcTask` checks `manifest.compactor_epoch == expected_compactor_epoch` right after
`read_view()`. On any mismatch, the pass logs and returns `Ok(())` with **0 deletes**.

**Proof against Zombie-GC:** Node B executes `FenceableManifest::init_compactor` (bumping
`manifest.compactor_epoch` to `E' > E` on strongly consistent object storage, `S3-1`) before its
compactor can start any job or write any SST. Therefore, by the time any uncommitted SST of Node B
exists on storage, `read_view()` on Node A must observe `manifest.compactor_epoch >= E' != E` and
abort without deleting any object.

### Shield 4 — External `Admin::run_gc_once` and Long-Running Local Job Spill
Standalone `Admin::run_gc_once` has no `EmbeddedCompactionState` and retains the conservative
upstream rule (`compaction_low_watermark_dt` returns `UNIX_EPOCH` when `.compactions` has no
entries). If `.compactions` does hold a prior completed external job and a local fast-path job runs
longer than `local_job_spill_after` (`min_age / 2` = 150 s), the coordinator spills that job into
`.compactions` as `Running` so external `Admin::run_gc_once` sees its ULID timestamp well before
`min_age` elapses.

## 5. Verification Plan

1. **Contract suite (`cairn-store/tests/library_contracts.rs`):** All existing contracts (`G5`, `G8`,
   `G23`, `G24`, `G26`, `G27`, `G28`, `G30`, `G31`, `G32`, `G33`) remain green.
2. **Zero `.compactions` PUT verification:** Automated test confirming routine L0 compactions with
   `embedded_fast_path = true` issue **0 `.compactions` PUTs** after DB open while still compacting
   L0s into sorted runs and persisting manifests.
3. **Adversarial GC leak test (Shield 1):** Fresh DB runs only local fast-path compactions (never
   writing an entry to `.compactions`), then runs GC with `min_age = 0`: verifies old source SSTs
   are actually deleted from the object store (no `UNIX_EPOCH` leak).
4. **Adversarial Zombie-GC failover test (Shield 3):** Node A opens DB (`compactor_epoch = 1`),
   Node B opens DB (`compactor_epoch = 2`) and starts a local fast-path compaction holding an
   uncommitted output SST past `min_age`; Node A's stale `CompactedGcTask` runs and must delete
   **0** of Node B's SSTs.
5. **External caller verification:** `tenant_purge`, `split`, `gc`, `auto_split`, and `lineage`
   (`lineage.rs:303` completing `full_compaction_done` and detaching ancestors).

## 6. Deviations from the Accepted Version

None.
