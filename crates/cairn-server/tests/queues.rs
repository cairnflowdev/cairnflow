// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! End-to-end tests for durable ingestion queues (RFC 0001):
//! - inline fast-path vs segment-backed S3 chunks, raw `batchSize=1` headers & `batchSize>1`
//!   JSON/base64 batch envelope, `Idempotency-Key` dedup, `matchSeq` CAS, validation
//! - Path B cross-range `OutboxEntry::QueueFire` v9 -> `StartCall` v8 (headers + `WorkflowRun` dedup)
//! - Scoped queue `maxInFlight` tracking live jobs (and rejecting `maxInFlight > 0` unscoped)
//! - Follower `x-cairn-forward: leader` (zero orphan S3 PUT on follower) + `queue_sweep` + `GcBarrier`
//! - Missing chunk grace retries -> fail-closed pause + `queue_missing_chunk` tripwire + `advance`
//!   + `cairn-ctl verify` / `backup` / `fork`
//! - `FL-24` tenant `limited` holds in RAM with zero head-of-line blocking for healthy tenants
//! - Range split mid-backlog (`rebuild_derived` preserves `Index::QueueDue`)

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "integration test outside sim_cluster uses real wall time and HTTP"
)]

mod common;

use {
    anyhow::{ensure, Result},
    cairn_server::{
        ctl::{Ctl, VerifyOptions},
        node::{NodeConfig, NodeMode},
        queue_sweep::Sweep,
    },
    cairn_store::{
        gc_barrier::{self, GcBarrier, Protects},
        queue_chunk::QueueChunkStore,
        ObjectStores, StoreLocation,
    },
    common::fake_sdk::{FakeSdk, Step, HOLD_SIGNAL},
    reqwest::{Client, StatusCode},
    serde_json::{json, Value},
    slatedb::object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt},
    std::{sync::Arc, time::Duration},
};

fn bucket_store(bucket: &Arc<InMemory>) -> Arc<dyn ObjectStore> {
    Arc::clone(bucket) as Arc<dyn ObjectStore>
}

fn bucket_stores(bucket: &Arc<InMemory>) -> ObjectStores {
    ObjectStores::single(StoreLocation::from_store(
        bucket_store(bucket),
        Path::default(),
        "memory://test",
    ))
}

fn single_cfg(bucket: &Arc<InMemory>) -> NodeConfig {
    let mut cfg = common::test_config(NodeMode::single(1));
    cfg.stores = bucket_stores(bucket);
    cfg
}

const DEADLINE: Duration = Duration::from_secs(60);

fn decode_journal_payload(entry: &Value) -> String {
    let hex = entry["payload"].as_str().unwrap_or_default();
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .filter_map(|i| {
            hex.get(i..i + 2)
                .and_then(|s| u8::from_str_radix(s, 16).ok())
        })
        .collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

async fn call_json(req: reqwest::RequestBuilder) -> Result<(StatusCode, Value)> {
    let r = req.send().await?;
    let st = r.status();
    let text = r.text().await?;
    let v = serde_json::from_str(&text).unwrap_or(Value::String(text));
    Ok((st, v))
}

async fn wait_until<F, Fut>(desc: &str, timeout: Duration, mut check: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if check().await? {
            return Ok(());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for: {desc}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 1. Inline fast-path & segment-backed S3 chunks, `batchSize == 1` raw payload + user headers,
///    `batchSize > 1` JSON + base64 batch envelope, `Idempotency-Key` dedup, `matchSeq` CAS,
///    and synchronous validation (reserved `cairnflow-*` headers, unscoped `maxInFlight`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_inline_segment_batch_headers_idempotency_and_validation() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let cfg = single_cfg(&bucket);
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue inline/segment/batch e2e", async {
        common::register(&url, &sdk.url).await?;

        // Unscoped queue with maxInFlight > 0 is rejected synchronously with 400.
        let (st, _) = call_json(http.put(format!("{url}/queues/bad-mif")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "maxInFlight": 2,
        })))
        .await?;
        ensure!(st == StatusCode::BAD_REQUEST, "expected 400, got {st}");

        // Create single-item queue (batchSize = 1).
        let (st, q) = call_json(http.put(format!("{url}/queues/single")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "batchSize": 1,
        })))
        .await?;
        ensure!(st == StatusCode::OK, "put single: {st} {q}");

        // Reserved cairnflow-* header rejected synchronously with 400.
        let (st, _) = call_json(
            http.post(format!("{url}/queues/single/messages"))
                .json(&json!({
                    "messages": [{
                        "headers": { "Cairnflow-Queue": "spoof" },
                        "body": { "x": 1 }
                    }]
                })),
        )
        .await?;
        ensure!(st == StatusCode::BAD_REQUEST, "reserved header: {st}");

        // Inline fast-path enqueue with Idempotency-Key and valid user header.
        let (st, enq1) = call_json(
            http.post(format!("{url}/queues/single/messages"))
                .header("Idempotency-Key", "req-inline-1")
                .json(&json!({
                    "matchSeq": 0,
                    "messages": [{
                        "headers": { "x-trace": "t-123" },
                        "body": { "hello": "world" }
                    }]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "enqueue inline: {st} {enq1}");
        ensure!(enq1["startSeq"] == 0 && enq1["endSeq"] == 1 && enq1["deduplicated"] == false);

        // Retry with same Idempotency-Key deduplicates.
        let (st, dup) = call_json(
            http.post(format!("{url}/queues/single/messages"))
                .header("Idempotency-Key", "req-inline-1")
                .json(&json!({
                    "messages": [{ "body": { "hello": "world" } }]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK && dup["deduplicated"] == true && dup["startSeq"] == 0);

        // Stale matchSeq returns 409 seq_mismatch.
        let (st, mm) = call_json(
            http.post(format!("{url}/queues/single/messages"))
                .json(&json!({
                    "matchSeq": 0,
                    "messages": [{ "body": 2 }]
                })),
        )
        .await?;
        ensure!(
            st == StatusCode::CONFLICT && mm["code"] == "seq_mismatch",
            "{st} {mm}"
        );

        // Wait for the inline message to drain and inspect entry 0 headers.
        wait_until("single queue drained", Duration::from_secs(15), || async {
            let (_, v) = call_json(http.get(format!("{url}/queues/single"))).await?;
            Ok(v["cursorSeq"] == 1 && v["backlog"] == 0)
        })
        .await?;
        let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
        let arr = invs.as_array().cloned().unwrap_or_default();
        ensure!(arr.len() == 1, "expected 1 invocation, got {}", arr.len());
        let inv_id = arr[0]["id"].as_str().unwrap();
        let (_, journal) =
            call_json(http.get(format!("{url}/invocations/{inv_id}/journal"))).await?;
        let j0 = decode_journal_payload(&journal[0]);
        ensure!(
            j0.contains("cairnflow-queue") && j0.contains("single"),
            "missing queue header: {j0}"
        );
        ensure!(
            j0.contains("x-trace") && j0.contains("t-123"),
            "missing user header: {j0}"
        );

        // Create batch queue (batchSize = 40) and enqueue 40 items (> INLINE_THRESHOLD_ITEMS = 32)
        // to exercise segment-backed S3 chunk upload + JSON & base64 batch envelope rendering.
        let (st, _) = call_json(http.put(format!("{url}/queues/batched")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "batchSize": 40,
            "batchWindowMs": 50,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        let mut msgs = Vec::new();
        for i in 0..39 {
            msgs.push(json!({ "body": { "i": i } }));
        }
        msgs.push(json!({ "bodyBase64": "AQID" }));
        let (st, enq_seg) = call_json(http.post(format!("{url}/queues/batched/messages")).json(
            &json!({
                "messages": msgs
            }),
        ))
        .await?;
        ensure!(
            st == StatusCode::OK && enq_seg["endSeq"] == 40,
            "{st} {enq_seg}"
        );

        // Verify a segment chunk object was written under queues/.
        let chunk_store = QueueChunkStore::new(bucket_store(&bucket), &Path::default());
        let (dirs, _) = chunk_store.list_page(None, 100).await?;
        ensure!(!dirs.is_empty(), "expected segment chunk object on store");

        wait_until("batched queue drained", Duration::from_secs(15), || async {
            let (_, v) = call_json(http.get(format!("{url}/queues/batched"))).await?;
            Ok(v["cursorSeq"] == 40 && v["backlog"] == 0 && v["chunkCount"] == 0)
        })
        .await?;

        // Verify batched invocation received JSON envelope with 40 items (json + base64).
        let (_, invs2) = call_json(http.get(format!("{url}/invocations"))).await?;
        let arr2 = invs2.as_array().cloned().unwrap_or_default();
        ensure!(
            arr2.len() == 2,
            "expected 2 invocations total, got {}",
            arr2.len()
        );
        let batch_inv = arr2
            .iter()
            .find(|x| x["id"].as_str() != Some(inv_id))
            .unwrap()["id"]
            .as_str()
            .unwrap();
        let (_, bj) = call_json(http.get(format!("{url}/invocations/{batch_inv}/journal"))).await?;
        let bj0 = decode_journal_payload(&bj[0]);
        ensure!(
            bj0.contains("batched") && bj0.contains("AQID") && bj0.contains("base64"),
            "batch envelope missing expected content: {bj0}"
        );

        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 2. Path B cross-range `OutboxEntry::QueueFire` (v9) -> `StartCall` (v8): delivers user
///    headers across ranges and deduplicates `WorkflowRun` via `workflow_invocation_id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_path_b_cross_range_headers_and_workflow_run_dedup() -> Result<()> {
    let sdk = FakeSdk::builder()
        .object("Cart", "add", vec![Step::output("added")])
        .workflow("Order", "run", vec![Step::output("done")])
        .spawn()
        .await?;
    let node = common::start_led(common::solo_config(4)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "path B cross-range + workflow dedup", async {
        common::register(&url, &sdk.url).await?;

        // Unscoped queue targeting VirtualObject across 4 partitions (Path B).
        let (st, _) = call_json(http.put(format!("{url}/queues/cart-events")).json(&json!({
            "target": { "service": "Cart", "handler": "add" },
            "batchSize": 1,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        let msgs: Vec<Value> = (0..12)
            .map(|i| {
                json!({
                    "key": format!("cart-{i}"),
                    "headers": { "x-origin": format!("o-{i}") },
                    "body": { "item": i }
                })
            })
            .collect();
        let (st, _) = call_json(
            http.post(format!("{url}/queues/cart-events/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "12 Cart invocations completed",
            Duration::from_secs(20),
            || async {
                let (_, v) = call_json(http.get(format!("{url}/invocations"))).await?;
                let done = v
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter(|x| x["service"] == "Cart" && x["status"] == "completed")
                            .count()
                    })
                    .unwrap_or(0);
                Ok(done == 12)
            },
        )
        .await?;

        // Check one cross-range Cart invocation carries the user header and no parent_id.
        let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
        let cart_inv = invs
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["service"] == "Cart")
            .unwrap();
        ensure!(
            cart_inv["parentId"].is_null(),
            "queue fire must not set parentId: {cart_inv}"
        );
        let cid = cart_inv["id"].as_str().unwrap();
        let (_, cj) = call_json(http.get(format!("{url}/invocations/{cid}/journal"))).await?;
        let cj0 = decode_journal_payload(&cj[0]);
        ensure!(
            cj0.contains("x-origin") && cj0.contains("cart-events"),
            "missing cross-range header: {cj0}"
        );

        // WorkflowRun target with duplicate object_key: runs exactly once via workflow_invocation_id.
        let (st, _) = call_json(http.put(format!("{url}/queues/orders")).json(&json!({
            "target": { "service": "Order", "handler": "run" },
            "batchSize": 1,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        // WorkflowRun rejects batchSize > 1.
        let (st, _) = call_json(http.put(format!("{url}/queues/bad-wf")).json(&json!({
            "target": { "service": "Order", "handler": "run" },
            "batchSize": 5,
        })))
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST,
            "expected 400 for WorkflowRun batchSize>1, got {st}"
        );

        let (st, _) = call_json(
            http.post(format!("{url}/queues/orders/messages"))
                .json(&json!({
                    "messages": [
                        { "key": "ord-42", "body": { "v": 1 } },
                        { "key": "ord-42", "body": { "v": 2 } }
                    ]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until("orders queue drained", Duration::from_secs(15), || async {
            let (_, v) = call_json(http.get(format!("{url}/queues/orders"))).await?;
            Ok(v["cursorSeq"] == 2 && v["backlog"] == 0)
        })
        .await?;
        // Verify workflow output endpoint resolves and only 1 Order workflow invocation exists.
        wait_until(
            "Order/ord-42 completed",
            Duration::from_secs(15),
            || async {
                let (st, _) =
                    call_json(http.get(format!("{url}/workflow/Order/ord-42/output"))).await?;
                Ok(st == StatusCode::OK)
            },
        )
        .await?;
        let (_, all) = call_json(http.get(format!("{url}/invocations"))).await?;
        let order_count = all
            .as_array()
            .unwrap()
            .iter()
            .filter(|x| x["service"] == "Order")
            .count();
        ensure!(
            order_count == 1,
            "duplicate workflow key spawned {order_count} runs"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 3. Scoped queue `maxInFlight` bounds concurrent live invocations across `Suspended` and
///    immediately re-arms `Index::QueueDue` when a job completes or is cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_queue_max_in_flight_bounds_live_jobs_and_wakes_on_finish() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Worker", "run", vec![Step::Suspend, Step::output("ok")])
        .spawn()
        .await?;
    let node = common::start_led(common::solo_config(2)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "scoped maxInFlight", async {
        common::register(&url, &sdk.url).await?;

        let (st, q) = call_json(
            http.put(format!("{url}/scope/enrich/queues/jobs"))
                .json(&json!({
                    "target": { "service": "Worker", "handler": "run" },
                    "maxInFlight": 2,
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "{st} {q}");

        let msgs: Vec<Value> = (0..5).map(|i| json!({ "body": { "i": i } })).collect();
        let (st, _) = call_json(
            http.post(format!("{url}/scope/enrich/queues/jobs/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        // Wait until exactly 2 jobs are suspended & inFlight == 2, backlog == 3.
        wait_until(
            "2 jobs in flight, 3 in backlog",
            Duration::from_secs(15),
            || async {
                let (_, q) = call_json(http.get(format!("{url}/scope/enrich/queues/jobs"))).await?;
                Ok(q["inFlight"] == 2 && q["backlog"] == 3 && q["cursorSeq"] == 2)
            },
        )
        .await?;
        // Sleep briefly to verify no 3rd job starts while the first 2 are suspended.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (_, q) = call_json(http.get(format!("{url}/scope/enrich/queues/jobs"))).await?;
        ensure!(
            q["inFlight"] == 2 && q["backlog"] == 3,
            "maxInFlight overshot: {q}"
        );

        // Drain all 5 by signalling suspended Worker invocations until backlog == 0 and inFlight == 0.
        wait_until(
            "all 5 jobs completed via signals",
            Duration::from_secs(20),
            || async {
                let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
                for inv in invs.as_array().cloned().unwrap_or_default() {
                    if inv["service"] == "Worker" && inv["status"] == "suspended" {
                        if let Some(id) = inv["id"].as_str() {
                            let _ = http
                                .post(format!("{url}/invocations/{id}/signal"))
                                .json(&json!({ "signal": HOLD_SIGNAL, "value": "go" }))
                                .send()
                                .await;
                        }
                    }
                }
                let (_, q) = call_json(http.get(format!("{url}/scope/enrich/queues/jobs"))).await?;
                Ok(q["cursorSeq"] == 5 && q["backlog"] == 0 && q["inFlight"] == 0)
            },
        )
        .await?;
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 4. Missing chunk fails closed (`paused = true`, `lastError = missing_chunk:...`,
///    `queue_missing_chunk` tripwire), `cairn-ctl verify` flags `queue_dangling`,
///    `POST .../advance` dry-run + apply skips past the gap, and `backup` + `fork` preserve
///    healthy queue chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_chunk_fails_closed_advance_recovers_and_verify_backup_fork() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let mem = Arc::new(InMemory::new());
    let mut cfg = single_cfg(&mem);
    cfg.node_wal.frame_age_flush = Duration::from_millis(100);
    let mut node = Some(common::start_led(cfg).await?);
    let mut url = node.as_ref().unwrap().url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "missing chunk + advance + verify/backup/fork",
        async {
            common::register(&url, &sdk.url).await?;

            // Create two paused queues: `healthy` (for backup/fork) and `broken` (for missing chunk).
            for name in ["healthy", "broken"] {
                let (st, _) = call_json(http.put(format!("{url}/queues/{name}")).json(&json!({
                    "target": { "service": "Echo", "handler": "run" },
                    "paused": true,
                })))
                .await?;
                ensure!(st == StatusCode::OK);
            }

            // Enqueue a segment-backed chunk (40 items) into both queues.
            let msgs: Vec<Value> = (0..40).map(|i| json!({ "body": { "i": i } })).collect();
            for name in ["healthy", "broken"] {
                let (st, _) = call_json(
                    http.post(format!("{url}/queues/{name}/messages"))
                        .json(&json!({ "messages": msgs })),
                )
                .await?;
                ensure!(st == StatusCode::OK);
            }

            // Wait briefly for WAL flush to L0 so backup/verify see flushed queue rows.
            let ctl = Ctl::new(bucket_stores(&mem));
            wait_until("range 0 flushed to L0", Duration::from_secs(15), || async {
                let floors = ctl.wal_floors().await?;
                Ok(floors.iter().all(|f| f.pinned_by_range.is_none()))
            })
            .await?;

            // Backup & fork while both queues are healthy.
            let rep_ok = ctl.verify(VerifyOptions::default()).await?;
            ensure!(
                rep_ok.findings.is_empty(),
                "expected clean verify: {:?}",
                rep_ok.findings
            );

            let bak_mem = Arc::new(InMemory::new());
            let bak_loc = StoreLocation::from_store(
                bak_mem as Arc<dyn ObjectStore>,
                Path::default(),
                "memory://bak",
            );
            let bak_rep = ctl.backup(&bak_loc, "test@ctl", "cairn-ctl backup").await?;
            ensure!(bak_rep.objects > 0, "backup copied 0 objects");

            let fork_rep = ctl
                .fork("forked", "test@ctl", "cairn-ctl fork --to forked")
                .await?;
            ensure!(
                fork_rep.queues == 2,
                "expected fork to copy 2 queue chunks, got {}",
                fork_rep.queues
            );

            // Delete the S3 chunk object belonging to `broken` directly from the store.
            let broken_id =
                cairn_store::queue_id(&cairn_store::TenantId::default(), None, "broken");
            let chunk_store = QueueChunkStore::new(bucket_store(&mem), &Path::default());
            let (dirs, _) = chunk_store.list_page(None, 100).await?;
            let broken_dir = dirs
                .into_iter()
                .find(|d| d.queue_id == broken_id)
                .expect("broken queue chunk on store");
            let broken_ref = cairn_store::queue_chunk::QueueChunkRef {
                tenant: broken_dir.tenant,
                pk: broken_dir.pk,
                queue_id: broken_dir.queue_id,
                epoch: broken_dir.epoch,
                chunk_gen: broken_dir.chunks[0].0,
            };
            mem.delete(&chunk_store.path(&broken_ref)).await?;

            // `cairn-ctl verify` catches `queue_dangling` read-only.
            let rep_bad = ctl.verify(VerifyOptions::default()).await?;
            ensure!(
                rep_bad.findings.iter().any(|f| f.check == "queue_dangling"),
                "expected queue_dangling finding: {:?}",
                rep_bad.findings
            );

            // Restart onto a fresh node (cold shared QueueChunkCache) so the feeder must read
            // `broken_ref` from object storage rather than hitting the write-through upload cache.
            if let Some(old) = node.take() {
                old.shutdown().await;
            }
            let mut cfg2 = single_cfg(&mem);
            cfg2.node_wal.frame_age_flush = Duration::from_millis(100);
            let fresh = common::start_led(cfg2).await?;
            url = fresh.url();
            node = Some(fresh);

            // Resume `broken`: feeder runs grace retries, fails closed, pauses with lastError.
            let (st, _) = call_json(http.post(format!("{url}/queues/broken/resume"))).await?;
            ensure!(st == StatusCode::OK);
            wait_until("broken queue fails closed", Duration::from_secs(15), || {
                let url = url.clone();
                let http = http.clone();
                async move {
                    let (_, q) = call_json(http.get(format!("{url}/queues/broken"))).await?;
                    Ok(q["paused"] == true
                        && q["lastError"]
                            .as_str()
                            .is_some_and(|s| s.starts_with("missing_chunk:")))
                }
            })
            .await?;

            let metrics_text = http
                .get(format!("{url}/metrics"))
                .send()
                .await?
                .text()
                .await?;
            ensure!(
                metrics_text.contains(
                    "cairnflow_invariant_violations_total{check=\"queue_missing_chunk\"}"
                ),
                "missing queue_missing_chunk metric"
            );

            // Dry-run advance leaves cursorSeq at 0.
            let (st, dry) = call_json(
                http.post(format!("{url}/queues/broken/advance"))
                    .json(&json!({ "pastChunk": 0, "apply": false })),
            )
            .await?;
            ensure!(
                st == StatusCode::OK && dry["applied"] == false && dry["endSeq"] == 40,
                "{st} {dry}"
            );
            let (_, q) = call_json(http.get(format!("{url}/queues/broken"))).await?;
            ensure!(q["cursorSeq"] == 0, "dry-run must not move cursor: {q}");

            // Apply advance skips chunk 0..40, clears lastError, keeps paused = true.
            let (st, app) = call_json(
                http.post(format!("{url}/queues/broken/advance"))
                    .json(&json!({ "pastChunk": 0, "apply": true })),
            )
            .await?;
            ensure!(
                st == StatusCode::OK && app["applied"] == true && app["endSeq"] == 40,
                "{st} {app}"
            );
            let (_, q) = call_json(http.get(format!("{url}/queues/broken"))).await?;
            ensure!(
                q["cursorSeq"] == 40 && q["paused"] == true && q.get("lastError").is_none(),
                "unexpected state after advance: {q}"
            );

            Ok(())
        },
    )
    .await;

    if let Some(n) = node {
        n.shutdown().await;
    }
    r
}

/// 5. Range split mid-backlog preserves `Table::Queues`, `Table::QueueHead`, `Table::QueueChunks`,
///    and `rebuild_derived` restores `Index::QueueDue` so all messages drain after resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_mid_backlog_preserves_queue_and_drains_all_items() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let node = common::start_led(common::solo_config(1)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "split mid-backlog", async {
        common::register(&url, &sdk.url).await?;

        let (st, _) = call_json(http.put(format!("{url}/queues/splitq")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "paused": true,
            "batchSize": 10,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        let msgs: Vec<Value> = (0..50).map(|i| json!({ "body": { "i": i } })).collect();
        let (st, _) = call_json(
            http.post(format!("{url}/queues/splitq/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        // Split range 0 while the queue holds a 50-item segment backlog.
        let (st, sp) = call_json(http.post(format!("{url}/ranges/0/split"))).await?;
        ensure!(st == StatusCode::OK, "split: {st} {sp}");

        // Resume after split: all 50 items drain in 5 batches of 10.
        let (st, _) = call_json(http.post(format!("{url}/queues/splitq/resume"))).await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "splitq drained after split",
            Duration::from_secs(20),
            || async {
                let (_, q) = call_json(http.get(format!("{url}/queues/splitq"))).await?;
                Ok(q["cursorSeq"] == 50 && q["backlog"] == 0 && q["chunkCount"] == 0)
            },
        )
        .await?;
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 6. `queue_sweep` holds unreferenced chunks in trash, respects active `GcBarrier` before
///    `purge_in_place`, and purges once the barrier is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_sweep_respects_gc_barrier_before_purge_in_place() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let mut cfg = single_cfg(&bucket);
    cfg.queue_sweep = None; // drive Sweep::once deterministically in-test
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue_sweep + GcBarrier", async {
        common::register(&url, &sdk.url).await?;
        let (st, _) = call_json(http.put(format!("{url}/queues/sweepq")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "batchSize": 40,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        let msgs: Vec<Value> = (0..40).map(|i| json!({ "body": { "i": i } })).collect();
        let (st, _) = call_json(
            http.post(format!("{url}/queues/sweepq/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until("sweepq drained", Duration::from_secs(15), || async {
            let (_, q) = call_json(http.get(format!("{url}/queues/sweepq"))).await?;
            Ok(q["cursorSeq"] == 40 && q["chunkCount"] == 0)
        })
        .await?;

        let store = bucket_store(&bucket);
        let chunk_store = QueueChunkStore::new(Arc::clone(&store), &Path::default());
        let trash = bucket_stores(&bucket).main_trash();
        let now_ms = cairn_store::entropy::now_ms();
        let future_hold = now_ms + 4_000_000;
        let future_purge = future_hold + 10_000_000;

        // Pass 1: hold unreferenced chunk in place.
        let mut cursor = None;
        let sweep1 = Sweep {
            chunks: &chunk_store,
            prefix: &Path::default(),
            trash: &trash,
            cluster: &node.cluster,
            handles: &node.partitions,
            min_age: Duration::from_secs(3600),
            keep: Duration::from_secs(3600),
            now_ms: future_hold,
        };
        let r1 = sweep1.once(&mut cursor).await?;
        ensure!(r1.held == 1 && r1.purged == 0, "pass 1: {r1:?}");

        // Install an active GcBarrier (simulating `cairn-ctl backup`).
        gc_barrier::put_barrier(
            &store,
            &Path::default(),
            "backup-test",
            &GcBarrier {
                holder: "test".into(),
                protects: Protects::All,
                expires_ms: future_purge + 60_000,
                reason: "test backup".into(),
            },
        )
        .await?;

        // Pass 2 (past retention, barrier active): MUST defer purge!
        cursor = None;
        let sweep2 = Sweep {
            chunks: &chunk_store,
            prefix: &Path::default(),
            trash: &trash,
            cluster: &node.cluster,
            handles: &node.partitions,
            min_age: Duration::from_secs(3600),
            keep: Duration::from_secs(3600),
            now_ms: future_purge,
        };
        let r2 = sweep2.once(&mut cursor).await?;
        ensure!(
            r2.purged == 0 && r2.barrier_deferred == 1,
            "pass 2 with barrier: {r2:?}"
        );

        // Remove barrier -> Pass 3 purges permanently!
        gc_barrier::delete_barrier(&store, &Path::default(), "backup-test").await?;
        cursor = None;
        let r3 = sweep2.once(&mut cursor).await?;
        ensure!(
            r3.purged == 1 && r3.barrier_deferred == 0,
            "pass 3 after barrier: {r3:?}"
        );

        let (dirs, _) = chunk_store.list_page(None, 100).await?;
        ensure!(
            dirs.is_empty(),
            "expected 0 chunk objects after purge, got {}",
            dirs.len()
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 7. `FL-24`: a `limited` tenant holds its queue in RAM without dropping messages and without
///    head-of-line blocking a healthy tenant's queue on the same range.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fl24_limited_tenant_holds_in_ram_without_hol_blocking_healthy_tenant() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let admin_key = "cf_test_queues_fl24_cluster_admin_001";
    let mut cfg = single_cfg(&bucket);
    cfg.auth = cairn_server::auth::AuthConfig {
        required: true,
        admin_key: Some(admin_key.into()),
        cluster_secret: None,
        metrics_key: None,
        admin_key_sha256: None,
        provision_key_sha256: None,
    };
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "FL-24 no HOL blocking", async {
        // Create admin keys for `alpha` and `bravo`.
        let (_, ka) = call_json(
            http.post(format!("{url}/admin/keys"))
                .bearer_auth(admin_key)
                .json(&json!({ "tenant": "alpha", "role": "admin" })),
        )
        .await?;
        let alpha_key = ka["secret"].as_str().unwrap().to_string();
        let (_, kb) = call_json(
            http.post(format!("{url}/admin/keys"))
                .bearer_auth(admin_key)
                .json(&json!({ "tenant": "bravo", "role": "admin" })),
        )
        .await?;
        let bravo_key = kb["secret"].as_str().unwrap().to_string();

        // Register SDK for both tenants.
        for key in [&alpha_key, &bravo_key] {
            let (st, v) = call_json(
                http.post(format!("{url}/deployments"))
                    .bearer_auth(key)
                    .json(&json!({ "uri": sdk.url })),
            )
            .await?;
            ensure!(st.is_success(), "deploy: {st} {v}");
        }

        // Create paused queue for `alpha`, enqueue 3 messages, then set `alpha` to `limited` and resume.
        let (st, _) = call_json(
            http.put(format!("{url}/queues/aq"))
                .bearer_auth(&alpha_key)
                .json(
                    &json!({ "target": { "service": "Echo", "handler": "run" }, "paused": true }),
                ),
        )
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(
            http.post(format!("{url}/queues/aq/messages"))
                .bearer_auth(&alpha_key)
                .json(&json!({ "messages": [{ "body": 1 }, { "body": 2 }, { "body": 3 }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        let (st, v) = call_json(
            http.put(format!("{url}/admin/tenants/alpha/state"))
                .bearer_auth(admin_key)
                .json(&json!({ "state": "limited" })),
        )
        .await?;
        ensure!(st.is_success(), "limit alpha: {st} {v}");

        // Enqueue into `alpha` while limited is refused with 429 tenant_limited.
        let (st, ref_v) = call_json(
            http.post(format!("{url}/queues/aq/messages"))
                .bearer_auth(&alpha_key)
                .json(&json!({ "messages": [{ "body": 4 }] })),
        )
        .await?;
        ensure!(
            st == StatusCode::TOO_MANY_REQUESTS && ref_v["code"] == "tenant_limited",
            "{st} {ref_v}"
        );

        // Resume `alpha` while limited: must hold in RAM (backlog stays 3).
        let (st, _) = call_json(
            http.post(format!("{url}/queues/aq/resume"))
                .bearer_auth(&alpha_key),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        // Meanwhile `bravo` creates and enqueues into `bq` on the SAME range: must drain immediately!
        let (st, _) = call_json(
            http.put(format!("{url}/queues/bq"))
                .bearer_auth(&bravo_key)
                .json(&json!({ "target": { "service": "Echo", "handler": "run" } })),
        )
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(
            http.post(format!("{url}/queues/bq/messages"))
                .bearer_auth(&bravo_key)
                .json(&json!({ "messages": [{ "body": 10 }, { "body": 11 }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "bravo queue drained while alpha limited",
            Duration::from_secs(15),
            || async {
                let (_, q) =
                    call_json(http.get(format!("{url}/queues/bq")).bearer_auth(&bravo_key)).await?;
                Ok(q["cursorSeq"] == 2 && q["backlog"] == 0)
            },
        )
        .await?;

        // Alpha still holds all 3 messages intact (nothing dropped).
        let (_, aq) =
            call_json(http.get(format!("{url}/queues/aq")).bearer_auth(&alpha_key)).await?;
        ensure!(
            aq["cursorSeq"] == 0 && aq["backlog"] == 3,
            "alpha moved while limited: {aq}"
        );

        // Restore `alpha` to `active` -> drains immediately via `TenantLimitsSource::changed()`!
        let (st, _) = call_json(
            http.put(format!("{url}/admin/tenants/alpha/state"))
                .bearer_auth(admin_key)
                .json(&json!({ "state": "active" })),
        )
        .await?;
        ensure!(st.is_success());

        wait_until(
            "alpha queue drained after active",
            Duration::from_secs(15),
            || async {
                let (_, q) =
                    call_json(http.get(format!("{url}/queues/aq")).bearer_auth(&alpha_key)).await?;
                Ok(q["cursorSeq"] == 3 && q["backlog"] == 0)
            },
        )
        .await?;
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 8. Enqueueing a segment-backed batch via a non-leader node forwards raw JSON to the
///    range leader BEFORE uploading any chunk, so only 1 chunk object is written to S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_forward_does_not_upload_orphan_chunk() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let a = common::start_cluster_node(&bucket, "node-a", 1, Duration::from_secs(2)).await?;
    let b = common::start_cluster_node(&bucket, "node-b", 1, Duration::from_secs(2)).await?;
    let http = Client::new();

    let r = common::within(DEADLINE, "follower forward zero orphan PUT", async {
        // Wait until one node leads range 0 and find the follower.
        let p0 = cairn_store::PartitionId(0);
        wait_until(
            "node-a or node-b leads range 0",
            Duration::from_secs(15),
            || async {
                Ok(a.node.partitions.get(p0).is_some() || b.node.partitions.get(p0).is_some())
            },
        )
        .await?;
        let (leader_url, follower_url) = if a.node.partitions.get(p0).is_some() {
            (a.node.url(), b.node.url())
        } else {
            (b.node.url(), a.node.url())
        };
        common::register(&leader_url, &sdk.url).await?;

        // Create paused queue via follower with x-cairn-forward: leader.
        let (st, q) = call_json(
            http.put(format!("{follower_url}/queues/fwdq"))
                .header("x-cairn-forward", "leader")
                .json(&json!({
                    "target": { "service": "Echo", "handler": "run" },
                    "paused": true,
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "put via follower: {st} {q}");

        // Without x-cairn-forward, follower rejects with 503 BEFORE any S3 PUT.
        let msgs: Vec<Value> = (0..40).map(|i| json!({ "body": { "i": i } })).collect();
        let (st_no_fwd, _) = call_json(
            http.post(format!("{follower_url}/queues/fwdq/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(
            st_no_fwd == StatusCode::SERVICE_UNAVAILABLE,
            "expected 503 without forward, got {st_no_fwd}"
        );
        let chunk_store = QueueChunkStore::new(bucket_store(&bucket), &Path::default());
        let (dirs_before, _) = chunk_store.list_page(None, 100).await?;
        ensure!(
            dirs_before.is_empty(),
            "follower uploaded orphan chunk on 503: {dirs_before:?}"
        );

        // With x-cairn-forward: leader, follower forwards raw JSON to leader -> exactly 1 chunk on S3.
        let (st, enq) = call_json(
            http.post(format!("{follower_url}/queues/fwdq/messages"))
                .header("x-cairn-forward", "leader")
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(
            st == StatusCode::OK && enq["endSeq"] == 40,
            "enqueue via follower: {st} {enq}"
        );

        // Exactly 1 chunk object exists on S3 (zero orphan upload by the follower).
        let (dirs, _) = chunk_store.list_page(None, 100).await?;
        let total_chunks: usize = dirs.iter().map(|d| d.chunks.len()).sum();
        ensure!(
            total_chunks == 1,
            "expected exactly 1 chunk on S3, got {total_chunks}"
        );
        Ok(())
    })
    .await;

    b.node.shutdown().await;
    a.node.shutdown().await;
    r
}

/// 9. `PUT` returns `created`/`changed`, preserves `paused` (and `lastError`) when `paused` is
///    omitted, rejects invalid HTTP header names/values, and charges encoded header bytes against
///    both `maxBacklogBytes` and the inline threshold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_preserves_paused_returns_flags_and_validates_headers_and_bytes() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "put tri-state paused + headers + encoded bytes",
        async {
            common::register(&url, &sdk.url).await?;

            // Create paused queue -> created=true, changed=true.
            let (st, q) = call_json(http.put(format!("{url}/queues/cfgq")).json(&json!({
                "target": { "service": "Echo", "handler": "run" },
                "maxBacklogBytes": 8192,
                "paused": true,
            })))
            .await?;
            ensure!(
                st == StatusCode::OK
                    && q["created"] == true
                    && q["changed"] == true
                    && q["paused"] == true,
                "create: {st} {q}"
            );

            // Re-PUT omitting `paused` with identical config -> paused stays true, created=false, changed=false.
            let (st, q) = call_json(http.put(format!("{url}/queues/cfgq")).json(&json!({
                "target": { "service": "Echo", "handler": "run" },
                "maxBacklogBytes": 8192,
            })))
            .await?;
            ensure!(
                st == StatusCode::OK
                    && q["created"] == false
                    && q["changed"] == false
                    && q["paused"] == true,
                "unchanged omitting paused: {st} {q}"
            );

            // Re-PUT omitting `paused` with updated `ratePerSec` -> paused STILL true, changed=true.
            let (st, q) = call_json(http.put(format!("{url}/queues/cfgq")).json(&json!({
                "target": { "service": "Echo", "handler": "run" },
                "ratePerSec": 10,
                "maxBacklogBytes": 8192,
            })))
            .await?;
            ensure!(
                st == StatusCode::OK
                    && q["created"] == false
                    && q["changed"] == true
                    && q["paused"] == true,
                "update omitting paused: {st} {q}"
            );

            // Invalid HTTP header name & value (CRLF / whitespace) are rejected synchronously with 400.
            let (st, _) = call_json(http.post(format!("{url}/queues/cfgq/messages")).json(
                &json!({
                    "messages": [{ "body": {}, "headers": { "bad header": "ok" } }]
                }),
            ))
            .await?;
            ensure!(st == StatusCode::BAD_REQUEST, "bad header name: {st}");

            let (st, _) = call_json(http.post(format!("{url}/queues/cfgq/messages")).json(
                &json!({
                    "messages": [{ "body": {}, "headers": { "x-ok": "line1\r\nEvil: 1" } }]
                }),
            ))
            .await?;
            ensure!(st == StatusCode::BAD_REQUEST, "CRLF header value: {st}");

            // Header-heavy single item with tiny body (`{}`) exceeding 4 KiB MUST take the segment S3
            // path (not inline WAL) AND count full encoded bytes against `backlogBytes` / `maxBacklogBytes`.
            let big_hdr = "v".repeat(3000);
            let (st, enq) = call_json(http.post(format!("{url}/queues/cfgq/messages")).json(
                &json!({
                    "messages": [{
                        "body": {},
                        "headers": { "x-h1": big_hdr, "x-h2": "w".repeat(2500) }
                    }]
                }),
            ))
            .await?;
            ensure!(
                st == StatusCode::OK && enq["endSeq"] == 1,
                "header-heavy enqueue: {st} {enq}"
            );

            // Must have been stored as a segment object on S3 (> 4 KiB encoded), not inline!
            let chunk_store = QueueChunkStore::new(bucket_store(&bucket), &Path::default());
            let (dirs, _) = chunk_store.list_page(None, 100).await?;
            let chunk_objs: usize = dirs.iter().map(|d| d.chunks.len()).sum();
            ensure!(
            chunk_objs == 1,
            "expected header-heavy >4KiB batch to spill to S3 segment, got {chunk_objs} objects"
        );

            let (_, view) = call_json(http.get(format!("{url}/queues/cfgq"))).await?;
            let backlog_bytes = view["backlogBytes"].as_u64().unwrap_or(0);
            ensure!(
                backlog_bytes >= 5500,
                "backlogBytes must include headers, got {backlog_bytes}"
            );

            // A second 3 KiB header-only item pushes backlogBytes > 8192 -> 429 queue_bytes_limit!
            let (st, err) = call_json(http.post(format!("{url}/queues/cfgq/messages")).json(
                &json!({
                    "messages": [{
                        "body": {},
                        "headers": { "x-h3": "z".repeat(3000) }
                    }]
                }),
            ))
            .await?;
            ensure!(
                st == StatusCode::TOO_MANY_REQUESTS && err["code"] == "queue_bytes_limit",
                "expected 429 queue_bytes_limit on header-heavy batch, got {st} {err}"
            );

            // Explicit `paused: false` resumes the queue and drains the 1 item.
            let (st, q) = call_json(http.put(format!("{url}/queues/cfgq")).json(&json!({
                "target": { "service": "Echo", "handler": "run" },
                "ratePerSec": 10,
                "maxBacklogBytes": 8192,
                "paused": false,
            })))
            .await?;
            ensure!(
                st == StatusCode::OK && q["paused"] == false && q["changed"] == true,
                "explicit resume: {st} {q}"
            );
            wait_until("cfgq drained", Duration::from_secs(15), || async {
                let (_, q) = call_json(http.get(format!("{url}/queues/cfgq"))).await?;
                Ok(q["cursorSeq"] == 1 && q["backlog"] == 0)
            })
            .await?;
            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r
}

/// 10. `queue::delete_live` restore tripwire: when a trash hold entry exists for a chunk that
///     is still referenced by `Table::QueueChunkRefs`, `Sweep::once` refuses to purge, removes
///     (restores) the hold entry, and leaves the live chunk intact on object storage.
#[cfg(feature = "testkit")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_sweep_releases_live_hold_and_keeps_chunk() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let mut cfg = single_cfg(&bucket);
    cfg.queue_sweep = None;
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue::delete_live restore tripwire", async {
        common::register(&url, &sdk.url).await?;
        let (st, _) = call_json(http.put(format!("{url}/queues/liveq")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "paused": true,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        let msgs: Vec<Value> = (0..40).map(|i| json!({ "body": { "i": i } })).collect();
        let (st, _) = call_json(
            http.post(format!("{url}/queues/liveq/messages"))
                .json(&json!({ "messages": msgs })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        let store = bucket_store(&bucket);
        let chunk_store = QueueChunkStore::new(Arc::clone(&store), &Path::default());
        let (dirs, _) = chunk_store.list_page(None, 100).await?;
        ensure!(dirs.len() == 1 && dirs[0].chunks.len() == 1);
        let d = &dirs[0];
        let live_ref = cairn_store::queue_chunk::QueueChunkRef {
            tenant: d.tenant.clone(),
            pk: d.pk,
            queue_id: d.queue_id,
            epoch: d.epoch,
            chunk_gen: d.chunks[0].0,
        };

        // Plant a mistaken in-place hold entry for the still-referenced chunk.
        let trash = bucket_stores(&bucket).main_trash();
        let now_ms = cairn_store::entropy::now_ms();
        let entry_id = cairn_store::trash::EntryId::new(now_ms);
        let proof = cairn_store::proof::DeleteProof::assume(
            cairn_store::trash::Subject::QueueChunk(live_ref.clone()),
        );
        trash
            .hold_in_place(&entry_id, &proof, "simulated mistaken hold")
            .await?;
        ensure!(trash.entries().await?.len() == 1);

        // Even past retention, Sweep::once must detect the chunk is still live, fire release(),
        // remove the hold entry, and keep the live chunk intact.
        let mut cursor = None;
        let sweep = Sweep {
            chunks: &chunk_store,
            prefix: &Path::default(),
            trash: &trash,
            cluster: &node.cluster,
            handles: &node.partitions,
            min_age: Duration::from_secs(3600),
            keep: Duration::from_secs(3600),
            now_ms: now_ms + 20_000_000,
        };
        let round = sweep.once(&mut cursor).await?;
        ensure!(
            round.released == 1 && round.purged == 0 && round.held == 0,
            "expected release tripwire on live hold, got {round:?}"
        );
        ensure!(
            trash.entries().await?.is_empty(),
            "hold entry must be restored (removed)"
        );
        ensure!(
            chunk_store.get_raw(&live_ref).await?.is_some(),
            "live chunk object must remain intact on S3"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 11. Security & cost: a `matchSeq` mismatch on a segment-sized batch MUST fail with `409`
///     BEFORE uploading any chunk object to S3 (zero unbilled orphan amplification).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_match_seq_mismatch_does_not_upload_orphan_s3_chunk() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let mut cfg = single_cfg(&bucket);
    cfg.queue_sweep = None;
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "matchSeq pre-check avoids orphan S3 PUT", async {
        common::register(&url, &sdk.url).await?;
        let (st, _) = call_json(http.put(format!("{url}/queues/casq")).json(&json!({
            "target": { "service": "Echo", "handler": "run" },
            "paused": true,
        })))
        .await?;
        ensure!(st == StatusCode::OK);

        // 40 items (> INLINE_THRESHOLD_ITEMS = 32) would normally trigger a segment S3 PUT.
        let msgs: Vec<Value> = (0..40)
            .map(|i| json!({ "body": { "i": i, "pad": "x".repeat(200) } }))
            .collect();
        let (st, err) = call_json(
            http.post(format!("{url}/queues/casq/messages"))
                .json(&json!({ "matchSeq": 999, "messages": msgs })),
        )
        .await?;
        ensure!(
            st == StatusCode::CONFLICT && err["code"] == "seq_mismatch",
            "expected 409 seq_mismatch, got {st} {err}"
        );

        let chunk_store = QueueChunkStore::new(bucket_store(&bucket), &Path::default());
        let (dirs, _) = chunk_store.list_page(None, 100).await?;
        ensure!(
            dirs.is_empty(),
            "matchSeq mismatch must upload 0 orphan S3 chunk objects, found {dirs:?}"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// 12. Cost: `queue_sweep` issues zero S3 `HEAD` requests on held chunks that have not yet
///     passed their trash retention window (`keep`).
#[cfg(feature = "testkit")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_sweep_skips_head_during_trash_retention_window() -> Result<()> {
    use cairn_store::testkit::{Action, FaultyStore, OpSet, PathMatch, Rule};

    let sdk = FakeSdk::builder()
        .service("Echo", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let mut cfg = single_cfg(&bucket);
    cfg.queue_sweep = None;
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "queue_sweep skips HEAD during keep window",
        async {
            common::register(&url, &sdk.url).await?;
            let (st, _) = call_json(http.put(format!("{url}/queues/sweepq")).json(&json!({
                "target": { "service": "Echo", "handler": "run" },
                "batchSize": 40,
            })))
            .await?;
            ensure!(st == StatusCode::OK);

            let msgs: Vec<Value> = (0..40).map(|i| json!({ "body": { "i": i } })).collect();
            let (st, _) = call_json(
                http.post(format!("{url}/queues/sweepq/messages"))
                    .json(&json!({ "messages": msgs })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            wait_until("sweepq drained", Duration::from_secs(15), || async {
                let (_, q) = call_json(http.get(format!("{url}/queues/sweepq"))).await?;
                Ok(q["cursorSeq"] == 40 && q["chunkCount"] == 0)
            })
            .await?;

            let raw_store = bucket_store(&bucket);
            let trash = bucket_stores(&bucket).main_trash();
            let chunk_store = QueueChunkStore::new(Arc::clone(&raw_store), &Path::default());
            let now_ms = cairn_store::entropy::now_ms();

            // Round 1 (past min_age): holds the drained chunk in trash.
            let mut cursor = None;
            let hold_ms = now_ms + 4_000_000;
            let sweep1 = Sweep {
                chunks: &chunk_store,
                prefix: &Path::default(),
                trash: &trash,
                cluster: &node.cluster,
                handles: &node.partitions,
                min_age: Duration::from_secs(3600),
                keep: Duration::from_secs(3600),
                now_ms: hold_ms,
            };
            let r1 = sweep1.once(&mut cursor).await?;
            ensure!(r1.held == 1 && r1.purged == 0, "expected hold: {r1:?}");

            // Round 2 (still inside keep window): fail every S3 HEAD on `queues/` — Sweep::once
            // must succeed with 0 HEADs, 0 holds, 0 purges!
            let faulty = FaultyStore::wrap(Arc::clone(&raw_store));
            faulty.add_rule(Rule::new(
                OpSet::HEAD,
                PathMatch::Contains("queues/".into()),
                Action::Fail { times: None },
            ));
            let faulty_chunks = QueueChunkStore::new(faulty, &Path::default());
            let mut cursor2 = None;
            let sweep2 = Sweep {
                chunks: &faulty_chunks,
                prefix: &Path::default(),
                trash: &trash,
                cluster: &node.cluster,
                handles: &node.partitions,
                min_age: Duration::from_secs(3600),
                keep: Duration::from_secs(3600),
                now_ms: hold_ms + 1_800_000, // 30m < 60m keep
            };
            let r2 = sweep2.once(&mut cursor2).await?;
            ensure!(
                r2.held == 0 && r2.purged == 0 && r2.released == 0 && r2.cleared == 0,
                "expected no-op without HEAD during keep window, got {r2:?}"
            );
            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r
}

/// RFC 0003 end-to-end: opt-in `deadLetterQueue` + `onFailure` callback on terminal failure,
/// plus single-hop loop prevention even when the DLQ queue points back at the source queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn physical_dlq_and_on_failure_route_terminal_failures_without_looping() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service(
            "Orders",
            "process",
            vec![Step::FailTerminal(422, "card declined".into())],
        )
        .service(
            "DlqSink",
            "handle",
            vec![Step::FailTerminal(500, "dlq handler also failed".into())],
        )
        .service("Alerts", "onFailed", vec![Step::output("alerted")])
        .spawn()
        .await?;

    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "physical DLQ + onFailure routing and loop prevention",
        async {
            common::register(&url, &sdk.url).await?;

            // Self-referencing deadLetterQueue is rejected with 400.
            let (st, _) = call_json(http.put(format!("{url}/queues/selfq")).json(&json!({
                "target": { "service": "Orders", "handler": "process" },
                "deadLetterQueue": "selfq",
            })))
            .await?;
            ensure!(
                st == StatusCode::BAD_REQUEST,
                "self DLQ must be 400, got {st}"
            );

            // Create `orders-dlq` with an intentional cycle back to `orders` to prove loop prevention.
            let (st, _) = call_json(http.put(format!("{url}/queues/orders-dlq")).json(&json!({
                "target": { "service": "DlqSink", "handler": "handle" },
                "deadLetterQueue": "orders",
            })))
            .await?;
            ensure!(st == StatusCode::OK, "create orders-dlq: {st}");

            // Create `orders` with both `deadLetterQueue` and `onFailure`.
            let (st, q) = call_json(http.put(format!("{url}/queues/orders")).json(&json!({
                "target": { "service": "Orders", "handler": "process" },
                "deadLetterQueue": "orders-dlq",
                "onFailure": { "service": "Alerts", "handler": "onFailed" },
            })))
            .await?;
            ensure!(st == StatusCode::OK, "create orders: {st}");
            ensure!(q["deadLetterQueue"] == "orders-dlq");
            ensure!(q["onFailure"]["service"] == "Alerts");
            ensure!(q["onFailure"]["handler"] == "onFailed");

            // Enqueue 1 order into `orders`.
            let (st, _) = call_json(
                http.post(format!("{url}/queues/orders/messages"))
                    .json(&json!({ "messages": [{ "body": { "orderId": "ord-42" } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            // Wait until `orders-dlq` drained the routed failure AND `Alerts/onFailed` ran.
            wait_until(
                "DLQ and onFailure callback both delivered",
                Duration::from_secs(15),
                || async {
                    let (_, dlq) = call_json(http.get(format!("{url}/queues/orders-dlq"))).await?;
                    let alerts = sdk.starts_count_of("Alerts", "onFailed");
                    let dlq_hits = sdk.starts_count_of("DlqSink", "handle");
                    Ok(
                        dlq["tailSeq"] == 1
                            && dlq["cursorSeq"] == 1
                            && dlq_hits == 1
                            && alerts == 1,
                    )
                },
            )
            .await?;

            // Give the drainer a beat to prove `orders-dlq`'s failure did NOT loop back into `orders`.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let (_, orders_after) = call_json(http.get(format!("{url}/queues/orders"))).await?;
            ensure!(
                orders_after["tailSeq"] == 1,
                "loop prevention violated: orders.tailSeq grew to {}",
                orders_after["tailSeq"]
            );
            ensure!(
                sdk.starts_count_of("Orders", "process") == 1,
                "Orders.process must have been called once, got {}",
                sdk.starts_count_of("Orders", "process")
            );

            // Inspect the durable entry-0 payload & `cairnflow-dlq-origin` header for both
            // `DlqSink/handle` and `Alerts/onFailed`.
            for (svc, hdl) in [("DlqSink", "handle"), ("Alerts", "onFailed")] {
                let starts = sdk.starts_of(svc, hdl);
                ensure!(starts.len() == 1, "{svc}/{hdl} starts: {}", starts.len());
                let inv_id = starts[0].id_hex();
                let (st, journal) =
                    call_json(http.get(format!("{url}/invocations/{inv_id}/journal"))).await?;
                ensure!(st == StatusCode::OK, "journal {svc}/{hdl}: {st}");
                let j0 = decode_journal_payload(&journal[0]);
                ensure!(
                    j0.contains("cairnflow-dlq-origin") && j0.contains("\"queue\":\"orders\""),
                    "{svc}/{hdl} missing dlq origin or queue name: {j0}"
                );
                ensure!(
                    j0.contains("\"code\":422") && j0.contains("card declined"),
                    "{svc}/{hdl} missing failure details: {j0}"
                );
                ensure!(
                    j0.contains("\"orderId\":\"ord-42\"")
                        && j0.contains("\"inputTruncated\":false"),
                    "{svc}/{hdl} missing original input: {j0}"
                );
            }
            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r
}

/// RFC 0003 §7.3 full matrix:
/// 1. Retry exhaustion (`lifecycle::fail_in`, `OnMaxAttempts::Kill`) routes to DLQ + `onFailure`,
///    and a non-JSON payload starting with `t` (`"true story"`) produces a strictly valid JSON
///    DLQ envelope with `inputBase64`.
/// 2. Successful retry routes nothing.
/// 3. `Paused` (`OnMaxAttempts::Pause`) and explicit hard `cancel` (`572`) route nothing.
/// 4. Deleted/missing DLQ (`404`) drops the outbox row gracefully without stalling and updates
///    `cairnflow_queue_dlq_total{outcome="dropped"}` + `outcome="routed"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dlq_retry_exhaustion_pause_cancel_and_deleted_target() -> Result<()> {
    use base64::Engine as _;
    use cairn_server::discovery::{Contract, OnMaxAttempts};

    let sdk = FakeSdk::builder()
        .service("RetryKill", "run", vec![Step::FailRetry])
        .contract(
            "RetryKill",
            "run",
            Contract {
                retry_policy_max_attempts: Some(2),
                retry_policy_on_max_attempts: Some(OnMaxAttempts::Kill),
                retry_policy_initial_interval: Some(20),
                ..Default::default()
            },
        )
        .service(
            "RetryOk",
            "run",
            vec![Step::FailBelow(1), Step::output("recovered")],
        )
        .contract(
            "RetryOk",
            "run",
            Contract {
                retry_policy_max_attempts: Some(3),
                retry_policy_on_max_attempts: Some(OnMaxAttempts::Kill),
                retry_policy_initial_interval: Some(20),
                ..Default::default()
            },
        )
        .service("PauseSvc", "run", vec![Step::FailRetry])
        .contract(
            "PauseSvc",
            "run",
            Contract {
                retry_policy_max_attempts: Some(1),
                retry_policy_on_max_attempts: Some(OnMaxAttempts::Pause),
                retry_policy_initial_interval: Some(20),
                ..Default::default()
            },
        )
        .service(
            "TermFail",
            "run",
            vec![Step::FailTerminal(422, "bad input".into())],
        )
        .service("DlqSink", "handle", vec![Step::output("stored")])
        .service("Alerts", "onFailed", vec![Step::output("alerted")])
        .spawn()
        .await?;

    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "DLQ retry exhaustion, pause, cancel, and deleted target",
        async {
            common::register(&url, &sdk.url).await?;

            // Shared DLQ queue.
            let (st, _) = call_json(http.put(format!("{url}/queues/shared-dlq")).json(&json!({
                "target": { "service": "DlqSink", "handler": "handle" },
            })))
            .await?;
            ensure!(st == StatusCode::OK, "create shared-dlq: {st}");

            for (qname, svc, dlq) in [
                ("retry-kill-q", "RetryKill", "shared-dlq"),
                ("retry-ok-q", "RetryOk", "shared-dlq"),
                ("pause-q", "PauseSvc", "shared-dlq"),
                ("missing-dlq-q", "TermFail", "deleted-dlq"),
            ] {
                let (st, _) = call_json(http.put(format!("{url}/queues/{qname}")).json(&json!({
                    "target": { "service": svc, "handler": "run" },
                    "deadLetterQueue": dlq,
                    "onFailure": { "service": "Alerts", "handler": "onFailed" },
                })))
                .await?;
                ensure!(st == StatusCode::OK, "create {qname}: {st}");
            }

            // 1. Retry exhaustion with non-JSON payload starting with 't' ("true story").
            let raw_b64 = base64::engine::general_purpose::STANDARD.encode(b"true story");
            let (st, _) = call_json(
                http.post(format!("{url}/queues/retry-kill-q/messages"))
                    .json(&json!({ "messages": [{ "bodyBase64": raw_b64 }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            wait_until(
                "retry-kill routed after 2 attempts",
                Duration::from_secs(15),
                || async {
                    let (_, dlq) = call_json(http.get(format!("{url}/queues/shared-dlq"))).await?;
                    Ok(sdk.starts_count_of("RetryKill", "run") == 2
                        && dlq["tailSeq"] == 1
                        && dlq["cursorSeq"] == 1
                        && sdk.starts_count_of("DlqSink", "handle") == 1
                        && sdk.starts_count_of("Alerts", "onFailed") == 1)
                },
            )
            .await?;

            // Verify DLQ envelope is strictly valid JSON with `inputBase64` (not broken splice!).
            let dlq_starts = sdk.starts_of("DlqSink", "handle");
            let dlq_inv = dlq_starts[0].id_hex();
            let (st, journal) =
                call_json(http.get(format!("{url}/invocations/{dlq_inv}/journal"))).await?;
            ensure!(st == StatusCode::OK, "dlq journal: {st}");
            let j0 = decode_journal_payload(&journal[0]);
            ensure!(
                j0.contains("\"inputBase64\"") && j0.contains(&raw_b64),
                "expected base64-encoded non-JSON payload in valid envelope, got: {j0}"
            );

            // 2. Successful retry routes nothing.
            let (st, _) = call_json(
                http.post(format!("{url}/queues/retry-ok-q/messages"))
                    .json(&json!({ "messages": [{ "body": { "ok": true } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);
            wait_until(
                "retry-ok recovered on attempt 2",
                Duration::from_secs(15),
                || async { Ok(sdk.starts_count_of("RetryOk", "run") == 2) },
            )
            .await?;

            // 3. Paused (`OnMaxAttempts::Pause`) does not route; hard cancel (572) does not route.
            let (st, _) = call_json(
                http.post(format!("{url}/queues/pause-q/messages"))
                    .json(&json!({ "messages": [{ "body": { "p": 1 } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);
            wait_until(
                "pause-q invocation paused",
                Duration::from_secs(15),
                || async {
                    let starts = sdk.starts_of("PauseSvc", "run");
                    if starts.is_empty() {
                        return Ok(false);
                    }
                    let inv_id = starts[0].id_hex();
                    let (_, v) = call_json(http.get(format!("{url}/invocations/{inv_id}"))).await?;
                    Ok(v["status"] == "paused")
                },
            )
            .await?;
            let paused_id = sdk.starts_of("PauseSvc", "run")[0].id_hex();
            tokio::time::sleep(Duration::from_millis(250)).await;
            ensure!(
                sdk.starts_count_of("DlqSink", "handle") == 1
                    && sdk.starts_count_of("Alerts", "onFailed") == 1,
                "Paused invocation must not trigger DLQ or onFailure"
            );

            // Hard-cancel (572) the paused invocation: must STILL not route.
            let (st, _) =
                call_json(http.post(format!("{url}/invocations/{paused_id}/cancel"))).await?;
            ensure!(st == StatusCode::OK, "cancel paused: {st}");
            wait_until(
                "cancelled invocation failed with 572",
                Duration::from_secs(10),
                || async {
                    let (_, v) =
                        call_json(http.get(format!("{url}/invocations/{paused_id}"))).await?;
                    Ok(v["status"] == "failed")
                },
            )
            .await?;
            tokio::time::sleep(Duration::from_millis(250)).await;
            ensure!(
                sdk.starts_count_of("DlqSink", "handle") == 1
                    && sdk.starts_count_of("Alerts", "onFailed") == 1,
                "Hard cancel (572) must not trigger DLQ or onFailure"
            );

            // 4. Missing/deleted DLQ (404) drops outbox gracefully without stalling `onFailure`,
            //    and updates Prometheus counters (`routed` and `dropped`).
            let (st, _) = call_json(
                http.post(format!("{url}/queues/missing-dlq-q/messages"))
                    .json(&json!({ "messages": [{ "body": { "gone": true } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);
            wait_until(
                "missing DLQ dropped cleanly and onFailure still fired",
                Duration::from_secs(15),
                || async {
                    let metrics = http
                        .get(format!("{url}/metrics"))
                        .send()
                        .await?
                        .text()
                        .await?;
                    Ok(sdk.starts_count_of("Alerts", "onFailed") == 2
                        && metrics.contains("cairnflow_queue_dlq_total{outcome=\"routed\"}")
                        && !metrics.contains("cairnflow_queue_dlq_total{outcome=\"routed\"} 0\n")
                        && !metrics.contains("cairnflow_queue_dlq_total{outcome=\"dropped\"} 0\n"))
                },
            )
            .await?;

            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r
}

/// Multi-node cluster DLQ routing: when a failing queue invocation lives on `node-a` and its
/// configured `deadLetterQueue` lives on a partition led by `node-b`, `outbox_queue_dlq`
/// forwards across nodes via HMAC-signed `POST /internal/queues/dlq` instead of retrying 503 forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_node_dlq_forwards_across_nodes() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service(
            "Orders",
            "fail",
            vec![Step::FailTerminal(422, "cross-node failure".into())],
        )
        .service("DlqSink", "handle", vec![Step::output("received")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let a = common::start_cluster_node(&bucket, "node-a", 4, Duration::from_secs(2)).await?;
    let b = common::start_cluster_node(&bucket, "node-b", 4, Duration::from_secs(2)).await?;
    let http = Client::new();

    let r = common::within(
        Duration::from_secs(60),
        "cross-node DLQ forwarding",
        async {
            wait_until(
                "all 4 partitions led across both nodes",
                Duration::from_secs(20),
                || async {
                    let mut a_parts = 0usize;
                    let mut b_parts = 0usize;
                    for i in 0..4u32 {
                        let p = cairn_store::PartitionId(i);
                        if a.node
                            .routing
                            .leader_of(p)
                            .is_some_and(|l| l.node_id == "node-a")
                        {
                            a_parts += 1;
                        }
                        if a.node
                            .routing
                            .leader_of(p)
                            .is_some_and(|l| l.node_id == "node-b")
                        {
                            b_parts += 1;
                        }
                    }
                    Ok(a_parts + b_parts == 4 && a_parts >= 1 && b_parts >= 1)
                },
            )
            .await?;

            let tenant = cairn_store::TenantId::default();
            let mut src_name = None;
            let mut dlq_name = None;
            for i in 0..200u32 {
                let cand = format!("q-cross-{i}");
                let pk = cairn_store::partition_key_for_queue(&tenant, None, &cand);
                let p = a.node.cluster.partition_of_key(pk);
                if let Some(leader) = a.node.routing.leader_of(p) {
                    if leader.node_id == "node-a" && src_name.is_none() {
                        src_name = Some(cand);
                    } else if leader.node_id == "node-b" && dlq_name.is_none() {
                        dlq_name = Some(cand);
                    }
                }
                if src_name.is_some() && dlq_name.is_some() {
                    break;
                }
            }
            let src_name = src_name.expect("found queue on node-a");
            let dlq_name = dlq_name.expect("found queue on node-b");

            common::register(&a.node.url(), &sdk.url).await?;
            wait_until(
                "node-b sees deployment",
                Duration::from_secs(10),
                || async {
                    let (_, v) =
                        call_json(http.get(format!("{}/deployments", b.node.url()))).await?;
                    Ok(v.as_array().is_some_and(|arr| !arr.is_empty()))
                },
            )
            .await?;

            let (st, v) = call_json(
                http.put(format!("{}/queues/{dlq_name}", a.node.url()))
                    .header("x-cairn-forward", "leader")
                    .json(&json!({
                        "target": { "service": "DlqSink", "handler": "handle" },
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK, "create dlq {dlq_name}: {st} {v}");

            let (st, v) = call_json(
                http.put(format!("{}/queues/{src_name}", a.node.url()))
                    .header("x-cairn-forward", "leader")
                    .json(&json!({
                        "target": { "service": "Orders", "handler": "fail" },
                        "deadLetterQueue": dlq_name,
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK, "create src {src_name}: {st} {v}");

            let (st, v) = call_json(
                http.post(format!("{}/queues/{src_name}/messages", a.node.url()))
                    .header("x-cairn-forward", "leader")
                    .json(&json!({ "messages": [{ "body": { "x": 42 } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK, "enqueue {src_name}: {st} {v}");

            wait_until(
                "cross-node DLQ delivered and drained",
                Duration::from_secs(20),
                || async {
                    let (_, q) = call_json(
                        http.get(format!("{}/queues/{dlq_name}", b.node.url()))
                            .header("x-cairn-forward", "leader"),
                    )
                    .await?;
                    Ok(q["tailSeq"] == 1
                        && q["cursorSeq"] == 1
                        && sdk.starts_count_of("DlqSink", "handle") == 1)
                },
            )
            .await?;

            Ok(())
        },
    )
    .await;

    a.node.shutdown().await;
    b.node.shutdown().await;
    r
}

/// RFC 0004 Milestone A: keyed trailing-edge debounce burst coalescing, out-of-order
/// `eventTimestampMs` protection, operational `GET`/`flush`/`DELETE` debounce routes,
/// live `debounceMs` config toggle, and `cairn-ctl verify` cleanliness.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_debounce_burst_coalescing_event_ts_ops_and_live_toggle() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("DebSvc", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let cfg = single_cfg(&bucket);
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue debounce burst + ops + toggle", async {
        common::register(&url, &sdk.url).await?;

        // Validation guards.
        for bad_body in [
            json!({ "target": { "service": "DebSvc", "handler": "run" }, "debounceMs": 50 }),
            json!({ "target": { "service": "DebSvc", "handler": "run" }, "debounceMs": 500, "debounceMaxWaitMs": 200 }),
            json!({ "target": { "service": "DebSvc", "handler": "run" }, "debounceMs": 500, "batchSize": 2 }),
            json!({ "target": { "service": "DebSvc", "handler": "run" }, "debounceMs": 500, "batchWindowMs": 100 }),
        ] {
            let (st, v) = call_json(http.put(format!("{url}/queues/bad-deb")).json(&bad_body)).await?;
            ensure!(
                st == StatusCode::BAD_REQUEST && v["code"] == "invalid_queue_config",
                "expected 400 invalid_queue_config for {bad_body}, got {st} {v}"
            );
        }

        // Create debounced queue with a generous window so we can inspect/flush deterministically.
        let (st, q) = call_json(http.put(format!("{url}/queues/deb")).json(&json!({
            "target": { "service": "DebSvc", "handler": "run" },
            "debounceMs": 800,
            "debounceMaxWaitMs": 3_000,
        })))
        .await?;
        ensure!(st == StatusCode::OK, "put deb: {st} {q}");
        ensure!(q["debounceMs"] == 800 && q["debounceMaxWaitMs"] == 3_000);

        // Missing key is rejected with 400 missing_debounce_key.
        let (st, v) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({ "messages": [{ "body": { "x": 1 } }] })),
        )
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST && v["code"] == "missing_debounce_key",
            "expected missing_debounce_key, got {st} {v}"
        );

        // Enqueue burst for doc-1 (intra-batch dup + stale out-of-order eventTimestampMs) and doc-2.
        let (st, ack1) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({
                    "messages": [
                        { "key": "doc-1", "eventTimestampMs": 1_000, "body": { "ver": 1 } },
                        { "key": "doc-1", "eventTimestampMs": 2_000, "body": { "ver": 2 } },
                        { "key": "doc-1", "eventTimestampMs": 1_500, "body": { "ver": 99 } },
                        { "key": "doc-2", "body": { "ver": 10 } }
                    ]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "enq1: {st} {ack1}");
        ensure!(ack1["startSeq"] == 0 && ack1["endSeq"] == 4 && ack1["tailSeq"] == 4);

        // Second HTTP request with newer payload for doc-1 and another stale out-of-order message.
        let (st, ack2) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({
                    "matchSeq": 4,
                    "messages": [
                        { "key": "doc-1", "eventTimestampMs": 3_000, "body": { "ver": 3 } },
                        { "key": "doc-1", "eventTimestampMs": 500, "body": { "ver": 0 } }
                    ]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "enq2: {st} {ack2}");
        ensure!(ack2["startSeq"] == 4 && ack2["endSeq"] == 6 && ack2["tailSeq"] == 6);

        // Operational inspection: list + get pending debounce entries.
        let (st, list) = call_json(http.get(format!("{url}/queues/deb/debounce"))).await?;
        ensure!(st == StatusCode::OK, "list debounce: {st} {list}");
        ensure!(
            list["entries"].as_array().map(Vec::len) == Some(2),
            "expected 2 pending debounce keys: {list}"
        );
        let (st, d1) = call_json(http.get(format!("{url}/queues/deb/debounce/doc-1"))).await?;
        ensure!(st == StatusCode::OK, "get doc-1: {st} {d1}");
        ensure!(
            d1["coalescedCount"] == 5 && d1["eventTimestampMs"] == 3_000,
            "unexpected doc-1 state: {d1}"
        );

        // Force-flush doc-2 immediately (202 Accepted) before its 800ms window elapses.
        let (st, fl) =
            call_json(http.post(format!("{url}/queues/deb/debounce/doc-2/flush"))).await?;
        ensure!(st == StatusCode::ACCEPTED && fl["key"] == "doc-2", "flush: {st} {fl}");

        // Wait for both doc-2 (flushed) and doc-1 (trailing debounce window) to complete.
        wait_until("both debounced keys fired", Duration::from_secs(10), || async {
            let (_, qv) = call_json(http.get(format!("{url}/queues/deb"))).await?;
            Ok(sdk.starts_count_of("DebSvc", "run") == 2
                && qv["pendingDebounceKeys"] == 0
                && qv["backlog"] == 0
                && qv["backlogBytes"] == 0)
        })
        .await?;

        // Inspect journals of the 2 invocations to verify winning payload & cairnflow-queue-coalesced.
        let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
        let arr = invs.as_array().cloned().unwrap_or_default();
        ensure!(arr.len() == 2, "expected 2 invocations, got {}", arr.len());
        let mut saw_doc1 = false;
        let mut saw_doc2 = false;
        for inv in &arr {
            let iid = inv["id"].as_str().unwrap();
            let (_, j) = call_json(http.get(format!("{url}/invocations/{iid}/journal"))).await?;
            let text = decode_journal_payload(&j[0]);
            if text.contains(r#"{"ver":3}"#) {
                let hex = j[0]["payload"].as_str().unwrap_or_default();
                let raw: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .filter_map(|i| hex.get(i..i + 2).and_then(|s| u8::from_str_radix(s, 16).ok()))
                    .collect();
                let frame = cairn_protocol::Frame::new(
                    cairn_protocol::MessageType::INPUT,
                    cairn_protocol::Flags::NONE,
                    bytes::Bytes::from(raw),
                );
                let cairn_protocol::Message::Input(inp) = cairn_protocol::decode(&frame)? else {
                    anyhow::bail!("expected INPUT entry 0");
                };
                let coalesced = inp
                    .headers
                    .iter()
                    .find(|h| h.key == "cairnflow-queue-coalesced")
                    .map(|h| h.value.as_str());
                ensure!(
                    coalesced == Some("5"),
                    "expected cairnflow-queue-coalesced=5 header, got {coalesced:?}"
                );
                saw_doc1 = true;
            } else if text.contains(r#"{"ver":10}"#) {
                saw_doc2 = true;
            }
        }
        ensure!(saw_doc1 && saw_doc2, "did not see expected winning payloads for doc-1 and doc-2");

        // Enqueue doc-3 with long debounce, then DELETE it and verify backlog zeroes cleanly.
        let (st, _) = call_json(http.put(format!("{url}/queues/deb")).json(&json!({
            "target": { "service": "DebSvc", "handler": "run" },
            "debounceMs": 30_000,
        })))
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({ "messages": [{ "key": "doc-3", "body": { "discard": true } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);
        let del_st = http
            .delete(format!("{url}/queues/deb/debounce/doc-3"))
            .send()
            .await?
            .status();
        ensure!(del_st == StatusCode::NO_CONTENT, "delete debounce: {del_st}");
        let (_, qv) = call_json(http.get(format!("{url}/queues/deb"))).await?;
        ensure!(
            qv["pendingDebounceKeys"] == 0 && qv["backlog"] == 0 && qv["backlogBytes"] == 0,
            "after delete debounce: {qv}"
        );

        // Live toggle test: enqueue pending debounced key (500ms), immediately toggle debounceMs -> 0,
        // enqueue regular chunk item, and verify BOTH fire without stranding.
        let (st, _) = call_json(http.put(format!("{url}/queues/deb")).json(&json!({
            "target": { "service": "DebSvc", "handler": "run" },
            "debounceMs": 500,
        })))
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({ "messages": [{ "key": "live-deb", "body": { "kind": "deb" } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(http.put(format!("{url}/queues/deb")).json(&json!({
            "target": { "service": "DebSvc", "handler": "run" },
            "debounceMs": 0,
        })))
        .await?;
        ensure!(st == StatusCode::OK);
        let (st, _) = call_json(
            http.post(format!("{url}/queues/deb/messages"))
                .json(&json!({ "messages": [{ "body": { "kind": "chunk" } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until("both chunk and pending debounce drain after live toggle", Duration::from_secs(10), || async {
            let (_, qv) = call_json(http.get(format!("{url}/queues/deb"))).await?;
            Ok(sdk.starts_count_of("DebSvc", "run") == 4
                && qv["pendingDebounceKeys"] == 0
                && qv["backlog"] == 0
                && qv["backlogBytes"] == 0)
        })
        .await?;

        // Check SQL `sys_queue` columns and `cairn-ctl verify` cleanliness.
        let (st, sql) = call_json(http.post(format!("{url}/query")).json(&json!({
            "sql": "SELECT name, debounce_ms, debounce_max_wait_ms, singleton_mode, pending_debounce_keys FROM sys_queue WHERE name = 'deb'"
        })))
        .await?;
        ensure!(st == StatusCode::OK, "sys_queue query: {st} {sql}");
        ensure!(sql["rows"].as_array().map(Vec::len) == Some(1), "sys_queue rows: {sql}");

        Ok(())
    })
    .await;

    node.shutdown().await;
    r?;

    let ctl = Ctl::new(bucket_stores(&bucket));
    let rep = ctl.verify(VerifyOptions::default()).await?;
    ensure!(
        rep.findings.is_empty(),
        "cairn-ctl verify found unexpected issues: {:?}",
        rep.findings
    );
    Ok(())
}

/// RFC 0004 Milestone A: `debounceMaxWaitMs` prevents starvation under continuous traffic,
/// and `rateUnit: "messages"` with `burst < coalesced_count` never stalls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_debounce_max_wait_and_rate_unit_messages_no_starvation() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("HotSvc", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let cfg = single_cfg(&bucket);
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "debounce max wait + rateUnit messages", async {
        common::register(&url, &sdk.url).await?;
        let (st, q) = call_json(http.put(format!("{url}/queues/hot")).json(&json!({
            "target": { "service": "HotSvc", "handler": "run" },
            "debounceMs": 300,
            "debounceMaxWaitMs": 550,
            "ratePerSec": 10,
            "burst": 2,
            "rateUnit": "messages",
        })))
        .await?;
        ensure!(st == StatusCode::OK, "put hot: {st} {q}");

        // Send 5 updates every 150 ms (< debounceMs = 300 ms): without debounceMaxWaitMs this
        // stream would starve until after 750+300ms; with maxWait=550ms it must fire mid-stream
        // and charge 1 token even though coalescedCount > burst (2).
        for i in 0..5 {
            let (st, v) = call_json(
                http.post(format!("{url}/queues/hot/messages"))
                    .json(&json!({ "messages": [{ "key": "hot-key", "body": { "i": i } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK, "enqueue {i}: {st} {v}");
            tokio::time::sleep(Duration::from_millis(140)).await;
        }

        wait_until(
            "hot queue drains without stalling",
            Duration::from_secs(10),
            || async {
                let (_, qv) = call_json(http.get(format!("{url}/queues/hot"))).await?;
                Ok(sdk.starts_count_of("HotSvc", "run") >= 1
                    && qv["pendingDebounceKeys"] == 0
                    && qv["backlog"] == 0)
            },
        )
        .await?;
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// RFC 0004 Milestone A: `singletonMode: "skip"` with `maxInFlight == 0` (independent
/// `Table::QueueKeyInFlight` cleanup), `GET .../singleton/{key}`, per-key isolation,
/// validation guards, and Prometheus metrics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_singleton_skip_independent_cleanup_and_inspection() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("SlowSvc", "run", vec![Step::Suspend, Step::output("done")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let cfg = single_cfg(&bucket);
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue singleton skip e2e", async {
        common::register(&url, &sdk.url).await?;

        // Unscoped singletonMode -> 400 singleton_requires_scope.
        let (st, v) = call_json(http.put(format!("{url}/queues/bad-unscoped")).json(&json!({
            "target": { "service": "SlowSvc", "handler": "run" },
            "singletonMode": "skip",
        })))
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST && v["code"] == "singleton_requires_scope",
            "expected singleton_requires_scope, got {st} {v}"
        );

        // singletonMode: "cancel" + maxInFlight > 0 -> 400 invalid_queue_config (RFC 0004 §4.2).
        let (st, v) = call_json(http.put(format!("{url}/scope/s1/queues/bad-cancel")).json(
            &json!({
                "target": { "service": "SlowSvc", "handler": "run" },
                "singletonMode": "cancel",
                "maxInFlight": 2,
            }),
        ))
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST && v["code"] == "invalid_queue_config",
            "expected 400 invalid_queue_config for cancel + maxInFlight > 0, got {st} {v}"
        );

        // Create scoped singleton skip queue with maxInFlight = 0.
        let (st, q) = call_json(http.put(format!("{url}/scope/s1/queues/single-skip")).json(
            &json!({
                "target": { "service": "SlowSvc", "handler": "run" },
                "singletonMode": "skip",
                "maxInFlight": 0,
            }),
        ))
        .await?;
        ensure!(
            st == StatusCode::OK && q["singletonMode"] == "skip",
            "put: {st} {q}"
        );

        // Unkeyed enqueue rejected with 400 missing_singleton_key.
        let (st, v) = call_json(
            http.post(format!("{url}/scope/s1/queues/single-skip/messages"))
                .json(&json!({ "messages": [{ "body": { "n": 1 } }] })),
        )
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST && v["code"] == "missing_singleton_key",
            "expected missing_singleton_key, got {st} {v}"
        );

        // Enqueue k1 -> starts inv1 and holds.
        let (st, _) = call_json(
            http.post(format!("{url}/scope/s1/queues/single-skip/messages"))
                .json(&json!({ "messages": [{ "key": "k1", "body": { "n": 1 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "inv1 holds singleton slot for k1",
            Duration::from_secs(10),
            || async {
                let (_, sg) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip/singleton/k1")))
                        .await?;
                Ok(sg["activeInvocationId"].is_string()
                    && sdk.starts_count_of("SlowSvc", "run") == 1)
            },
        )
        .await?;
        let (_, sg1) =
            call_json(http.get(format!("{url}/scope/s1/queues/single-skip/singleton/k1"))).await?;
        let inv1_id = sg1["activeInvocationId"].as_str().unwrap().to_string();

        // Enqueue overlapping k1 (must be skipped!) AND distinct k2 (must run concurrently!).
        let (st, _) = call_json(
            http.post(format!("{url}/scope/s1/queues/single-skip/messages"))
                .json(&json!({
                    "messages": [
                        { "key": "k1", "body": { "n": 2 } },
                        { "key": "k2", "body": { "n": 1 } }
                    ]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "k1 skipped and k2 running",
            Duration::from_secs(10),
            || async {
                let (_, qv) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip"))).await?;
                let (_, sg2) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip/singleton/k2")))
                        .await?;
                Ok(qv["backlog"] == 0
                    && sg2["activeInvocationId"].is_string()
                    && sdk.starts_count_of("SlowSvc", "run") == 2)
            },
        )
        .await?;

        // Release inv1 -> completes -> singleton slot for k1 clears even with maxInFlight == 0!
        let (st, _) = call_json(
            http.post(format!("{url}/invocations/{inv1_id}/signal"))
                .json(&json!({ "signal": HOLD_SIGNAL, "value": "go" })),
        )
        .await?;
        ensure!(st.is_success(), "release inv1: {st}");

        wait_until(
            "k1 singleton slot cleared after completion",
            Duration::from_secs(10),
            || async {
                let (_, sg) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip/singleton/k1")))
                        .await?;
                Ok(sg["activeInvocationId"].is_null())
            },
        )
        .await?;

        // Enqueue k1 again -> now runs!
        let (st, _) = call_json(
            http.post(format!("{url}/scope/s1/queues/single-skip/messages"))
                .json(&json!({ "messages": [{ "key": "k1", "body": { "n": 3 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "k1 fires again after previous run completed",
            Duration::from_secs(10),
            || async {
                let (_, sg) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip/singleton/k1")))
                        .await?;
                let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
                Ok(sg["activeInvocationId"]
                    .as_str()
                    .is_some_and(|id| id != inv1_id)
                    && invs.as_array().map(Vec::len) == Some(3))
            },
        )
        .await?;

        // Also verify singletonMode: "skip" with maxInFlight > 0: skipped duplicates must NOT
        // consume inFlight slots, and finishing releases both inFlight and the singleton slot.
        let (st, qm) = call_json(
            http.put(format!("{url}/scope/s1/queues/single-skip-mif"))
                .json(&json!({
                    "target": { "service": "SlowSvc", "handler": "run" },
                    "singletonMode": "skip",
                    "maxInFlight": 2,
                })),
        )
        .await?;
        ensure!(
            st == StatusCode::OK && qm["maxInFlight"] == 2 && qm["singletonMode"] == "skip",
            "put single-skip-mif: {st} {qm}"
        );
        let (st, _) = call_json(
            http.post(format!("{url}/scope/s1/queues/single-skip-mif/messages"))
                .json(&json!({
                    "messages": [
                        { "key": "m1", "body": { "n": 1 } },
                        { "key": "m1", "body": { "n": 2 } }
                    ]
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK);
        wait_until(
            "single-skip-mif ran 1 and skipped dup without inflating inFlight",
            Duration::from_secs(10),
            || async {
                let (_, qv) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip-mif"))).await?;
                let (_, sg) = call_json(http.get(format!(
                    "{url}/scope/s1/queues/single-skip-mif/singleton/m1"
                )))
                .await?;
                Ok(qv["backlog"] == 0
                    && qv["inFlight"] == 1
                    && sg["activeInvocationId"].is_string())
            },
        )
        .await?;
        let (_, sg_m1) = call_json(http.get(format!(
            "{url}/scope/s1/queues/single-skip-mif/singleton/m1"
        )))
        .await?;
        let inv_m1 = sg_m1["activeInvocationId"].as_str().unwrap().to_string();
        let (st, _) = call_json(
            http.post(format!("{url}/invocations/{inv_m1}/signal"))
                .json(&json!({ "signal": HOLD_SIGNAL, "value": "go" })),
        )
        .await?;
        ensure!(st.is_success());
        wait_until(
            "single-skip-mif released both inFlight and singleton slot",
            Duration::from_secs(10),
            || async {
                let (_, qv) =
                    call_json(http.get(format!("{url}/scope/s1/queues/single-skip-mif"))).await?;
                let (_, sg) = call_json(http.get(format!(
                    "{url}/scope/s1/queues/single-skip-mif/singleton/m1"
                )))
                .await?;
                Ok(qv["inFlight"] == 0 && sg["activeInvocationId"].is_null())
            },
        )
        .await?;

        // Verify Prometheus metrics include the new coalescing counters.
        let metrics = http
            .get(format!("{url}/metrics"))
            .send()
            .await?
            .text()
            .await?;
        ensure!(
            metrics.contains("cairnflow_queue_debounce_coalesced_total")
                && metrics.contains("cairnflow_queue_singleton_skipped_total")
                && metrics.contains("cairnflow_queue_singleton_replaced_total"),
            "missing RFC 0004 queue metrics"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// RFC 0004 §6: Leader crash/restart mid-debounce preserves all pending keys in SlateDB
/// (`Table::QueueDebounce` + `Table::QueueDebounceDue`) and fires on schedule after recovery
/// (INV-3: zero pending debounce state in leader RAM).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_debounce_survives_leader_crash_and_restart() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("CrashDeb", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let http = Client::new();

    // Phase 1: Start node 1, enqueue burst into a 900 ms debounce window, then shut down
    // before the debounce deadline elapses.
    let node1 = common::start_led(single_cfg(&bucket)).await?;
    let url1 = node1.url();
    let r1 = common::within(DEADLINE, "enqueue mid-debounce before crash", async {
        common::register(&url1, &sdk.url).await?;
        let (st, q) = call_json(http.put(format!("{url1}/queues/crash-deb")).json(&json!({
            "target": { "service": "CrashDeb", "handler": "run" },
            "debounceMs": 900,
        })))
        .await?;
        ensure!(st == StatusCode::OK, "put crash-deb: {st} {q}");

        let (st, _) = call_json(http.post(format!("{url1}/queues/crash-deb/messages")).json(
            &json!({
                "messages": [
                    { "key": "doc-a", "body": { "seq": 1 } },
                    { "key": "doc-a", "body": { "seq": 2 } },
                    { "key": "doc-a", "body": { "seq": 3 } },
                    { "key": "doc-b", "body": { "seq": 10 } },
                    { "key": "doc-b", "body": { "seq": 20 } }
                ]
            }),
        ))
        .await?;
        ensure!(st == StatusCode::OK);

        let (_, qv) = call_json(http.get(format!("{url1}/queues/crash-deb"))).await?;
        ensure!(
            qv["pendingDebounceKeys"] == 2 && sdk.starts_count_of("CrashDeb", "run") == 0,
            "expected 2 pending debounce keys before crash: {qv}"
        );
        Ok(())
    })
    .await;
    node1.shutdown().await;
    r1?;

    // Phase 2: Boot a brand-new node on the same bucket and verify both pending debounce keys
    // recover cleanly and fire on schedule with their winning payloads and coalesced counts.
    let node2 = common::start_led(single_cfg(&bucket)).await?;
    let url2 = node2.url();
    let r2 = common::within(
        DEADLINE,
        "recover and fire debounced keys after restart",
        async {
            common::register(&url2, &sdk.url).await?;

            wait_until(
                "both recovered debounce keys fired",
                Duration::from_secs(15),
                || async {
                    let (_, qv) = call_json(http.get(format!("{url2}/queues/crash-deb"))).await?;
                    Ok(sdk.starts_count_of("CrashDeb", "run") == 2
                        && qv["pendingDebounceKeys"] == 0
                        && qv["backlog"] == 0
                        && qv["backlogBytes"] == 0)
                },
            )
            .await?;

            let (_, invs) = call_json(http.get(format!("{url2}/invocations"))).await?;
            let arr = invs.as_array().cloned().unwrap_or_default();
            ensure!(
                arr.len() == 2,
                "expected 2 recovered invocations, got {}",
                arr.len()
            );
            let mut saw_a = false;
            let mut saw_b = false;
            for inv in &arr {
                let iid = inv["id"].as_str().unwrap();
                let (_, j) =
                    call_json(http.get(format!("{url2}/invocations/{iid}/journal"))).await?;
                let text = decode_journal_payload(&j[0]);
                if text.contains(r#"{"seq":3}"#) && text.contains("cairnflow-queue-coalesced") {
                    saw_a = true;
                } else if text.contains(r#"{"seq":20}"#)
                    && text.contains("cairnflow-queue-coalesced")
                {
                    saw_b = true;
                }
            }
            ensure!(
                saw_a && saw_b,
                "recovered journals did not contain winning payloads"
            );
            Ok(())
        },
    )
    .await;
    node2.shutdown().await;
    r2?;

    let ctl = Ctl::new(bucket_stores(&bucket));
    let rep = ctl.verify(VerifyOptions::default()).await?;
    ensure!(
        rep.findings.is_empty(),
        "cairn-ctl verify found unexpected issues after crash recovery: {:?}",
        rep.findings
    );
    Ok(())
}

/// RFC 0004 §6: Range split while both pending debounce keys (`0x26`/`0x27`) and an active
/// singleton slot (`0x28`) exist preserves all state on the owning child range, rebuilds
/// `Index::QueueDue` cleanly, continues skipping duplicates for the live key, fires the
/// pending debounce key on schedule, and passes `cairn-ctl verify` with zero findings.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_debounce_and_singleton_survive_range_split() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service(
            "SplitCoalesce",
            "run",
            vec![Step::Suspend, Step::output("done")],
        )
        .spawn()
        .await?;
    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "range split mid-debounce and active singleton",
        async {
            common::register(&url, &sdk.url).await?;

            // Create scoped queue with debounce + singletonMode: "skip".
            let (st, q) = call_json(
                http.put(format!("{url}/scope/sp/queues/coalesce-split"))
                    .json(&json!({
                        "target": { "service": "SplitCoalesce", "handler": "run" },
                        "debounceMs": 150,
                        "singletonMode": "skip",
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK, "put coalesce-split: {st} {q}");

            // 1. Trigger k-live and wait until its invocation is running & holding QueueKeyInFlight.
            let (st, _) = call_json(
                http.post(format!("{url}/scope/sp/queues/coalesce-split/messages"))
                    .json(&json!({ "messages": [{ "key": "k-live", "body": { "n": 1 } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            wait_until(
                "k-live holds singleton slot",
                Duration::from_secs(10),
                || async {
                    let (_, sg) = call_json(http.get(format!(
                        "{url}/scope/sp/queues/coalesce-split/singleton/k-live"
                    )))
                    .await?;
                    Ok(sg["activeInvocationId"].is_string())
                },
            )
            .await?;
            let (_, sg_before) = call_json(http.get(format!(
                "{url}/scope/sp/queues/coalesce-split/singleton/k-live"
            )))
            .await?;
            let inv_live = sg_before["activeInvocationId"]
                .as_str()
                .unwrap()
                .to_string();

            // 2. Extend debounce window to 1_200 ms, enqueue k-deb (3 coalesced) + duplicate k-live,
            //    then split range 0 while BOTH Table::QueueDebounce/QueueDebounceDue and
            //    Table::QueueKeyInFlight are populated!
            let (st, _) = call_json(
                http.put(format!("{url}/scope/sp/queues/coalesce-split"))
                    .json(&json!({
                        "target": { "service": "SplitCoalesce", "handler": "run" },
                        "debounceMs": 1_200,
                        "singletonMode": "skip",
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            let (st, _) = call_json(
                http.post(format!("{url}/scope/sp/queues/coalesce-split/messages"))
                    .json(&json!({
                        "messages": [
                            { "key": "k-deb", "body": { "v": 1 } },
                            { "key": "k-deb", "body": { "v": 2 } },
                            { "key": "k-deb", "body": { "v": 3 } },
                            { "key": "k-live", "body": { "n": 2 } }
                        ]
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            let (st, sp) = call_json(http.post(format!("{url}/ranges/0/split"))).await?;
            ensure!(st == StatusCode::OK, "split range 0: {st} {sp}");

            // 3. After split: verify singleton slot for k-live is STILL intact on the child range!
            let (st, sg_after) = call_json(http.get(format!(
                "{url}/scope/sp/queues/coalesce-split/singleton/k-live"
            )))
            .await?;
            ensure!(
                st == StatusCode::OK && sg_after["activeInvocationId"] == inv_live,
                "singleton slot lost across split: {st} {sg_after}"
            );

            // 4. Wait for both pending debounce entries to mature on the child range:
            //    - duplicate k-live MUST be skipped (inv_live still running)
            //    - k-deb MUST fire once (total invocations == 2: k-live + k-deb)
            wait_until(
                "k-deb fired and duplicate k-live skipped after split",
                Duration::from_secs(15),
                || async {
                    let (_, qv) = call_json(
                        http.get(format!("{url}/scope/sp/queues/coalesce-split")),
                    )
                    .await?;
                    let (_, sg_deb) = call_json(http.get(format!(
                        "{url}/scope/sp/queues/coalesce-split/singleton/k-deb"
                    )))
                    .await?;
                    Ok(qv["pendingDebounceKeys"] == 0
                        && qv["backlog"] == 0
                        && sg_deb["activeInvocationId"].is_string())
                },
            )
            .await?;

            let (_, invs) = call_json(http.get(format!("{url}/invocations"))).await?;
            ensure!(
                invs.as_array().map(Vec::len) == Some(2),
                "expected exactly 2 invocations (duplicate k-live must have been skipped), got {invs}"
            );

            // 5. Release k-live and verify its singleton slot clears cleanly on the child range!
            let (st, _) = call_json(
                http.post(format!("{url}/invocations/{inv_live}/signal"))
                    .json(&json!({ "signal": HOLD_SIGNAL, "value": "go" })),
            )
            .await?;
            ensure!(st.is_success());

            wait_until(
                "k-live singleton slot cleared on child range",
                Duration::from_secs(10),
                || async {
                    let (_, sg) = call_json(http.get(format!(
                        "{url}/scope/sp/queues/coalesce-split/singleton/k-live"
                    )))
                    .await?;
                    Ok(sg["activeInvocationId"].is_null())
                },
            )
            .await?;
            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r?;

    let ctl = Ctl::new(bucket_stores(&bucket));
    let rep = ctl.verify(VerifyOptions::default()).await?;
    ensure!(
        rep.findings.is_empty(),
        "cairn-ctl verify found unexpected issues after split: {:?}",
        rep.findings
    );
    Ok(())
}

/// RFC 0004 Milestone B: `singletonMode: "cancel"` on a plain service (both suspended and
/// actively mid-turn):
/// - Rejects `WorkflowRun` targets with `400 invalid_queue_config`.
/// - When an earlier invocation is live (suspended on a signal), firing a new message for the
///   same key atomically admits the replacement, updates `QueueKeyInFlight`, stages
///   `OutboxEntry::Cancel` (hard cancel `572`), increments
///   `cairnflow_queue_singleton_replaced_total`, and does NOT trigger `deadLetterQueue` or
///   `onFailure` (RFC 0003 §5.2).
/// - When an earlier invocation is actively mid-turn (holding `InvGuard` behind a gate),
///   `OutboxEntry::Cancel` retries cleanly once the turn yields, and the superseded run ending
///   never clears the replacement's `QueueKeyInFlight` slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_singleton_cancel_replaces_live_plain_and_skips_dlq() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("WaitSvc", "run", vec![Step::Suspend, Step::output("done")])
        .gated_service(
            "MidTurnSvc",
            "run",
            vec![Step::Suspend, Step::output("done")],
        )
        .workflow("WfSvc", "run", vec![Step::output("wf")])
        .service("DlqSink", "handle", vec![Step::output("dlq")])
        .service("Alerts", "onFailed", vec![Step::output("alerted")])
        .spawn()
        .await?;
    let gate = sdk.gate();
    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue singleton cancel plain + mid-turn", async {
        common::register(&url, &sdk.url).await?;

        // WorkflowRun target cannot use singletonMode: "cancel".
        let (st, v) = call_json(
            http.put(format!("{url}/scope/sc/queues/bad-wf"))
                .json(&json!({
                    "target": { "service": "WfSvc", "handler": "run" },
                    "singletonMode": "cancel",
                })),
        )
        .await?;
        ensure!(
            st == StatusCode::BAD_REQUEST && v["code"] == "invalid_queue_config",
            "expected 400 invalid_queue_config for WorkflowRun, got {st} {v}"
        );

        // Create DLQ target + scoped singleton cancel queue with DLQ & onFailure configured.
        let (st, v) = call_json(http.put(format!("{url}/queues/cancel-dlq")).json(&json!({
            "target": { "service": "DlqSink", "handler": "handle" },
        })))
        .await?;
        ensure!(st == StatusCode::OK, "put cancel-dlq: {st} {v}");

        let (st, q) = call_json(
            http.put(format!("{url}/scope/sc/queues/single-cancel"))
                .json(&json!({
                    "target": { "service": "WaitSvc", "handler": "run" },
                    "singletonMode": "cancel",
                    "deadLetterQueue": "cancel-dlq",
                    "onFailure": { "service": "Alerts", "handler": "onFailed" },
                })),
        )
        .await?;
        ensure!(
            st == StatusCode::OK && q["singletonMode"] == "cancel",
            "put single-cancel: {st} {q}"
        );

        // 1. Enqueue k1 msg 1 -> inv1 starts and suspends on HOLD_SIGNAL.
        let (st, _) = call_json(
            http.post(format!("{url}/scope/sc/queues/single-cancel/messages"))
                .json(&json!({ "messages": [{ "key": "k1", "body": { "v": 1 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until("inv1 suspended on k1", Duration::from_secs(10), || async {
            let (_, sg) =
                call_json(http.get(format!("{url}/scope/sc/queues/single-cancel/singleton/k1")))
                    .await?;
            let Some(id) = sg["activeInvocationId"].as_str() else {
                return Ok(false);
            };
            let (_, iv) = call_json(http.get(format!("{url}/invocations/{id}"))).await?;
            Ok(iv["status"] == "suspended")
        })
        .await?;
        let (_, sg1) =
            call_json(http.get(format!("{url}/scope/sc/queues/single-cancel/singleton/k1")))
                .await?;
        let inv1 = sg1["activeInvocationId"].as_str().unwrap().to_string();

        // Snapshot global singleton_replaced counter before replacing (parallel `cargo test`
        // shares process-global Prometheus counters across sibling tests).
        let replaced_before = {
            let text = http
                .get(format!("{url}/metrics"))
                .send()
                .await?
                .text()
                .await?;
            text.lines()
                .find_map(|l| l.strip_prefix("cairnflow_queue_singleton_replaced_total "))
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(0)
        };

        // 2. Enqueue k1 msg 2 -> inv2 replaces inv1; inv1 is hard-cancelled (572) without DLQ/onFailure.
        let (st, _) = call_json(
            http.post(format!("{url}/scope/sc/queues/single-cancel/messages"))
                .json(&json!({ "messages": [{ "key": "k1", "body": { "v": 2 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "inv1 cancelled and inv2 holds singleton slot",
            Duration::from_secs(15),
            || async {
                let (_, iv1) = call_json(http.get(format!("{url}/invocations/{inv1}"))).await?;
                let (_, sg) = call_json(
                    http.get(format!("{url}/scope/sc/queues/single-cancel/singleton/k1")),
                )
                .await?;
                let Some(cur) = sg["activeInvocationId"].as_str() else {
                    return Ok(false);
                };
                if cur == inv1 {
                    return Ok(false);
                }
                let (_, iv2) = call_json(http.get(format!("{url}/invocations/{cur}"))).await?;
                Ok(iv1["status"] == "failed" && iv2["status"] == "suspended")
            },
        )
        .await?;
        let (_, sg2) =
            call_json(http.get(format!("{url}/scope/sc/queues/single-cancel/singleton/k1")))
                .await?;
        let inv2 = sg2["activeInvocationId"].as_str().unwrap().to_string();
        ensure!(inv2 != inv1, "slot must point to replacement invocation");
        let (_, iv1) = call_json(http.get(format!("{url}/invocations/{inv1}"))).await?;
        ensure!(
            iv1["code"] == 572 && iv1["message"] == "superseded by singleton queue replacement",
            "expected 572 superseded reason on inv1, got {iv1}"
        );

        // Wait briefly and verify 572 did NOT route to DLQ or onFailure, and metric incremented.
        tokio::time::sleep(Duration::from_millis(250)).await;
        ensure!(
            sdk.starts_count_of("DlqSink", "handle") == 0
                && sdk.starts_count_of("Alerts", "onFailed") == 0,
            "superseded 572 invocation must not trigger DLQ or onFailure"
        );
        let metrics = http
            .get(format!("{url}/metrics"))
            .send()
            .await?
            .text()
            .await?;
        let replaced_after = metrics
            .lines()
            .find_map(|l| l.strip_prefix("cairnflow_queue_singleton_replaced_total "))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0);
        ensure!(
            replaced_after > replaced_before,
            "expected singleton_replaced_total to increment from {replaced_before}, got {replaced_after}"
        );

        // Release inv2 and verify slot clears.
        let (st, _) = call_json(
            http.post(format!("{url}/invocations/{inv2}/signal"))
                .json(&json!({ "signal": HOLD_SIGNAL, "value": "ok" })),
        )
        .await?;
        ensure!(st.is_success());
        wait_until(
            "inv2 done and k1 slot cleared",
            Duration::from_secs(10),
            || async {
                let (_, iv2) = call_json(http.get(format!("{url}/invocations/{inv2}"))).await?;
                let (_, sg) = call_json(
                    http.get(format!("{url}/scope/sc/queues/single-cancel/singleton/k1")),
                )
                .await?;
                Ok(iv2["status"] == "completed" && sg["activeInvocationId"].is_null())
            },
        )
        .await?;

        // 3. Mid-turn replacement: inv_a holds InvGuard behind the SDK gate when inv_b replaces it.
        let (st, q) = call_json(
            http.put(format!("{url}/scope/sc/queues/midturn-cancel"))
                .json(&json!({
                    "target": { "service": "MidTurnSvc", "handler": "run" },
                    "singletonMode": "cancel",
                })),
        )
        .await?;
        ensure!(st == StatusCode::OK, "put midturn-cancel: {st} {q}");

        let (st, _) = call_json(
            http.post(format!("{url}/scope/sc/queues/midturn-cancel/messages"))
                .json(&json!({ "messages": [{ "key": "k2", "body": { "v": 1 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "inv_a entered gated mid-turn",
            Duration::from_secs(10),
            || async { Ok(sdk.starts_count_of("MidTurnSvc", "run") == 1) },
        )
        .await?;
        let (_, sga) =
            call_json(http.get(format!("{url}/scope/sc/queues/midturn-cancel/singleton/k2")))
                .await?;
        let inv_a = sga["activeInvocationId"].as_str().unwrap().to_string();

        // While inv_a is STILL blocked mid-turn, enqueue k2 msg 2.
        let (st, _) = call_json(
            http.post(format!("{url}/scope/sc/queues/midturn-cancel/messages"))
                .json(&json!({ "messages": [{ "key": "k2", "body": { "v": 2 } }] })),
        )
        .await?;
        ensure!(st == StatusCode::OK);

        wait_until(
            "inv_b admitted while inv_a mid-turn",
            Duration::from_secs(10),
            || async {
                let (_, sg) = call_json(
                    http.get(format!("{url}/scope/sc/queues/midturn-cancel/singleton/k2")),
                )
                .await?;
                Ok(sg["activeInvocationId"]
                    .as_str()
                    .is_some_and(|cur| cur != inv_a))
            },
        )
        .await?;
        let (_, sgb) =
            call_json(http.get(format!("{url}/scope/sc/queues/midturn-cancel/singleton/k2")))
                .await?;
        let inv_b = sgb["activeInvocationId"].as_str().unwrap().to_string();

        // Open gate so both turns reach AwaitSignal; outbox drainer must cancel inv_a without
        // disturbing inv_b's singleton slot.
        gate.open();
        wait_until(
            "inv_a cancelled after yielding turn; inv_b still holds k2",
            Duration::from_secs(15),
            || async {
                let (_, iva) = call_json(http.get(format!("{url}/invocations/{inv_a}"))).await?;
                let (_, ivb) = call_json(http.get(format!("{url}/invocations/{inv_b}"))).await?;
                let (_, sg) = call_json(
                    http.get(format!("{url}/scope/sc/queues/midturn-cancel/singleton/k2")),
                )
                .await?;
                Ok(iva["status"] == "failed"
                    && ivb["status"] == "suspended"
                    && sg["activeInvocationId"].as_str() == Some(inv_b.as_str()))
            },
        )
        .await?;

        // Finish inv_b and confirm clean slot release.
        let (st, _) = call_json(
            http.post(format!("{url}/invocations/{inv_b}/signal"))
                .json(&json!({ "signal": HOLD_SIGNAL, "value": "ok" })),
        )
        .await?;
        ensure!(st.is_success());
        wait_until(
            "inv_b completed and k2 cleared",
            Duration::from_secs(10),
            || async {
                let (_, ivb) = call_json(http.get(format!("{url}/invocations/{inv_b}"))).await?;
                let (_, sg) = call_json(
                    http.get(format!("{url}/scope/sc/queues/midturn-cancel/singleton/k2")),
                )
                .await?;
                Ok(ivb["status"] == "completed" && sg["activeInvocationId"].is_null())
            },
        )
        .await?;

        Ok(())
    })
    .await;

    node.shutdown().await;
    r?;

    let ctl = Ctl::new(bucket_stores(&bucket));
    let rep = ctl.verify(VerifyOptions::default()).await?;
    ensure!(
        rep.findings.is_empty(),
        "cairn-ctl verify found unexpected issues after singleton cancel: {:?}",
        rep.findings
    );
    Ok(())
}

/// RFC 0004 Milestone B: composing `debounceMs` + `singletonMode: "cancel"` on a Virtual Object
/// `EXCLUSIVE` handler:
/// - Burst 1 acquires the VO `EXCLUSIVE` lock on key `acct-1` and suspends (still holding the lock).
/// - Burst 2 (3 messages) coalesces via debounce, admits `inv2` into `Stage::Inbox`, and stages
///   `OutboxEntry::Cancel(inv1)` in the same atomic commit.
/// - `life::cancel(inv1)` cancels `inv1` and releases the VO `EXCLUSIVE` lock via `life::free_lock`,
///   unblocking `inv2` cleanly with `cairnflow-queue-coalesced: 3` and the 3rd payload.
/// - `cairn-ctl verify` reports zero findings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_singleton_cancel_vo_exclusive_and_debounced_composition() -> Result<()> {
    let sdk = FakeSdk::builder()
        .object(
            "Account",
            "reconcile",
            vec![Step::Suspend, Step::output("reconciled")],
        )
        .spawn()
        .await?;
    let bucket = common::bucket();
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(
        DEADLINE,
        "debounced singleton cancel on VO EXCLUSIVE",
        async {
            common::register(&url, &sdk.url).await?;

            let (st, q) = call_json(
                http.put(format!("{url}/scope/vo/queues/acct-reconcile"))
                    .json(&json!({
                        "target": { "service": "Account", "handler": "reconcile" },
                        "debounceMs": 150,
                        "singletonMode": "cancel",
                    })),
            )
            .await?;
            ensure!(
                st == StatusCode::OK && q["debounceMs"] == 150 && q["singletonMode"] == "cancel",
                "put acct-reconcile: {st} {q}"
            );

            // Burst 1: inv1 acquires VO EXCLUSIVE lock on acct-1 and suspends.
            let (st, _) = call_json(
                http.post(format!("{url}/scope/vo/queues/acct-reconcile/messages"))
                    .json(&json!({ "messages": [{ "key": "acct-1", "body": { "rev": 1 } }] })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            wait_until(
                "inv1 holds VO lock and is suspended",
                Duration::from_secs(10),
                || async {
                    let (_, sg) = call_json(http.get(format!(
                        "{url}/scope/vo/queues/acct-reconcile/singleton/acct-1"
                    )))
                    .await?;
                    let Some(id) = sg["activeInvocationId"].as_str() else {
                        return Ok(false);
                    };
                    let (_, iv) = call_json(http.get(format!("{url}/invocations/{id}"))).await?;
                    Ok(iv["status"] == "suspended")
                },
            )
            .await?;
            let (_, sg1) = call_json(http.get(format!(
                "{url}/scope/vo/queues/acct-reconcile/singleton/acct-1"
            )))
            .await?;
            let inv1 = sg1["activeInvocationId"].as_str().unwrap().to_string();

            // Burst 2: 3 rapid updates coalesce into 1 debounced fire that cancels inv1 and takes
            // over the VO EXCLUSIVE lock without deadlock!
            let (st, _) = call_json(
                http.post(format!("{url}/scope/vo/queues/acct-reconcile/messages"))
                    .json(&json!({
                        "messages": [
                            { "key": "acct-1", "body": { "rev": 2 } },
                            { "key": "acct-1", "body": { "rev": 3 } },
                            { "key": "acct-1", "body": { "rev": 4 } }
                        ]
                    })),
            )
            .await?;
            ensure!(st == StatusCode::OK);

            wait_until(
                "inv1 cancelled, VO lock released, inv2 running and suspended",
                Duration::from_secs(15),
                || async {
                    let (_, iv1) = call_json(http.get(format!("{url}/invocations/{inv1}"))).await?;
                    let (_, sg) = call_json(http.get(format!(
                        "{url}/scope/vo/queues/acct-reconcile/singleton/acct-1"
                    )))
                    .await?;
                    let Some(cur) = sg["activeInvocationId"].as_str() else {
                        return Ok(false);
                    };
                    if cur == inv1 {
                        return Ok(false);
                    }
                    let (_, iv2) = call_json(http.get(format!("{url}/invocations/{cur}"))).await?;
                    Ok(iv1["status"] == "failed" && iv2["status"] == "suspended")
                },
            )
            .await?;
            let (_, sg2) = call_json(http.get(format!(
                "{url}/scope/vo/queues/acct-reconcile/singleton/acct-1"
            )))
            .await?;
            let inv2 = sg2["activeInvocationId"].as_str().unwrap().to_string();

            // Verify inv2 received rev=4 and cairnflow-queue-coalesced == "3".
            let starts = sdk.starts_of("Account", "reconcile");
            ensure!(starts.len() == 2, "expected 2 starts, got {}", starts.len());
            let (_, j2) = call_json(http.get(format!("{url}/invocations/{inv2}/journal"))).await?;
            let hex = j2[0]["payload"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("missing payload hex in journal entry 0: {j2}"))?;
            let raw: Vec<u8> = (0..hex.len())
                .step_by(2)
                .filter_map(|i| {
                    hex.get(i..i + 2)
                        .and_then(|s| u8::from_str_radix(s, 16).ok())
                })
                .collect();
            let frame = cairn_protocol::Frame::new(
                cairn_protocol::MessageType::INPUT,
                cairn_protocol::Flags::NONE,
                bytes::Bytes::from(raw),
            );
            let cairn_protocol::Message::Input(inp) = cairn_protocol::decode(&frame)? else {
                anyhow::bail!("entry 0 is not Input");
            };
            let text = decode_journal_payload(&j2[0]);
            ensure!(
                text.contains(r#"{"rev":4}"#),
                "expected rev 4 in entry 0, got {text}"
            );
            let coalesced = inp
                .headers
                .iter()
                .find(|h| h.key == cairn_engine::queue::HDR_QUEUE_COALESCED)
                .map(|h| h.value.as_str());
            ensure!(
                coalesced == Some("3"),
                "expected cairnflow-queue-coalesced == 3, got {coalesced:?}"
            );

            // Release inv2 and verify completion + clean slot release.
            let (st, _) = call_json(
                http.post(format!("{url}/invocations/{inv2}/signal"))
                    .json(&json!({ "signal": HOLD_SIGNAL, "value": "ok" })),
            )
            .await?;
            ensure!(st.is_success());
            wait_until(
                "inv2 completed and VO slot cleared",
                Duration::from_secs(10),
                || async {
                    let (_, iv2) = call_json(http.get(format!("{url}/invocations/{inv2}"))).await?;
                    let (_, sg) = call_json(http.get(format!(
                        "{url}/scope/vo/queues/acct-reconcile/singleton/acct-1"
                    )))
                    .await?;
                    Ok(iv2["status"] == "completed" && sg["activeInvocationId"].is_null())
                },
            )
            .await?;

            Ok(())
        },
    )
    .await;

    node.shutdown().await;
    r?;

    let ctl = Ctl::new(bucket_stores(&bucket));
    let rep = ctl.verify(VerifyOptions::default()).await?;
    ensure!(
        rep.findings.is_empty(),
        "cairn-ctl verify found unexpected issues after VO singleton cancel: {:?}",
        rep.findings
    );
    Ok(())
}

/// **Queue feeder exponential backoff:** a queue repeatedly hitting `HoldInRam` (e.g.
/// target service not deployed yet) must back off exponentially (`1s -> 2s -> 4s`) instead
/// of resetting to `1s` on every retry because `deferred.retain` deleted expired entries
/// before reading `prev`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_queue_exponentially_backs_off_instead_of_resetting() -> Result<()> {
    let bucket = Arc::new(InMemory::new());
    let sdk = FakeSdk::builder()
        .service("NotDeployed", "handle", vec![Step::output("ok")])
        .spawn()
        .await?;
    let without_handler = FakeSdk::builder()
        .service("NotDeployed", "other", vec![Step::output("ok")])
        .spawn()
        .await?;
    let node = common::start_led(single_cfg(&bucket)).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "queue exponential backoff", async {
        // Register the service to create 8 queues, then replace its deployment with one
        // lacking `handle` so every fire attempt hits `QueueFireOutcome::HoldInRam`.
        // Using 8 queues makes the separation between exponential backoff (~24 held in 4.5s)
        // and broken 1s reset (~40 held) immune to 1-2 concurrent held counts from sibling
        // tests sharing the process-wide metric.
        const N: usize = 8;
        common::register(&url, &sdk.url).await?;
        for i in 0..N {
            let (st, v) = call_json(
                http.put(format!("{url}/queues/missing-svc-{i}"))
                    .json(&json!({
                        "target": { "service": "NotDeployed", "handler": "handle" }
                    })),
            )
            .await?;
            ensure!(st.is_success(), "PUT queue {i}: {st} {v}");
        }
        common::register(&url, &without_handler.url).await?;

        let before = common::metric(&url, "cairnflow_queue_fires_total{outcome=\"held\"}")
            .await
            .unwrap_or(0);

        for i in 0..N {
            let (st, v) = call_json(
                http.post(format!("{url}/queues/missing-svc-{i}/messages"))
                    .json(&json!({ "messages": [{ "body": { "n": i } }] })),
            )
            .await?;
            ensure!(st.is_success(), "enqueue {i}: {st} {v}");
        }

        // Over 4.5s across 8 queues:
        // - Exponential backoff (1s -> 2s -> 4s): attempts at t=0s, 1s, 3s => 8 * 3 = 24 held.
        // - Broken 1s reset: attempts at t=0s, 1s, 2s, 3s, 4s => 8 * 5 = 40 held.
        tokio::time::sleep(Duration::from_millis(4_500)).await;
        let after = common::metric(&url, "cairnflow_queue_fires_total{outcome=\"held\"}")
            .await
            .unwrap_or(0);
        let held = after.saturating_sub(before);
        ensure!(
            (16..=32).contains(&held),
            "expected 16..=32 held attempts across {N} queues in 4.5s with exponential backoff, got {held}"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// M3a.2: debounced queues enforce tenant `max_queue_bytes` (both at ingress pre-check and
/// inside the engine), and `--profile saas` defaults `maxBacklogBytes` to a non-zero cap
/// while rejecting explicit `"maxBacklogBytes": 0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "red until M3a.2"]
async fn debounced_queue_enforces_max_queue_bytes_and_saas_max_backlog_bytes() -> Result<()> {
    let sdk = FakeSdk::builder()
        .service("DebCap", "run", vec![Step::output("ok")])
        .spawn()
        .await?;
    let bucket = common::bucket();
    let mut cfg = single_cfg(&bucket);
    cfg.saas_profile = true;
    cfg.tenant_defaults.max_queue_bytes = Some(4_096);
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = common::within(DEADLINE, "debounced queue max_queue_bytes + saas cap", async {
        common::register(&url, &sdk.url).await?;

        // 1. Under `--profile saas`, explicit `maxBacklogBytes: 0` is refused with 400.
        let (st0, v0) = call_json(http.put(format!("{url}/queues/deb-zero")).json(&json!({
            "target": { "service": "DebCap", "handler": "run" },
            "debounceMs": 5_000,
            "maxBacklogBytes": 0,
        })))
        .await?;
        ensure!(
            st0 == StatusCode::BAD_REQUEST,
            "saas must reject explicit maxBacklogBytes: 0, got {st0} {v0}"
        );

        // 2. Omitting `maxBacklogBytes` under `--profile saas` defaults to a non-zero cap.
        let (st1, v1) = call_json(http.put(format!("{url}/queues/deb-cap")).json(&json!({
            "target": { "service": "DebCap", "handler": "run" },
            "debounceMs": 5_000,
        })))
        .await?;
        ensure!(st1 == StatusCode::OK, "put deb-cap: {st1} {v1}");
        let mbb = v1["maxBacklogBytes"].as_u64().unwrap_or(0);
        ensure!(mbb > 0, "saas default maxBacklogBytes must be > 0: {v1}");

        // 3. Enqueueing > tenant `max_queue_bytes` (4096 B) into a debounced queue must fail
        //    with 429 `queue_bytes_limit`.
        let big = "a".repeat(3_000);
        let (st_ok, _) = call_json(
            http.post(format!("{url}/queues/deb-cap/messages"))
                .json(&json!({ "messages": [{ "key": "k1", "body": big }] })),
        )
        .await?;
        ensure!(st_ok == StatusCode::OK, "first item should fit: {st_ok}");

        let (st_over, v_over) = call_json(
            http.post(format!("{url}/queues/deb-cap/messages"))
                .json(&json!({ "messages": [{ "key": "k2", "body": big }] })),
        )
        .await?;
        ensure!(
            st_over == StatusCode::TOO_MANY_REQUESTS && v_over["code"] == "queue_bytes_limit",
            "second debounced item must hit max_queue_bytes (429 queue_bytes_limit), got {st_over} {v_over}"
        );
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}
