// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Engine-level durable ingestion queue tests (RFC 0001 Milestone 2.1).
//! Runs on both `slatedb::Db` and `testkit::RangeModel`.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests outside the deterministic simulation may use real nondeterminism"
)]

use {
    bytes::Bytes,
    cairn_engine::{
        queue::{enqueue_idempotency_hash, ChunkStorage, RateUnit, UPLOAD_FRESHNESS_MS},
        AdvanceChunkOutcome, AppendChunkOutcome, AppendChunkRequest, DeleteStepOutcome, Engine,
        FeedPlan, QueueFeedCommit, QueueToggleOutcome, QueueUpsert, QueueUpsertOutcome,
        TenantLimit, TenantLimits, TenantState, TenantUsage,
    },
    cairn_store::{
        testkit::RangeBucket, LeadershipGrant, PartitionId, PartitionWriter, RangeStore, Scope,
        TenantId,
    },
    slatedb::{object_store::memory::InMemory, Db},
    std::{collections::BTreeMap, sync::Arc},
};

async fn open_slate() -> Engine {
    let store = Arc::new(InMemory::new());
    let db = Db::builder("qtest", store).build().await.unwrap();
    let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), db)
        .await
        .unwrap();
    Engine::open(w).await.unwrap().with_queues(true)
}

async fn open_model() -> Engine<cairn_store::testkit::RangeModel> {
    let bucket = RangeBucket::new();
    let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), bucket.open())
        .await
        .unwrap();
    Engine::open(w).await.unwrap().with_queues(true)
}

fn spec(name: &str, tenant: Option<&str>, scope: Option<&str>) -> QueueUpsert {
    QueueUpsert {
        name: name.into(),
        tenant: tenant.map(str::to_string),
        scope: scope.map(str::to_string),
        service: "EnrichSvc".into(),
        handler: "run".into(),
        default_key: String::new(),
        limit_key: None,
        rate_per_sec: 0,
        burst: 10,
        rate_unit: RateUnit::Invocations,
        batch_size: 4,
        batch_window_ms: 500,
        max_in_flight: if scope.is_some() { 2 } else { 0 },
        max_backlog_bytes: 0,
        paused: false,
    }
}

async fn exercise_queue_lifecycle<S: RangeStore>(mut eng: Engine<S>) {
    let acme = TenantId::new("acme").unwrap();
    let scope = Scope::new("enrich").unwrap();
    let qid = cairn_store::queue_id(&acme, Some(&scope), "jobs");

    // 1. Create, idempotent update, config change.
    let (row, head) = match eng
        .queue_upsert(qid, spec("jobs", Some("acme"), Some("enrich")), 1_000)
        .await
        .unwrap()
    {
        QueueUpsertOutcome::Created(r, h) => (r, h),
        other => panic!("expected Created, got {other:?}"),
    };
    assert_ne!(row.queue_epoch, 0);
    assert_eq!(head.fire_seq, row.queue_epoch as u32);
    let epoch = row.queue_epoch;

    assert!(matches!(
        eng.queue_upsert(qid, spec("jobs", Some("acme"), Some("enrich")), 1_001)
            .await
            .unwrap(),
        QueueUpsertOutcome::Unchanged(_, _)
    ));

    // 2. max-live= does NOT block enqueue, whereas limited/suspended DO block enqueue.
    let lim_max_live = TenantLimits::new(BTreeMap::from([(
        acme.clone(),
        TenantLimit {
            max_live: Some(1),
            ..Default::default()
        },
    )]))
    .with_usage(BTreeMap::from([(
        acme.clone(),
        TenantUsage {
            live: 5,
            ..Default::default()
        },
    )]));
    eng = eng.with_tenant_limits(Arc::new(lim_max_live));

    let idem_hash = enqueue_idempotency_hash("req-1");
    let appended = eng
        .queue_append_chunk(
            qid,
            AppendChunkRequest {
                expected_epoch: epoch,
                count: 2,
                raw_bytes: 200,
                storage: ChunkStorage::Inline(Bytes::from_static(b"inline-1")),
                upload_started_ms: 2_000,
                idempotency_hash: Some(idem_hash),
                idempotency_ttl_ms: Some(10_000),
                match_seq: Some(0),
            },
            2_000,
        )
        .await
        .unwrap();
    assert_eq!(
        appended,
        AppendChunkOutcome::Committed {
            start_seq: 0,
            end_seq: 2,
            tail_seq: 2,
        }
    );
    // Partial batch (2 < batch_size 4) arms due at now + batch_window_ms = 2_500.
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, 2_500);

    // Duplicate within TTL returns original range without advancing tail_seq.
    let dup = eng
        .queue_append_chunk(
            qid,
            AppendChunkRequest {
                expected_epoch: epoch,
                count: 2,
                raw_bytes: 200,
                storage: ChunkStorage::Inline(Bytes::from_static(b"inline-1")),
                upload_started_ms: 2_010,
                idempotency_hash: Some(idem_hash),
                idempotency_ttl_ms: Some(10_000),
                match_seq: None,
            },
            2_010,
        )
        .await
        .unwrap();
    assert_eq!(
        dup,
        AppendChunkOutcome::Duplicate {
            start_seq: 0,
            end_seq: 2,
            tail_seq: 2,
        }
    );

    // Stale segment upload (>= UPLOAD_FRESHNESS_MS) is refused.
    let stale = eng
        .queue_append_chunk(
            qid,
            AppendChunkRequest {
                expected_epoch: epoch,
                count: 2,
                raw_bytes: 8_000,
                storage: ChunkStorage::Segment {
                    chunk_gen: 42,
                    stored_bytes: 4_000,
                    sha256: [1; 32],
                },
                upload_started_ms: 1_000,
                idempotency_hash: None,
                idempotency_ttl_ms: None,
                match_seq: None,
            },
            1_000 + UPLOAD_FRESHNESS_MS,
        )
        .await
        .unwrap();
    assert_eq!(stale, AppendChunkOutcome::UploadStale);

    // Full batch (2 + 2 >= batch_size 4) pulls due forward from 2_500 to now (2_100), and
    // writes QueueChunkRefs atomically for Segment storage.
    let seg_ok = eng
        .queue_append_chunk(
            qid,
            AppendChunkRequest {
                expected_epoch: epoch,
                count: 2,
                raw_bytes: 8_000,
                storage: ChunkStorage::Segment {
                    chunk_gen: 42,
                    stored_bytes: 4_000,
                    sha256: [1; 32],
                },
                upload_started_ms: 2_090,
                idempotency_hash: None,
                idempotency_ttl_ms: None,
                match_seq: Some(2),
            },
            2_100,
        )
        .await
        .unwrap();
    assert_eq!(
        seg_ok,
        AppendChunkOutcome::Committed {
            start_seq: 2,
            end_seq: 4,
            tail_seq: 4,
        }
    );
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, 2_100);
    let checked = eng
        .queue_chunks_referenced("acme", qid, epoch, &[42, 99])
        .await
        .unwrap()
        .unwrap();
    assert!(checked.referenced().contains(&42));
    assert!(checked.unreferenced().contains(&99));

    // Tenant limited refuses enqueue.
    let lim_limited = TenantLimits::new(BTreeMap::from([(
        acme.clone(),
        TenantLimit {
            state: TenantState::Limited,
            ..Default::default()
        },
    )]));
    eng = eng.with_tenant_limits(Arc::new(lim_limited));
    assert_eq!(
        eng.queue_append_chunk(
            qid,
            AppendChunkRequest {
                expected_epoch: epoch,
                count: 1,
                raw_bytes: 10,
                storage: ChunkStorage::Inline(Bytes::from_static(b"x")),
                upload_started_ms: 2_200,
                idempotency_hash: None,
                idempotency_ttl_ms: None,
                match_seq: None,
            },
            2_200,
        )
        .await
        .unwrap(),
        AppendChunkOutcome::TenantRefused(TenantState::Limited)
    );
    eng = eng.with_tenant_limits(Arc::default());

    // 3. Plan feed reads both chunks (inline + segment) to satisfy batch_size = 4.
    let (old_due, mut head, chunks) = match eng.queue_plan_feed(&qid, 2_100).await.unwrap() {
        FeedPlan::Ready {
            old_due,
            head,
            chunks,
            ..
        } => (old_due, head, chunks),
        other => panic!("expected Ready, got {other:?}"),
    };
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].0, 0);
    assert_eq!(chunks[1].0, 2);

    // 4. Advance past first chunk via operator escape hatch (dry-run then apply).
    assert!(eng
        .queue_pause_error(&qid, "missing_chunk:deadbeef".into(), 2_200)
        .await
        .unwrap());
    let dry = eng
        .queue_advance_past_chunk(&qid, 0, false, 2_250)
        .await
        .unwrap();
    assert_eq!(
        dry,
        AdvanceChunkOutcome::Planned {
            applied: false,
            start_seq: 0,
            end_seq: 2,
            count: 2,
            next_cursor_chunk_start: Some(2),
        }
    );
    let applied = eng
        .queue_advance_past_chunk(&qid, 0, true, 2_260)
        .await
        .unwrap();
    assert_eq!(
        applied,
        AdvanceChunkOutcome::Planned {
            applied: true,
            start_seq: 0,
            end_seq: 2,
            count: 2,
            next_cursor_chunk_start: Some(2),
        }
    );
    let (r_after, d_after, h_after) = eng.queue_with_head(&qid).await.unwrap().unwrap();
    assert!(r_after.paused && r_after.last_error.is_none());
    assert_eq!(d_after, u64::MAX);
    assert_eq!(h_after.cursor_seq, 2);
    assert_eq!(h_after.cursor_chunk_start, Some(2));
    assert_eq!(h_after.chunk_count, 1);
    assert_eq!(h_after.backlog_bytes, 8_000);

    // Resume clears pause and re-arms due.
    assert!(matches!(
        eng.queue_resume(&qid, 2_300).await.unwrap(),
        QueueToggleOutcome::Updated(r, _) if !r.paused
    ));
    let _ = (old_due, &mut head);

    // 5. Commit attached retires the segment chunk and deletes its QueueChunkRefs row.
    let (cur_due, mut cur_head) = eng.queue_head(&qid).await.unwrap().unwrap();
    cur_head.cursor_seq = 4;
    cur_head.cursor_chunk_start = None;
    cur_head.backlog_bytes = 0;
    cur_head.chunk_count = 0;
    eng.queue_commit_attached(QueueFeedCommit {
        queue_id: qid,
        old_due: cur_due,
        new_due: u64::MAX,
        head: cur_head,
        retired_chunks: vec![(2, Some(42))],
        in_flight_inv: None,
    })
    .await
    .unwrap();
    let checked2 = eng
        .queue_chunks_referenced("acme", qid, epoch, &[42])
        .await
        .unwrap()
        .unwrap();
    assert!(checked2.unreferenced().contains(&42));

    // 6. Expired idempotency scrub deletes expired key after 12_000 ms.
    let (scrubbed, next) = eng
        .queue_scrub_idempotency(&qid, epoch, None, 12_001, 10)
        .await
        .unwrap();
    assert_eq!(scrubbed, 1);
    assert_eq!(next, None);

    // 7. Mark deleting arms Index::QueueDue at now_ms; bounded delete_step finishes removal.
    assert!(eng.queue_mark_deleting(&qid, 13_000).await.unwrap());
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, 13_000);
    assert_eq!(
        eng.queue_delete_step(&qid, 512).await.unwrap(),
        DeleteStepOutcome::Finished { deleted_rows: 0 }
    );
    assert!(eng.queue(&qid).await.unwrap().is_none());
    assert!(eng.queue_head(&qid).await.unwrap().is_none());
}

#[tokio::test]
async fn queue_lifecycle_on_slate_db() {
    exercise_queue_lifecycle(open_slate().await).await;
}

#[tokio::test]
async fn queue_lifecycle_on_range_model() {
    exercise_queue_lifecycle(open_model().await).await;
}
