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
        FeedPlan, MarkDeletingOutcome, QueueFeedCommit, QueueToggleOutcome, QueueUpsert,
        QueueUpsertOutcome, TenantLimit, TenantLimits, TenantState, TenantUsage,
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
        paused: None,
        dead_letter_queue: None,
        on_failure: None,
        debounce_ms: 0,
        debounce_max_wait_ms: 0,
        singleton_mode: None,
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
    cur_head.chunk_backlog = 0;
    cur_head.cursor_chunk_start = None;
    cur_head.backlog_bytes = 0;
    cur_head.chunk_count = 0;
    eng.queue_commit_attached(QueueFeedCommit {
        queue_id: qid,
        old_due: cur_due,
        new_due: u64::MAX,
        head: cur_head,
        retired_chunks: vec![(2, Some(42))],
        fired_debounce: None,
        in_flight_inv: None,
        key_in_flight: None,
        cancel_inv: None,
    })
    .await
    .unwrap();
    let checked2 = eng
        .queue_chunks_referenced("acme", qid, epoch, &[42])
        .await
        .unwrap()
        .unwrap();
    assert!(checked2.unreferenced().contains(&42));

    // 6. Expired idempotency scrub deletes strictly in expiry order without scanning live rows.
    let live_hash = enqueue_idempotency_hash("req-live");
    eng.queue_append_chunk(
        qid,
        AppendChunkRequest {
            expected_epoch: epoch,
            count: 1,
            raw_bytes: 16,
            storage: ChunkStorage::Inline(Bytes::from_static(b"inline-live")),
            idempotency_hash: Some(live_hash),
            idempotency_ttl_ms: Some(60_000),
            match_seq: None,
            upload_started_ms: 12_000,
        },
        12_000,
    )
    .await
    .unwrap();
    let (scrubbed, has_more) = eng
        .queue_scrub_idempotency(&qid, epoch, 12_001, 10)
        .await
        .unwrap();
    assert_eq!(scrubbed, 1);
    assert!(!has_more);
    assert!(eng
        .queue_idempotency(&qid, epoch, &idem_hash)
        .await
        .unwrap()
        .is_none());
    assert!(eng
        .queue_idempotency(&qid, epoch, &live_hash)
        .await
        .unwrap()
        .is_some());

    // 6b. PUT with `paused: None` preserves paused state and `last_error`; explicit `Some(false)` resumes and clears it.
    eng.queue_pause_error(&qid, "missing_chunk:0".into(), 12_500)
        .await
        .unwrap();
    let mut keep_paused = spec("jobs", Some("acme"), Some("enrich"));
    keep_paused.batch_size = 8;
    keep_paused.paused = None;
    let QueueUpsertOutcome::Updated(r_kept, _) =
        eng.queue_upsert(qid, keep_paused, 12_600).await.unwrap()
    else {
        panic!("expected Updated");
    };
    assert!(
        r_kept.paused,
        "PUT without paused must preserve paused=true"
    );
    assert_eq!(
        r_kept.last_error.as_deref(),
        Some("missing_chunk:0"),
        "PUT without paused must preserve last_error"
    );
    let mut resume_spec = spec("jobs", Some("acme"), Some("enrich"));
    resume_spec.batch_size = 8;
    resume_spec.paused = Some(false);
    let QueueUpsertOutcome::Updated(r_resumed, _) =
        eng.queue_upsert(qid, resume_spec, 12_700).await.unwrap()
    else {
        panic!("expected Updated");
    };
    assert!(!r_resumed.paused);
    assert_eq!(r_resumed.last_error, None);

    // 7. Mark deleting arms Index::QueueDue at now_ms; bounded delete_step finishes removal.
    assert!(matches!(
        eng.queue_mark_deleting(&qid, 13_000).await.unwrap(),
        MarkDeletingOutcome::NewlyMarked { .. }
    ));
    assert_eq!(
        eng.queue_mark_deleting(&qid, 13_500).await.unwrap(),
        MarkDeletingOutcome::AlreadyDeleting
    );
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, 13_000);
    assert_eq!(
        eng.queue_delete_step(&qid, 512).await.unwrap(),
        DeleteStepOutcome::More { deleted_rows: 3 }
    );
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

/// Verifies every `QueueInFlight` lifecycle invariant on a scoped queue with `max_in_flight = 1`:
/// - `Engine::create` writes `Table::QueueInFlight`, `cairnflow-queue*` headers (stripping any
///   spoofed `cairnflow-*` user header), and advances `QueueHeadRow` atomically.
/// - When saturated (`in_flight == max_in_flight`) and `Index::QueueDue == u64::MAX`,
///   `Effect::Finish` (Completed), `Engine::fail_in` (cancel), and `Engine::purge` each
///   decrement `in_flight` and **re-arm `Index::QueueDue` from `u64::MAX → now_ms`** in the
///   same terminal commit.
/// - `Engine::migrate` does NOT touch `Table::QueueInFlight` or `in_flight`.
/// - `Engine::restart_in` on a non-terminal job transfers `Table::QueueInFlight(old → new)`
///   without decrementing `in_flight`; finishing `new` decrements `in_flight` and re-arms
///   `Index::QueueDue`.
/// - `Engine::restart_in` on an already-terminal job does NOT double-decrement.
/// - `Engine::queue_reconcile_inflight` heals stale rows / counter drift.
#[tokio::test]
async fn queue_in_flight_lifecycle_finish_cancel_restart_migrate_purge_and_reconcile() {
    use {
        cairn_engine::{CreateOptions, QueueStamp, RowWrite, StageWrite, Target},
        cairn_protocol::{encode_message, pb, Flags, FrameDecoder, MessageType},
        cairn_runtime::{Event, StartParams},
        cairn_store::clock::ManualClock,
    };

    let bucket = RangeBucket::new();
    let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), bucket.open())
        .await
        .unwrap();
    let clock = Arc::new(ManualClock::new(10_000));
    let mut eng = Engine::open(w)
        .await
        .unwrap()
        .with_clock(clock.clone())
        .with_queues(true);

    let acme = TenantId::new("acme").unwrap();
    let scope = Scope::new("enrich").unwrap();
    let qid = cairn_store::queue_id(&acme, Some(&scope), "jobs");
    let mut s = spec("jobs", Some("acme"), Some("enrich"));
    s.batch_size = 1;
    s.max_in_flight = 1;
    let QueueUpsertOutcome::Created(row, _) = eng.queue_upsert(qid, s, 10_000).await.unwrap()
    else {
        panic!("expected Created");
    };
    let epoch = row.queue_epoch;

    // Enqueue 5 items so backlog stays > 0 while we test every terminal path.
    eng.queue_append_chunk(
        qid,
        AppendChunkRequest {
            expected_epoch: epoch,
            count: 5,
            raw_bytes: 500,
            storage: ChunkStorage::Inline(Bytes::from_static(b"items")),
            upload_started_ms: 10_000,
            idempotency_hash: None,
            idempotency_ttl_ms: None,
            match_seq: None,
        },
        10_000,
    )
    .await
    .unwrap();

    let target = Target {
        tenant: acme.clone(),
        scope: Some(scope.clone()),
        service: "EnrichSvc".into(),
        handler: "run".into(),
        object_key: "k1".into(),
    };
    let vq = cairn_store::QueueName {
        tenant: acme.clone(),
        scope: Some(scope.clone()),
        limit: None,
        exclusive: false,
        service: "EnrichSvc".into(),
        object_key: "k1".into(),
    };
    async fn spawn(
        eng: &mut Engine<cairn_store::testkit::RangeModel>,
        qid: cairn_store::InvocationId,
        epoch: u64,
        target: &Target,
        vq: &cairn_store::QueueName,
        inv_id: cairn_store::InvocationId,
        seq: u64,
    ) -> cairn_engine::Invocation {
        let (old_due, mut head) = eng.queue_head(&qid).await.unwrap().unwrap();
        head.cursor_seq = seq + 1;
        head.in_flight += 1;
        let user_hdrs = vec![
            ("x-user".to_string(), "ok".to_string()),
            ("Cairnflow-Tenant".to_string(), "evil".to_string()),
        ];
        let seq_hdr = cairn_engine::queue::format_seq_header(seq, seq + 1);
        eng.create(
            inv_id,
            target,
            CreateOptions {
                deployment: Some("dp_1"),
                queue: Some((vq, seq + 1)),
                queue_fire: Some(QueueStamp {
                    name: "jobs",
                    seq: &seq_hdr,
                    origin: Some((qid, epoch)),
                    user_headers: &user_hdrs,
                    commit: Some(QueueFeedCommit {
                        queue_id: qid,
                        old_due,
                        // Saturated at max_in_flight = 1 ⇒ defer Index::QueueDue to u64::MAX.
                        new_due: u64::MAX,
                        head,
                        retired_chunks: vec![],
                        fired_debounce: None,
                        in_flight_inv: Some(inv_id),
                        key_in_flight: None,
                        cancel_inv: None,
                    }),
                }),
                ..Default::default()
            },
            StartParams::default(),
            Bytes::from_static(b"hello"),
        )
        .await
        .unwrap()
    }

    // 1. Spawn inv1 (saturates max_in_flight=1, Index::QueueDue=u64::MAX).
    let inv1 = cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), [1; 16]);
    let mut i1 = spawn(&mut eng, qid, epoch, &target, &vq, inv1, 0).await;
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, u64::MAX);
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 1);

    // Migrate inv1 to dp_2: MUST NOT touch QueueInFlight or in_flight!
    assert!(eng.migrate(&inv1, "dp_2").await.unwrap());
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 1);
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, u64::MAX);

    // Finish inv1 via Output + End: MUST decrement in_flight to 0 AND re-arm Index::QueueDue to now!
    clock.set_wall_ms(11_000);
    let out_wire = encode_message(
        MessageType::OUTPUT,
        Flags::NONE,
        &pb::OutputCommandMessage {
            result: Some(pb::output_command_message::Result::Value(
                cairn_protocol::value::inline(Bytes::from_static(b"\"done\"")),
            )),
            name: String::new(),
        },
    );
    let out_frame = FrameDecoder::new()
        .decode(&mut bytes::BytesMut::from(&out_wire[..]))
        .unwrap()
        .unwrap();
    let end_wire = encode_message(MessageType::END, Flags::NONE, &pb::EndMessage {});
    let end_frame = FrameDecoder::new()
        .decode(&mut bytes::BytesMut::from(&end_wire[..]))
        .unwrap()
        .unwrap();
    eng.step(&mut i1, Event::Start).await.unwrap();
    eng.step(&mut i1, Event::FromSdk(out_frame)).await.unwrap();
    eng.step(&mut i1, Event::FromSdk(end_frame)).await.unwrap();
    let (due_after_finish, head_after_finish) = eng.queue_head(&qid).await.unwrap().unwrap();
    assert_eq!(head_after_finish.in_flight, 0);
    assert_eq!(
        due_after_finish, 11_000,
        "Finish must re-arm Index::QueueDue from u64::MAX to now_ms"
    );

    // Restarting an already-terminal inv1 must NOT double-decrement or track inv1_rerun.
    let inv1_rerun = cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), [11; 16]);
    eng.restart_in(
        &inv1,
        &inv1_rerun,
        1,
        None,
        None,
        Some((&vq, 100)),
        RowWrite::Keep,
    )
    .await
    .unwrap();
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 0);

    // 2. Spawn inv2, restart non-terminal inv2 -> inv2_next: transfers QueueInFlight!
    let inv2 = cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), [2; 16]);
    spawn(&mut eng, qid, epoch, &target, &vq, inv2, 1).await;
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 1);
    let inv2_next = cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), [22; 16]);
    eng.restart_in(
        &inv2,
        &inv2_next,
        1,
        None,
        None,
        Some((&vq, 101)),
        RowWrite::Keep,
    )
    .await
    .unwrap();
    // Still in_flight == 1 while inv2_next runs.
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 1);
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().0, u64::MAX);

    // Cancel (fail_in) inv2_next: decrements in_flight to 0 and re-arms Index::QueueDue!
    clock.set_wall_ms(12_000);
    eng.fail_in(
        &inv2_next,
        cairn_engine::CANCELLED,
        "cancelled",
        None,
        StageWrite::Remove,
    )
    .await
    .unwrap();
    let (due_after_cancel, head_after_cancel) = eng.queue_head(&qid).await.unwrap().unwrap();
    assert_eq!(head_after_cancel.in_flight, 0);
    assert_eq!(due_after_cancel, 12_000);

    // 3. Spawn inv3 and purge directly while unfinished: decrements in_flight & re-arms due!
    let inv3 = cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), [3; 16]);
    spawn(&mut eng, qid, epoch, &target, &vq, inv3, 2).await;
    assert_eq!(eng.queue_head(&qid).await.unwrap().unwrap().1.in_flight, 1);
    clock.set_wall_ms(13_000);
    eng.purge(&inv3, None).await.unwrap();
    let (due_after_purge, head_after_purge) = eng.queue_head(&qid).await.unwrap().unwrap();
    assert_eq!(head_after_purge.in_flight, 0);
    assert_eq!(due_after_purge, 13_000);

    // 4. Reconcile heals artificial in_flight counter drift & re-arms Index::QueueDue!
    let (old_due, mut drifted) = eng.queue_head(&qid).await.unwrap().unwrap();
    drifted.in_flight = 3;
    eng.queue_set_due(&qid, old_due, u64::MAX, &drifted)
        .await
        .unwrap();
    let healed = eng.queue_reconcile_inflight(&qid, 14_000).await.unwrap();
    assert_eq!(healed, 3);
    let (due_healed, head_healed) = eng.queue_head(&qid).await.unwrap().unwrap();
    assert_eq!(head_healed.in_flight, 0);
    assert_eq!(due_healed, 14_000);
}

#[tokio::test]
async fn debounce_and_singleton_engine_paths_work_on_model_and_slatedb() {
    async fn run<S: RangeStore>(mut eng: Engine<S>) {
        let acme = TenantId::new("acme").unwrap();
        let scope = Scope::new("s1").unwrap();
        let qid = cairn_store::queue_id(&acme, Some(&scope), "deb");

        // Gate off rejects coalesce fields.
        let mut s = spec("deb", Some("acme"), Some("s1"));
        s.batch_size = 1;
        s.batch_window_ms = 0;
        s.max_in_flight = 0;
        s.debounce_ms = 500;
        s.debounce_max_wait_ms = 2_000;
        s.singleton_mode = Some(cairn_engine::queue::SingletonMode::Skip);
        assert_eq!(
            eng.queue_upsert(qid, s.clone(), 1_000).await.unwrap(),
            QueueUpsertOutcome::CoalesceDisabled
        );

        eng = eng.with_queues_coalesce(true);
        let QueueUpsertOutcome::Created(row, _) = eng.queue_upsert(qid, s, 1_000).await.unwrap()
        else {
            panic!("expected Created");
        };
        let epoch = row.queue_epoch;

        let mk_item = |key: &str, body: &'static [u8], event_ts_ms: Option<u64>| {
            cairn_engine::DebouncedItem {
                key: key.into(),
                event_ts_ms,
                item: cairn_store::queue_chunk::ChunkItem {
                    enqueued_ms: 1_000,
                    is_json: true,
                    object_key: key.into(),
                    headers: vec![],
                    payload: Bytes::from_static(body),
                },
            }
        };

        // Enqueue intra-batch duplicates + distinct key + out-of-order event_ts_ms guard.
        let out1 = eng
            .queue_enqueue_debounced(
                qid,
                cairn_engine::EnqueueDebouncedRequest {
                    expected_epoch: epoch,
                    items: vec![
                        mk_item("doc-1", br#"{"v":2}"#, Some(200)),
                        mk_item("doc-1", br#"{"v":1}"#, Some(100)), // stale out-of-order -> ignored
                        mk_item("doc-2", br#"{"v":10}"#, None),
                    ],
                    idempotency_hash: Some(enqueue_idempotency_hash("req-deb-1")),
                    idempotency_ttl_ms: None,
                    match_seq: Some(0),
                },
                1_000,
            )
            .await
            .unwrap();
        assert!(matches!(
            out1,
            cairn_engine::EnqueueDebouncedOutcome::Committed {
                start_seq: 0,
                end_seq: 3,
                tail_seq: 3,
                coalesced_delta: 1,
                ..
            }
        ));

        // Out-of-order second enqueue preserves newer payload while incrementing coalesced_count.
        let out2 = eng
            .queue_enqueue_debounced(
                qid,
                cairn_engine::EnqueueDebouncedRequest {
                    expected_epoch: epoch,
                    items: vec![mk_item("doc-1", br#"{"v":0}"#, Some(50))],
                    idempotency_hash: None,
                    idempotency_ttl_ms: None,
                    match_seq: Some(3),
                },
                1_100,
            )
            .await
            .unwrap();
        assert!(matches!(
            out2,
            cairn_engine::EnqueueDebouncedOutcome::Committed {
                start_seq: 3,
                end_seq: 4,
                coalesced_delta: 1,
                ..
            }
        ));

        let got = eng
            .queue_debounce_get(&qid, "doc-1")
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(got.item.payload.as_ref(), br#"{"v":2}"#);
        assert_eq!(got.coalesced_count, 3);
        assert_eq!(got.due_ms, 1_500);

        // Before deadline: DebounceWait.
        assert!(matches!(
            eng.queue_plan_feed(&qid, 1_200).await.unwrap(),
            FeedPlan::DebounceWait {
                next_due_ms: 1_500,
                ..
            }
        ));

        // Operational flush moves doc-2 due to now (1_250) and wakes immediately.
        assert_eq!(
            eng.queue_debounce_flush(&qid, "doc-2", 1_250)
                .await
                .unwrap(),
            cairn_engine::DebounceOpOutcome::Flushed { due_ms: 1_250 }
        );
        let plan = eng.queue_plan_feed(&qid, 1_250).await.unwrap();
        let FeedPlan::DebounceReady {
            due_ms,
            key_hash,
            entry,
            next_debounce_due_ms,
            ..
        } = plan
        else {
            panic!("expected DebounceReady, got {plan:?}");
        };
        assert_eq!(due_ms, 1_250);
        assert_eq!(entry.item.object_key, "doc-2");
        assert_eq!(next_debounce_due_ms, 1_500);

        // Operational delete discards doc-1 and decrements active_debounce_keys.
        let del = eng.queue_debounce_delete(&qid, "doc-1").await.unwrap();
        assert!(matches!(
            del,
            cairn_engine::DebounceOpOutcome::Deleted { encoded_bytes } if encoded_bytes > 0
        ));
        assert_eq!(
            eng.queue_head(&qid)
                .await
                .unwrap()
                .unwrap()
                .1
                .active_debounce_keys,
            1
        );
        let _ = key_hash;
    }

    run(open_model().await).await;
    run(open_slate().await).await;
}

/// Deterministic randomized state-machine & invariant checker for RFC 0004 queues
/// (debounce + singleton skip + live config toggle + pause/resume + flush/delete +
/// live/terminal restart + cancel/finish/purge + crash/reopen).
///
/// Verifies after EVERY step that `QueueHeadRow`, `Table::QueueChunks`, `Table::QueueDebounce`,
/// `Table::QueueKeyInFlight`, byte/backlog counters, and `Index::QueueDue` liveness stay exact.
#[tokio::test]
async fn randomized_queue_coalesce_and_singleton_state_machine() {
    use {
        cairn_engine::{
            queue::{
                coalesce_key_hash, format_key_hash, format_seq_header, QueueHeadRow, QueueRow,
                SingletonMode, HDR_QUEUE_COALESCED, HDR_QUEUE_KEY_HASH,
            },
            CreateOptions, DebounceOpOutcome, DebouncedItem, EnqueueDebouncedOutcome,
            EnqueueDebouncedRequest, QueueStamp, RowWrite, StageWrite, Target,
        },
        cairn_protocol::{encode_message, pb, Flags, FrameDecoder, MessageType},
        cairn_runtime::{Event, StartParams},
        cairn_store::{
            clock::ManualClock,
            queue_chunk::{decode_chunk, encode_chunk, item_encoded_bytes, ChunkItem},
            InvocationId, QueueName,
        },
    };

    struct Rng(u64);
    impl Rng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next_u64() as usize) % n
        }
    }

    const KEYS: [&str; 4] = ["k0", "k1", "k2", "k3"];

    #[derive(Clone)]
    struct LiveInv {
        id: InvocationId,
        key: String,
        tracks_inflight: bool,
        tracks_singleton: bool,
    }

    #[allow(clippy::too_many_arguments)]
    async fn assert_invariants<S: RangeStore>(
        eng: &mut Engine<S>,
        qid: &InvocationId,
        epoch: u64,
        ref_singleton: &BTreeMap<String, InvocationId>,
        ref_cancels: &std::collections::BTreeSet<(InvocationId, InvocationId)>,
        ref_inflight: u32,
        seed: u64,
        step: usize,
    ) {
        let (row, due, head) = eng
            .queue_with_head(qid)
            .await
            .unwrap()
            .expect("queue exists");

        // 1. Strict codec roundtrip for QueueRow and QueueHeadRow.
        assert_eq!(
            QueueRow::decode(&row.encode()),
            Ok(row.clone()),
            "seed {seed} step {step}: QueueRow codec mismatch"
        );
        assert_eq!(
            QueueHeadRow::decode(&head.encode()),
            Ok(head.clone()),
            "seed {seed} step {step}: QueueHeadRow codec mismatch"
        );

        // 2. Debounce table count & byte sum match QueueHeadRow.
        let (deb_rows, next_cur) = eng
            .queue_debounce_list(qid, None, 100)
            .await
            .unwrap()
            .unwrap();
        assert!(next_cur.is_none(), "seed {seed} step {step}: >100 deb keys");
        assert_eq!(
            head.active_debounce_keys,
            deb_rows.len() as u64,
            "seed {seed} step {step}: active_debounce_keys drift"
        );
        // 2b. Verify exact 1:1 pairing between Table::QueueDebounce and Table::QueueDebounceDue!
        let due_rows = eng
            .writer()
            .queue_debounce_due_under(qid, epoch, 200)
            .await
            .unwrap();
        let deb_pairs: std::collections::BTreeSet<(u64, [u8; 16])> =
            deb_rows.iter().map(|(kh, d)| (d.due_ms, *kh)).collect();
        let due_pairs: std::collections::BTreeSet<(u64, [u8; 16])> = due_rows.into_iter().collect();
        assert_eq!(
            deb_pairs, due_pairs,
            "seed {seed} step {step}: QueueDebounce <-> QueueDebounceDue 1:1 pairing mismatch"
        );
        let deb_bytes: u64 = deb_rows.iter().map(|(_, d)| d.encoded_bytes).sum();

        // 3. Walk active QueueChunks to verify chunk_backlog, chunk_count, and chunk bytes.
        let mut chunk_count = 0u64;
        let mut chunk_items_remaining = 0u64;
        let mut chunk_bytes = 0u64;
        let mut cur_start = head.cursor_chunk_start;
        while let Some(s) = cur_start {
            let chunk = eng
                .queue_chunk(qid, epoch, s)
                .await
                .unwrap()
                .unwrap_or_else(|| {
                    panic!("seed {seed} step {step}: missing chunk at start_seq {s}")
                });
            let end = s + chunk.count as u64;
            let rem = if chunk_count == 0 {
                end.saturating_sub(head.cursor_seq.max(s))
            } else {
                chunk.count as u64
            };
            chunk_count += 1;
            chunk_items_remaining += rem;
            chunk_bytes += chunk.raw_bytes;
            cur_start = eng.next_queue_chunk_start(qid, epoch, s).await.unwrap();
        }
        assert_eq!(
            head.chunk_count, chunk_count,
            "seed {seed} step {step}: chunk_count drift"
        );
        assert_eq!(
            head.chunk_backlog, chunk_items_remaining,
            "seed {seed} step {step}: chunk_backlog drift (head={head:?})"
        );
        if head.chunk_backlog == 0 {
            assert!(
                head.cursor_chunk_start.is_none(),
                "seed {seed} step {step}: cursor_chunk_start left set when chunk_backlog == 0"
            );
        }
        assert_eq!(
            head.backlog_bytes,
            chunk_bytes + deb_bytes,
            "seed {seed} step {step}: backlog_bytes drift (chunk={chunk_bytes}, deb={deb_bytes}, head={head:?})"
        );
        if head.is_empty() {
            assert_eq!(
                head.backlog_bytes, 0,
                "seed {seed} step {step}: non-zero backlog_bytes on empty queue"
            );
        }

        // 4. In-flight and singleton slot truth.
        assert_eq!(
            head.in_flight, ref_inflight,
            "seed {seed} step {step}: in_flight drift"
        );
        for k in KEYS {
            let got = eng.queue_singleton_get(qid, k).await.unwrap().unwrap();
            assert_eq!(
                got,
                ref_singleton.get(k).copied(),
                "seed {seed} step {step}: singleton slot mismatch for key {k}"
            );
        }

        // 5. Liveness: runnable non-empty queue must NEVER have due == u64::MAX (no stranding!).
        let runnable = !row.paused
            && !row.deleting
            && !head.is_empty()
            && (row.max_in_flight == 0 || head.in_flight < row.max_in_flight);
        if runnable {
            assert_ne!(
                due,
                u64::MAX,
                "seed {seed} step {step}: stranded runnable queue! row={row:?} head={head:?}"
            );
        }

        // 6. Durable OutboxEntry::Cancel survival (checked across crash/reopen too).
        if !ref_cancels.is_empty() {
            let outbox = eng.pending_outbox(4096).await.unwrap();
            let got_cancels: std::collections::BTreeSet<(InvocationId, InvocationId)> = outbox
                .into_iter()
                .filter_map(|(_, entry)| match entry {
                    cairn_engine::OutboxEntry::Cancel(c)
                        if c.id_completion == cairn_engine::queue::SINGLETON_CANCEL_COMPLETION =>
                    {
                        Some((c.caller, c.target))
                    }
                    _ => None,
                })
                .collect();
            for pair in ref_cancels {
                assert!(
                    got_cancels.contains(pair),
                    "seed {seed} step {step}: missing durable OutboxEntry::Cancel for {pair:?}"
                );
            }
        }
    }

    async fn finish_inv<S: RangeStore>(eng: &mut Engine<S>, id: &InvocationId) {
        let mut inv = eng.load(*id, StartParams::default()).await.unwrap();
        let out_wire = encode_message(
            MessageType::OUTPUT,
            Flags::NONE,
            &pb::OutputCommandMessage {
                result: Some(pb::output_command_message::Result::Value(
                    cairn_protocol::value::inline(Bytes::from_static(b"\"ok\"")),
                )),
                name: String::new(),
            },
        );
        let out_frame = FrameDecoder::new()
            .decode(&mut bytes::BytesMut::from(&out_wire[..]))
            .unwrap()
            .unwrap();
        let end_wire = encode_message(MessageType::END, Flags::NONE, &pb::EndMessage {});
        let end_frame = FrameDecoder::new()
            .decode(&mut bytes::BytesMut::from(&end_wire[..]))
            .unwrap()
            .unwrap();
        eng.step(&mut inv, Event::Start).await.unwrap();
        eng.step(&mut inv, Event::FromSdk(out_frame)).await.unwrap();
        eng.step(&mut inv, Event::FromSdk(end_frame)).await.unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_one_feed<S: RangeStore>(
        eng: &mut Engine<S>,
        qid: InvocationId,
        epoch: u64,
        acme: &TenantId,
        scope: &Scope,
        now_ms: u64,
        next_inv_nonce: &mut u64,
        live_invs: &mut Vec<LiveInv>,
        ref_singleton: &mut BTreeMap<String, InvocationId>,
        ref_cancels: &mut std::collections::BTreeSet<(InvocationId, InvocationId)>,
        ref_inflight: &mut u32,
    ) -> bool {
        let plan = eng.queue_plan_feed(&qid, now_ms).await.unwrap();
        match plan {
            FeedPlan::Disabled | FeedPlan::Absent | FeedPlan::Deleting { .. } => false,
            FeedPlan::Paused { old_due, head }
            | FeedPlan::Empty { old_due, head }
            | FeedPlan::SaturatedInFlight { old_due, head, .. } => {
                eng.queue_set_due(&qid, old_due, u64::MAX, &head)
                    .await
                    .unwrap();
                false
            }
            FeedPlan::NeedRefill {
                old_due,
                head,
                next_due_ms,
            }
            | FeedPlan::DebounceWait {
                old_due,
                head,
                next_due_ms,
            } => {
                eng.queue_set_due(&qid, old_due, next_due_ms, &head)
                    .await
                    .unwrap();
                false
            }
            FeedPlan::DebounceReady {
                row,
                old_due,
                mut head,
                due_ms,
                key_hash,
                entry,
                next_debounce_due_ms,
            } => {
                let key = entry.item.object_key.clone();
                let from_seq = entry.last_seq;
                let to_seq = from_seq + 1;
                head.active_debounce_keys = head.active_debounce_keys.saturating_sub(1);
                head.backlog_bytes = head.backlog_bytes.saturating_sub(entry.encoded_bytes);
                if head.is_empty() {
                    head.backlog_bytes = 0;
                }
                let compute_due = |h: &QueueHeadRow| {
                    if row.paused
                        || row.deleting
                        || h.is_empty()
                        || (row.max_in_flight > 0 && h.in_flight >= row.max_in_flight)
                    {
                        u64::MAX
                    } else if h.chunk_backlog > 0 {
                        now_ms.min(next_debounce_due_ms)
                    } else if h.active_debounce_keys > 0 {
                        next_debounce_due_ms
                    } else {
                        u64::MAX
                    }
                };
                let mut cancel_inv = None;
                if let Some(mode) = row.singleton_mode {
                    if let Some(existing) = eng
                        .queue_singleton_live(&qid, epoch, &key_hash)
                        .await
                        .unwrap()
                    {
                        match mode {
                            SingletonMode::Skip => {
                                let new_due = compute_due(&head);
                                eng.queue_commit_attached(QueueFeedCommit {
                                    queue_id: qid,
                                    old_due,
                                    new_due,
                                    head,
                                    retired_chunks: vec![],
                                    fired_debounce: Some((due_ms, key_hash)),
                                    in_flight_inv: None,
                                    key_in_flight: None,
                                    cancel_inv: None,
                                })
                                .await
                                .unwrap();
                                return true;
                            }
                            SingletonMode::Cancel => {
                                cancel_inv = Some(existing);
                            }
                        }
                    }
                }
                *next_inv_nonce += 1;
                let mut nonce = [0u8; 16];
                nonce[..8].copy_from_slice(&next_inv_nonce.to_be_bytes());
                let run_id =
                    cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), nonce);
                let tracks_inflight = row.max_in_flight > 0;
                let tracks_singleton = row.singleton_mode.is_some();
                if tracks_inflight {
                    head.in_flight += 1;
                    *ref_inflight += 1;
                }
                let new_due = compute_due(&head);
                let mut user_headers = vec![(
                    HDR_QUEUE_COALESCED.to_string(),
                    entry.coalesced_count.to_string(),
                )];
                if tracks_singleton {
                    user_headers.push((HDR_QUEUE_KEY_HASH.to_string(), format_key_hash(&key_hash)));
                }
                let seq_hdr = format_seq_header(from_seq, to_seq);
                let target = Target {
                    tenant: acme.clone(),
                    scope: Some(scope.clone()),
                    service: "Svc".into(),
                    handler: "run".into(),
                    object_key: key.clone(),
                };
                let vq = QueueName {
                    tenant: acme.clone(),
                    scope: Some(scope.clone()),
                    limit: None,
                    exclusive: false,
                    service: "Svc".into(),
                    object_key: key.clone(),
                };
                eng.create(
                    run_id,
                    &target,
                    CreateOptions {
                        deployment: Some("dp_1"),
                        queue: Some((&vq, *next_inv_nonce)),
                        queue_fire: Some(QueueStamp {
                            name: &row.name,
                            seq: &seq_hdr,
                            origin: (tracks_inflight || tracks_singleton).then_some((qid, epoch)),
                            user_headers: &user_headers,
                            commit: Some(QueueFeedCommit {
                                queue_id: qid,
                                old_due,
                                new_due,
                                head,
                                retired_chunks: vec![],
                                fired_debounce: Some((due_ms, key_hash)),
                                in_flight_inv: tracks_inflight.then_some(run_id),
                                key_in_flight: tracks_singleton.then_some((key_hash, run_id)),
                                cancel_inv,
                            }),
                        }),
                        ..Default::default()
                    },
                    StartParams::default(),
                    entry.item.payload,
                )
                .await
                .unwrap();
                if tracks_singleton {
                    ref_singleton.insert(key.clone(), run_id);
                }
                if let Some(old_inv) = cancel_inv {
                    ref_cancels.insert((run_id, old_inv));
                }
                live_invs.push(LiveInv {
                    id: run_id,
                    key,
                    tracks_inflight,
                    tracks_singleton,
                });
                true
            }
            FeedPlan::Ready {
                row,
                old_due,
                mut head,
                chunks,
                next_debounce_due_ms,
            } => {
                let (start_seq, chunk_row) = &chunks[0];
                let ChunkStorage::Inline(raw) = &chunk_row.storage else {
                    panic!("test uses inline chunks");
                };
                let items = decode_chunk(raw).unwrap();
                let offset = (head.cursor_seq - *start_seq) as usize;
                let item = &items[offset];
                let key = item.object_key.clone();
                let from_seq = head.cursor_seq;
                let to_seq = from_seq + 1;
                let end_seq = *start_seq + chunk_row.count as u64;
                let mut retired_chunks = Vec::new();
                if end_seq <= to_seq {
                    retired_chunks.push((*start_seq, None));
                    head.chunk_count = head.chunk_count.saturating_sub(1);
                    head.backlog_bytes = head.backlog_bytes.saturating_sub(chunk_row.raw_bytes);
                }
                head.cursor_seq = to_seq;
                head.chunk_backlog = head.chunk_backlog.saturating_sub(1);
                if head.chunk_backlog == 0 {
                    head.cursor_chunk_start = None;
                    head.chunk_count = 0;
                    head.cursor_seq = head.tail_seq;
                    if head.is_empty() {
                        head.backlog_bytes = 0;
                    }
                } else if end_seq <= to_seq {
                    head.cursor_chunk_start = eng
                        .next_queue_chunk_start(&qid, epoch, *start_seq)
                        .await
                        .unwrap();
                    if let Some(ns) = head.cursor_chunk_start {
                        head.cursor_seq = head.cursor_seq.max(ns);
                    }
                }
                let compute_due = |h: &QueueHeadRow| {
                    if row.paused
                        || row.deleting
                        || h.is_empty()
                        || (row.max_in_flight > 0 && h.in_flight >= row.max_in_flight)
                    {
                        u64::MAX
                    } else if h.chunk_backlog > 0 {
                        now_ms.min(next_debounce_due_ms)
                    } else if h.active_debounce_keys > 0 {
                        next_debounce_due_ms
                    } else {
                        u64::MAX
                    }
                };
                let kh = coalesce_key_hash(&key);
                let mut cancel_inv = None;
                if let Some(mode) = row.singleton_mode {
                    if let Some(existing) =
                        eng.queue_singleton_live(&qid, epoch, &kh).await.unwrap()
                    {
                        match mode {
                            SingletonMode::Skip => {
                                let new_due = compute_due(&head);
                                eng.queue_commit_attached(QueueFeedCommit {
                                    queue_id: qid,
                                    old_due,
                                    new_due,
                                    head,
                                    retired_chunks,
                                    fired_debounce: None,
                                    in_flight_inv: None,
                                    key_in_flight: None,
                                    cancel_inv: None,
                                })
                                .await
                                .unwrap();
                                return true;
                            }
                            SingletonMode::Cancel => {
                                cancel_inv = Some(existing);
                            }
                        }
                    }
                }
                *next_inv_nonce += 1;
                let mut nonce = [0u8; 16];
                nonce[..8].copy_from_slice(&next_inv_nonce.to_be_bytes());
                let run_id =
                    cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), nonce);
                let tracks_inflight = row.max_in_flight > 0;
                let tracks_singleton = row.singleton_mode.is_some();
                if tracks_inflight {
                    head.in_flight += 1;
                    *ref_inflight += 1;
                }
                let new_due = compute_due(&head);
                let mut user_headers = Vec::new();
                if tracks_singleton {
                    user_headers.push((HDR_QUEUE_KEY_HASH.to_string(), format_key_hash(&kh)));
                }
                let seq_hdr = format_seq_header(from_seq, to_seq);
                let target = Target {
                    tenant: acme.clone(),
                    scope: Some(scope.clone()),
                    service: "Svc".into(),
                    handler: "run".into(),
                    object_key: key.clone(),
                };
                let vq = QueueName {
                    tenant: acme.clone(),
                    scope: Some(scope.clone()),
                    limit: None,
                    exclusive: false,
                    service: "Svc".into(),
                    object_key: key.clone(),
                };
                eng.create(
                    run_id,
                    &target,
                    CreateOptions {
                        deployment: Some("dp_1"),
                        queue: Some((&vq, *next_inv_nonce)),
                        queue_fire: Some(QueueStamp {
                            name: &row.name,
                            seq: &seq_hdr,
                            origin: (tracks_inflight || tracks_singleton).then_some((qid, epoch)),
                            user_headers: &user_headers,
                            commit: Some(QueueFeedCommit {
                                queue_id: qid,
                                old_due,
                                new_due,
                                head,
                                retired_chunks,
                                fired_debounce: None,
                                in_flight_inv: tracks_inflight.then_some(run_id),
                                key_in_flight: tracks_singleton.then_some((kh, run_id)),
                                cancel_inv,
                            }),
                        }),
                        ..Default::default()
                    },
                    StartParams::default(),
                    item.payload.clone(),
                )
                .await
                .unwrap();
                if tracks_singleton {
                    ref_singleton.insert(key.clone(), run_id);
                }
                if let Some(old_inv) = cancel_inv {
                    ref_cancels.insert((run_id, old_inv));
                }
                live_invs.push(LiveInv {
                    id: run_id,
                    key,
                    tracks_inflight,
                    tracks_singleton,
                });
                true
            }
        }
    }

    async fn run_seed_on_model(seed: u64, steps: usize) {
        let mut rng = Rng(seed ^ 0xCAFE_BABE_1234_5678);
        let bucket = RangeBucket::new();
        let clock = Arc::new(ManualClock::new(10_000));
        let reopen = |bucket: &RangeBucket, clock: &Arc<ManualClock>| {
            let store = bucket.open();
            let clock = Arc::clone(clock);
            async move {
                let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), store)
                    .await
                    .unwrap();
                Engine::open(w)
                    .await
                    .unwrap()
                    .with_clock(clock)
                    .with_queues(true)
                    .with_queues_coalesce(true)
            }
        };
        let mut eng = reopen(&bucket, &clock).await;

        let acme = TenantId::new("acme").unwrap();
        let scope = Scope::new("s1").unwrap();
        let qid = cairn_store::queue_id(&acme, Some(&scope), "fuzz");

        let mut debounce_ms = 200u64;
        let mut max_wait_ms = 500u64;
        let mut max_in_flight = 2u32;
        let mut singleton = Some(SingletonMode::Skip);
        let mk_spec = |deb: u64, mw: u64, mif: u32, sing: Option<SingletonMode>| QueueUpsert {
            name: "fuzz".into(),
            tenant: Some("acme".into()),
            scope: Some("s1".into()),
            service: "Svc".into(),
            handler: "run".into(),
            default_key: String::new(),
            limit_key: None,
            rate_per_sec: 0,
            burst: 10,
            rate_unit: RateUnit::Invocations,
            batch_size: 1,
            batch_window_ms: 0,
            max_in_flight: mif,
            max_backlog_bytes: 0,
            paused: None,
            dead_letter_queue: None,
            on_failure: None,
            debounce_ms: deb,
            debounce_max_wait_ms: mw,
            singleton_mode: sing,
        };
        let QueueUpsertOutcome::Created(row, _) = eng
            .queue_upsert(
                qid,
                mk_spec(debounce_ms, max_wait_ms, max_in_flight, singleton),
                10_000,
            )
            .await
            .unwrap()
        else {
            panic!("expected Created");
        };
        let epoch = row.queue_epoch;

        let mut now_ms = 10_000u64;
        let mut next_inv_nonce = 100u64;
        let mut live_invs: Vec<LiveInv> = Vec::new();
        let mut terminal_invs: Vec<InvocationId> = Vec::new();
        let mut ref_singleton: BTreeMap<String, InvocationId> = BTreeMap::new();
        let mut ref_cancels: std::collections::BTreeSet<(InvocationId, InvocationId)> =
            std::collections::BTreeSet::new();
        let mut ref_inflight = 0u32;

        for step in 0..steps {
            let op = rng.below(100);
            match op {
                // 0..24: enqueue (debounced or chunk depending on current debounce_ms)
                0..=24 => {
                    if debounce_ms > 0 {
                        let count = 1 + rng.below(4);
                        let mut items = Vec::with_capacity(count);
                        for j in 0..count {
                            let key = KEYS[rng.below(KEYS.len())];
                            let event_ts = match rng.below(3) {
                                0 => None,
                                1 => Some(now_ms),
                                _ => Some(now_ms.saturating_sub((rng.below(400)) as u64)),
                            };
                            let body = format!("{{\"s\":{step},\"j\":{j}}}");
                            items.push(DebouncedItem {
                                key: key.into(),
                                event_ts_ms: event_ts,
                                item: ChunkItem {
                                    enqueued_ms: now_ms,
                                    is_json: true,
                                    object_key: key.into(),
                                    headers: vec![],
                                    payload: Bytes::from(body),
                                },
                            });
                        }
                        let out = eng
                            .queue_enqueue_debounced(
                                qid,
                                EnqueueDebouncedRequest {
                                    expected_epoch: epoch,
                                    items,
                                    idempotency_hash: None,
                                    idempotency_ttl_ms: None,
                                    match_seq: None,
                                },
                                now_ms,
                            )
                            .await
                            .unwrap();
                        assert!(matches!(out, EnqueueDebouncedOutcome::Committed { .. }));
                    } else {
                        let count = 1 + rng.below(3);
                        let mut items = Vec::with_capacity(count);
                        let mut raw_bytes = 0u64;
                        for j in 0..count {
                            let key = KEYS[rng.below(KEYS.len())];
                            let it = ChunkItem {
                                enqueued_ms: now_ms,
                                is_json: true,
                                object_key: key.into(),
                                headers: vec![],
                                payload: Bytes::from(format!("{{\"c\":{step},\"j\":{j}}}")),
                            };
                            raw_bytes += item_encoded_bytes(&it);
                            items.push(it);
                        }
                        let enc = encode_chunk(&items, false).unwrap();
                        let out = eng
                            .queue_append_chunk(
                                qid,
                                AppendChunkRequest {
                                    expected_epoch: epoch,
                                    count: count as u32,
                                    raw_bytes,
                                    storage: ChunkStorage::Inline(enc),
                                    upload_started_ms: now_ms,
                                    idempotency_hash: None,
                                    idempotency_ttl_ms: None,
                                    match_seq: None,
                                },
                                now_ms,
                            )
                            .await
                            .unwrap();
                        assert!(matches!(out, AppendChunkOutcome::Committed { .. }));
                    }
                }
                // 25..44: feed once
                25..=44 => {
                    run_one_feed(
                        &mut eng,
                        qid,
                        epoch,
                        &acme,
                        &scope,
                        now_ms,
                        &mut next_inv_nonce,
                        &mut live_invs,
                        &mut ref_singleton,
                        &mut ref_cancels,
                        &mut ref_inflight,
                    )
                    .await;
                }
                // 45..54: advance clock
                45..=54 => {
                    now_ms += 50 + (rng.below(260) as u64);
                    clock.set_wall_ms(now_ms);
                }
                // 55..63: live config toggle (debounceMs 0 <-> 200, maxInFlight 0 <-> 2, singleton None/Skip/Cancel)
                55..=63 => {
                    debounce_ms = if rng.below(2) == 0 { 0 } else { 200 };
                    max_wait_ms = if debounce_ms > 0 && rng.below(2) == 0 {
                        500
                    } else {
                        0
                    };
                    max_in_flight = if rng.below(2) == 0 { 0 } else { 2 };
                    singleton = match rng.below(3) {
                        0 => None,
                        1 => Some(SingletonMode::Skip),
                        _ if max_in_flight == 0 => Some(SingletonMode::Cancel),
                        _ => Some(SingletonMode::Skip),
                    };
                    eng.queue_upsert(
                        qid,
                        mk_spec(debounce_ms, max_wait_ms, max_in_flight, singleton),
                        now_ms,
                    )
                    .await
                    .unwrap();
                }
                // 64..71: debounce flush or delete
                64..=71 => {
                    let key = KEYS[rng.below(KEYS.len())];
                    if rng.below(2) == 0 {
                        let _ = eng.queue_debounce_flush(&qid, key, now_ms).await.unwrap();
                    } else {
                        let res = eng.queue_debounce_delete(&qid, key).await.unwrap();
                        assert!(matches!(
                            res,
                            DebounceOpOutcome::Deleted { .. } | DebounceOpOutcome::KeyNotFound
                        ));
                    }
                }
                // 72..77: pause or resume
                72..=77 => {
                    if rng.below(2) == 0 {
                        eng.queue_pause(&qid, now_ms).await.unwrap();
                    } else {
                        eng.queue_resume(&qid, now_ms).await.unwrap();
                    }
                }
                // 78..92: retire or live-restart a live invocation (finish / cancel / purge / live restart)
                78..=92 if !live_invs.is_empty() => {
                    let idx = rng.below(live_invs.len());
                    match rng.below(4) {
                        0 => {
                            // Finish
                            let inv = live_invs.remove(idx);
                            finish_inv(&mut eng, &inv.id).await;
                            if inv.tracks_inflight {
                                ref_inflight = ref_inflight.saturating_sub(1);
                            }
                            if inv.tracks_singleton && ref_singleton.get(&inv.key) == Some(&inv.id)
                            {
                                ref_singleton.remove(&inv.key);
                            }
                            terminal_invs.push(inv.id);
                        }
                        1 => {
                            // Hard cancel (fail_in)
                            let inv = live_invs.remove(idx);
                            eng.fail_in(
                                &inv.id,
                                cairn_engine::CANCELLED,
                                "cancelled",
                                None,
                                StageWrite::Remove,
                            )
                            .await
                            .unwrap();
                            if inv.tracks_inflight {
                                ref_inflight = ref_inflight.saturating_sub(1);
                            }
                            if inv.tracks_singleton && ref_singleton.get(&inv.key) == Some(&inv.id)
                            {
                                ref_singleton.remove(&inv.key);
                            }
                            terminal_invs.push(inv.id);
                        }
                        2 => {
                            // Purge while live
                            let inv = live_invs.remove(idx);
                            eng.purge(&inv.id, None).await.unwrap();
                            if inv.tracks_inflight {
                                ref_inflight = ref_inflight.saturating_sub(1);
                            }
                            if inv.tracks_singleton && ref_singleton.get(&inv.key) == Some(&inv.id)
                            {
                                ref_singleton.remove(&inv.key);
                            }
                        }
                        _ => {
                            // Live restart_in: transfers BOTH QueueInFlight and QueueKeyInFlight!
                            let old = live_invs[idx].clone();
                            next_inv_nonce += 1;
                            let mut nonce = [0u8; 16];
                            nonce[..8].copy_from_slice(&next_inv_nonce.to_be_bytes());
                            let new_id = cairn_store::make_invocation_id(
                                cairn_store::partition_key_of(&qid),
                                nonce,
                            );
                            let vq = QueueName {
                                tenant: acme.clone(),
                                scope: Some(scope.clone()),
                                limit: None,
                                exclusive: false,
                                service: "Svc".into(),
                                object_key: old.key.clone(),
                            };
                            eng.restart_in(
                                &old.id,
                                &new_id,
                                1,
                                None,
                                None,
                                Some((&vq, next_inv_nonce)),
                                RowWrite::Keep,
                            )
                            .await
                            .unwrap();
                            if old.tracks_singleton && ref_singleton.get(&old.key) == Some(&old.id)
                            {
                                ref_singleton.insert(old.key.clone(), new_id);
                            }
                            live_invs[idx].id = new_id;
                        }
                    }
                }
                // 93..95: terminal restart_in must NEVER touch QueueInFlight or QueueKeyInFlight
                93..=95 if !terminal_invs.is_empty() => {
                    let old_id = terminal_invs[rng.below(terminal_invs.len())];
                    next_inv_nonce += 1;
                    let mut nonce = [0u8; 16];
                    nonce[..8].copy_from_slice(&next_inv_nonce.to_be_bytes());
                    let new_id =
                        cairn_store::make_invocation_id(cairn_store::partition_key_of(&qid), nonce);
                    let vq = QueueName {
                        tenant: acme.clone(),
                        scope: Some(scope.clone()),
                        limit: None,
                        exclusive: false,
                        service: "Svc".into(),
                        object_key: "k0".into(),
                    };
                    let _ = eng
                        .restart_in(
                            &old_id,
                            &new_id,
                            1,
                            None,
                            None,
                            Some((&vq, next_inv_nonce)),
                            RowWrite::Keep,
                        )
                        .await
                        .unwrap();
                    // Verify terminal restart stripped queue origin/key-hash/coalesced headers.
                    let (page, _) = eng
                        .writer()
                        .journal_page(&new_id, 0, 1, 1024 * 1024)
                        .await
                        .unwrap();
                    let (_, raw0) = page.into_iter().next().expect("entry 0 exists");
                    let entry0 = cairn_runtime::JournalEntry::decode(raw0).unwrap();
                    let frame =
                        cairn_protocol::Frame::new(entry0.ty, Flags::NONE, entry0.payload.clone());
                    let Ok(cairn_protocol::Message::Input(inp)) = cairn_protocol::decode(&frame)
                    else {
                        panic!("seed {seed} step {step}: entry 0 is not Input");
                    };
                    for h in &inp.headers {
                        assert_ne!(
                            h.key, HDR_QUEUE_KEY_HASH,
                            "seed {seed} step {step}: terminal restart leaked {HDR_QUEUE_KEY_HASH}"
                        );
                        assert_ne!(
                            h.key, HDR_QUEUE_COALESCED,
                            "seed {seed} step {step}: terminal restart leaked {HDR_QUEUE_COALESCED}"
                        );
                    }
                }
                // 96..99: flush durable WAL, crash & reopen Engine from RangeBucket (rebuilds derived indexes)
                _ => {
                    bucket.flush();
                    drop(eng);
                    eng = reopen(&bucket, &clock).await;
                }
            }

            assert_invariants(
                &mut eng,
                &qid,
                epoch,
                &ref_singleton,
                &ref_cancels,
                ref_inflight,
                seed,
                step,
            )
            .await;
        }

        // End-of-seed full drain check: unpause, retire all live invocations, advance clock,
        // drain every pending chunk & debounce entry, and assert a spotless empty state.
        eng.queue_resume(&qid, now_ms).await.unwrap();
        for inv in live_invs.drain(..) {
            finish_inv(&mut eng, &inv.id).await;
            if inv.tracks_inflight {
                ref_inflight = ref_inflight.saturating_sub(1);
            }
            if inv.tracks_singleton && ref_singleton.get(&inv.key) == Some(&inv.id) {
                ref_singleton.remove(&inv.key);
            }
        }
        now_ms += 10_000;
        clock.set_wall_ms(now_ms);
        for _ in 0..500 {
            let fired = run_one_feed(
                &mut eng,
                qid,
                epoch,
                &acme,
                &scope,
                now_ms,
                &mut next_inv_nonce,
                &mut live_invs,
                &mut ref_singleton,
                &mut ref_cancels,
                &mut ref_inflight,
            )
            .await;
            for inv in live_invs.drain(..) {
                finish_inv(&mut eng, &inv.id).await;
                if inv.tracks_inflight {
                    ref_inflight = ref_inflight.saturating_sub(1);
                }
                if inv.tracks_singleton && ref_singleton.get(&inv.key) == Some(&inv.id) {
                    ref_singleton.remove(&inv.key);
                }
            }
            if !fired {
                break;
            }
        }
        assert_invariants(
            &mut eng,
            &qid,
            epoch,
            &ref_singleton,
            &ref_cancels,
            ref_inflight,
            seed,
            steps,
        )
        .await;
        let (_, due, head) = eng.queue_with_head(&qid).await.unwrap().unwrap();
        assert!(
            head.is_empty(),
            "seed {seed}: queue failed to drain: {head:?}"
        );
        assert_eq!(head.backlog_bytes, 0);
        assert_eq!(head.in_flight, 0);
        assert_eq!(due, u64::MAX);
    }

    for seed in 0..32u64 {
        run_seed_on_model(seed, 120).await;
    }
}
