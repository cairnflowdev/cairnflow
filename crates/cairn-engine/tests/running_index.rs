// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! `Index::Running` (`0x82`), dedicated ready marker `0x01 ‖ 0xFB`, gate `index/running`
//! (step 17), and direct `Index::VQueue` `restore_flow_chunk` tests (RFC 0007).

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests outside the deterministic simulation may use real nondeterministic sources"
)]

use {
    bytes::{Bytes, BytesMut},
    cairn_engine::{
        CreateOptions, Engine, InvocationOutput, InvocationStatus, RestoreCursor, Target,
    },
    cairn_protocol::{encode_message, pb, Flags, Frame, FrameDecoder, MessageType},
    cairn_runtime::{Event, StartParams},
    cairn_store::{
        clock::ManualClock,
        keys::{self, Stage},
        make_invocation_id,
        testkit::{RangeBucket, RangeModel},
        InvocationId, LeadershipGrant, Mutations, PartitionId, PartitionKey, PartitionWriter,
        QueueName, RangeStore, TenantId,
    },
    std::sync::Arc,
};

const T0: u64 = 1_700_000_000_000;

type Eng = Engine<RangeModel>;

fn frame<M: prost::Message>(ty: MessageType, m: &M) -> Frame {
    let wire = encode_message(ty, Flags::NONE, m);
    FrameDecoder::new()
        .decode(&mut BytesMut::from(&wire[..]))
        .unwrap()
        .unwrap()
}

fn id(n: u64) -> InvocationId {
    let mut seed = [0u8; 16];
    seed[..8].copy_from_slice(&n.to_be_bytes());
    make_invocation_id(PartitionKey(n + 1), seed)
}

async fn open_engine(bucket: &RangeBucket, running_index: bool) -> Eng {
    let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), bucket.open())
        .await
        .unwrap();
    Engine::open_with_running_index(w, running_index)
        .await
        .unwrap()
        .with_clock(Arc::new(ManualClock::new(T0)))
}

/// Upgrading an existing range that already has `0x01 ‖ 0xFF` (`Ready`) from a pre-v17
/// binary but lacks `0x01 ‖ 0xFB` (`RunningReady`) must run a lightweight 1-pass backfill
/// of `Index::Running` from `Index::Invocations` WITHOUT triggering a full `rebuild_derived`.
#[tokio::test]
async fn old_range_backfills_running_index_without_full_rebuild() {
    let bucket = RangeBucket::new();
    // 1. Open once to establish `0x01 ‖ 0xFF` and seed completed + suspended + running rows.
    let mut eng = open_engine(&bucket, false).await;
    let done = InvocationStatus::Completed(InvocationOutput::Inline(Bytes::from_static(b"\"ok\"")))
        .encode(T0);
    let susp = InvocationStatus::Suspended.encode(T0);
    let run = InvocationStatus::Running.encode(T0);

    let mut muts = Mutations::new();
    for n in 0..200u64 {
        muts.set_invocation_status(&id(n), &done);
    }
    for n in 200..220u64 {
        muts.set_invocation_status(&id(n), &susp);
    }
    for n in 220..225u64 {
        muts.set_invocation_status(&id(n), &run);
    }
    eng.writer_mut().commit(muts).await.unwrap();
    eng.seal().await.unwrap();

    // 2. Simulate a pre-v17 binary: remove `0x01 ‖ 0xFB` and wipe `0x01 ‖ 0x82` while
    //    keeping `0x01 ‖ 0xFF` intact.
    {
        let db = bucket.open();
        let mut batch = cairn_store::Batch::default();
        batch.delete(keys::running_ready().into());
        for n in 220..225u64 {
            batch.delete(keys::ix_running(&id(n)).into());
        }
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    // 3. Reopen with new binary: `rebuilt()` must be `None` (no full `rebuild_derived`!),
    //    `0x01 ‖ 0xFB` must be written, and `Index::Running` must contain exactly 220..225.
    let eng = open_engine(&bucket, true).await;
    assert!(
        eng.rebuilt().is_none(),
        "upgrading a range with 0x01||0xFF must backfill 0x82 without a full rebuild_derived"
    );
    assert!(eng.running_index_active());
    assert!(eng.writer().running_ready_marker().await.unwrap().is_some());

    let (got, next) = eng.runnable_chunk(None, 64).await.unwrap();
    assert!(next.is_none());
    let mut want: Vec<InvocationId> = (220..225u64).map(id).collect();
    want.sort();
    assert_eq!(got, want);
}

/// Rolling-upgrade safety: while gate 17 (`index/running`) is OFF, `runnable_chunk` must
/// NOT trust `Index::Running` even when `0x01 ‖ 0xFB` is present — if an older binary led
/// the range and started an invocation without writing `0x82`, recovery still finds it via
/// `Index::Invocations`.
#[tokio::test]
async fn gate_off_falls_back_to_invocations_index_when_old_binary_omitted_running_row() {
    let bucket = RangeBucket::new();
    let mut eng = open_engine(&bucket, false).await;
    let run = InvocationStatus::Running.encode(T0);
    let mut muts = Mutations::new();
    muts.set_invocation_status(&id(1), &run);
    eng.writer_mut().commit(muts).await.unwrap();
    eng.seal().await.unwrap();

    // Delete `0x82` for id(1) while leaving `0x01 ‖ 0xFB` and `Index::Invocations` intact
    // (simulating an old pre-17 binary leading the range during a rolling upgrade).
    {
        let db = bucket.open();
        let mut batch = cairn_store::Batch::default();
        batch.delete(keys::ix_running(&id(1)).into());
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    // Gate OFF ⇒ falls back to `Index::Invocations` and recovers `id(1)`.
    let eng_off = open_engine(&bucket, false).await;
    assert!(!eng_off.running_index_active());
    assert!(
        eng_off
            .writer()
            .running_ready_marker()
            .await
            .unwrap()
            .is_none(),
        "0x01||0xFB must NOT be stamped while gate 17 is OFF"
    );
    let (found, _) = eng_off.runnable_chunk(None, 64).await.unwrap();
    assert_eq!(found, vec![id(1)]);
    eng_off.seal().await.unwrap();

    // Rolling-upgrade regression (P0-3): after gate 17 flips ON, reopening MUST backfill
    // `Index::Running` and recover `id(1)` (never trusting a stale pre-gate `0x01||0xFB`).
    let eng_on = open_engine(&bucket, true).await;
    assert!(eng_on.running_index_active());
    assert!(eng_on
        .writer()
        .running_ready_marker()
        .await
        .unwrap()
        .is_some());
    let (found_on, _) = eng_on.runnable_chunk(None, 64).await.unwrap();
    assert_eq!(found_on, vec![id(1)]);
}

/// With gate 17 ON:
/// - status transitions keep `Index::Running` exact (`create` inserts, `sleep` deletes,
///   `Completed`/`purge` keeps absent);
/// - `runnable_chunk` scans only `O(running)` rows (not thousands of `Completed` rows);
/// - `restore_flow_chunk` scans `Index::VQueue` directly with zero `Completed` rows scanned.
#[tokio::test]
async fn gate_on_recovers_and_restores_in_o_live_despite_completed_history() {
    let bucket = RangeBucket::new();
    let mut eng = open_engine(&bucket, true).await;
    let done =
        InvocationStatus::Completed(InvocationOutput::Inline(Bytes::from_static(b"\"done\"")))
            .encode(T0);
    // Seed 3,000 completed invocations.
    for chunk in (0..3000u64).step_by(500) {
        let mut muts = Mutations::new();
        for n in chunk..(chunk + 500) {
            muts.set_invocation_status(&id(n), &done);
        }
        eng.writer_mut().commit(muts).await.unwrap();
    }
    // Create 3 live invocations: 1 stays Running, 1 suspends (with VO lock), 1 completes.
    let target_obj = Target {
        tenant: TenantId::default(),
        scope: None,
        service: "Obj".into(),
        handler: "h".into(),
        object_key: "k1".into(),
    };
    let run_id = id(9001);
    let susp_id = id(9002);
    let comp_id = id(9003);

    let _inv_run = eng
        .create(
            run_id,
            &target_obj,
            CreateOptions::default(),
            StartParams::default(),
            Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
    let mut inv_susp = eng
        .create(
            susp_id,
            &Target {
                object_key: "k2".into(),
                ..target_obj.clone()
            },
            CreateOptions::default(),
            StartParams::default(),
            Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
    eng.step(
        &mut inv_susp,
        Event::FromSdk(frame(
            MessageType::SLEEP,
            &pb::SleepCommandMessage {
                wake_up_time: T0 + 60_000,
                result_completion_id: 1,
                name: String::new(),
            },
        )),
    )
    .await
    .unwrap();
    eng.step(
        &mut inv_susp,
        Event::FromSdk(frame(
            MessageType::SUSPENSION,
            &pb::SuspensionMessage {
                waiting_completions: vec![1],
                ..Default::default()
            },
        )),
    )
    .await
    .unwrap();
    assert_eq!(
        eng.status(&susp_id).await.unwrap(),
        Some(InvocationStatus::Suspended)
    );
    let mut inv_comp = eng
        .create(
            comp_id,
            &Target {
                object_key: "k3".into(),
                ..target_obj.clone()
            },
            CreateOptions::default(),
            StartParams::default(),
            Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
    eng.step(
        &mut inv_comp,
        Event::FromSdk(frame(
            MessageType::OUTPUT,
            &pb::OutputCommandMessage {
                name: String::new(),
                result: Some(pb::output_command_message::Result::Value(
                    cairn_protocol::value::inline(Bytes::from_static(b"\"ok\"")),
                )),
            },
        )),
    )
    .await
    .unwrap();
    eng.step(
        &mut inv_comp,
        Event::FromSdk(frame(MessageType::END, &pb::EndMessage {})),
    )
    .await
    .unwrap();

    // Add an explicit vqueue entry for `susp_id` (as `drive` does in server) to verify
    // `restore_flow_chunk` reads it directly from `Index::VQueue`.
    let qname = QueueName {
        tenant: TenantId::default(),
        scope: None,
        limit: None,
        exclusive: true,
        service: "Obj".into(),
        object_key: "k2".into(),
    }
    .encode();
    let mut muts = Mutations::new();
    muts.push_vqueue(&qname, Stage::Suspended, 42, &susp_id);
    eng.writer_mut().commit(muts).await.unwrap();

    // `runnable_chunk` with limit=10 must finish in ONE chunk and return ONLY `run_id`,
    // scanning O(1) rows (not 3,000!).
    let before = eng.writer().scan_counts();
    let (ids, next) = eng.runnable_chunk(None, 10).await.unwrap();
    let used = eng.writer().scan_counts().since(&before);
    assert_eq!(ids, vec![run_id]);
    assert!(next.is_none());
    assert!(
        used.derived <= 5,
        "runnable_chunk should scan O(running), scanned {} derived rows",
        used.derived
    );

    // `restore_flow_chunk` with limit=10 must use `Index::VQueue` directly (scanning O(live),
    // zero `Region::Hot` scans) and return `susp_id` (and `run_id` if queued).
    let before = eng.writer().scan_counts();
    let mut cursor: Option<RestoreCursor> = None;
    let mut restored_ids = Vec::new();
    loop {
        let (rows, next) = eng.restore_flow_chunk(cursor.as_ref(), 10).await.unwrap();
        for r in rows {
            restored_ids.push(r.id);
        }
        cursor = next;
        if cursor.is_none() {
            break;
        }
    }
    let used = eng.writer().scan_counts().since(&before);
    assert!(restored_ids.contains(&susp_id), "{restored_ids:?}");
    assert!(!restored_ids.contains(&comp_id), "{restored_ids:?}");
    assert!(
        used.derived <= 10 && used.hot == 0 && used.bulk == 0,
        "restore_flow_chunk should scan O(live) in Index::VQueue only: {used:?}"
    );
}
