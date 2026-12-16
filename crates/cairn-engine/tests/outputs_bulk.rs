// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Bulk invocation output spill tests (RFC 0006, gate `outputs/bulk` step 16):
//! - gate off ⇒ outputs > 4 KiB stay inline in `Table::InvocationStatus` (`Region::Hot`);
//! - gate on ⇒ outputs ≤ 4 KiB stay inline, outputs > 4 KiB spill to `Table::InvocationOutput`
//!   (`0x29`, `Region::Bulk`) with a 13-byte `COMPLETED_BULK` stub in `Region::Hot`;
//! - `Engine::status`, `Engine::status_meta`, `Engine::archive_snapshot`, `Engine::list_invocations`,
//!   `Engine::purge`, `Engine::purge_tenant_rows`, and `rebuild_derived` all preserve exact
//!   semantics while keeping `Region::Hot` and derived rebuilds free of bulk output bytes.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests outside the deterministic simulation may use real nondeterministic sources"
)]

use {
    bytes::{Bytes, BytesMut},
    cairn_engine::{
        CreateOptions, Engine, InvocationOutput, InvocationStatus, Target, BULK_OUTPUT_CACHE_MAX,
        INLINE_OUTPUT_CAP,
    },
    cairn_protocol::{encode_message, pb, Flags, Frame, FrameDecoder, MessageType},
    cairn_runtime::{Event, StartParams},
    cairn_store::{
        clock::ManualClock,
        keys::{self, Region},
        make_invocation_id,
        proof::TenantPurgeGrant,
        testkit::{RangeBucket, RangeModel},
        InvocationId, LeadershipGrant, PartitionId, PartitionKey, PartitionWriter, TenantId,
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

fn output_frame(payload: Bytes) -> Frame {
    frame(
        MessageType::OUTPUT,
        &pb::OutputCommandMessage {
            name: String::new(),
            result: Some(pb::output_command_message::Result::Value(
                cairn_protocol::value::inline(payload),
            )),
        },
    )
}

fn end_frame() -> Frame {
    frame(MessageType::END, &pb::EndMessage {})
}

async fn open_engine(bucket: &RangeBucket, outputs_bulk: bool) -> Eng {
    let w = PartitionWriter::open(LeadershipGrant::single_node(PartitionId(0)), bucket.open())
        .await
        .unwrap();
    Engine::open(w)
        .await
        .unwrap()
        .with_clock(Arc::new(ManualClock::new(T0)))
        .with_outputs_bulk(outputs_bulk)
}

async fn run_to_completion(
    eng: &mut Eng,
    tenant: &TenantId,
    seed: u8,
    payload: Bytes,
) -> InvocationId {
    let id = make_invocation_id(PartitionKey(u64::from(seed) + 1), [seed; 16]);
    let target = Target {
        tenant: tenant.clone(),
        scope: None,
        service: "Svc".into(),
        handler: "run".into(),
        object_key: String::new(),
    };
    let mut inv = eng
        .create(
            id,
            &target,
            CreateOptions::default(),
            StartParams::default(),
            Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
    eng.step(&mut inv, Event::FromSdk(output_frame(payload)))
        .await
        .unwrap();
    eng.step(&mut inv, Event::FromSdk(end_frame()))
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn gate_off_keeps_large_inline_outputs_in_hot_status_row() {
    let bucket = RangeBucket::new();
    let mut eng = open_engine(&bucket, false).await;
    let payload = Bytes::from(vec![b'a'; INLINE_OUTPUT_CAP + 2048]);
    let id = run_to_completion(&mut eng, &TenantId::default(), 1, payload.clone()).await;

    let raw_status = eng
        .writer()
        .get(&keys::invocation_status(&id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_status[0], 1, "gate off must write tag COMPLETED (1)");
    assert!(raw_status.len() > INLINE_OUTPUT_CAP);
    assert!(
        eng.writer()
            .invocation_output(&id, true)
            .await
            .unwrap()
            .is_none(),
        "gate off must not write Table::InvocationOutput"
    );
    assert_eq!(
        eng.status(&id).await.unwrap(),
        Some(InvocationStatus::Completed(InvocationOutput::Inline(
            payload
        )))
    );
}

#[tokio::test]
async fn gate_on_spills_outputs_over_4kib_and_roundtrips_every_path() {
    let bucket = RangeBucket::new();
    let mut eng = open_engine(&bucket, true).await;
    let tenant = TenantId::default();

    // 1. Exact boundary (4 KiB): stays inline in `Region::Hot`.
    let small = Bytes::from(vec![b's'; INLINE_OUTPUT_CAP]);
    let small_id = run_to_completion(&mut eng, &tenant, 10, small.clone()).await;
    let raw_small = eng
        .writer()
        .get(&keys::invocation_status(&small_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_small[0], 1, "output == 4 KiB stays COMPLETED (1)");
    assert!(eng
        .writer()
        .invocation_output(&small_id, true)
        .await
        .unwrap()
        .is_none());

    // 2. Medium spill (8 KiB, <= 64 KiB cache threshold) and large spill (96 KiB, > 64 KiB).
    let med = Bytes::from(vec![b'm'; 8 << 10]);
    let med_id = run_to_completion(&mut eng, &tenant, 20, med.clone()).await;
    let big = Bytes::from(vec![b'b'; BULK_OUTPUT_CACHE_MAX + (32 << 10)]);
    let big_id = run_to_completion(&mut eng, &tenant, 30, big.clone()).await;

    for (id, expected) in [(&med_id, &med), (&big_id, &big)] {
        let raw_status = eng
            .writer()
            .get(&keys::invocation_status(id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            raw_status.len(),
            13,
            "COMPLETED_BULK stub must be 13 bytes (tag 1B + at_ms 8B + len 4B)"
        );
        assert_eq!(raw_status[0], 6, "tag must be COMPLETED_BULK (6)");
        assert_eq!(
            InvocationStatus::decode(raw_status),
            Some(InvocationStatus::Completed(InvocationOutput::Bulk {
                len: expected.len() as u32,
            }))
        );
        // Raw bulk row lives in Region::Bulk (0x02) with the exact output bytes.
        let bulk_key = keys::invocation_output(id);
        assert_eq!(Region::of_key(&bulk_key), Some(Region::Bulk));
        assert_eq!(
            eng.writer().get(&bulk_key).await.unwrap().as_ref(),
            Some(expected)
        );
        // `status()` and `status_meta()` resolve back to `Inline(expected)`.
        assert_eq!(
            eng.status(id).await.unwrap(),
            Some(InvocationStatus::Completed(InvocationOutput::Inline(
                expected.clone()
            )))
        );
        let (st, modified) = eng.status_meta(id).await.unwrap().unwrap();
        assert_eq!(
            st,
            InvocationStatus::Completed(InvocationOutput::Inline(expected.clone()))
        );
        assert!(modified.is_some());

        // `archive_snapshot()` materializes a self-contained `COMPLETED` (1) status row.
        let snap = eng.archive_snapshot(id).await.unwrap().unwrap();
        assert_eq!(
            snap.status[0], 1,
            "archived status must be self-contained COMPLETED"
        );
        assert_eq!(
            InvocationStatus::decode(snap.status),
            Some(InvocationStatus::Completed(InvocationOutput::Inline(
                expected.clone()
            )))
        );
    }

    // 3. `list_invocations` sees all three as completed without failing on Bulk stubs.
    let listed = eng.list_invocations(10, Some("completed")).await.unwrap();
    assert_eq!(listed.len(), 3);

    // 4. `rebuild_derived` rebuilds `Index::Invocations` with tag 6 without scanning `Region::Bulk`.
    let stats = eng.writer_mut().rebuild_derived(b"r0:0").await.unwrap();
    assert!(stats.scanned > 0, "rebuild_derived must scan hot rows");
    assert_eq!(
        stats.regions.bulk, 0,
        "rebuild_derived must scan zero rows in Region::Bulk"
    );
    let ix_med = eng
        .writer()
        .get(&keys::ix_invocation(&med_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ix_med.as_ref(), &[6u8]);

    // 5. `purge()` deletes both the status stub and the `Table::InvocationOutput` row.
    eng.purge(&med_id, None).await.unwrap();
    assert!(eng
        .writer()
        .get(&keys::invocation_status(&med_id))
        .await
        .unwrap()
        .is_none());
    assert!(eng
        .writer()
        .get(&keys::invocation_output(&med_id))
        .await
        .unwrap()
        .is_none());

    // 6. Small inline invocation purge also succeeds cleanly.
    eng.purge(&small_id, None).await.unwrap();
    assert!(eng
        .writer()
        .get(&keys::invocation_status(&small_id))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn tenant_purge_deletes_spilled_invocation_output_rows() {
    let bucket = RangeBucket::new();
    let mut eng = open_engine(&bucket, true).await;
    let doomed = TenantId::new("acme").unwrap();
    let keep = TenantId::new("globex").unwrap();

    let doomed_id =
        run_to_completion(&mut eng, &doomed, 40, Bytes::from(vec![b'd'; 12 << 10])).await;
    let keep_id = run_to_completion(&mut eng, &keep, 41, Bytes::from(vec![b'k'; 12 << 10])).await;
    assert!(eng
        .writer()
        .get(&keys::invocation_output(&doomed_id))
        .await
        .unwrap()
        .is_some());

    let grant = TenantPurgeGrant::assume(doomed.clone());
    let mut cursor = None;
    loop {
        let step = eng.purge_tenant_rows(&grant, cursor, 32).await.unwrap();
        assert_eq!(step.unattributed, 0, "no row may be unattributed");
        cursor = step.next;
        if cursor.is_none() {
            break;
        }
    }

    assert!(eng
        .writer()
        .get(&keys::invocation_status(&doomed_id))
        .await
        .unwrap()
        .is_none());
    assert!(eng
        .writer()
        .get(&keys::invocation_output(&doomed_id))
        .await
        .unwrap()
        .is_none());
    // Other tenant's spilled output is untouched and readable.
    assert_eq!(
        eng.status(&keep_id).await.unwrap(),
        Some(InvocationStatus::Completed(InvocationOutput::Inline(
            Bytes::from(vec![b'k'; 12 << 10])
        )))
    );
    let check = eng.find_tenant_rows(&grant, None, 128).await.unwrap();
    assert_eq!(check.found, 0);
}
