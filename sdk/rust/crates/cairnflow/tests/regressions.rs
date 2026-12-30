// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Regression tests covering P0 and P1 correctness, concurrency, streaming, security,
//! proc-macro, and client findings from the adversarial review.

use std::collections::HashMap;
use std::future::Future;
use std::io::Write;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cairnflow::core::replay::{keep, rejoin, ReplayCache, ReplayCacheLimits};
use cairnflow::core::values::{
    normalize_origin, SegmentCache, SegmentTransport, ValueLimits, ValuesSession,
};
use cairnflow::core::{request_response, TurnConfig, ARTIFACT_MAX_BYTES};
use cairnflow::lambda::{LambdaAdapter, LambdaHttpEvent, LambdaHttpMeta, LambdaRequestContext};
use cairnflow::prelude::*;
use cairnflow::wire::{
    decode_frames, decode_message, encode_frames, pb, Frame, Message, MessageType, SuspensionTree,
    CANCEL_SIGNAL_INDEX,
};
use cairnflow::{Client, InvokeOptions};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures::stream::{FuturesUnordered, StreamExt};
use http::header::{CONTENT_ENCODING, CONTENT_TYPE};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioExecutor, TokioIo};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn make_start(known_entries: u32, replay_only: bool) -> Frame {
    Frame::from_message(
        MessageType::START,
        0,
        &pb::StartMessage {
            id: Bytes::from_static(&[0x42; 24]),
            debug_id: "inv_reg".into(),
            known_entries,
            replay_only,
            ..pb::StartMessage::default()
        },
    )
}

fn make_input(json: &[u8]) -> Frame {
    Frame::from_message(
        MessageType::INPUT,
        0,
        &pb::InputCommandMessage {
            value: Some(pb::Value {
                content: Bytes::copy_from_slice(json),
                ..pb::Value::default()
            }),
            ..pb::InputCommandMessage::default()
        },
    )
}

// ── P0-1: Cooperative CANCEL replays already-journaled completions ───────

#[tokio::test]
async fn p0_1_cancel_replays_completed_steps_before_cancelling_pending_step() {
    let svc = ObjectBuilder::new("S")
        .exclusive_no_input("h", |ctx| async move {
            // Step 1 is already completed in the journal — MUST replay cleanly, NOT 409!
            ctx.sleep(Duration::from_secs(1)).await?;
            // Step 2 is NOT in the journal — MUST fail with 409 Cancelled!
            match ctx.sleep(Duration::from_secs(2)).await {
                Err(e) if e.is_terminal() && e.code() == cairnflow::CANCELLED_CODE => {
                    Ok("caught-cancel-at-step-2".to_string())
                }
                other => {
                    Err(TerminalError::with_code(500, format!("unexpected: {other:?}")).into())
                }
            }
        })
        .build();

    let body = svc.find_handler("h").unwrap().body.clone();
    let req = encode_frames(&[
        make_start(5, false),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 1000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP_COMPLETION,
            0,
            &pb::SleepCompletionNotificationMessage {
                completion_id: 1,
                void: Some(pb::Void {}),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 3000,
                result_completion_id: 2,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Idx(
                    CANCEL_SIGNAL_INDEX,
                )),
                result: Some(pb::signal_notification_message::Result::Void(pb::Void {})),
            },
        ),
    ]);

    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output frame");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""caught-cancel-at-step-2""#);
        }
        other => panic!("expected Value output, got {other:?}"),
    }
}

// ── P0-2: Panics in ctx.run and in handler return retryable Error(500) ───

#[tokio::test]
async fn p0_2_panics_in_run_and_handler_do_not_deadlock() {
    let svc = ServiceBuilder::new("P")
        .handler_no_input("run_panic", |ctx| async move {
            let _: String = ctx
                .run("boom", |_| async move {
                    panic!("side effect exploded");
                })
                .await?;
            Ok("unreachable".to_string())
        })
        .handler_no_input("handler_panic", |_ctx| async move {
            panic!("handler exploded");
            #[allow(unreachable_code)]
            Ok::<String, HandlerError>("unreachable".to_string())
        })
        .build();

    let req = encode_frames(&[make_start(1, false), make_input(b"null")]);

    for name in ["run_panic", "handler_panic"] {
        let body = svc.find_handler(name).unwrap().body.clone();
        let resp = tokio::time::timeout(
            Duration::from_secs(3),
            request_response(body, req.clone(), TurnConfig::default()),
        )
        .await
        .expect("must not deadlock on panic");
        let frames = decode_frames(resp).unwrap();
        let err = frames
            .iter()
            .find_map(|f| match decode_message(f).ok()? {
                Message::Error(e) => Some(e),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{name}: expected Error frame, got {frames:?}"));
        assert_eq!(err.code, 500);
        assert_eq!(err.behavior, pb::ErrorBehavior::Retry as i32);
        assert!(err.message.contains("exploded"), "msg: {}", err.message);
    }
}

// ── P0-3: Remote ctx.artifacts().get() awaits cleanly & checks SHA-256 ───

#[tokio::test]
async fn p0_3_remote_artifact_fetch_awaits_and_verifies_sha256() {
    let payload = Bytes::from_static(b"artifact-bytes-hello");
    let sha = format!("{:x}", Sha256::digest(&payload));

    let sha_ok = sha.clone();
    let svc = ServiceBuilder::new("Art")
        .handler_no_input("read", move |ctx| {
            let sha = sha_ok.clone();
            async move {
                let got = ctx.artifacts().get(&sha).await?;
                Ok(String::from_utf8(got.to_vec()).unwrap())
            }
        })
        .build();

    let body = svc.find_handler("read").unwrap().body.clone();
    let req = encode_frames(&[make_start(1, false), make_input(b"null")]);

    // Valid remote fetch with small async delay.
    let p_ok = payload.clone();
    let cfg_ok = TurnConfig {
        fetch_artifact: Some(Arc::new(move |_inv, _sha| {
            let p = p_ok.clone();
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(15)).await;
                Ok(p)
            })
        })),
        ..TurnConfig::default()
    };
    let resp = request_response(body.clone(), req.clone(), cfg_ok).await;
    let frames = decode_frames(resp).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""artifact-bytes-hello""#);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // Tampered bytes must fail SHA-256 verification as retryable error.
    let cfg_bad = TurnConfig {
        fetch_artifact: Some(Arc::new(move |_inv, _sha| {
            Box::pin(async move { Ok(Bytes::from_static(b"tampered")) })
        })),
        ..TurnConfig::default()
    };
    let resp_bad = request_response(body, req, cfg_bad).await;
    let frames_bad = decode_frames(resp_bad).unwrap();
    assert!(frames_bad.iter().any(|f| f.ty == MessageType::ERROR));
}

// ── P0-6 & P0-7: Canonical partial ALL tree & FuturesUnordered wakers ────

#[test]
fn p0_6_suspension_tree_recurses_nested_under_first() {
    let inner_all = SuspensionTree {
        all: true,
        completions: vec![2, 3],
        ..SuspensionTree::default()
    };
    let mid_first = SuspensionTree {
        all: false,
        completions: vec![1],
        nested: vec![inner_all],
        ..SuspensionTree::default()
    };
    let outer_all = SuspensionTree {
        all: true,
        completions: vec![4],
        nested: vec![mid_first],
        ..SuspensionTree::default()
    };
    let msg = outer_all.to_message();
    assert_eq!(msg.nested_futures.len(), 1);
    let root_all = &msg.nested_futures[0];
    assert_eq!(root_all.nested_futures.len(), 1);
    let mid = &root_all.nested_futures[0];
    assert_eq!(mid.waiting_completions, vec![1]);
    assert_eq!(
        mid.nested_futures.len(),
        1,
        "nested ALL under FIRST must not be dropped"
    );
    assert_eq!(mid.nested_futures[0].waiting_completions, vec![2, 3]);
}

#[tokio::test]
async fn p0_6_partial_all2_emits_flat_single_completion_suspension() {
    let svc = ServiceBuilder::new("AllPartial")
        .handler_no_input("h", |ctx| async move {
            let a = ctx.after(Duration::from_secs(1));
            let b = ctx.after(Duration::from_secs(2));
            all2(a, b).await?;
            Ok("done".to_string())
        })
        .build();
    let body = svc.find_handler("h").unwrap().body.clone();
    // Completion 1 already arrived; only completion 2 is still pending.
    let req = encode_frames(&[
        make_start(4, false),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 1000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 2000,
                result_completion_id: 2,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP_COMPLETION,
            0,
            &pb::SleepCompletionNotificationMessage {
                completion_id: 1,
                void: Some(pb::Void {}),
            },
        ),
    ]);
    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let susp = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Suspension(s) => Some(s),
            _ => None,
        })
        .expect("expected Suspension");
    assert_eq!(susp.waiting_completions, vec![2]);
    assert!(
        susp.nested_futures.is_empty(),
        "single remaining leaf must be flat"
    );
}

#[tokio::test]
async fn p0_7_futures_unordered_wakes_per_child_wakers() {
    let svc = ServiceBuilder::new("FU")
        .handler_no_input("h", |ctx| async move {
            let f1 = ctx.after(Duration::from_secs(1));
            let f2 = ctx.after(Duration::from_secs(2));
            let mut set: FuturesUnordered<
                Pin<Box<dyn Future<Output = HandlerResult<u32>> + Send>>,
            > = FuturesUnordered::new();
            set.push(Box::pin(async move {
                f1.await?;
                Ok(1)
            }));
            set.push(Box::pin(async move {
                f2.await?;
                Ok(2)
            }));
            let mut order = Vec::new();
            while let Some(res) = set.next().await {
                order.push(res?);
            }
            Ok(order)
        })
        .build();
    let body = svc.find_handler("h").unwrap().body.clone();
    // Deliver completion 2 before completion 1; FuturesUnordered must wake and finish in [2, 1].
    let req = encode_frames(&[
        make_start(5, false),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 1000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 2000,
                result_completion_id: 2,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP_COMPLETION,
            0,
            &pb::SleepCompletionNotificationMessage {
                completion_id: 2,
                void: Some(pb::Void {}),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP_COMPLETION,
            0,
            &pb::SleepCompletionNotificationMessage {
                completion_id: 1,
                void: Some(pb::Void {}),
            },
        ),
    ]);
    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), b"[2,1]");
        }
        other => panic!("unexpected: {other:?}"),
    }
}

// ── P0-4 & P0-5: Endpoint security, fail-closed config, multi-member gzip ─

#[tokio::test]
async fn p0_5_fail_closed_endpoint_config_and_multi_member_gzip() {
    let svc = ServiceBuilder::new("Sec")
        .handler_no_input("ping", |_ctx| async { Ok("pong".to_string()) })
        .build();

    // Empty identity_keys([]) must be rejected (fail-closed).
    assert!(Endpoint::builder()
        .bind(svc.clone())
        .identity_keys(Vec::<String>::new())
        .build()
        .is_err());

    // Custom segment_transport without identity_keys or segment_origins must NOT unlock wire v6.
    struct DummyTransport;
    impl SegmentTransport for DummyTransport {
        fn fetch(
            &self,
            _url: String,
            _max: u64,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send + '_>> {
            Box::pin(async { Err("nope".into()) })
        }
    }
    assert!(Endpoint::builder()
        .bind(svc.clone())
        .segment_transport(Arc::new(DummyTransport))
        .max_protocol_version(6)
        .build()
        .is_err());

    // Duplicate service names rejected.
    assert!(Endpoint::builder()
        .bind(svc.clone())
        .bind(svc.clone())
        .build()
        .is_err());

    // Lambda rejects bidi(true) and returns 400 on invalid base64.
    let bidi_ep = Endpoint::builder()
        .bind(svc.clone())
        .bidi(true)
        .build()
        .unwrap();
    assert!(LambdaAdapter::try_new(bidi_ep).is_err());

    let rr_ep = Endpoint::builder().bind(svc).build().unwrap();
    let lambda = LambdaAdapter::try_new(rr_ep.clone()).unwrap();
    let bad_b64 = lambda
        .handle(LambdaHttpEvent {
            raw_path: "/invoke/Sec/ping".into(),
            headers: HashMap::from([(
                "content-type".into(),
                "application/vnd.cairnflow.invocation.v1".into(),
            )]),
            body: Some("!!!not-base64!!!".into()),
            is_base64_encoded: true,
            request_context: LambdaRequestContext {
                http: LambdaHttpMeta {
                    method: "POST".into(),
                    path: "/invoke/Sec/ping".into(),
                },
            },
        })
        .await;
    assert_eq!(bad_b64.status_code, 400);

    // Multi-member RFC 1952 gzip request body must decode completely!
    let f1 = make_start(1, false).encode();
    let f2 = make_input(b"null").encode();
    let mut multi_gz = Vec::new();
    for part in [&f1[..], &f2[..]] {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(part).unwrap();
        multi_gz.extend_from_slice(&enc.finish().unwrap());
    }
    let mut hdrs = HeaderMap::new();
    hdrs.insert(
        CONTENT_TYPE,
        "application/vnd.cairnflow.invocation.v1".parse().unwrap(),
    );
    hdrs.insert(CONTENT_ENCODING, "gzip".parse().unwrap());
    let resp = rr_ep
        .handle_buffered(
            &Method::POST,
            "/invoke/Sec/ping",
            &hdrs,
            Bytes::from(multi_gz),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
}

// ── P1-1, P1-2, P1-3, P1-4: Cache compaction, ValuesSession, RunScope ───

#[tokio::test]
async fn p1_values_session_rejects_mismatched_len_duplicate_sha_and_parses_origins() {
    assert_eq!(
        normalize_origin("https://Example.COM:443/").unwrap(),
        "https://example.com"
    );
    assert_eq!(
        normalize_origin("http://[::1]:8080").unwrap(),
        "http://[::1]:8080"
    );
    assert!(normalize_origin("ftp://example.com").is_err());
    assert!(normalize_origin("https://example.com/path").is_err());

    let seg = Bytes::from_static(b"hello");
    let sha = Bytes::copy_from_slice(&Sha256::digest(&seg));
    struct OneSeg(Bytes);
    impl SegmentTransport for OneSeg {
        fn fetch(
            &self,
            _url: String,
            _max: u64,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send + '_>> {
            let b = self.0.clone();
            Box::pin(async move { Ok(b) })
        }
    }
    let session = ValuesSession::new(
        Arc::new(SegmentCache::new(1024)),
        Some(Arc::new(OneSeg(seg.clone()))),
        vec!["https://seg.test".into()],
        ValueLimits::default(),
    );
    session.add_urls(&[pb::SegmentUrl {
        sha256: sha.clone(),
        gen: 1,
        url: "https://seg.test/a".into(),
    }]);
    // Two refs with same sha256, one claiming len=5 and the other claiming len=6 (forged).
    let bad_frame = Frame::from_message(
        MessageType::GET_STATE_COMPLETION,
        0,
        &pb::GetStateCompletionNotificationMessage {
            completion_id: 1,
            result: Some(
                pb::get_state_completion_notification_message::Result::Value(pb::Value {
                    content: Bytes::new(),
                    segments: vec![
                        pb::SegmentRef {
                            sha256: sha.clone(),
                            len: 5,
                            gen: 1,
                        },
                        pb::SegmentRef {
                            sha256: sha,
                            len: 6,
                            gen: 1,
                        },
                    ],
                    len: 11,
                }),
            ),
        },
    );
    assert!(
        session.admit_frame(&bad_frame).await.is_err(),
        "duplicate sha with mismatched len must be rejected"
    );
}

#[tokio::test]
async fn p1_3_non_cancellable_run_scope_cancelled_does_not_return_early() {
    let svc = ServiceBuilder::new("NC")
        .handler_no_input("h", |ctx| async move {
            let res: String = ctx
                .run("work", |mut rc| async move {
                    tokio::select! {
                        _ = rc.cancelled() => Ok("wrongly-cancelled".to_string()),
                        _ = tokio::time::sleep(Duration::from_millis(20)) => Ok("finished".to_string()),
                    }
                })
                .await?;
            Ok(res)
        })
        .build();
    let body = svc.find_handler("h").unwrap().body.clone();
    let req = encode_frames(&[make_start(1, false), make_input(b"null")]);
    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let prop = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::ProposeRunCompletion(p) => Some(p),
            _ => None,
        })
        .expect("expected ProposeRunCompletion");
    match prop.result {
        Some(pb::propose_run_completion_message::Result::Value(v)) => {
            assert_eq!(v.as_ref(), br#""finished""#);
        }
        other => panic!("unexpected: {other:?}"),
    }
}

#[tokio::test]
async fn p1_4_replay_only_mismatch_at_output_and_artifact_max_bytes() {
    // 1. replay_only mismatch at Output must emit ReplayReport { mismatch: true }, NOT Error(570).
    let svc = ServiceBuilder::new("RO")
        .handler_no_input("h", |_ctx| async { Ok("done".to_string()) })
        .build();
    let body = svc.find_handler("h").unwrap().body.clone();
    let req = encode_frames(&[
        make_start(2, true),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 1000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
    ]);
    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let report = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::ReplayReport(r) => Some(r),
            _ => None,
        })
        .expect("expected ReplayReport");
    assert!(report.mismatch);
    assert_eq!(report.matched, 0);

    // 2. Oversized artifact (> ARTIFACT_MAX_BYTES) fails with terminal 413.
    let big_svc = ServiceBuilder::new("BigArt")
        .handler_no_input("h", |ctx| async move {
            let huge = vec![0u8; ARTIFACT_MAX_BYTES + 1];
            let _ = ctx.artifacts().put(huge, "application/octet-stream")?;
            Ok("ok".to_string())
        })
        .build();
    let resp2 = request_response(
        big_svc.find_handler("h").unwrap().body.clone(),
        encode_frames(&[make_start(1, false), make_input(b"null")]),
        TurnConfig::default(),
    )
    .await;
    let frames2 = decode_frames(resp2).unwrap();
    let out = frames2
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(o) => Some(o),
            _ => None,
        })
        .expect("expected terminal Output failure");
    match out.result {
        Some(pb::output_command_message::Result::Failure(f)) => assert_eq!(f.code, 413),
        other => panic!("expected 413 failure, got {other:?}"),
    }
}

#[test]
fn p1_1_replay_and_segment_caches_handle_churn_cleanly() {
    let rc = ReplayCache::new(ReplayCacheLimits::default());
    for i in 0u32..300 {
        let mut id = [0u8; 24];
        id[..4].copy_from_slice(&i.to_be_bytes());
        let start = Frame::from_message(
            MessageType::START,
            0,
            &pb::StartMessage {
                id: Bytes::copy_from_slice(&id),
                known_entries: 1,
                ..pb::StartMessage::default()
            },
        );
        let body = encode_frames(&[start, make_input(b"1")]);
        let t = rejoin(Some(&rc), body);
        let kept = keep(
            Some(&rc),
            t,
            &Frame::new(MessageType::SUSPENSION, 0, Bytes::new()).encode(),
        );
        assert_eq!(kept, Some(1));
        rc.delete(&id);
    }
    assert!(rc.is_empty());
    assert_eq!(rc.bytes(), 0);
}

#[test]
fn m4a1_artifact_ref_json_parity() {
    let sha = "a".repeat(64);
    let r = cairnflow::ArtifactRef {
        sha256: sha.clone(),
        size: 42,
        content_type: "text/plain".to_string(),
    };
    let val = serde_json::to_value(&r).unwrap();
    assert_eq!(
        val,
        serde_json::json!({
            "sha256": sha,
            "size": 42,
            "contentType": "text/plain",
        })
    );
    // Backward-compatible deserialization for legacy `bytes` or snake_case `content_type`.
    let legacy: cairnflow::ArtifactRef = serde_json::from_value(serde_json::json!({
        "sha256": sha,
        "bytes": 42,
        "content_type": "text/plain",
    }))
    .unwrap();
    assert_eq!(legacy, r);
}

// ── P1-5: Generic macro impl & 3-arm select! ─────────────────────────────

struct GenericEcho<T> {
    prefix: T,
}

#[cairnflow::service(name = "GenericEcho")]
impl<T: AsRef<str> + Send + Sync + 'static> GenericEcho<T> {
    #[handler]
    async fn echo(&self, _ctx: Context<'_>, msg: String) -> HandlerResult<String> {
        Ok(format!("{}:{msg}", self.prefix.as_ref()))
    }
}

#[tokio::test]
async fn p1_5_generic_macro_service_and_three_arm_select() {
    let svc = GenericEcho {
        prefix: "hi".to_string(),
    }
    .into_service_def();
    assert_eq!(svc.name, "GenericEcho");

    let sel = ServiceBuilder::new("Sel3")
        .handler_no_input("h", |ctx| async move {
            let out = cairnflow::select! {
                _ = ctx.after(Duration::from_secs(10)) => "t1".to_string(),
                s = ctx.signal::<String>("go") => s,
                _ = ctx.after(Duration::from_secs(20)) => "t2".to_string(),
            }?;
            Ok(out)
        })
        .build();
    let req = encode_frames(&[
        make_start(4, false),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 10000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 20000,
                result_completion_id: 2,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Name("go".into())),
                result: Some(pb::signal_notification_message::Result::Value(pb::Value {
                    content: Bytes::from_static(br#""winner""#),
                    ..pb::Value::default()
                })),
            },
        ),
    ]);
    let resp = request_response(
        sel.find_handler("h").unwrap().body.clone(),
        req,
        TurnConfig::default(),
    )
    .await;
    let frames = decode_frames(resp).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""winner""#);
        }
        other => panic!("unexpected: {other:?}"),
    }
}

// ── P1-6: Client 504 retry, 429 throttled, CRLF & split UTF-8 SSE ────────

#[tokio::test]
async fn p1_6_client_retries_504_handles_429_throttled_and_decodes_crlf_utf8_sse() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = calls.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((stream, _)) = res else { break };
                    let calls = calls_srv.clone();
                    tokio::spawn(async move {
                        let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                            let calls = calls.clone();
                            async move {
                                let path = req.uri().path().to_string();
                                let _ = req.into_body().collect().await;
                                let resp = if path == "/invoke/Demo/flaky" {
                                    let n = calls.fetch_add(1, Ordering::SeqCst);
                                    if n == 0 {
                                        // 504 retryable because Idempotency-Key is present
                                        Response::builder().status(504).body(Full::new(Bytes::new())).unwrap()
                                    } else {
                                        // 429 throttled carrying invocation ID → triggers attach
                                        Response::builder()
                                            .status(429)
                                            .header("x-cairn-invocation-id", "inv-99")
                                            .body(Full::new(Bytes::from_static(br#"{"id":"inv-99","status":"throttled"}"#)))
                                            .unwrap()
                                    }
                                } else if path == "/invocations/inv-99/attach" {
                                    Response::builder()
                                        .status(200)
                                        .body(Full::new(Bytes::from_static(br#"{"id":"inv-99","status":"completed","output":"\"ok\""}"#)))
                                        .unwrap()
                                } else if path == "/invocations/inv-99/streams/ui" {
                                    // CRLF delimiters + multi-byte UTF-8 (2-, 3-, and 4-byte sequences)
                                    let body = "event: record\r\ndata: {\"offset\":0,\"data\":\"caf\u{00e9} \u{1F680} \u{65E5}\u{672C}\u{8A9E}\"}\r\n\r\nevent: end\r\ndata: {\"next\":1}\r\n\r\n";
                                    Response::builder()
                                        .status(200)
                                        .header("content-type", "text/event-stream")
                                        .body(Full::new(Bytes::from(body)))
                                        .unwrap()
                                } else {
                                    Response::builder().status(404).body(Full::new(Bytes::new())).unwrap()
                                };
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
                    });
                }
            }
        }
    });

    let client = Client::builder(format!("http://{addr}"))
        .timeout(Duration::from_secs(5))
        .build();
    let out: String = client
        .service("Demo")
        .call_with(
            "flaky",
            &(),
            InvokeOptions::new().timeout(Duration::from_secs(5)),
        )
        .await
        .expect("504 retry + 429 throttled attach");
    assert_eq!(out, "ok");
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let mut stream = client
        .invocation("inv-99")
        .read_stream("ui")
        .await
        .expect("open SSE stream");
    let mut events = Vec::new();
    while let Some(ev) = stream.next().await {
        events.push(ev.expect("stream event"));
    }
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, "record");
    assert_eq!(
        events[0].data.as_ref().and_then(|v| v.as_str()),
        Some("caf\u{00e9} \u{1F680} \u{65E5}\u{672C}\u{8A9E}")
    );
    assert_eq!(events[1].kind, "end");

    let _ = stop_tx.send(());
}

#[tokio::test]
async fn p0_5_rr_rejects_unauthenticated_before_gunzip_and_bidi_supports_gzip_stream() {
    // 1. Endpoint with identity_keys rejects invalid/missing JWT with 401 before decompressing a
    //    malformed/bomb gzip body.
    let key_pub = cairnflow::core::identity::kid_from_public_key(&[7u8; 32]);
    let svc_auth = ServiceBuilder::new("Auth")
        .handler_no_input("h", |_ctx| async { Ok("ok".to_string()) })
        .build();
    let ep_auth = Endpoint::builder()
        .bind(svc_auth)
        .identity_keys([key_pub])
        .build()
        .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        "application/vnd.cairnflow.invocation.v5".parse().unwrap(),
    );
    headers.insert(CONTENT_ENCODING, "gzip".parse().unwrap());
    // Garbage gzip bytes: if gunzip ran before JWT check we'd get 400 instead of 401.
    let res = ep_auth
        .handle_buffered(
            &Method::POST,
            "/invoke/Auth/h",
            &headers,
            Bytes::from_static(&[0xffu8; 64]),
        )
        .await;
    assert_eq!(
        res.status(),
        StatusCode::UNAUTHORIZED,
        "auth must run before gunzip"
    );

    // 2. BIDI_STREAM endpoint accepts a gzip-compressed request stream over h2c.
    let svc_bidi = ServiceBuilder::new("BidiGz")
        .handler_no_input("h", |_ctx| async { Ok("bidi-ok".to_string()) })
        .build();
    let ep_bidi = Endpoint::builder()
        .bind(svc_bidi)
        .bidi(true)
        .build()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_bidi = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv_handle = tokio::spawn(async move {
        let _ = HttpServer::new(ep_bidi)
            .serve_with_listener(listener, async {
                let _ = stop_rx.await;
            })
            .await;
    });

    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(&encode_frames(&[make_start(1, false), make_input(b"null")]))
        .unwrap();
    let gz_req = enc.finish().unwrap();

    let stream = tokio::net::TcpStream::connect(addr_bidi).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr_bidi}/invoke/BidiGz/h"))
        .header(CONTENT_TYPE, "application/vnd.cairnflow.invocation.v5")
        .header(CONTENT_ENCODING, "gzip")
        .body(Full::new(Bytes::from(gz_req)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let frames = decode_frames(body).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output from BIDI gzip stream");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""bidi-ok""#);
        }
        other => panic!("unexpected output: {other:?}"),
    }
    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

// ── Round 2 Regression Tests ─────────────────────────────────────────────

#[tokio::test]
async fn r2_p0_1_sse_clean_eof_terminates_bounded_and_handles_split_utf8_chunks() {
    use tokio::io::AsyncWriteExt;

    let requests = Arc::new(AtomicUsize::new(0));
    let saw_from = Arc::new(AtomicUsize::new(0));
    let reqs_srv = requests.clone();
    let from_srv = saw_from.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    // Raw TCP server so we can deliberately split a 4-byte UTF-8 sequence ("🚀" = F0 9F 9A 80)
    // across two HTTP chunked frames and close cleanly without an `end` event.
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut sock, _)) = res else { break };
                    let reqs_srv = reqs_srv.clone();
                    let from_srv = from_srv.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let n = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await.unwrap_or(0);
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        if req_str.contains("?from=1") {
                            from_srv.fetch_add(1, Ordering::SeqCst);
                        }
                        let attempt = reqs_srv.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            let payload = "event: record\r\ndata: {\"offset\":0,\"data\":\"caf\u{00e9} \u{1F680}\"}\r\n\r\n".as_bytes();
                            // Split right inside the 4-byte rocket emoji (F0 9F 9A 80)!
                            let split_at = payload.iter().position(|&b| b == 0xF0).unwrap() + 2;
                            let part1 = &payload[..split_at];
                            let part2 = &payload[split_at..];
                            let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n";
                            let _ = sock.write_all(head.as_bytes()).await;
                            let _ = sock.write_all(format!("{:x}\r\n", part1.len()).as_bytes()).await;
                            let _ = sock.write_all(part1).await;
                            let _ = sock.write_all(b"\r\n").await;
                            let _ = sock.flush().await;
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            let _ = sock.write_all(format!("{:x}\r\n", part2.len()).as_bytes()).await;
                            let _ = sock.write_all(part2).await;
                            let _ = sock.write_all(b"\r\n0\r\n\r\n").await;
                            let _ = sock.shutdown().await;
                        } else {
                            // Subsequent reconnects return 200 OK empty body (clean EOF without `end`).
                            let resp = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                            let _ = sock.write_all(resp.as_bytes()).await;
                            let _ = sock.shutdown().await;
                        }
                    });
                }
            }
        }
    });

    let client = Client::builder(format!("http://{addr}")).build();
    let mut stream = client.invocation("inv-eof").read_stream("s").await.unwrap();
    let mut events = Vec::new();
    let drained = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = stream.next().await {
            events.push(ev.unwrap());
        }
    })
    .await;
    assert!(
        drained.is_ok(),
        "SSE clean EOF must terminate cleanly instead of looping forever"
    );
    assert_eq!(events.len(), 1);
    assert_eq!(
        events[0].data.as_ref().and_then(|v| v.as_str()),
        Some("caf\u{00e9} \u{1F680}"),
        "split 4-byte UTF-8 emoji must decode intact"
    );
    assert!(
        saw_from.load(Ordering::SeqCst) >= 1,
        "reconnect must pass ?from=1"
    );
    assert!(
        requests.load(Ordering::SeqCst) <= 4,
        "reconnect attempts must be bounded (got {})",
        requests.load(Ordering::SeqCst)
    );
    let _ = stop_tx.send(());
}

#[tokio::test]
async fn r2_p0_2_handler_named_discover_works_in_http_and_lambda() {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;

    let svc = ServiceBuilder::new("Catalog")
        .handler_no_input("discover", |_ctx| async { Ok("found-it".to_string()) })
        .build();
    let ep = Endpoint::builder().bind(svc).build().unwrap();

    // 1. GET /invoke/Catalog/discover must NOT return the discovery manifest.
    let get_resp = ep
        .handle_buffered(
            &Method::GET,
            "/invoke/Catalog/discover",
            &HeaderMap::new(),
            Bytes::new(),
        )
        .await;
    assert_eq!(get_resp.status(), StatusCode::NOT_FOUND);

    // 2. POST /invoke/Catalog/discover must invoke the handler.
    let req_bytes = encode_frames(&[make_start(1, false), make_input(b"null")]);
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        "application/vnd.cairnflow.invocation.v5".parse().unwrap(),
    );
    let post_resp = ep
        .handle_buffered(
            &Method::POST,
            "/invoke/Catalog/discover",
            &headers,
            req_bytes.clone(),
        )
        .await;
    assert_eq!(post_resp.status(), StatusCode::OK);
    let body = post_resp.into_body().collect().await.unwrap().to_bytes();
    let frames = decode_frames(body).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output from handler named `discover`");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""found-it""#);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // 3. LambdaAdapter must base64-encode binary invocation response even when path ends in /discover.
    let lambda = LambdaAdapter::try_new(ep).unwrap();
    let lresp = lambda
        .handle(LambdaHttpEvent {
            raw_path: "/invoke/Catalog/discover".into(),
            headers: HashMap::from([(
                "content-type".into(),
                "application/vnd.cairnflow.invocation.v5".into(),
            )]),
            body: Some(STANDARD.encode(&req_bytes)),
            is_base64_encoded: true,
            request_context: LambdaRequestContext {
                http: LambdaHttpMeta {
                    method: "POST".into(),
                    path: "/invoke/Catalog/discover".into(),
                },
            },
        })
        .await;
    assert_eq!(lresp.status_code, 200);
    assert!(
        lresp.is_base64_encoded,
        "binary invocation response must be base64-encoded"
    );
    let decoded = STANDARD.decode(&lresp.body).unwrap();
    let lframes = decode_frames(Bytes::from(decoded)).unwrap();
    assert!(lframes.iter().any(|f| f.ty == MessageType::OUTPUT));
}

#[tokio::test]
async fn r2_p0_3_and_p1_5_bidi_multi_member_gzip_and_malformed_frame_violation() {
    let svc = ServiceBuilder::new("BidiR2")
        .handler_no_input("h", |_ctx| async { Ok("multi-ok".to_string()) })
        .build();
    let ep = Endpoint::builder().bind(svc).bidi(true).build().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv_handle = tokio::spawn(async move {
        let _ = HttpServer::new(ep)
            .serve_with_listener(listener, async {
                let _ = stop_rx.await;
            })
            .await;
    });

    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    // 1. Two concatenated RFC 1952 gzip members: member 1 = Start, member 2 = Input.
    let mut m1 = GzEncoder::new(Vec::new(), Compression::default());
    m1.write_all(&make_start(1, false).encode()).unwrap();
    let mut multi = m1.finish().unwrap();
    let mut m2 = GzEncoder::new(Vec::new(), Compression::default());
    m2.write_all(&make_input(b"null").encode()).unwrap();
    multi.extend_from_slice(&m2.finish().unwrap());

    let req1 = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/invoke/BidiR2/h"))
        .header(CONTENT_TYPE, "application/vnd.cairnflow.invocation.v5")
        .header(CONTENT_ENCODING, "gzip")
        .body(Full::new(Bytes::from(multi)))
        .unwrap();
    let resp1 = sender.send_request(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
    let frames1 = decode_frames(body1).unwrap();
    let out1 = frames1
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output from multi-member BIDI gzip");
    match out1.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""multi-ok""#);
        }
        other => panic!("unexpected: {other:?}"),
    }

    // 2. Malformed frame header (reserved flag bits set) must yield ErrorMessage 571 (FAIL).
    let mut bad = Vec::new();
    bad.extend_from_slice(&0x0000u16.to_be_bytes()); // START
    bad.extend_from_slice(&0x0001u16.to_be_bytes()); // reserved flag bit!
    bad.extend_from_slice(&0u32.to_be_bytes());
    let req2 = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}/invoke/BidiR2/h"))
        .header(CONTENT_TYPE, "application/vnd.cairnflow.invocation.v5")
        .body(Full::new(Bytes::from(bad)))
        .unwrap();
    let resp2 = sender.send_request(req2).await.unwrap();
    let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
    let frames2 = decode_frames(body2).unwrap();
    let err2 = frames2
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Error(e) => Some(e),
            _ => None,
        })
        .expect("expected PROTOCOL_VIOLATION ErrorMessage");
    assert_eq!(err2.code, 571);
    assert_eq!(err2.behavior, pb::ErrorBehavior::Fail as i32);

    let _ = stop_tx.send(());
    let _ = srv_handle.await;
}

#[tokio::test]
async fn r2_p1_3_tokio_select_replays_earlier_completion_before_later_cancel() {
    let svc = ServiceBuilder::new("SelCancel")
        .handler_no_input("h", |ctx| async move {
            let a = ctx.after(Duration::from_secs(1));
            let b = ctx.after(Duration::from_secs(2));
            let winner = tokio::select! {
                res = a => { res?; "a".to_string() }
                res = b => { res?; "b".to_string() }
            };
            Ok(winner)
        })
        .build();
    let body = svc.find_handler("h").unwrap().body.clone();
    // Sleep 1 completed BEFORE CANCEL arrived; Sleep 2 is incomplete.
    // `tokio::select!` must deliver `a` instead of aborting on `b` with 409!
    let req = encode_frames(&[
        make_start(5, false),
        make_input(b"null"),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 1000,
                result_completion_id: 1,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP,
            0,
            &pb::SleepCommandMessage {
                wake_up_time: 2000,
                result_completion_id: 2,
                name: "sleep".into(),
            },
        ),
        Frame::from_message(
            MessageType::SLEEP_COMPLETION,
            0,
            &pb::SleepCompletionNotificationMessage {
                completion_id: 1,
                void: Some(pb::Void {}),
            },
        ),
        Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Idx(
                    CANCEL_SIGNAL_INDEX,
                )),
                result: Some(pb::signal_notification_message::Result::Void(pb::Void {})),
            },
        ),
    ]);
    let resp = request_response(body, req, TurnConfig::default()).await;
    let frames = decode_frames(resp).unwrap();
    let out = frames
        .iter()
        .find_map(|f| match decode_message(f).ok()? {
            Message::Output(m) => Some(m),
            _ => None,
        })
        .expect("expected Output with winner `a`");
    match out.result {
        Some(pb::output_command_message::Result::Value(v)) => {
            assert_eq!(v.content.as_ref(), br#""a""#);
        }
        other => panic!("expected `a` to win before later CANCEL, got {other:?}"),
    }
}

#[tokio::test]
async fn m4a5b_failed_future_fails_fast_in_all_combinators() {
    // Wire v1 rejects scoped calls synchronously -> CairnFuture enters Failed state.
    // Every combinator must surface the error immediately without emitting Suspension or hanging.
    let cfg = TurnConfig {
        wire_version: 1,
        ..TurnConfig::default()
    };
    let cases: Vec<(&str, cairnflow::ServiceDef)> = vec![
        (
            "all2",
            ServiceBuilder::new("F1")
                .handler_no_input("h", |ctx| async move {
                    let pending = ctx.after(Duration::from_secs(10));
                    let failed = ctx
                        .scoped("tenant-a", "k1")
                        .call::<i64, i64>("Callee", "work", &1);
                    let _ = all2(pending, failed).await?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
        (
            "race2",
            ServiceBuilder::new("F2")
                .handler_no_input("h", |ctx| async move {
                    let pending = ctx.after(Duration::from_secs(10));
                    let failed = ctx
                        .scoped("tenant-a", "k1")
                        .call::<i64, i64>("Callee", "work", &1);
                    let _ = race2(pending, failed).await?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
        (
            "wait_all",
            ServiceBuilder::new("F3")
                .handler_no_input("h", |ctx| async move {
                    let pending = ctx.call::<i64, i64>("Callee", "ok", &1);
                    let failed = ctx
                        .scoped("tenant-a", "k1")
                        .call::<i64, i64>("Callee", "work", &1);
                    let _ = wait_all(vec![pending, failed]).await?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
        (
            "wait_first",
            ServiceBuilder::new("F4")
                .handler_no_input("h", |ctx| async move {
                    let pending = ctx.call::<i64, i64>("Callee", "ok", &1);
                    let failed = ctx
                        .scoped("tenant-a", "k1")
                        .call::<i64, i64>("Callee", "work", &1);
                    let _ = wait_first(vec![pending, failed]).await?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
        (
            "race3",
            ServiceBuilder::new("F5")
                .handler_no_input("h", |ctx| async move {
                    let a = ctx.after(Duration::from_secs(10));
                    let b = ctx
                        .scoped("tenant-a", "k1")
                        .call::<i64, i64>("Callee", "work", &1);
                    let c = ctx.after(Duration::from_secs(20));
                    let _ = race3(a, b, c).await?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
        (
            "select",
            ServiceBuilder::new("F6")
                .handler_no_input("h", |ctx| async move {
                    let _ = cairnflow::select! {
                        _ = ctx.after(Duration::from_secs(10)) => "t".to_string(),
                        v = ctx.scoped("tenant-a", "k1").call::<i64, i64>("Callee", "work", &1) => format!("{v}"),
                    }?;
                    Ok("unexpected".to_string())
                })
                .build(),
        ),
    ];

    for (name, svc) in cases {
        let body = svc.find_handler("h").unwrap().body.clone();
        let req = encode_frames(&[make_start(1, false), make_input(b"null")]);
        let resp = request_response(body, req, cfg.clone()).await;
        let frames = decode_frames(resp).unwrap();
        assert!(
            !frames.iter().any(|f| f.ty == MessageType::SUSPENSION),
            "{name}: failed future must not emit Suspension"
        );
        let out = frames
            .iter()
            .find_map(|f| match decode_message(f).ok()? {
                Message::Output(m) => Some(m),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{name}: expected terminal Output failure"));
        assert!(
            matches!(
                out.result,
                Some(pb::output_command_message::Result::Failure(_))
            ),
            "{name}: expected Failure output, got {:?}",
            out.result
        );
    }
}

#[tokio::test]
async fn m4a5c_durable_log_and_trace_golden_json_and_replay() {
    use std::sync::Arc;

    let svc = ServiceBuilder::new("Obs")
        .handler_no_input("h", |ctx| async move {
            // Default log_level is info -> debug must be dropped, info/warn/error kept.
            ctx.log().debug("dropped-debug");
            ctx.log().info_with("hello", &serde_json::json!({"k": 1}));
            let mut outer = ctx
                .trace()
                .enter_with("plan", &serde_json::json!({"model": "m1"}));
            outer.set_attr("tokens", 42);
            let inner_id = {
                let inner = ctx.trace().enter("step");
                inner.span_id().unwrap().to_string()
            };
            let run_span_id: String = ctx
                .run("work", |rc| async move {
                    rc.log().warn("inside-run");
                    let g = rc.trace().enter("tool");
                    Ok(g.span_id().unwrap().to_string())
                })
                .await?;
            outer.finish();
            Ok(serde_json::json!({"inner": inner_id, "run": run_span_id}))
        })
        .build();

    let body = svc.find_handler("h").unwrap().body.clone();
    let cfg = TurnConfig {
        wire_version: 4,
        now: Some(Arc::new(|| 1_700_000_000_000)),
        ..TurnConfig::default()
    };

    // Turn 1: hits ctx.run("work"), proposes completion and suspends in RR.
    let req1 = encode_frames(&[make_start(1, false), make_input(b"null")]);
    let resp1 = request_response(body.clone(), req1, cfg.clone()).await;
    let frames1 = decode_frames(resp1).unwrap();

    let mut logs: Vec<serde_json::Value> = Vec::new();
    let mut traces: Vec<serde_json::Value> = Vec::new();
    for f in &frames1 {
        if let Ok(Message::StreamAppend(sa)) = decode_message(f) {
            assert!(sa.durable, "$log/$trace must be durable");
            for rec in sa.records {
                let v: serde_json::Value = serde_json::from_slice(&rec.payload).unwrap();
                if sa.name == "$log" {
                    logs.push(v);
                } else if sa.name == "$trace" {
                    traces.push(v);
                }
            }
        }
    }

    assert_eq!(logs.len(), 2, "logs={logs:?}");
    assert_eq!(
        logs[0],
        serde_json::json!({
            "ts": 1_700_000_000_000u64,
            "level": "info",
            "msg": "hello",
            "attrs": {"k": 1},
        })
    );
    assert_eq!(
        logs[1],
        serde_json::json!({
            "ts": 1_700_000_000_000u64,
            "level": "warn",
            "msg": "inside-run",
        })
    );

    let plan_start = traces
        .iter()
        .find(|t| t["kind"] == "start" && t["name"] == "plan")
        .expect("plan start");
    assert_eq!(plan_start["parent_id"], serde_json::Value::Null);
    let plan_id = plan_start["span_id"].as_str().unwrap().to_string();
    assert_eq!(plan_id.len(), 16);
    assert!(
        !traces
            .iter()
            .any(|t| t["kind"] == "end" && t["name"] == "plan"),
        "outer span must not emit end while turn suspends"
    );

    let step_start = traces
        .iter()
        .find(|t| t["kind"] == "start" && t["name"] == "step")
        .expect("step start");
    assert_eq!(step_start["parent_id"], plan_id);
    let step_end = traces
        .iter()
        .find(|t| t["kind"] == "end" && t["name"] == "step")
        .expect("step end");
    assert_eq!(step_end["span_id"], step_start["span_id"]);
    assert_eq!(step_end["status"], "ok");

    let tool_start = traces
        .iter()
        .find(|t| t["kind"] == "start" && t["name"] == "tool")
        .expect("tool start inside ctx.run");
    assert_eq!(tool_start["parent_id"], plan_id);
    let tool_end = traces
        .iter()
        .find(|t| t["kind"] == "end" && t["name"] == "tool")
        .expect("tool end inside ctx.run");
    assert_eq!(tool_end["span_id"], tool_start["span_id"]);
    assert_eq!(tool_end["status"], "ok");

    // Turn 2 (replay): Run + RunCompletion are in journal -> outer "plan" does NOT re-emit
    // start, and DOES emit end with the exact same deterministic span_id + attrs!
    let run_frame = frames1
        .iter()
        .find(|f| f.ty == MessageType::RUN)
        .unwrap()
        .clone();
    let run_comp = Frame::from_message(
        MessageType::RUN_COMPLETION,
        0,
        &pb::RunCompletionNotificationMessage {
            completion_id: 1,
            result: Some(pb::run_completion_notification_message::Result::Value(
                pb::Value {
                    content: Bytes::from_static(br#""tool-done""#),
                    ..Default::default()
                },
            )),
        },
    );
    let req2 = encode_frames(&[
        make_start(3, false),
        make_input(b"null"),
        run_frame,
        run_comp,
    ]);
    let resp2 = request_response(body, req2, cfg).await;
    let frames2 = decode_frames(resp2).unwrap();
    let mut traces2: Vec<serde_json::Value> = Vec::new();
    for f in &frames2 {
        if let Ok(Message::StreamAppend(sa)) = decode_message(f) {
            if sa.name == "$trace" {
                for rec in sa.records {
                    traces2.push(serde_json::from_slice(&rec.payload).unwrap());
                }
            }
        }
    }
    assert_eq!(
        traces2.len(),
        1,
        "replay turn should emit only outer end: {traces2:?}"
    );
    assert_eq!(
        traces2[0],
        serde_json::json!({
            "kind": "end",
            "span_id": plan_id,
            "parent_id": null,
            "name": "plan",
            "ts": 1_700_000_000_000u64,
            "status": "ok",
            "attrs": {"tokens": 42},
        })
    );
}

#[test]
fn queue_advance_ack_and_last_failure_schema_match_server() {
    let ack: cairnflow::QueueAdvanceAck = serde_json::from_str(
        r#"{"applied":true,"startSeq":10,"endSeq":20,"count":10,"nextCursorChunkStart":20}"#,
    )
    .expect("deserialize QueueAdvanceAck");
    assert!(ack.applied);
    assert_eq!(ack.start_seq, 10);
    assert_eq!(ack.end_seq, 20);
    assert_eq!(ack.count, 10);
    assert_eq!(ack.next_cursor_chunk_start, Some(20));

    let lf: cairnflow::LastFailure = serde_json::from_str(
        r#"{"code":500,"message":"boom","attempt":2,"atMs":1700000000000,"nextAttemptAtMs":1700000005000}"#,
    )
    .expect("deserialize LastFailure");
    assert_eq!(lf.next_attempt_at_ms, Some(1_700_000_005_000));
}

#[tokio::test]
async fn span_guard_records_error_on_panic_unwind() {
    let svc = ServiceBuilder::new("PanicSpan")
        .handler_no_input("boom", |ctx| async move {
            let _guard = ctx.trace().enter("explode");
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _inner = ctx.trace().enter("inner_panic");
                panic!("simulated handler panic");
            }));
            Ok::<_, HandlerError>("recovered")
        })
        .build();
    let body = svc.find_handler("boom").unwrap().body.clone();
    let cfg = TurnConfig {
        wire_version: 4,
        now: Some(Arc::new(|| 1_700_000_000_000)),
        ..Default::default()
    };
    let req = encode_frames(&[make_start(1, false), make_input(b"null")]);
    let resp = request_response(body, req, cfg).await;
    let frames = decode_frames(resp).unwrap();
    let mut inner_end: Option<serde_json::Value> = None;
    for f in &frames {
        if let Ok(Message::StreamAppend(sa)) = decode_message(f) {
            if sa.name == "$trace" {
                for rec in sa.records {
                    let v: serde_json::Value = serde_json::from_slice(&rec.payload).unwrap();
                    if v["kind"] == "end" && v["name"] == "inner_panic" {
                        inner_end = Some(v);
                    }
                }
            }
        }
    }
    let end = inner_end.expect("inner_panic span end must be emitted");
    assert_eq!(
        end["status"], "error",
        "panicking drop must record error: {end}"
    );
    assert_eq!(
        end["error"], "panic",
        "panicking drop must record panic message: {end}"
    );
}
