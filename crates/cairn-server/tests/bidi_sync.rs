// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Regression tests for `drive_bidi`: must not force redundant WAL syncs
//! when nothing is being sent to the SDK (`out.is_empty()` on turn end or
//! `tail.is_empty()` in `Step::Again`).
//!
//! 1. On turn end (`Output` + `End`), `out` is empty: calling `engine.sync()` at
//!    the end of the BIDI batch forces the final WAL PUT to finish *before*
//!    `sh.finish` starts `read_fence` (and holds the VO lock during the PUT),
//!    turning `max(PUT, GET)` into `PUT + GET`.
//! 2. On `Step::Again` after `ctx.run`, `tail` is empty: calling `engine.sync()`
//!    unconditionally blocks on a second WAL PUT whenever another concurrent
//!    invocation has written to the range's shared memtable.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "a test outside the deterministic simulation may use real nondeterministic sources"
)]

mod common;

use {
    anyhow::{ensure, Result},
    bytes::{Bytes, BytesMut},
    cairn_protocol::{pb, value::Logical, Frame, FrameDecoder, Message, MessageType},
    cairn_server::{
        discovery::{
            EndpointManifest, HandlerManifest, ProtocolMode, ServiceManifest, ServiceType,
            DISCOVERY_V1,
        },
        invoker::{encode_stream, INVOCATION_V1},
        node::{NodeConfig, NodeMode},
    },
    cairn_store::{
        testkit::{Action, FaultyStore, OpSet, PathClass, PathMatch, Rule},
        ObjectStores, StoreLocation,
    },
    serde_json::json,
    slatedb::object_store::memory::InMemory,
    std::{
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    },
    tokio::io::{AsyncReadExt, AsyncWriteExt},
};

fn output_and_end(json_bytes: &'static [u8]) -> [Message; 2] {
    [
        Message::Output(pb::OutputCommandMessage {
            result: Some(pb::output_command_message::Result::Value(
                Logical::Inline(Bytes::from_static(json_bytes)).encode(),
            )),
            name: String::new(),
        }),
        Message::End(pb::EndMessage {}),
    ]
}

fn run_step_frames(completion_id: u32, json_bytes: &'static [u8]) -> [Message; 3] {
    [
        Message::Run(pb::RunCommandMessage {
            result_completion_id: completion_id,
            name: format!("step-{completion_id}"),
        }),
        Message::ProposeRunCompletion(pb::ProposeRunCompletionMessage {
            result_completion_id: completion_id,
            result: Some(pb::propose_run_completion_message::Result::Value(
                Bytes::from_static(json_bytes),
            )),
        }),
        Message::Suspension(pb::SuspensionMessage {
            waiting_completions: vec![completion_id],
            ..Default::default()
        }),
    ]
}

struct BidiTestSdk {
    url: String,
    tasks: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    accept: tokio::task::JoinHandle<()>,
}

impl Drop for BidiTestSdk {
    fn drop(&mut self) {
        self.accept.abort();
        for h in self.tasks.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

impl BidiTestSdk {
    async fn spawn() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let tasks_c = Arc::clone(&tasks);
        let accept = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let tasks_in = Arc::clone(&tasks_c);
                let h = tokio::spawn(async move {
                    serve_conn(socket, tasks_in).await;
                });
                tasks_c.lock().unwrap().push(h.abort_handle());
            }
        });
        Ok(Self {
            url: format!("http://{addr}"),
            tasks,
            accept,
        })
    }
}

fn manifest_json() -> Bytes {
    let m = EndpointManifest {
        protocol_mode: ProtocolMode::BidiStream,
        min_protocol_version: 2,
        max_protocol_version: 5,
        services: vec![ServiceManifest {
            name: "BidiBench".into(),
            ty: ServiceType::Service,
            handlers: vec![
                HandlerManifest {
                    name: "echo".into(),
                    ty: None,
                    contract: Default::default(),
                },
                HandlerManifest {
                    name: "run3".into(),
                    ty: None,
                    contract: Default::default(),
                },
            ],
            contract: Default::default(),
        }],
    };
    Bytes::from(serde_json::to_vec(&m).expect("manifest json"))
}

async fn serve_conn(
    mut socket: tokio::net::TcpStream,
    tasks: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
) {
    let mut peek = [0u8; 4];
    if socket.peek(&mut peek).await.is_err() {
        return;
    }
    if &peek == b"PRI " {
        let Ok(mut conn) = h2::server::handshake(socket).await else {
            return;
        };
        while let Some(Ok((req, respond))) = conn.accept().await {
            let h = tokio::spawn(handle_h2(req, respond));
            tasks.lock().unwrap().push(h.abort_handle());
        }
        return;
    }
    let mut buf = [0u8; 4096];
    if socket.read(&mut buf).await.is_err() {
        return;
    }
    let body = manifest_json();
    let reply = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: {DISCOVERY_V1}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(reply.as_bytes()).await;
    let _ = socket.write_all(&body).await;
    let _ = socket.shutdown().await;
}

async fn handle_h2(
    req: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
) {
    let path = req.uri().path().to_string();
    if path == "/discover" {
        let body = manifest_json();
        let resp = http::Response::builder()
            .status(200)
            .header("content-type", DISCOVERY_V1)
            .body(())
            .unwrap();
        if let Ok(mut send) = respond.send_response(resp, false) {
            let _ = send.send_data(body, true);
        }
        return;
    }

    let resp = http::Response::builder()
        .status(200)
        .header("content-type", INVOCATION_V1)
        .body(())
        .unwrap();
    let Ok(mut out) = respond.send_response(resp, false) else {
        return;
    };

    let mut body = req.into_body();
    let dec = FrameDecoder::new();
    let mut buf = BytesMut::new();

    let mut seen_input = false;
    while !seen_input {
        let Some(Ok(chunk)) = body.data().await else {
            return;
        };
        let _ = body.flow_control().release_capacity(chunk.len());
        buf.extend_from_slice(&chunk);
        while let Ok(Some(f)) = dec.decode(&mut buf) {
            if f.ty == MessageType::INPUT {
                seen_input = true;
            }
        }
    }

    if path.ends_with("/echo") {
        let _ = out.send_data(encode_stream(&output_and_end(b"\"ok\"")), true);
        return;
    }

    // `/run3`: 3 sequential ctx.run steps, then Output + End.
    for step in 1..=3u32 {
        if out
            .send_data(encode_stream(&run_step_frames(step, b"1")), false)
            .is_err()
        {
            return;
        }
        let mut acked = false;
        while !acked {
            let Some(Ok(chunk)) = body.data().await else {
                return;
            };
            let _ = body.flow_control().release_capacity(chunk.len());
            buf.extend_from_slice(&chunk);
            while let Ok(Some(f)) = dec.decode(&mut buf) {
                if is_run_ack(&f) {
                    acked = true;
                }
            }
        }
    }
    let _ = out.send_data(encode_stream(&output_and_end(b"\"done\"")), true);
}

fn is_run_ack(f: &Frame) -> bool {
    matches!(
        f.ty,
        MessageType::PROPOSE_RUN_COMPLETION_ACK | MessageType::RUN_COMPLETION
    )
}

/// With a 150 ms WAL PUT and a 150 ms `read_fence` GET (`sessions/`), a `BIDI_STREAM`
/// `echo` must overlap the final WAL PUT with `read_fence` inside `sh.finish`
/// (`~300 ms` = PUT #1 + max(PUT #2, GET)), instead of syncing early in `drive_bidi`
/// and then waiting for `read_fence` serially (`~450 ms` = PUT #1 + PUT #2 + GET).
/// Using 150 ms delays leaves > 100 ms of scheduling headroom on busy CI runners
/// while still separating overlapped (`~310 ms`) from serialized (`>= 450 ms`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bidi_echo_overlaps_final_wal_put_with_read_fence() -> Result<()> {
    let store = FaultyStore::wrap(Arc::new(InMemory::new()));
    let stores = ObjectStores::single(StoreLocation::from_store(
        store.clone(),
        "",
        "memory://bidi-sync-echo-overlap",
    ));
    let mut cfg = NodeConfig::new(stores, NodeMode::single(1));
    cfg.tick_interval = Some(Duration::from_secs(60));
    cfg.flush_interval = Some(Duration::from_millis(5));
    let node = common::start_led(cfg).await?;
    let sdk = BidiTestSdk::spawn().await?;

    let r = async {
        let reg = reqwest::Client::new()
            .post(format!("{}/deployments", node.url()))
            .json(&json!({ "uri": sdk.url }))
            .send()
            .await?;
        ensure!(reg.status() == 200, "register failed: {}", reg.status());

        // Warm up before adding artificial store delays.
        let (code, warm) = common::invoke(&node.url(), "BidiBench", "echo", None, "null").await?;
        ensure!(code == 200 && warm["status"] == "completed", "{code} {warm}");
        tokio::time::sleep(Duration::from_millis(30)).await;

        store.add_rule(Rule::new(
            OpSet::PUT,
            PathMatch::Class(PathClass::NodeWal),
            Action::Delay(Duration::from_millis(150)),
        ));
        store.add_rule(Rule::new(
            OpSet::GET,
            PathMatch::Prefix("sessions/".into()),
            Action::Delay(Duration::from_millis(150)),
        ));

        let puts_before = store
            .counts()
            .get(cairn_store::testkit::Op::Put, PathClass::NodeWal);
        let t0 = Instant::now();
        let (code, out) = common::invoke(&node.url(), "BidiBench", "echo", None, "null").await?;
        let elapsed = t0.elapsed();
        let puts = store
            .counts()
            .get(cairn_store::testkit::Op::Put, PathClass::NodeWal)
            - puts_before;
        ensure!(
            code == 200 && out["status"] == "completed" && out["output"] == "\"ok\"",
            "invoke failed: {code} {out}"
        );
        ensure!(
            puts <= 2,
            "BIDI echo issued {puts} WAL PUTs (expected <= 2)"
        );
        // Old code: PUT#1 (150) + PUT#2 at sdk.rs (150) + read_fence GET (150) >= 450 ms.
        // Optimized: PUT#1 (150) + max(PUT#2, read_fence GET) (150)            ~= 310 ms.
        ensure!(
            elapsed < Duration::from_millis(420),
            "BIDI echo took {elapsed:?} (expected < 420ms; old code serialized final PUT and read_fence >= 450ms)"
        );
        Ok(())
    }
    .await;

    node.shutdown().await;
    r
}

/// Under concurrent load on the same range, `drive_bidi`'s `Step::Again` with an
/// empty `tail` (`ctx.run`) must not wait on an extra `engine.sync()` per step.
/// With an 80 ms WAL PUT and 6 concurrent `run3` invocations, 5 WAL syncs (open +
/// 3 runs + final) finish in ~550–650 ms, whereas paying 2 syncs per `ctx.run`
/// stretches latency past 1,100 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bidi_run3_under_concurrency_skips_empty_step_again_sync() -> Result<()> {
    let store = FaultyStore::wrap(Arc::new(InMemory::new()));
    let stores = ObjectStores::single(StoreLocation::from_store(
        store.clone(),
        "",
        "memory://bidi-sync-run3-conc",
    ));
    let mut cfg = NodeConfig::new(stores, NodeMode::single(1));
    cfg.tick_interval = Some(Duration::from_secs(60));
    cfg.flush_interval = Some(Duration::from_millis(5));
    let node = common::start_led(cfg).await?;
    let sdk = BidiTestSdk::spawn().await?;

    let r = async {
        let reg = reqwest::Client::new()
            .post(format!("{}/deployments", node.url()))
            .json(&json!({ "uri": sdk.url }))
            .send()
            .await?;
        ensure!(reg.status() == 200, "register failed: {}", reg.status());

        let (code, warm) = common::invoke(&node.url(), "BidiBench", "run3", None, "null").await?;
        ensure!(code == 200 && warm["status"] == "completed", "{code} {warm}");
        tokio::time::sleep(Duration::from_millis(30)).await;

        store.add_rule(Rule::new(
            OpSet::PUT,
            PathMatch::Class(PathClass::NodeWal),
            Action::Delay(Duration::from_millis(80)),
        ));
        store.add_rule(Rule::new(
            OpSet::GET,
            PathMatch::Prefix("sessions/".into()),
            Action::Delay(Duration::from_millis(80)),
        ));

        let url = node.url();
        let mut futs = Vec::new();
        for i in 0..6u64 {
            let url = url.clone();
            futs.push(tokio::spawn(async move {
                // Stagger starts slightly so memtable stays dirty across Step::Again boundaries.
                tokio::time::sleep(Duration::from_millis(i * 12)).await;
                let t0 = Instant::now();
                let (code, out) = common::invoke(&url, "BidiBench", "run3", None, "null").await?;
                ensure!(
                    code == 200 && out["status"] == "completed" && out["output"] == "\"done\"",
                    "invoke failed: {code} {out}"
                );
                Ok::<_, anyhow::Error>(t0.elapsed())
            }));
        }
        let mut durations = Vec::new();
        for f in futs {
            durations.push(f.await??);
        }
        durations.sort();
        let median = durations[durations.len() / 2];
        // Old code: ~8-9 WAL sync cycles at 80ms + serial read_fence => median >= 1100ms.
        // Optimized: ~5 WAL sync cycles overlapped with read_fence   => median ~550-650ms.
        ensure!(
            median < Duration::from_millis(900),
            "concurrent BIDI run3 median {median:?} too slow (all={durations:?}); empty Step::Again/end sync still blocking"
        );
        Ok(())
    }
    .await;

    node.shutdown().await;
    r
}
