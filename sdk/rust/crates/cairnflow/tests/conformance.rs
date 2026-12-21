// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Language-neutral Cairnflow Service Protocol conformance runner.
//!
//! Replays every trace in `conformance/traces/*.json` against the Rust SDK over real
//! HTTP/1.1 (`REQUEST_RESPONSE`), real HTTP/2 h2c (`BIDI_STREAM`), and the AWS Lambda
//! adapter, comparing every emitted frame byte-for-byte.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use bytes::Bytes;
use cairnflow::core::replay::ReplayCacheLimits;
use cairnflow::core::values::SegmentTransport;
use cairnflow::lambda::{LambdaAdapter, LambdaHttpEvent, LambdaHttpMeta, LambdaRequestContext};
use cairnflow::prelude::*;
use cairnflow::wire::{decode_frames, pb, Frame, FrameSplitter, MessageType};
use cairnflow::{DISCOVERY_V1, MAX_PROTOCOL_VERSION};
use http::header::{ACCEPT, CONTENT_TYPE};
use http::{Method, Request};
use http_body::{Body as HttpBody, Frame as BodyFrame};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message as ProstMessage;
use serde::Deserialize;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

fn traces_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../../conformance/traces")
        .canonicalize()
        .expect("conformance/traces dir")
}

#[derive(Deserialize)]
struct Trace {
    name: String,
    wire_version: u32,
    mode: String,
    handler: TraceHandler,
    clock_ms: i64,
    initial_journal_len: usize,
    sdk_max_protocol_version: Option<u32>,
    connections: Vec<TraceConnection>,
    journal: Vec<TraceJournalEntry>,
    #[serde(default)]
    segments: Vec<TraceSegment>,
}

#[derive(Deserialize)]
struct TraceHandler {
    service: String,
    name: String,
}

#[derive(Deserialize)]
struct TraceConnection {
    verify: bool,
    close: String,
    status: Option<u16>,
    replay: Option<TraceReplay>,
    frames: Vec<TraceFrame>,
}

#[derive(Deserialize)]
struct TraceReplay {
    #[serde(default)]
    sdk_restart: bool,
    #[serde(default)]
    miss: bool,
    cache: Option<usize>,
    held: Option<usize>,
    #[serde(default)]
    held_digest: String,
    #[serde(default)]
    stale_sdk: bool,
}

#[derive(Deserialize)]
struct TraceFrame {
    from: String,
    name: String,
    hex: String,
    #[serde(default, rename = "match")]
    match_mode: String,
    error_code: Option<u32>,
    error_behavior: Option<i32>,
}

#[derive(Deserialize)]
struct TraceJournalEntry {
    index: usize,
    #[serde(rename = "type")]
    ty: String,
    payload_hex: String,
    #[serde(default, rename = "match")]
    match_mode: String,
}

#[derive(Deserialize)]
struct TraceSegment {
    url: String,
    hex: String,
}

struct MemorySegmentTransport {
    map: HashMap<String, Bytes>,
}

impl SegmentTransport for MemorySegmentTransport {
    fn fetch(
        &self,
        url: String,
        _max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send + '_>> {
        let res = self
            .map
            .get(&url)
            .cloned()
            .ok_or_else(|| "404 segment not found".to_string());
        Box::pin(async move { res })
    }
}

/// Gate for the `slowRun` conformance handler: blocks until the runner observes a `Keepalive`.
#[derive(Clone)]
struct SlowGate {
    tx: Arc<tokio::sync::watch::Sender<bool>>,
    rx: tokio::sync::watch::Receiver<bool>,
}

impl Default for SlowGate {
    fn default() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        Self {
            tx: Arc::new(tx),
            rx,
        }
    }
}

impl SlowGate {
    fn release(&self) {
        let _ = self.tx.send(true);
    }

    async fn wait(&self) {
        let mut rx = self.rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Builds the 22 conformance handlers specified in `conformance/README.md`.
fn build_conformance_service(slow_gate: SlowGate) -> cairnflow::ServiceDef {
    let slow_for_handler = slow_gate;
    ObjectBuilder::new("Conformance")
        .exclusive("counter", |ctx, _: serde_json::Value| async move {
            counter_impl(ctx, "charge").await
        })
        .exclusive("counterRenamed", |ctx, _: serde_json::Value| async move {
            counter_impl(ctx, "charge-v2").await
        })
        .exclusive("counterChanged", |ctx, _: serde_json::Value| async move {
            let _n: Option<i64> = ctx.get("count")?.await?;
            ctx.set("count", &9i64)?;
            Ok("other".to_string())
        })
        .exclusive("outOfOrder", |ctx, _: serde_json::Value| async move {
            let a = ctx.after(Duration::from_secs(1))?;
            let b = ctx.after(Duration::from_secs(2))?;
            a.await?;
            b.await?;
            Ok("both".to_string())
        })
        .exclusive("sleepRunSleep", |ctx, _: serde_json::Value| async move {
            let a = ctx.after(Duration::from_secs(1))?;
            let b = ctx.after(Duration::from_secs(2))?;
            let _: String = ctx
                .run("pay", |_| async { Ok("result".to_string()) })
                .await?;
            a.await?;
            b.await?;
            Ok("done".to_string())
        })
        .exclusive("eagerCount", |ctx, _: serde_json::Value| async move {
            let n: i64 = ctx.get::<i64>("count")?.await?.unwrap_or(0);
            ctx.set("count", &(n + 1))?;
            Ok("done".to_string())
        })
        .exclusive("stateKeys", |ctx, _: serde_json::Value| async move {
            ctx.state_keys()?.await
        })
        .exclusive("promise", |ctx, _: serde_json::Value| async move {
            ctx.promise::<String>("approve")
                .resolve(&"ok".to_string())
                .await?;
            ctx.promise::<String>("approve").get().await
        })
        .exclusive("allOf", |ctx, _: serde_json::Value| async move {
            let a = ctx.after(Duration::from_secs(1))?;
            let b = ctx.after(Duration::from_secs(2))?;
            all2(a, b).await?;
            Ok("both".to_string())
        })
        .exclusive("raceSignal", |ctx, _: serde_json::Value| async move {
            let sleep = ctx.after(Duration::from_secs(60))?;
            let sig = ctx.signal::<String>("approve");
            match race2(sleep, sig).await? {
                Either::Left(()) => Ok("sleep".to_string()),
                Either::Right(v) => Ok(v),
            }
        })
        .exclusive("raceAwakeable", |ctx, _: serde_json::Value| async move {
            let awk = ctx.awakeable::<String>();
            let sleep = ctx.after(Duration::from_secs(60))?;
            match race2(awk.future(), sleep).await? {
                Either::Left(v) => Ok(v),
                Either::Right(()) => Ok("sleep".to_string()),
            }
        })
        .exclusive("allSignal", |ctx, _: serde_json::Value| async move {
            let sleep = ctx.after(Duration::from_secs(1))?;
            let sig = ctx.signal_by_index::<i64>(4);
            let ((), s) = all2(sleep, sig).await?;
            Ok(s)
        })
        .exclusive("scopedCall", |ctx, _: serde_json::Value| async move {
            let res: i64 = ctx
                .scoped("tenant-a", "k1")
                .call("Callee", "work", &1i64)?
                .await?;
            Ok(res)
        })
        .exclusive("spreadCall", |ctx, _: serde_json::Value| async move {
            let res: i64 = ctx
                .call_with("Callee", "", "work", &1i64, CallOptions::new().spread())?
                .await?;
            Ok(res)
        })
        .exclusive("parallelBranches", |ctx, _: serde_json::Value| async move {
            let branch = |ctx: ObjectContext<'static>, prefix: &'static str| async move {
                let s1 = format!("{prefix}1");
                let s2 = format!("{prefix}2");
                let s1_val = s1.clone();
                let v1: String = ctx.run(&s1, move |_| async move { Ok(s1_val) }).await?;
                let s2_val = s2.clone();
                let v2: String = ctx.run(&s2, move |_| async move { Ok(s2_val) }).await?;
                Ok::<Vec<String>, HandlerError>(vec![v1, v2])
            };
            let (a, b) = futures::future::join(branch(ctx.clone(), "a"), branch(ctx, "b")).await;
            Ok(vec![a?, b?])
        })
        .exclusive("callRetargeted", |ctx, _: serde_json::Value| async move {
            let _: serde_json::Value = ctx.call("Callee", "b", &1i64)?.await?;
            Ok("x".to_string())
        })
        .exclusive("stateKeyChanged", |ctx, _: serde_json::Value| async move {
            let _: Option<serde_json::Value> = ctx.get("total")?.await?;
            Ok("x".to_string())
        })
        .exclusive("segmentedGet", |ctx, _: serde_json::Value| async move {
            let h: String = ctx.get::<String>("history")?.await?.unwrap_or_default();
            Ok(h)
        })
        .exclusive(
            "segmentedSetReuseTail",
            |ctx, _: serde_json::Value| async move {
                let h: String = ctx.get::<String>("history")?.await?.unwrap_or_default();
                ctx.set("history", &format!("{h}b"))?;
                Ok("ok".to_string())
            },
        )
        .exclusive(
            "segmentedRunResult",
            |ctx, _: serde_json::Value| async move {
                let h: String = ctx.get::<String>("history")?.await?.unwrap_or_default();
                let next = format!("{h}c");
                let _: String = ctx.run("extend", move |_| async move { Ok(next) }).await?;
                Ok("ok".to_string())
            },
        )
        .exclusive("slowRun", move |ctx, _: serde_json::Value| {
            let gate = slow_for_handler.clone();
            async move {
                let res: String = ctx
                    .run("slow", move |_| async move {
                        gate.wait().await;
                        Ok("done".to_string())
                    })
                    .await?;
                Ok(res)
            }
        })
        .exclusive("streamRun", |ctx, _: serde_json::Value| async move {
            let _: String = ctx
                .run("llm", |rc| async move {
                    let ui = rc.stream("ui");
                    ui.append(&serde_json::json!({"tok": "a"}))?;
                    ui.append(&serde_json::json!({"tok": "b"}))?;
                    Ok("ab".to_string())
                })
                .await?;
            Ok("done".to_string())
        })
        .build()
}

async fn counter_impl(ctx: ObjectContext<'static>, step_name: &str) -> HandlerResult<String> {
    let n: i64 = ctx.get::<i64>("count")?.await?.unwrap_or(0);
    ctx.sleep(Duration::from_secs(1)).await?;
    let _: String = ctx
        .run(step_name, |_| async { Ok("charged".to_string()) })
        .await?;
    ctx.set("count", &(n + 1))?;
    Ok("done".to_string())
}

fn hex_decode(s: &str) -> Vec<u8> {
    assert_eq!(s.len() % 2, 0, "odd hex string");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex"))
        .collect()
}

fn hex_encode(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        use std::fmt::Write;
        let _ = write!(&mut s, "{byte:02x}");
    }
    s
}

fn build_endpoint(trace: &Trace, pinned_max: Option<u32>, slow_gate: SlowGate) -> Endpoint {
    let clock_ms = trace.clock_ms;
    let mut b = Endpoint::builder()
        .bind(build_conformance_service(slow_gate))
        .bidi(trace.mode == "BIDI_STREAM")
        .without_compression()
        .clock(Arc::new(move || clock_ms));

    let has_replay = trace.connections.iter().any(|c| c.replay.is_some());
    if has_replay && trace.mode == "REQUEST_RESPONSE" {
        b = b.replay_cache_unverified(ReplayCacheLimits::default());
    }
    if !trace.segments.is_empty() {
        let map: HashMap<String, Bytes> = trace
            .segments
            .iter()
            .map(|s| (s.url.clone(), Bytes::from(hex_decode(&s.hex))))
            .collect();
        b = b
            .segment_origins(["https://segments.conformance.invalid"])
            .segment_transport(Arc::new(MemorySegmentTransport { map }));
    }
    if let Some(v) = trace.sdk_max_protocol_version.or(pinned_max) {
        b = b.max_protocol_version(v);
    } else if trace.wire_version >= 6 && trace.segments.is_empty() {
        b = b.segment_origins(["https://segments.conformance.invalid"]);
    }
    b.build().expect("build conformance endpoint")
}

struct RunningServer {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
    }
}

async fn start_server(ep: Endpoint) -> RunningServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = HttpServer::new(ep)
            .serve_with_listener(listener, async move {
                let _ = rx.await;
            })
            .await;
    });
    RunningServer {
        addr,
        stop: Some(tx),
    }
}

async fn http1_request(
    addr: SocketAddr,
    method: Method,
    path: &str,
    headers: Vec<(&str, String)>,
    body: Bytes,
) -> (u16, HashMap<String, String>, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect http1");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr.to_string());
    for (k, v) in headers {
        req = req.header(k, v);
    }
    let req = req.body(Full::new(body)).unwrap();
    let resp = sender.send_request(req).await.expect("http1 send");
    let status = resp.status().as_u16();
    let mut hdrs = HashMap::new();
    for (k, v) in resp.headers() {
        if let Ok(s) = v.to_str() {
            hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    let collected = resp
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes();
    (status, hdrs, collected)
}

fn check_discover(trace: &Trace, status: u16, headers: &HashMap<String, String>, body: &[u8]) {
    assert_eq!(status, 200, "{}: /discover status", trace.name);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some(DISCOVERY_V1),
        "{}: /discover content-type",
        trace.name
    );
    let manifest: serde_json::Value = serde_json::from_slice(body).expect("manifest JSON");
    assert_eq!(
        manifest["protocolMode"].as_str(),
        Some(trace.mode.as_str()),
        "{}: protocolMode mismatch",
        trace.name
    );
    let min_v = manifest["minProtocolVersion"].as_u64().unwrap() as u32;
    let max_v = manifest["maxProtocolVersion"].as_u64().unwrap() as u32;
    if trace.sdk_max_protocol_version.is_none() {
        let negotiated = max_v.min(trace.wire_version);
        assert_eq!(
            negotiated, trace.wire_version,
            "{}: wire negotiation failed (min={min_v}, max={max_v}, trace={})",
            trace.name, trace.wire_version
        );
        assert!(negotiated >= min_v);
    }
}

fn assert_frame_matches(
    trace_name: &str,
    conn_idx: usize,
    frame_idx: usize,
    expected: &TraceFrame,
    actual: &Frame,
) {
    let actual_bytes = actual.encode();
    let expected_bytes = hex_decode(&expected.hex);

    match expected.match_mode.as_str() {
        "" | "bytes" => {
            assert_eq!(
                hex_encode(&actual_bytes),
                expected.hex,
                "{trace_name} conn #{conn_idx} frame #{frame_idx} ({}): byte mismatch",
                expected.name
            );
        }
        "type" => {
            assert_eq!(
                &actual_bytes[..4],
                &expected_bytes[..4],
                "{trace_name} conn #{conn_idx} frame #{frame_idx} ({}): type+flags mismatch",
                expected.name
            );
        }
        "error" => {
            assert_eq!(
                &actual_bytes[..4],
                &expected_bytes[..4],
                "{trace_name} conn #{conn_idx} frame #{frame_idx} ({}): type+flags mismatch",
                expected.name
            );
            let err_msg =
                pb::ErrorMessage::decode(actual.payload.clone()).expect("decode ErrorMessage");
            if let Some(code) = expected.error_code {
                assert_eq!(
                    err_msg.code, code,
                    "{trace_name} conn #{conn_idx} frame #{frame_idx}: error_code mismatch"
                );
            }
            if let Some(beh) = expected.error_behavior {
                assert_eq!(
                    err_msg.behavior, beh,
                    "{trace_name} conn #{conn_idx} frame #{frame_idx}: error_behavior mismatch"
                );
            }
        }
        other => panic!("{trace_name}: unknown match mode {other:?}"),
    }
}

fn check_response_content_type(trace: &Trace, headers: &HashMap<String, String>) {
    let ct = headers
        .get("content-type")
        .unwrap_or_else(|| panic!("{}: missing response content-type", trace.name));
    let ver: u32 = ct
        .strip_prefix("application/vnd.cairnflow.invocation.v")
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("{}: invalid response content-type {ct:?}", trace.name));
    assert!(
        ver >= 1 && ver <= trace.wire_version,
        "{}: response wire version {ver} > trace {}",
        trace.name,
        trace.wire_version
    );
}

async fn run_rr_trace(trace: &Trace, pinned_max: Option<u32>, via_lambda: bool) {
    let gate = SlowGate::default();
    let mut ep = build_endpoint(trace, pinned_max, gate.clone());
    let mut srv = if via_lambda {
        None
    } else {
        Some(start_server(ep.clone()).await)
    };
    let mut stale_ep: Option<Endpoint> = None;
    let mut stale_srv: Option<RunningServer> = None;
    type RecordedReq<'a> = (String, Vec<(&'a str, String)>, Bytes);
    let mut history_before_last_200: Vec<RecordedReq<'_>> = Vec::new();
    let mut last_200: Option<RecordedReq<'_>> = None;

    // 1. Discovery
    if via_lambda {
        let resp = LambdaAdapter::new(ep.clone())
            .handle(LambdaHttpEvent {
                raw_path: "/discover".into(),
                headers: HashMap::from([("accept".into(), DISCOVERY_V1.into())]),
                request_context: LambdaRequestContext {
                    http: LambdaHttpMeta {
                        method: "GET".into(),
                        path: "/discover".into(),
                    },
                },
                ..LambdaHttpEvent::default()
            })
            .await;
        check_discover(trace, resp.status_code, &resp.headers, resp.body.as_bytes());
    } else {
        let (st, hdrs, body) = http1_request(
            srv.as_ref().unwrap().addr,
            Method::GET,
            "/discover",
            vec![(ACCEPT.as_str(), DISCOVERY_V1.into())],
            Bytes::new(),
        )
        .await;
        check_discover(trace, st, &hdrs, &body);
    }

    let mut emitted_commands: Vec<Frame> = Vec::new();
    let path = format!("/invoke/{}/{}", trace.handler.service, trace.handler.name);
    let ct = format!(
        "application/vnd.cairnflow.invocation.v{}",
        trace.wire_version
    );

    for (ci, conn) in trace.connections.iter().enumerate() {
        if let Some(ref rep) = conn.replay {
            if rep.sdk_restart {
                ep = build_endpoint(trace, pinned_max, gate.clone());
                if !via_lambda {
                    srv = Some(start_server(ep.clone()).await);
                }
            }
            if rep.stale_sdk && stale_ep.is_none() {
                // Spin up a second replica that received every earlier 200 connection EXCEPT the last one.
                let s_ep = build_endpoint(trace, pinned_max, gate.clone());
                let s_srv = if via_lambda {
                    None
                } else {
                    Some(start_server(s_ep.clone()).await)
                };
                for (p, hs, b) in &history_before_last_200 {
                    if via_lambda {
                        let _ = LambdaAdapter::new(s_ep.clone())
                            .handle(LambdaHttpEvent {
                                raw_path: p.clone(),
                                headers: hs
                                    .iter()
                                    .map(|(k, v)| (k.to_string(), v.clone()))
                                    .collect(),
                                body: Some(STANDARD.encode(b)),
                                is_base64_encoded: true,
                                request_context: LambdaRequestContext {
                                    http: LambdaHttpMeta {
                                        method: "POST".into(),
                                        path: p.clone(),
                                    },
                                },
                            })
                            .await;
                    } else {
                        let _ = http1_request(
                            s_srv.as_ref().unwrap().addr,
                            Method::POST,
                            p,
                            hs.clone(),
                            b.clone(),
                        )
                        .await;
                    }
                }
                stale_ep = Some(s_ep);
                stale_srv = s_srv;
            }
        }

        let mut req_body = Vec::new();
        let mut expected_sdk: Vec<&TraceFrame> = Vec::new();
        for f in &conn.frames {
            if f.from == "runtime" {
                req_body.extend_from_slice(&hex_decode(&f.hex));
            } else {
                expected_sdk.push(f);
            }
        }
        let req_bytes = Bytes::from(req_body);
        let req_headers = vec![(CONTENT_TYPE.as_str(), ct.clone())];

        let use_stale = stale_ep.is_some();
        let (status, hdrs, resp_body) = if via_lambda {
            let target = stale_ep.as_ref().unwrap_or(&ep);
            let resp = LambdaAdapter::new(target.clone())
                .handle(LambdaHttpEvent {
                    raw_path: path.clone(),
                    headers: HashMap::from([("content-type".into(), ct.clone())]),
                    body: Some(STANDARD.encode(&req_bytes)),
                    is_base64_encoded: true,
                    request_context: LambdaRequestContext {
                        http: LambdaHttpMeta {
                            method: "POST".into(),
                            path: path.clone(),
                        },
                    },
                })
                .await;
            let raw = if resp.is_base64_encoded {
                Bytes::from(STANDARD.decode(&resp.body).expect("b64"))
            } else {
                Bytes::from(resp.body.into_bytes())
            };
            (resp.status_code, resp.headers, raw)
        } else {
            let addr = if use_stale {
                stale_srv.as_ref().unwrap().addr
            } else {
                srv.as_ref().unwrap().addr
            };
            http1_request(
                addr,
                Method::POST,
                &path,
                req_headers.clone(),
                req_bytes.clone(),
            )
            .await
        };

        if let Some(expected_status) = conn.status {
            assert_eq!(status, expected_status, "{}: conn #{ci} status", trace.name);
            assert!(
                resp_body.is_empty(),
                "{}: conn #{ci} expected empty body",
                trace.name
            );
            continue;
        }

        if let Some(ref rep) = conn.replay {
            if rep.miss {
                assert_eq!(status, 409, "{}: conn #{ci} expected 409 miss", trace.name);
                assert_eq!(
                    hdrs.get("cairn-replay").map(String::as_str),
                    Some("miss"),
                    "{}: conn #{ci} cairn-replay header",
                    trace.name
                );
                if let Some(held) = rep.held {
                    let want = format!("{held}:{}", rep.held_digest);
                    assert_eq!(
                        hdrs.get("cairn-replay-held").map(String::as_str),
                        Some(want.as_str()),
                        "{}: conn #{ci} cairn-replay-held header",
                        trace.name
                    );
                }
                assert!(resp_body.is_empty());
                continue;
            }
            assert_eq!(status, 200, "{}: conn #{ci} status", trace.name);
            match rep.cache {
                Some(n) => assert_eq!(
                    hdrs.get("cairn-replay-cache").map(String::as_str),
                    Some(n.to_string().as_str()),
                    "{}: conn #{ci} cairn-replay-cache header",
                    trace.name
                ),
                None => assert!(
                    !hdrs.contains_key("cairn-replay-cache"),
                    "{}: conn #{ci} must not return cairn-replay-cache",
                    trace.name
                ),
            }
        } else {
            assert_eq!(status, 200, "{}: conn #{ci} status", trace.name);
        }

        if !use_stale {
            if let Some(prev) = last_200.replace((path.clone(), req_headers, req_bytes)) {
                history_before_last_200.push(prev);
            }
        }

        check_response_content_type(trace, &hdrs);
        let actual_frames = decode_frames(resp_body).expect("decode response frames");

        // Filter out unsolicited Keepalive side frames if any, keeping traced side frames.
        let mut actual_idx = 0usize;
        for (fi, exp) in expected_sdk.iter().enumerate() {
            while actual_idx < actual_frames.len()
                && actual_frames[actual_idx].ty == MessageType::KEEPALIVE
                && exp.name != "Keepalive"
            {
                actual_idx += 1;
            }
            assert!(
                actual_idx < actual_frames.len(),
                "{}: conn #{ci} missing expected frame #{fi} ({})",
                trace.name,
                exp.name
            );
            let act = &actual_frames[actual_idx];
            actual_idx += 1;
            assert_frame_matches(&trace.name, ci, fi, exp, act);
            if !conn.verify && act.ty.is_command() {
                emitted_commands.push(act.clone());
            }
        }
        while actual_idx < actual_frames.len()
            && actual_frames[actual_idx].ty == MessageType::KEEPALIVE
        {
            actual_idx += 1;
        }
        assert_eq!(
            actual_idx,
            actual_frames.len(),
            "{}: conn #{ci} emitted {} extra frame(s)",
            trace.name,
            actual_frames.len() - actual_idx
        );
    }

    verify_journal(trace, &emitted_commands);
}

/// Streaming HTTP/2 request body driven by an unbounded channel.
struct ChanBody {
    rx: mpsc::UnboundedReceiver<Bytes>,
}

impl HttpBody for ChanBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<BodyFrame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Ready(Some(b)) => std::task::Poll::Ready(Some(Ok(BodyFrame::data(b)))),
        }
    }
}

async fn run_bidi_trace(trace: &Trace, pinned_max: Option<u32>) {
    let gate = SlowGate::default();
    let ep = build_endpoint(trace, pinned_max, gate.clone());
    let srv = start_server(ep).await;

    // 1. Discovery over HTTP/1.1
    let (st, hdrs, body) = http1_request(
        srv.addr,
        Method::GET,
        "/discover",
        vec![(ACCEPT.as_str(), DISCOVERY_V1.into())],
        Bytes::new(),
    )
    .await;
    check_discover(trace, st, &hdrs, &body);

    let path = format!("/invoke/{}/{}", trace.handler.service, trace.handler.name);
    let ct = format!(
        "application/vnd.cairnflow.invocation.v{}",
        trace.wire_version
    );
    let mut emitted_commands: Vec<Frame> = Vec::new();

    for (ci, conn) in trace.connections.iter().enumerate() {
        let stream = TcpStream::connect(srv.addr).await.expect("connect h2c");
        let (mut sender, h2_conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .expect("h2c handshake");
        tokio::spawn(async move {
            let _ = h2_conn.await;
        });

        let (req_tx, req_rx) = mpsc::unbounded_channel::<Bytes>();
        let req = Request::builder()
            .method(Method::POST)
            .uri(&path)
            .header("host", srv.addr.to_string())
            .header(CONTENT_TYPE, &ct)
            .body(ChanBody { rx: req_rx })
            .unwrap();

        let resp_fut = sender.send_request(req);

        // If the connection expects a non-200 status (e.g. 415 version-too-new), close req body and check status.
        if let Some(expected_status) = conn.status {
            drop(req_tx);
            let resp = resp_fut.await.expect("h2c send");
            assert_eq!(
                resp.status().as_u16(),
                expected_status,
                "{}: conn #{ci} status",
                trace.name
            );
            let body = resp
                .into_body()
                .collect()
                .await
                .expect("read body")
                .to_bytes();
            assert!(body.is_empty());
            continue;
        }

        // Send initial runtime burst before awaiting response headers if needed, or stream step-by-step.
        let mut frame_iter = conn.frames.iter().enumerate().peekable();

        // Wait for response headers (SDK sends 200 immediately for BIDI_STREAM).
        let resp = tokio::time::timeout(Duration::from_secs(5), resp_fut)
            .await
            .expect("h2c response headers timeout")
            .expect("h2c response");
        assert_eq!(
            resp.status().as_u16(),
            200,
            "{}: conn #{ci} status",
            trace.name
        );
        let mut resp_hdrs = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(s) = v.to_str() {
                resp_hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
            }
        }
        check_response_content_type(trace, &resp_hdrs);

        let mut resp_body = resp.into_body();
        let mut splitter = FrameSplitter::new();
        let mut pending_rx: std::collections::VecDeque<Frame> = std::collections::VecDeque::new();

        async fn read_next_frame(
            resp_body: &mut hyper::body::Incoming,
            splitter: &mut FrameSplitter,
            pending: &mut std::collections::VecDeque<Frame>,
        ) -> Option<Frame> {
            loop {
                if let Some(f) = pending.pop_front() {
                    return Some(f);
                }
                let frame_res = tokio::time::timeout(Duration::from_secs(10), resp_body.frame())
                    .await
                    .expect("timeout waiting for BIDI SDK frame")?;
                let frame = frame_res.expect("h2c body read error");
                if let Ok(data) = frame.into_data() {
                    let decoded = splitter.push(&data).expect("split SDK frame");
                    pending.extend(decoded);
                }
            }
        }

        let mut req_tx_opt = Some(req_tx);

        while let Some(&(fi, tf)) = frame_iter.peek() {
            if tf.from == "runtime" {
                let mut burst = Vec::new();
                while let Some(&(_, rf)) = frame_iter.peek() {
                    if rf.from != "runtime" {
                        break;
                    }
                    burst.extend_from_slice(&hex_decode(&rf.hex));
                    frame_iter.next();
                }
                req_tx_opt
                    .as_ref()
                    .unwrap()
                    .send(Bytes::from(burst))
                    .expect("send runtime burst");
            } else {
                frame_iter.next();
                let actual = loop {
                    let f = read_next_frame(&mut resp_body, &mut splitter, &mut pending_rx)
                        .await
                        .unwrap_or_else(|| {
                            panic!(
                                "{}: conn #{ci} stream ended before expected frame #{fi} ({})",
                                trace.name, tf.name
                            )
                        });
                    // Ignore unsolicited Keepalive frames not in trace.
                    if f.ty == MessageType::KEEPALIVE && tf.name != "Keepalive" {
                        continue;
                    }
                    break f;
                };
                if actual.ty == MessageType::KEEPALIVE {
                    gate.release();
                }
                assert_frame_matches(&trace.name, ci, fi, tf, &actual);
                if !conn.verify && actual.ty.is_command() {
                    emitted_commands.push(actual);
                }
            }
        }

        if conn.close == "runtime" {
            req_tx_opt.take();
        }
        // Drain until SDK closes its response stream; no extra journal frame may arrive.
        while let Some(extra) =
            read_next_frame(&mut resp_body, &mut splitter, &mut pending_rx).await
        {
            assert!(
                extra.ty.is_side_channel(),
                "{}: conn #{ci} SDK sent unexpected journal frame {} after trace end",
                trace.name,
                extra.ty
            );
        }
        splitter.close().expect("clean stream end");
        drop(req_tx_opt);
    }

    verify_journal(trace, &emitted_commands);
}

fn verify_journal(trace: &Trace, emitted_commands: &[Frame]) {
    if trace.sdk_max_protocol_version.is_some() {
        return;
    }
    let expected_cmds: Vec<&TraceJournalEntry> = trace
        .journal
        .iter()
        .filter(|e| e.index >= trace.initial_journal_len)
        .filter(|e| {
            let ty = u16::from_str_radix(e.ty.trim_start_matches("0x"), 16).unwrap();
            MessageType(ty).is_command()
        })
        .collect();

    assert_eq!(
        emitted_commands.len(),
        expected_cmds.len(),
        "{}: emitted command count mismatch (got {}, expected {})",
        trace.name,
        emitted_commands.len(),
        expected_cmds.len()
    );
    for (i, (act, exp)) in emitted_commands
        .iter()
        .zip(expected_cmds.iter())
        .enumerate()
    {
        let exp_ty = MessageType(u16::from_str_radix(exp.ty.trim_start_matches("0x"), 16).unwrap());
        assert_eq!(
            act.ty, exp_ty,
            "{}: journal cmd #{i} type mismatch",
            trace.name
        );
        if exp.match_mode != "type" {
            assert_eq!(
                hex_encode(&act.payload),
                exp.payload_hex,
                "{}: journal cmd #{i} payload mismatch",
                trace.name
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conformance_suite_all_traces() {
    let dir = traces_dir();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("read conformance/traces")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|ext| ext == "json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no conformance traces found");

    let mut total_runs = 0usize;
    for file in &files {
        let raw = std::fs::read_to_string(file).expect("read trace");
        let trace: Trace =
            serde_json::from_str(&raw).unwrap_or_else(|e| panic!("parse {}: {e}", file.display()));

        if trace.mode == "REQUEST_RESPONSE" {
            run_rr_trace(&trace, None, false).await;
            total_runs += 1;

            // Also test pinned to older wire version when applicable.
            if trace.sdk_max_protocol_version.is_none() && trace.wire_version < MAX_PROTOCOL_VERSION
            {
                run_rr_trace(&trace, Some(trace.wire_version), false).await;
                total_runs += 1;
            }

            // Also test through AWS Lambda adapter for non-replay RR traces.
            let has_replay = trace.connections.iter().any(|c| c.replay.is_some());
            if !has_replay {
                run_rr_trace(&trace, None, true).await;
                total_runs += 1;
            }
        } else if trace.mode == "BIDI_STREAM" {
            run_bidi_trace(&trace, None).await;
            total_runs += 1;

            if trace.sdk_max_protocol_version.is_none() && trace.wire_version < MAX_PROTOCOL_VERSION
            {
                run_bidi_trace(&trace, Some(trace.wire_version)).await;
                total_runs += 1;
            }
        } else {
            panic!("unknown mode {}", trace.mode);
        }
    }
    eprintln!(
        "conformance_suite_all_traces: PASSED {} traces ({} total mode/version/lambda runs)",
        files.len(),
        total_runs
    );
}
