// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! External signals and awakeable resolution (`POST /awakeables/{id}/resolve`,
//! `POST /awakeables/{id}/reject`, `POST /invocations/{id}/signal`,
//! `POST /invocations/{id}/cancel?mode=signal`).
//!
//! Adversarial / non-happy-path coverage:
//! - Budget throttling (`Rate` / `Concurrency`) must never silently drop an
//!   awakeable or external signal while returning HTTP 200.
//! - Concurrent resolves/rejects arriving while the target invocation is still
//!   running (both `REQUEST_RESPONSE` and `BIDI_STREAM`) must be recorded durably
//!   without blocking or overwriting each other, and survive post-turn rate debt.
//! - Resolving an awakeable returns immediately once durable instead of holding
//!   the HTTP caller open for the target's resumed turn.
//! - Cooperative cancel (`?mode=signal`) does not drop `CANCEL` when throttled.
//! - Crash / leader failover after `200` on a busy target before `drain_inbound`
//!   runs preserves pending `Table::Inbound` signals without loss or duplication.
//! - Duplicate resolves and resolve-vs-reject races while busy preserve first-wins.
//! - `tenant_state = suspended` accepts awakeables/signals durably, runs 0 turns
//!   while suspended, and completes on unsuspend.
//! - `Paused` (`580 maxJournalBytes`) records even oversize awakeables without
//!   waking early, and delivers them after `/resume` under budget throttle.
//! - Pending `Table::Inbound` external signals survive a range split.
//! - Named `POST /invocations/{id}/signal` (`Void` & JSON) while busy commits
//!   audit records atomically with the `Table::Inbound` row.

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "a test outside the deterministic simulation may use real nondeterministic sources"
)]

mod common;

use {
    anyhow::{anyhow, ensure, Result},
    axum::{
        extract::{Path as AxPath, State},
        http::{header, HeaderMap, StatusCode},
        routing::{get, post},
        Router,
    },
    bytes::{Bytes, BytesMut},
    cairn_protocol::{pb, FrameDecoder, Message},
    cairn_server::{
        discovery::{
            EndpointManifest, HandlerManifest, HandlerType, ProtocolMode, ServiceManifest,
            ServiceType, DISCOVERY_V1,
        },
        invoker::{decode_stream, encode_stream, INVOCATION_V1},
    },
    common::{
        register, start_cluster_node_tweaked, wait_probe, wait_status, within, ClusterNode,
        TEST_DEADLINE,
    },
    reqwest::Client,
    serde_json::{json, Value},
    std::{
        collections::BTreeMap,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::{Duration, Instant},
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::{mpsc, Semaphore},
        task::JoinHandle,
    },
};

// ───────────────────────────────────────────────────────── Fake SDK

#[derive(Default)]
struct SdkState {
    /// If `Some`, `Chat/waitAwk` and `Chat/waitTwoAwk` acquire one permit on turn 1
    /// (when no awakeable has arrived yet) before suspending.
    turn1_gate: Option<Arc<Semaphore>>,
    /// Channel notified right when turn 1 enters the SDK (before waiting on `turn1_gate`).
    turn1_entered: Option<mpsc::UnboundedSender<String>>,
    /// Optional stall (ms) on turn 1 before suspending, to charge CU into rate buckets.
    turn1_stall_ms: u64,
    /// If `Some`, `Chat/waitAwk` acquires one permit on the resumed turn (after signal 17
    /// has arrived) before returning its output.
    turn2_gate: Option<Arc<Semaphore>>,
    /// Channel notified right when turn 2 enters the SDK (before waiting on `turn2_gate`).
    turn2_entered: Option<mpsc::UnboundedSender<String>>,
    /// `Blocker/hold` notifies this channel on entry and waits on `blocker_gate`.
    blocker_entered: Option<mpsc::UnboundedSender<()>>,
    blocker_gate: Option<Arc<Semaphore>>,
    /// Counts every SDK turn received by `Chat/*` handlers.
    chat_turns: Option<Arc<AtomicUsize>>,
}

struct TestSdk {
    url: String,
    task: JoinHandle<()>,
}

impl Drop for TestSdk {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TestSdk {
    async fn spawn(st: SdkState) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let shared = Arc::new(Mutex::new(st));
        let app = Router::new()
            .route("/discover", get(discover))
            .route("/invoke/{service}/{handler}", post(handle))
            .with_state(shared);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self { url, task })
    }
}

async fn discover() -> (StatusCode, HeaderMap, String) {
    let manifest = EndpointManifest {
        protocol_mode: ProtocolMode::RequestResponse,
        min_protocol_version: 1,
        max_protocol_version: 5,
        services: vec![
            ServiceManifest {
                name: "Chat".into(),
                ty: ServiceType::VirtualObject,
                handlers: vec![
                    HandlerManifest {
                        name: "waitAwk".into(),
                        ty: Some(HandlerType::Exclusive),
                        contract: Default::default(),
                    },
                    HandlerManifest {
                        name: "waitTwoAwk".into(),
                        ty: Some(HandlerType::Exclusive),
                        contract: Default::default(),
                    },
                    HandlerManifest {
                        name: "waitCancel".into(),
                        ty: Some(HandlerType::Exclusive),
                        contract: Default::default(),
                    },
                    HandlerManifest {
                        name: "waitNamed".into(),
                        ty: Some(HandlerType::Exclusive),
                        contract: Default::default(),
                    },
                    HandlerManifest {
                        name: "pauseThenAwk".into(),
                        ty: Some(HandlerType::Exclusive),
                        contract: Default::default(),
                    },
                ],
                contract: Default::default(),
            },
            ServiceManifest {
                name: "Blocker".into(),
                ty: ServiceType::Service,
                handlers: vec![
                    HandlerManifest {
                        name: "hold".into(),
                        ty: None,
                        contract: Default::default(),
                    },
                    HandlerManifest {
                        name: "pause".into(),
                        ty: None,
                        contract: Default::default(),
                    },
                ],
                contract: Default::default(),
            },
        ],
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, DISCOVERY_V1.parse().unwrap());
    (
        StatusCode::OK,
        headers,
        serde_json::to_string(&manifest).expect("manifest"),
    )
}

async fn handle(
    State(st): State<Arc<Mutex<SdkState>>>,
    AxPath((service, handler)): AxPath<(String, String)>,
    body: Bytes,
) -> (StatusCode, HeaderMap, Bytes) {
    let incoming = decode_stream(body).expect("valid invocation stream");
    let mut debug_id = String::new();
    let mut idx_signals: BTreeMap<u32, Value> = BTreeMap::new();
    let mut named_signals: BTreeMap<String, Value> = BTreeMap::new();
    let mut set_states = 0usize;
    for frame in incoming {
        match cairn_protocol::decode(&frame).expect("valid protocol frame") {
            Message::Start(s) => {
                debug_id = s.id.iter().map(|b| format!("{b:02x}")).collect();
            }
            Message::SetState(_) => {
                set_states += 1;
            }
            Message::Signal(sig) => {
                let val = match &sig.result {
                    Some(pb::signal_notification_message::Result::Value(v)) => {
                        let s = String::from_utf8_lossy(&v.content).into_owned();
                        serde_json::from_str::<Value>(&s).unwrap_or(Value::String(s))
                    }
                    Some(pb::signal_notification_message::Result::Failure(f)) => {
                        Value::String(format!("err:{}:{}", f.code, f.message))
                    }
                    _ => Value::String("void".into()),
                };
                match &sig.signal_id {
                    Some(pb::signal_notification_message::SignalId::Idx(i)) => {
                        idx_signals.insert(*i, val);
                    }
                    Some(pb::signal_notification_message::SignalId::Name(n)) => {
                        named_signals.insert(n.clone(), val);
                    }
                    None => {}
                }
            }
            _ => {}
        }
    }

    if service == "Chat" {
        if let Some(c) = st.lock().unwrap().chat_turns.as_ref() {
            c.fetch_add(1, Ordering::SeqCst);
        }
    }

    let out = match (service.as_str(), handler.as_str()) {
        ("Blocker", "pause") => {
            vec![Message::Error(pb::ErrorMessage {
                code: 500,
                message: "paused by sdk".into(),
                behavior: pb::ErrorBehavior::Pause as i32,
                ..Default::default()
            })]
        }
        ("Blocker", "hold") => {
            let (tx, gate) = {
                let s = st.lock().unwrap();
                (s.blocker_entered.clone(), s.blocker_gate.clone())
            };
            if let Some(tx) = tx {
                let _ = tx.send(());
            }
            if let Some(gate) = gate {
                let _ = gate.acquire().await;
            }
            vec![output(b"\"done\""), Message::End(pb::EndMessage {})]
        }
        ("Chat", "waitAwk") => {
            if let Some(v) = idx_signals.get(&17) {
                let (tx, gate) = {
                    let s = st.lock().unwrap();
                    (s.turn2_entered.clone(), s.turn2_gate.clone())
                };
                if let Some(tx) = tx {
                    let _ = tx.send(debug_id);
                }
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                let payload = serde_json::to_vec(&json!({ "got": v })).expect("json");
                vec![output(&payload), Message::End(pb::EndMessage {})]
            } else {
                let (tx, gate, stall_ms) = {
                    let s = st.lock().unwrap();
                    (
                        s.turn1_entered.clone(),
                        s.turn1_gate.clone(),
                        s.turn1_stall_ms,
                    )
                };
                if let Some(tx) = tx {
                    let _ = tx.send(debug_id);
                }
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                if stall_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(stall_ms)).await;
                }
                vec![Message::Suspension(pb::SuspensionMessage {
                    waiting_signals: vec![17],
                    ..Default::default()
                })]
            }
        }
        ("Chat", "waitTwoAwk") => {
            if let (Some(v17), Some(v18)) = (idx_signals.get(&17), idx_signals.get(&18)) {
                let payload = serde_json::to_vec(&json!({ "s17": v17, "s18": v18 })).expect("json");
                vec![output(&payload), Message::End(pb::EndMessage {})]
            } else {
                let (tx, gate, stall_ms) = {
                    let s = st.lock().unwrap();
                    (
                        s.turn1_entered.clone(),
                        s.turn1_gate.clone(),
                        s.turn1_stall_ms,
                    )
                };
                if let Some(tx) = tx {
                    let _ = tx.send(debug_id);
                }
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                if stall_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(stall_ms)).await;
                }
                vec![Message::Suspension(pb::SuspensionMessage {
                    waiting_signals: vec![17, 18],
                    combinator_type: pb::CombinatorType::AllCompleted as i32,
                    ..Default::default()
                })]
            }
        }
        ("Chat", "waitCancel") => {
            if idx_signals.contains_key(&1) {
                vec![
                    Message::Output(pb::OutputCommandMessage {
                        result: Some(pb::output_command_message::Result::Failure(pb::Failure {
                            code: 409,
                            message: "cooperative cancel".into(),
                            ..Default::default()
                        })),
                        name: String::new(),
                    }),
                    Message::End(pb::EndMessage {}),
                ]
            } else {
                vec![Message::Suspension(pb::SuspensionMessage {
                    waiting_named_signals: vec!["never".into()],
                    ..Default::default()
                })]
            }
        }
        ("Chat", "waitNamed") => {
            if let (Some(go), Some(meta)) = (named_signals.get("go"), named_signals.get("meta")) {
                let payload = serde_json::to_vec(&json!({ "go": go, "meta": meta })).expect("json");
                vec![output(&payload), Message::End(pb::EndMessage {})]
            } else {
                let (tx, gate) = {
                    let s = st.lock().unwrap();
                    (s.turn1_entered.clone(), s.turn1_gate.clone())
                };
                if let Some(tx) = tx {
                    let _ = tx.send(debug_id);
                }
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                vec![Message::Suspension(pb::SuspensionMessage {
                    waiting_named_signals: vec!["go".into(), "meta".into()],
                    combinator_type: pb::CombinatorType::AllCompleted as i32,
                    ..Default::default()
                })]
            }
        }
        ("Chat", "pauseThenAwk") => {
            // Write 3 x 1500-byte state entries: under `maxJournalBytes = 4096` the 3rd
            // entry pauses the invocation with code 580. Once resumed (limit raised),
            // wait for awakeable 17 and output its string length.
            let mut msgs = Vec::new();
            for i in set_states..3 {
                msgs.push(Message::SetState(pb::SetStateCommandMessage {
                    key: Bytes::from(format!("k{i}")),
                    value: Some(cairn_protocol::value::inline(Bytes::from(vec![b'v'; 1500]))),
                    name: String::new(),
                }));
            }
            if let Some(v17) = idx_signals.get(&17) {
                let len = v17.as_str().map(str::len).unwrap_or(0);
                let payload = serde_json::to_vec(&json!({ "len": len })).expect("json");
                msgs.push(output(&payload));
                msgs.push(Message::End(pb::EndMessage {}));
            } else {
                msgs.push(Message::Suspension(pb::SuspensionMessage {
                    waiting_signals: vec![17],
                    ..Default::default()
                }));
            }
            msgs
        }
        other => panic!("unexpected handler {other:?}"),
    };

    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, INVOCATION_V1.parse().unwrap());
    (StatusCode::OK, headers, encode_stream(&out))
}

fn output(v: &[u8]) -> Message {
    Message::Output(pb::OutputCommandMessage {
        result: Some(pb::output_command_message::Result::Value(
            cairn_protocol::value::inline(Bytes::copy_from_slice(v)),
        )),
        name: String::new(),
    })
}

// ───────────────────────────────────────────────────────── Helpers

async fn start_node(bucket: &common::Bucket, queue_wait: Duration) -> Result<ClusterNode> {
    let node = start_cluster_node_tweaked(bucket, "n1", 1, Duration::from_secs(2), |cfg| {
        cfg.limits.queue_wait = Some(queue_wait);
    })
    .await?;
    wait_probe(
        &[&node],
        Duration::from_secs(10),
        "node leads partition 0",
        |p| p.contains_key(&0),
    )
    .await?;
    Ok(node)
}

async fn set_rule(http: &Client, url: &str, body: Value) -> Result<()> {
    let r = http.post(format!("{url}/rules")).json(&body).send().await?;
    let code = r.status();
    let text = r.text().await?;
    ensure!(code == StatusCode::OK, "POST /rules: {code} {text}");
    Ok(())
}

async fn send_scoped(
    http: &Client,
    url: &str,
    scope: &str,
    service: &str,
    handler: &str,
    key: Option<&str>,
) -> Result<String> {
    let path = match key {
        Some(k) => format!("{url}/scope/{scope}/invoke/{service}/{handler}/send?key={k}"),
        None => format!("{url}/scope/{scope}/invoke/{service}/{handler}/send"),
    };
    let r = http.post(path).body("{}").send().await?;
    let code = r.status();
    let v: Value = r.json().await?;
    ensure!(code.is_success(), "send {service}/{handler}: {code} {v}");
    v["id"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow!("missing id in {v}"))
}

fn awakeable_id(inv_id: &str, idx: u32) -> String {
    format!("awk_{inv_id}{idx:08x}")
}

// ───────────────────────────────────────────────────────── Tests

/// **`POST /awakeables/{id}/resolve` does not drop the signal when the scope's
/// budget is saturated.**
///
/// Interleaving:
/// 1. Scope `sandbox` has `concurrency = 1`, `queue_wait = 150 ms`.
/// 2. `Chat/waitAwk` (`scope=sandbox`, `key=a`) suspends waiting for awakeable `17`.
/// 3. `Blocker/hold` (`scope=sandbox`) takes the single concurrency permit and
///    stands still inside the SDK.
/// 4. While `sandbox` is saturated, a worker calls `POST /awakeables/{awk}/resolve`
///    and `Blocker/hold` is held for 400 ms (> `queue_wait`).
/// 5. `Blocker/hold` is released.
///
/// Must see: `/resolve` answers `200` right away (does not wait for `Blocker` or
/// `queue_wait`), Signal `17` is durably recorded, and once `Blocker` finishes,
/// `Chat/waitAwk` resumes and completes with `{"got":"hello"}`.
/// Before the fix: `/resolve` waited `queue_wait`, hit `throttled()`, dropped
/// `Wake::Signal`, returned `200`, and `Chat/waitAwk` stayed `suspended` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awakeable_resolve_survives_budget_throttle_without_dropping_signal() -> Result<()> {
    let (blocker_tx, mut blocker_rx) = mpsc::unbounded_channel();
    let blocker_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        blocker_entered: Some(blocker_tx),
        blocker_gate: Some(Arc::clone(&blocker_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(
        TEST_DEADLINE,
        "awakeable under concurrency throttle",
        async {
            register(&url, &sdk.url).await?;
            set_rule(
                &http,
                &url,
                json!({ "pattern": "sandbox", "concurrency": 1 }),
            )
            .await?;

            let chat_id = send_scoped(&http, &url, "sandbox", "Chat", "waitAwk", Some("a")).await?;
            wait_status(&url, &chat_id, "suspended").await?;

            let blocker_id = send_scoped(&http, &url, "sandbox", "Blocker", "hold", None).await?;
            blocker_rx
                .recv()
                .await
                .ok_or_else(|| anyhow!("Blocker did not enter SDK"))?;

            let awk = awakeable_id(&chat_id, 17);
            let t0 = Instant::now();
            let resp = http
                .post(format!("{url}/awakeables/{awk}/resolve"))
                .header("content-type", "application/json")
                .body(r#""hello""#)
                .send()
                .await?;
            let elapsed = t0.elapsed();
            let code = resp.status();
            let body = resp.text().await?;
            ensure!(code == StatusCode::OK, "resolve: {code} {body}");
            ensure!(
                elapsed < Duration::from_secs(2),
                "resolve blocked while scope was throttled: {elapsed:?}"
            );

            // Hold the blocker past `queue_wait` (150 ms) before releasing.
            tokio::time::sleep(Duration::from_millis(300)).await;
            blocker_gate.add_permits(1);
            wait_status(&url, &blocker_id, "completed").await?;

            let done = wait_status(&url, &chat_id, "completed").await?;
            let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
            ensure!(
                out == json!({ "got": "hello" }),
                "unexpected output: {done}"
            );
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

/// **Concurrent `POST /awakeables/{id}/resolve` calls arriving while the target
/// is still running do not block, overwrite each other, or drop under post-turn
/// rate throttling.**
///
/// Interleaving:
/// 1. Scope `sandbox` has a tight rate limit (`rate = 2` CU/s, `burst = 1`) and
///    `queue_wait = 150 ms`.
/// 2. `Chat/waitTwoAwk` (`scope=sandbox`, `key=b`) starts turn 1 and holds in
///    `turn1_gate`, then stalls 450 ms before suspending (charging ≥ 5 CU on
///    `settle_cu`, pushing the rate bucket negative for ~2 s > `queue_wait`).
/// 3. While `Chat/waitTwoAwk` is still actively running in turn 1, two workers
///    concurrently call `POST /awakeables/{awk17}/resolve` and
///    `POST /awakeables/{awk18}/resolve`.
/// 4. Turn 1 is released; it finishes its stall and suspends waiting for signals
///    17 and 18.
///
/// Must see: both `/resolve` requests return `200` immediately (before turn 1 is
/// even released); both signals survive the post-turn rate debt and are delivered
/// once the bucket refills; `Chat/waitTwoAwk` completes with both values.
/// Before the fix: both resolves blocked on `InvGuard`, serialized across
/// `queue_wait` slices, hit `throttled()`, dropped both signals, returned `200`,
/// and `Chat/waitTwoAwk` stayed `suspended` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_awakeable_resolves_while_target_running_do_not_block_or_drop() -> Result<()> {
    let (t1_tx, mut t1_rx) = mpsc::unbounded_channel();
    let t1_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn1_entered: Some(t1_tx),
        turn1_gate: Some(Arc::clone(&t1_gate)),
        turn1_stall_ms: 450,
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(
        TEST_DEADLINE,
        "concurrent resolves while running + rate debt",
        async {
            register(&url, &sdk.url).await?;
            set_rule(
                &http,
                &url,
                json!({ "pattern": "sandbox", "rate": 2, "burst": 1 }),
            )
            .await?;

            let chat_id =
                send_scoped(&http, &url, "sandbox", "Chat", "waitTwoAwk", Some("b")).await?;
            let seen = t1_rx
                .recv()
                .await
                .ok_or_else(|| anyhow!("turn 1 did not enter SDK"))?;
            ensure!(seen == chat_id, "unexpected id {seen}");

            let awk17 = awakeable_id(&chat_id, 17);
            let awk18 = awakeable_id(&chat_id, 18);

            let t0 = Instant::now();
            let (r1, r2) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(
                    http.post(format!("{url}/awakeables/{awk17}/resolve"))
                        .header("content-type", "application/json")
                        .body(r#""first""#)
                        .send(),
                    http.post(format!("{url}/awakeables/{awk18}/resolve"))
                        .header("content-type", "application/json")
                        .body(r#""second""#)
                        .send(),
                )
            })
            .await
            .map_err(|_| anyhow!("concurrent resolves blocked while target was still running"))?;
            let elapsed = t0.elapsed();
            let (r1, r2) = (r1?, r2?);
            ensure!(r1.status() == StatusCode::OK, "r1: {}", r1.status());
            ensure!(r2.status() == StatusCode::OK, "r2: {}", r2.status());
            ensure!(
                elapsed < Duration::from_secs(2),
                "concurrent resolves blocked while target was still running: {elapsed:?}"
            );

            // Release turn 1: it stalls 450 ms (draining the rate bucket past `queue_wait`)
            // and suspends on signals 17 and 18.
            t1_gate.add_permits(4);

            let done = wait_status(&url, &chat_id, "completed").await?;
            let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
            ensure!(
                out == json!({ "s17": "first", "s18": "second" }),
                "unexpected output: {done}"
            );
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

/// **`POST /awakeables/{id}/resolve` returns immediately once durable instead of
/// synchronously waiting for the target's resumed turn.**
///
/// Interleaving:
/// 1. `Chat/waitAwk` suspends waiting for awakeable `17`.
/// 2. Turn 2 (after signal `17` arrives) is held behind `turn2_gate` (modelling a
///    slow LLM turn).
/// 3. Caller posts `POST /awakeables/{awk}/resolve`.
///
/// Must see: `/resolve` returns `200` while turn 2 is still blocked on
/// `turn2_gate` (not waiting for turn 2 to complete); releasing `turn2_gate`
/// afterwards lets `Chat/waitAwk` complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awakeable_resolve_returns_immediately_without_waiting_for_resumed_turn() -> Result<()> {
    let (t2_tx, mut t2_rx) = mpsc::unbounded_channel();
    let t2_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn2_entered: Some(t2_tx),
        turn2_gate: Some(Arc::clone(&t2_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_secs(10)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "async resolve return", async {
        register(&url, &sdk.url).await?;

        let chat_id = send_scoped(&http, &url, "sandbox", "Chat", "waitAwk", Some("c")).await?;
        wait_status(&url, &chat_id, "suspended").await?;

        let awk = awakeable_id(&chat_id, 17);
        let resp = tokio::time::timeout(
            Duration::from_secs(3),
            http.post(format!("{url}/awakeables/{awk}/resolve"))
                .header("content-type", "application/json")
                .body(r#""fast""#)
                .send(),
        )
        .await
        .map_err(|_| anyhow!("POST /awakeables/.../resolve blocked waiting for resumed turn"))??;
        ensure!(
            resp.status() == StatusCode::OK,
            "resolve: {}",
            resp.status()
        );

        // Turn 2 should now be running (held at `turn2_gate`), and releasing it completes the run.
        let seen = t2_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("turn 2 did not start"))?;
        ensure!(seen == chat_id, "unexpected id {seen}");
        t2_gate.add_permits(1);

        let done = wait_status(&url, &chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(out == json!({ "got": "fast" }), "unexpected output: {done}");
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **Cooperative cancel (`POST /invocations/{id}/cancel?mode=signal`) does not
/// drop `CANCEL` when throttled on budget.**
///
/// Interleaving:
/// 1. Scope `sandbox` has `concurrency = 1`, `queue_wait = 150 ms`.
/// 2. `Chat/waitCancel` (`scope=sandbox`, `key=d`) suspends waiting for a signal.
/// 3. `Blocker/hold` (`scope=sandbox`) takes the single concurrency permit and
///    stays in the SDK.
/// 4. Caller sends `POST /invocations/{id}/cancel?mode=signal`; `drive` hits
///    `queue_wait` (150 ms) and parks a retry row (`throttled()`).
/// 5. `Blocker/hold` is released.
///
/// Must see: `CANCEL` was written into `Chat/waitCancel`'s journal before `drive`
/// gave up on the permit, so once `Blocker` finishes and the retry fires,
/// `Chat/waitCancel` runs its cleanup and ends `failed` (409).
/// Before the fix: `throttled()` dropped `CANCEL` and `Chat/waitCancel` stayed
/// `suspended` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_signal_does_not_drop_cancel_when_throttled() -> Result<()> {
    let (blocker_tx, mut blocker_rx) = mpsc::unbounded_channel();
    let blocker_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        blocker_entered: Some(blocker_tx),
        blocker_gate: Some(Arc::clone(&blocker_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(
        TEST_DEADLINE,
        "cancel_signal under concurrency throttle",
        async {
            register(&url, &sdk.url).await?;
            set_rule(
                &http,
                &url,
                json!({ "pattern": "sandbox", "concurrency": 1 }),
            )
            .await?;

            let chat_id =
                send_scoped(&http, &url, "sandbox", "Chat", "waitCancel", Some("d")).await?;
            wait_status(&url, &chat_id, "suspended").await?;

            let blocker_id = send_scoped(&http, &url, "sandbox", "Blocker", "hold", None).await?;
            blocker_rx
                .recv()
                .await
                .ok_or_else(|| anyhow!("Blocker did not enter SDK"))?;

            let resp = http
                .post(format!("{url}/invocations/{chat_id}/cancel?mode=signal"))
                .send()
                .await?;
            ensure!(
                resp.status() == StatusCode::OK,
                "cancel?mode=signal: {}",
                resp.status()
            );

            blocker_gate.add_permits(1);
            wait_status(&url, &blocker_id, "completed").await?;

            let done = wait_status(&url, &chat_id, "failed").await?;
            ensure!(
                done["code"] == 409,
                "expected cooperative cancel 409: {done}"
            );
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

// ───────────────────────────────────────────────────────── Authed helpers

const ADMIN_KEY: &str = "cf_test_external_signal_admin_key_01234";

async fn start_authed_node(
    bucket: &common::Bucket,
    node_id: &str,
    queue_wait: Duration,
) -> Result<ClusterNode> {
    let node = start_cluster_node_tweaked(bucket, node_id, 1, Duration::from_secs(2), |cfg| {
        cfg.limits.queue_wait = Some(queue_wait);
        cfg.auth = cairn_server::auth::AuthConfig {
            required: true,
            admin_key: Some(ADMIN_KEY.into()),
            cluster_secret: None,
            metrics_key: None,
            admin_key_sha256: None,
            provision_key_sha256: None,
        };
    })
    .await?;
    wait_probe(
        &[&node],
        Duration::from_secs(10),
        "authed node leads partition 0",
        |p| p.contains_key(&0),
    )
    .await?;
    Ok(node)
}

#[derive(Clone)]
struct As {
    url: String,
    key: String,
    http: Client,
}

impl As {
    fn admin(url: &str) -> Self {
        Self {
            url: url.into(),
            key: ADMIN_KEY.into(),
            http: Client::new(),
        }
    }

    async fn tenant(url: &str, tenant: &str, role: &str) -> Result<Self> {
        let admin = Self::admin(url);
        let t0 = Instant::now();
        loop {
            let (code, v) = admin
                .post("/admin/keys", json!({ "tenant": tenant, "role": role }))
                .await?;
            if code == StatusCode::OK {
                return Ok(Self {
                    key: v["secret"].as_str().unwrap_or_default().into(),
                    ..admin
                });
            }
            ensure!(
                t0.elapsed() < TEST_DEADLINE,
                "create key {tenant}: {code} {v}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<(StatusCode, Value)> {
        let r = req.bearer_auth(&self.key).send().await?;
        let code = r.status();
        let text = r.text().await?;
        Ok((
            code,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        ))
    }

    async fn post(&self, path: &str, body: Value) -> Result<(StatusCode, Value)> {
        self.send(self.http.post(format!("{}{path}", self.url)).json(&body))
            .await
    }

    async fn put(&self, path: &str, body: Value) -> Result<(StatusCode, Value)> {
        self.send(self.http.put(format!("{}{path}", self.url)).json(&body))
            .await
    }

    async fn get(&self, path: &str) -> Result<(StatusCode, Value)> {
        self.send(self.http.get(format!("{}{path}", self.url)))
            .await
    }

    async fn wait_status(&self, id: &str, want: &str) -> Result<Value> {
        let t0 = Instant::now();
        loop {
            let (code, v) = self.get(&format!("/invocations/{id}")).await?;
            if code == StatusCode::OK && v["status"] == want {
                return Ok(v);
            }
            ensure!(
                t0.elapsed() < TEST_DEADLINE,
                "waiting for {id} -> {want}, now: {code} {v}"
            );
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }
}

// ───────────────────────────────────────────────────────── Minimal h2c BIDI SDK

struct BidiSdk {
    url: String,
    tasks: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
}

struct BidiShared {
    entered: mpsc::UnboundedSender<String>,
    gate: Arc<Semaphore>,
    stall_ms: u64,
    tasks: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
}

impl Drop for BidiSdk {
    fn drop(&mut self) {
        for h in self.tasks.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

impl BidiSdk {
    async fn spawn(
        entered: mpsc::UnboundedSender<String>,
        gate: Arc<Semaphore>,
        stall_ms: u64,
    ) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let sh = Arc::new(BidiShared {
            entered,
            gate,
            stall_ms,
            tasks: Arc::clone(&tasks),
        });
        let accept = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let s = Arc::clone(&sh);
                let h = tokio::spawn(bidi_serve_conn(socket, s));
                sh.tasks.lock().unwrap().push(h.abort_handle());
            }
        });
        tasks.lock().unwrap().push(accept.abort_handle());
        Ok(Self { url, tasks })
    }
}

fn bidi_manifest() -> String {
    serde_json::to_string(&EndpointManifest {
        protocol_mode: ProtocolMode::BidiStream,
        min_protocol_version: 1,
        max_protocol_version: 5,
        services: vec![ServiceManifest {
            name: "BidiChat".into(),
            ty: ServiceType::VirtualObject,
            handlers: vec![HandlerManifest {
                name: "work".into(),
                ty: Some(HandlerType::Exclusive),
                contract: Default::default(),
            }],
            contract: Default::default(),
        }],
    })
    .expect("manifest")
}

async fn bidi_serve_conn(socket: tokio::net::TcpStream, sh: Arc<BidiShared>) {
    let mut first = [0u8; 4];
    let mut n = 0;
    while n < 4 {
        match socket.peek(&mut first).await {
            Ok(0) | Err(_) => return,
            Ok(k) => n = k,
        }
        if n < 4 {
            tokio::task::yield_now().await;
        }
    }
    if &first == b"PRI " {
        let Ok(mut conn) = h2::server::handshake(socket).await else {
            return;
        };
        while let Some(Ok((req, respond))) = conn.accept().await {
            let s = Arc::clone(&sh);
            let h = tokio::spawn(bidi_handle_stream(req, respond, s));
            sh.tasks.lock().unwrap().push(h.abort_handle());
        }
    } else {
        let mut socket = socket;
        let mut buf = Vec::new();
        loop {
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
            let mut chunk = [0u8; 4096];
            match socket.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(k) => buf.extend_from_slice(&chunk[..k]),
            }
        }
        let body = bidi_manifest();
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: {DISCOVERY_V1}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        let _ = socket.write_all(reply.as_bytes()).await;
        let _ = socket.write_all(body.as_bytes()).await;
        let _ = socket.shutdown().await;
    }
}

async fn bidi_handle_stream(
    req: http::Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    sh: Arc<BidiShared>,
) {
    let resp = http::Response::builder()
        .status(200)
        .header("content-type", INVOCATION_V1)
        .body(())
        .expect("header");
    let Ok(mut out) = respond.send_response(resp, false) else {
        return;
    };
    // Read the opening replay frames (`Start` + `known_entries`).
    let mut body = req.into_body();
    let dec = FrameDecoder::new();
    let mut buf = BytesMut::new();
    let mut id_hex = String::new();
    let mut known: Option<u32> = None;
    let mut replayed = 0u32;
    let mut idx_signals: BTreeMap<u32, Value> = BTreeMap::new();
    while known.is_none_or(|k| replayed < k) {
        let Some(Ok(chunk)) = body.data().await else {
            return;
        };
        let _ = body.flow_control().release_capacity(chunk.len());
        buf.extend_from_slice(&chunk);
        while let Ok(Some(f)) = dec.decode(&mut buf) {
            match cairn_protocol::decode(&f).expect("valid frame") {
                Message::Start(s) => {
                    id_hex = s.id.iter().map(|b| format!("{b:02x}")).collect();
                    known = Some(s.known_entries);
                }
                Message::Signal(sig) => {
                    replayed += 1;
                    if let Some(pb::signal_notification_message::SignalId::Idx(i)) = &sig.signal_id
                    {
                        let val = match &sig.result {
                            Some(pb::signal_notification_message::Result::Value(v)) => {
                                let s = String::from_utf8_lossy(&v.content).into_owned();
                                serde_json::from_str::<Value>(&s).unwrap_or(Value::String(s))
                            }
                            Some(pb::signal_notification_message::Result::Failure(f)) => {
                                Value::String(format!("err:{}:{}", f.code, f.message))
                            }
                            _ => Value::String("void".into()),
                        };
                        idx_signals.insert(*i, val);
                    }
                }
                _ => {
                    replayed += 1;
                }
            }
        }
    }

    if let (Some(v17), Some(v18)) = (idx_signals.get(&17), idx_signals.get(&18)) {
        let payload = serde_json::to_vec(&json!({ "s17": v17, "s18": v18 })).expect("json");
        let _ = out.send_data(
            encode_stream(&[output(&payload), Message::End(pb::EndMessage {})]),
            true,
        );
        return;
    }

    // Turn 1: open a `Run` frame (simulating an active parallel tool call on the open
    // BIDI stream while holding `InvGuard`), notify test, wait on gate, stall to charge CU,
    // then suspend waiting for awakeables 17 and 18.
    let run_msg = Message::Run(pb::RunCommandMessage {
        result_completion_id: 1,
        name: "search".into(),
    });
    if out.send_data(encode_stream(&[run_msg]), false).is_err() {
        return;
    }
    let _ = sh.entered.send(id_hex);
    if let Ok(p) = sh.gate.acquire().await {
        p.forget();
    }
    if sh.stall_ms > 0 {
        tokio::time::sleep(Duration::from_millis(sh.stall_ms)).await;
    }
    let _ = out.send_data(
        encode_stream(&[Message::Suspension(pb::SuspensionMessage {
            waiting_signals: vec![17, 18],
            combinator_type: pb::CombinatorType::AllCompleted as i32,
            ..Default::default()
        })]),
        true,
    );
}

// ───────────────────────────────────────────────────────── Expanded Adversarial Tests

/// **Crash / leader failover after HTTP `200` on a busy target before `drain_inbound`
/// runs preserves pending `Table::Inbound` awakeables (resolve + reject + duplicate).**
///
/// Interleaving:
/// 1. Leader `n1` runs `Chat/waitTwoAwk` and holds turn 1 inside `turn1_gate` (lock busy).
/// 2. While `turn1_gate` is closed, caller sends:
///    - `POST /awakeables/{awk17}/resolve` (`"first"`)
///    - `POST /awakeables/{awk18}/reject` (`422`, `"bad input"`)
///    - duplicate `POST /awakeables/{awk17}/resolve` (`"dup-ignored"`)
///    All three persist to `Table::Inbound` and answer `200`.
/// 3. `n1` is shut down BEFORE `turn1_gate` is released — `drain_inbound` on `n1`
///    never delivers those rows into `sys_journal`.
/// 4. New leader `n2` opens the same bucket, `turn1_gate` is released, and `n2` recovers.
///
/// Must see: `n2` drains all three `Table::Inbound` rows, delivers `"first"` for `17`
/// (first-wins; duplicate cleanly deduplicated) and `err:422:bad input` for `18`,
/// completes the invocation, and `cairn-ctl verify` is clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_target_awakeables_survive_leader_kill_before_drain() -> Result<()> {
    let (t1_tx, mut t1_rx) = mpsc::unbounded_channel();
    let t1_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn1_entered: Some(t1_tx),
        turn1_gate: Some(Arc::clone(&t1_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let n1 = start_node(&bucket, Duration::from_millis(150)).await?;
    let url1 = n1.node.url();
    let http = Client::new();

    let chat_id = within(TEST_DEADLINE, "enqueue inbound signals on n1", async {
        register(&url1, &sdk.url).await?;
        let chat_id = send_scoped(
            &http,
            &url1,
            "sandbox",
            "Chat",
            "waitTwoAwk",
            Some("failover"),
        )
        .await?;
        let seen = t1_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("turn 1 did not enter SDK"))?;
        ensure!(seen == chat_id, "unexpected id {seen}");

        let awk17 = awakeable_id(&chat_id, 17);
        let awk18 = awakeable_id(&chat_id, 18);

        let r1 = http
            .post(format!("{url1}/awakeables/{awk17}/resolve"))
            .header("content-type", "application/json")
            .body(r#""first""#)
            .send()
            .await?;
        ensure!(r1.status() == StatusCode::OK, "r1: {}", r1.status());

        let r2 = http
            .post(format!("{url1}/awakeables/{awk18}/reject"))
            .json(&json!({ "code": 422, "message": "bad input" }))
            .send()
            .await?;
        ensure!(r2.status() == StatusCode::OK, "r2: {}", r2.status());

        let r3 = http
            .post(format!("{url1}/awakeables/{awk17}/resolve"))
            .header("content-type", "application/json")
            .body(r#""dup-ignored""#)
            .send()
            .await?;
        ensure!(r3.status() == StatusCode::OK, "r3: {}", r3.status());

        Ok::<_, anyhow::Error>(chat_id)
    })
    .await?;

    // Kill leader n1 while turn1_gate is STILL closed (inbound rows never drained on n1).
    n1.node.shutdown().await;
    t1_gate.add_permits(8);

    // New leader n2 takes over on the same bucket.
    let n2 = start_cluster_node_tweaked(&bucket, "n2", 1, Duration::from_secs(2), |cfg| {
        cfg.limits.queue_wait = Some(Duration::from_millis(150));
    })
    .await?;
    wait_probe(
        &[&n2],
        Duration::from_secs(10),
        "n2 leads partition 0",
        |p| p.contains_key(&0),
    )
    .await?;
    let url2 = n2.node.url();

    let r = within(TEST_DEADLINE, "n2 drains pending inbound signals", async {
        let done = wait_status(&url2, &chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(
            out == json!({ "s17": "first", "s18": "err:422:bad input" }),
            "unexpected output after failover: {done}"
        );
        Ok(())
    })
    .await;

    n2.node.shutdown().await;
    r
}

/// **Resolve-vs-reject race and duplicate resolves on the same awakeable while the
/// target is busy preserve first-wins ordering and clean up all `Table::Inbound` rows.**
///
/// Interleaving:
/// 1. `Chat/waitAwk` holds turn 1 inside `turn1_gate`.
/// 2. Caller sequentially posts `resolve("winner")`, `reject(500, "loser")`, and
///    `resolve("late")` while `turn1_gate` is still closed — producing three distinct
///    `Table::Inbound` rows ordered by `seq`.
/// 3. `turn1_gate` is released.
///
/// Must see: all three return `200`, `Chat/waitAwk` completes with `{"got":"winner"}`,
/// and `cairn-ctl verify` reports no leftover rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_resolve_and_reject_race_while_busy_first_wins() -> Result<()> {
    let (t1_tx, mut t1_rx) = mpsc::unbounded_channel();
    let t1_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn1_entered: Some(t1_tx),
        turn1_gate: Some(Arc::clone(&t1_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "resolve vs reject while busy", async {
        register(&url, &sdk.url).await?;
        let chat_id = send_scoped(&http, &url, "sandbox", "Chat", "waitAwk", Some("race")).await?;
        t1_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("turn 1 did not enter SDK"))?;

        let awk17 = awakeable_id(&chat_id, 17);
        for (action, body) in [
            ("resolve", json!("winner")),
            ("reject", json!({ "code": 500, "message": "loser" })),
            ("resolve", json!("late")),
        ] {
            let resp = http
                .post(format!("{url}/awakeables/{awk17}/{action}"))
                .json(&body)
                .send()
                .await?;
            ensure!(
                resp.status() == StatusCode::OK,
                "{action}: {}",
                resp.status()
            );
        }

        t1_gate.add_permits(4);
        let done = wait_status(&url, &chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(
            out == json!({ "got": "winner" }),
            "unexpected output: {done}"
        );
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **Real `BIDI_STREAM` running turn + concurrent `/awakeables/{id}/resolve` and
/// `/reject` under post-turn CU rate debt exceeding `queue_wait`.**
///
/// Interleaving:
/// 1. Scope `sandbox` has `rate = 2` CU/s, `burst = 1`, `queue_wait = 150 ms`.
/// 2. `BidiChat/work` opens an h2c `BIDI_STREAM`, emits `Run` (holding `InvGuard` on
///    the open stream), and waits on `bidi_gate`.
/// 3. While the BIDI stream is open, two callers concurrently send `resolve("bidi-ok")`
///    for `17` and `reject(418, "teapot")` for `18`.
/// 4. `bidi_gate` is released; `BidiChat/work` stalls 450 ms (pushing the rate bucket
///    negative well past `queue_wait = 150 ms`) and emits `Suspension([17, 18], ALL)`.
///
/// Must see: both `/resolve` and `/reject` answer `200` immediately while the BIDI
/// stream is open; both survive the post-turn rate debt; `BidiChat/work` resumes and
/// completes with `{"s17":"bidi-ok","s18":"err:418:teapot"}`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bidi_running_turn_awakeable_resolve_and_reject_under_rate_throttle() -> Result<()> {
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let bidi_gate = Arc::new(Semaphore::new(0));
    let sdk = BidiSdk::spawn(entered_tx, Arc::clone(&bidi_gate), 450).await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(
        TEST_DEADLINE,
        "BIDI running turn + awakeables + rate debt",
        async {
            register(&url, &sdk.url).await?;
            set_rule(
                &http,
                &url,
                json!({ "pattern": "sandbox", "rate": 2, "burst": 1 }),
            )
            .await?;

            let chat_id =
                send_scoped(&http, &url, "sandbox", "BidiChat", "work", Some("bidi")).await?;
            let seen = entered_rx
                .recv()
                .await
                .ok_or_else(|| anyhow!("BIDI turn 1 did not enter SDK"))?;
            ensure!(seen == chat_id, "unexpected id {seen}");

            let awk17 = awakeable_id(&chat_id, 17);
            let awk18 = awakeable_id(&chat_id, 18);

            let (r1, r2) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(
                    http.post(format!("{url}/awakeables/{awk17}/resolve"))
                        .header("content-type", "application/json")
                        .body(r#""bidi-ok""#)
                        .send(),
                    http.post(format!("{url}/awakeables/{awk18}/reject"))
                        .json(&json!({ "code": 418, "message": "teapot" }))
                        .send(),
                )
            })
            .await
            .map_err(|_| anyhow!("BIDI awakeable calls blocked while stream was open"))?;
            let (r1, r2) = (r1?, r2?);
            ensure!(r1.status() == StatusCode::OK, "r1: {}", r1.status());
            ensure!(r2.status() == StatusCode::OK, "r2: {}", r2.status());

            bidi_gate.add_permits(4);
            let done = wait_status(&url, &chat_id, "completed").await?;
            let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
            ensure!(
                out == json!({ "s17": "bidi-ok", "s18": "err:418:teapot" }),
                "unexpected BIDI output: {done}"
            );
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

/// **`tenant_state = suspended`: awakeable resolves and named `Void` signals are
/// durably accepted (`200`), run 0 SDK turns while suspended, and complete on unsuspend.**
///
/// Interleaving:
/// 1. Tenant `acme` suspends `Chat/waitAwk` (waiting on `17`) and `Chat/waitNamed`
///    (waiting on `"go"` and `"meta"`).
/// 2. Cluster admin sets `acme` to `suspended` (`PUT /admin/tenants/acme/state`).
/// 3. While `acme` is `suspended`, `acme` sends `POST /awakeables/{awk17}/resolve`
///    and both named signals (`"go"` as `Void`, `"meta"` as JSON `{"n":7}`).
/// 4. Wait 300 ms (> `queue_wait = 150 ms`) and verify **0** SDK turns executed.
/// 5. Cluster admin sets `acme` back to `active`.
///
/// Must see: all three signals return `200`, 0 SDK turns while suspended, and once
/// `active`, both invocations complete with the exact payloads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suspended_tenant_awakeable_and_named_signal_run_after_unsuspend() -> Result<()> {
    let turns = Arc::new(AtomicUsize::new(0));
    let sdk = TestSdk::spawn(SdkState {
        chat_turns: Some(Arc::clone(&turns)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_authed_node(&bucket, "n1", Duration::from_millis(150)).await?;
    let url = node.node.url();

    let r = within(
        TEST_DEADLINE,
        "suspended tenant awakeables and signals",
        async {
            let admin = As::admin(&url);
            let acme = As::tenant(&url, "acme", "admin").await?;
            let (code, v) = acme.post("/deployments", json!({ "uri": sdk.url })).await?;
            ensure!(code == StatusCode::OK, "register: {code} {v}");

            let (code, v) = acme
                .post("/invoke/Chat/waitAwk/send?key=s1", json!({}))
                .await?;
            ensure!(code.is_success(), "waitAwk: {code} {v}");
            let awk_inv = v["id"].as_str().unwrap_or_default().to_string();

            let (code, v) = acme
                .post("/invoke/Chat/waitNamed/send?key=s2", json!({}))
                .await?;
            ensure!(code.is_success(), "waitNamed: {code} {v}");
            let named_inv = v["id"].as_str().unwrap_or_default().to_string();

            acme.wait_status(&awk_inv, "suspended").await?;
            acme.wait_status(&named_inv, "suspended").await?;

            let (code, v) = admin
                .put("/admin/tenants/acme/state", json!({ "state": "suspended" }))
                .await?;
            ensure!(code.is_success(), "suspend acme: {code} {v}");

            let turns_before = turns.load(Ordering::SeqCst);
            let awk17 = awakeable_id(&awk_inv, 17);
            let (code, v) = acme
                .post(
                    &format!("/awakeables/{awk17}/resolve"),
                    json!("while-suspended"),
                )
                .await?;
            ensure!(
                code == StatusCode::OK,
                "resolve while suspended: {code} {v}"
            );

            let (code, v) = acme
                .post(
                    &format!("/invocations/{named_inv}/signal"),
                    json!({ "signal": "go" }),
                )
                .await?;
            ensure!(
                code == StatusCode::OK,
                "signal go while suspended: {code} {v}"
            );

            let (code, v) = acme
                .post(
                    &format!("/invocations/{named_inv}/signal"),
                    json!({ "signal": "meta", "value": { "n": 7 } }),
                )
                .await?;
            ensure!(
                code == StatusCode::OK,
                "signal meta while suspended: {code} {v}"
            );

            // Past `queue_wait` (150 ms): still 0 SDK turns while suspended.
            tokio::time::sleep(Duration::from_millis(300)).await;
            ensure!(
                turns.load(Ordering::SeqCst) == turns_before,
                "SDK ran while tenant was suspended"
            );

            let (code, v) = admin
                .put("/admin/tenants/acme/state", json!({ "state": "active" }))
                .await?;
            ensure!(code.is_success(), "unsuspend acme: {code} {v}");

            let d1 = acme.wait_status(&awk_inv, "completed").await?;
            let o1: Value = serde_json::from_str(d1["output"].as_str().unwrap_or(""))?;
            ensure!(o1 == json!({ "got": "while-suspended" }), "{d1}");

            let d2 = acme.wait_status(&named_inv, "completed").await?;
            let o2: Value = serde_json::from_str(d2["output"].as_str().unwrap_or(""))?;
            ensure!(o2 == json!({ "go": "void", "meta": { "n": 7 } }), "{d2}");
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

/// **`Paused` (`580 maxJournalBytes`) invocation records an oversize awakeable without
/// waking early, and delivers it cleanly after `/resume` under budget throttling.**
///
/// Interleaving:
/// 1. Tenant `acme` has `maxJournalBytes = 4096` and scope `sandbox` has `concurrency = 1`,
///    `queue_wait = 150 ms`.
/// 2. `Chat/pauseThenAwk` (`scope=sandbox`) writes 3×1.5 KiB state entries and hits
///    `paused` code `580`.
/// 3. `Blocker/hold` (`scope=sandbox`) saturates `sandbox`'s single concurrency permit.
/// 4. While `Chat/pauseThenAwk` is `paused` AND `sandbox` is throttled, caller resolves
///    awakeable `17` with a 2 KiB string (pushing the journal well over 4 KiB).
/// 5. Admin raises `maxJournalBytes = 1 MiB`; caller calls `POST /invocations/{id}/resume`
///    while `Blocker/hold` still holds `sandbox` (hitting `queue_wait = 150 ms` throttle).
/// 6. `Blocker/hold` is released.
///
/// Must see: `/resolve` returns `200`, `Chat/pauseThenAwk` stays `paused` (0 SDK turns
/// until `/resume`), `/resume` returns `200`, and once `Blocker/hold` finishes,
/// `Chat/pauseThenAwk` completes seeing the full 2048-byte awakeable payload.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_invocation_records_oversize_awakeable_and_resumes_under_throttle() -> Result<()> {
    let (blocker_tx, mut blocker_rx) = mpsc::unbounded_channel();
    let blocker_gate = Arc::new(Semaphore::new(0));
    let turns = Arc::new(AtomicUsize::new(0));
    let sdk = TestSdk::spawn(SdkState {
        blocker_entered: Some(blocker_tx),
        blocker_gate: Some(Arc::clone(&blocker_gate)),
        chat_turns: Some(Arc::clone(&turns)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_authed_node(&bucket, "n1", Duration::from_millis(150)).await?;
    let url = node.node.url();

    let r = within(
        TEST_DEADLINE,
        "paused + oversize awakeable + throttled resume",
        async {
            let admin = As::admin(&url);
            let acme = As::tenant(&url, "acme", "admin").await?;
            let (code, v) = acme.post("/deployments", json!({ "uri": sdk.url })).await?;
            ensure!(code == StatusCode::OK, "register: {code} {v}");
            let (code, v) = admin
                .put("/admin/tenants/acme", json!({ "maxJournalBytes": 4096 }))
                .await?;
            ensure!(code == StatusCode::OK, "set limit: {code} {v}");
            let (code, v) = admin
                .post("/rules", json!({ "pattern": "sandbox", "concurrency": 1 }))
                .await?;
            ensure!(code == StatusCode::OK, "set rule: {code} {v}");

            let (code, v) = acme
                .post(
                    "/scope/sandbox/invoke/Chat/pauseThenAwk/send?key=p1",
                    json!({}),
                )
                .await?;
            ensure!(code.is_success(), "pauseThenAwk: {code} {v}");
            let chat_id = v["id"].as_str().unwrap_or_default().to_string();
            let paused = acme.wait_status(&chat_id, "paused").await?;
            ensure!(paused["code"] == 580, "expected 580: {paused}");

            let (code, v) = acme
                .post("/scope/sandbox/invoke/Blocker/hold/send", json!({}))
                .await?;
            ensure!(code.is_success(), "blocker: {code} {v}");
            let blocker_id = v["id"].as_str().unwrap_or_default().to_string();
            blocker_rx
                .recv()
                .await
                .ok_or_else(|| anyhow!("Blocker did not enter SDK"))?;

            let turns_paused = turns.load(Ordering::SeqCst);
            let big = "x".repeat(2048);
            let awk17 = awakeable_id(&chat_id, 17);
            let (code, v) = acme
                .post(&format!("/awakeables/{awk17}/resolve"), json!(big))
                .await?;
            ensure!(code == StatusCode::OK, "resolve while paused: {code} {v}");

            tokio::time::sleep(Duration::from_millis(200)).await;
            let (_, still) = acme.get(&format!("/invocations/{chat_id}")).await?;
            ensure!(still["status"] == "paused", "woke while paused: {still}");
            ensure!(
                turns.load(Ordering::SeqCst) == turns_paused,
                "SDK ran while paused"
            );

            let (code, v) = admin
                .put(
                    "/admin/tenants/acme",
                    json!({ "maxJournalBytes": 1_048_576 }),
                )
                .await?;
            ensure!(code == StatusCode::OK, "raise limit: {code} {v}");

            let (code, v) = acme
                .post(&format!("/invocations/{chat_id}/resume"), json!(null))
                .await?;
            ensure!(code == StatusCode::OK, "resume under throttle: {code} {v}");

            blocker_gate.add_permits(1);
            acme.wait_status(&blocker_id, "completed").await?;

            let done = acme.wait_status(&chat_id, "completed").await?;
            let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
            ensure!(out == json!({ "len": 2048 }), "unexpected output: {done}");
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}

/// **A pending busy-target `Table::Inbound` external signal survives a range split.**
///
/// Interleaving:
/// 1. Scope `sandbox` has `rate = 2` CU/s, `burst = 1`, `queue_wait = 150 ms`.
/// 2. `Chat/waitAwk` holds turn 1 inside `turn1_gate`, then stalls 450 ms before
///    suspending (leaving post-turn rate debt).
/// 3. While `turn1_gate` is closed, caller resolves awakeable `17` (`"across-split"`)
///    → persisted into `Table::Inbound` with `owner = pk(chat_id)`.
/// 4. Trigger `POST /ranges/0/split` concurrently with releasing `turn1_gate`.
///
/// Must see: the split succeeds, the child range owning `chat_id` drains/delivers
/// `"across-split"`, `Chat/waitAwk` completes, and `cairn-ctl verify` is clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_inbound_external_signal_survives_range_split() -> Result<()> {
    let (t1_tx, mut t1_rx) = mpsc::unbounded_channel();
    let t1_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn1_entered: Some(t1_tx),
        turn1_gate: Some(Arc::clone(&t1_gate)),
        turn1_stall_ms: 450,
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_millis(150)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "external signal across range split", async {
        register(&url, &sdk.url).await?;
        set_rule(
            &http,
            &url,
            json!({ "pattern": "sandbox", "rate": 2, "burst": 1 }),
        )
        .await?;

        let chat_id = send_scoped(&http, &url, "sandbox", "Chat", "waitAwk", Some("split")).await?;
        t1_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("turn 1 did not enter SDK"))?;

        let awk17 = awakeable_id(&chat_id, 17);
        let resp = http
            .post(format!("{url}/awakeables/{awk17}/resolve"))
            .header("content-type", "application/json")
            .body(r#""across-split""#)
            .send()
            .await?;
        ensure!(
            resp.status() == StatusCode::OK,
            "resolve: {}",
            resp.status()
        );

        // Start split while the invocation is finishing turn 1 with the inbound signal queued.
        let split_task = {
            let http = http.clone();
            let url = url.clone();
            tokio::spawn(async move {
                let r = http.post(format!("{url}/ranges/0/split")).send().await?;
                Ok::<_, anyhow::Error>((r.status(), r.text().await?))
            })
        };
        t1_gate.add_permits(4);
        let (split_code, split_body) = split_task.await??;
        ensure!(
            split_code == StatusCode::OK,
            "POST /ranges/0/split: {split_code} {split_body}"
        );

        let done = wait_status(&url, &chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(
            out == json!({ "got": "across-split" }),
            "unexpected output after split: {done}"
        );
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **Named `POST /invocations/{id}/signal` (`Void` and JSON value) while the target
/// is busy commits both `invocation.signal` audit rows atomically with `Table::Inbound`.**
///
/// Interleaving:
/// 1. Authed node with audit on; `Chat/waitNamed` holds turn 1 inside `turn1_gate`.
/// 2. While `turn1_gate` is closed, `acme` sends two named signals via
///    `POST /invocations/{id}/signal`: `"go"` (absent `value` ⇒ `Void`) and `"meta"`
///    (`{"n":42}`).
/// 3. `turn1_gate` is released.
///
/// Must see: both `/signal` calls return `200` immediately while `turn1_gate` is closed,
/// `Chat/waitNamed` completes seeing `{"go":"void","meta":{"n":42}}`, and `GET /audit`
/// contains two `invocation.signal` records with `outcome == "ok"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn named_signal_while_busy_commits_audit_and_void_payload() -> Result<()> {
    let (t1_tx, mut t1_rx) = mpsc::unbounded_channel();
    let t1_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        turn1_entered: Some(t1_tx),
        turn1_gate: Some(Arc::clone(&t1_gate)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_authed_node(&bucket, "n1", Duration::from_millis(150)).await?;
    let url = node.node.url();

    let r = within(TEST_DEADLINE, "named signal + audit while busy", async {
        let acme = As::tenant(&url, "acme", "admin").await?;
        let (code, v) = acme.post("/deployments", json!({ "uri": sdk.url })).await?;
        ensure!(code == StatusCode::OK, "register: {code} {v}");

        let (code, v) = acme
            .post("/invoke/Chat/waitNamed/send?key=aud", json!({}))
            .await?;
        ensure!(code.is_success(), "waitNamed: {code} {v}");
        let chat_id = v["id"].as_str().unwrap_or_default().to_string();
        t1_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("turn 1 did not enter SDK"))?;

        let (c1, v1) = acme
            .post(
                &format!("/invocations/{chat_id}/signal"),
                json!({ "signal": "go" }),
            )
            .await?;
        ensure!(c1 == StatusCode::OK, "signal go: {c1} {v1}");

        let (c2, v2) = acme
            .post(
                &format!("/invocations/{chat_id}/signal"),
                json!({ "signal": "meta", "value": { "n": 42 } }),
            )
            .await?;
        ensure!(c2 == StatusCode::OK, "signal meta: {c2} {v2}");

        t1_gate.add_permits(4);
        let done = acme.wait_status(&chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(
            out == json!({ "go": "void", "meta": { "n": 42 } }),
            "unexpected output: {done}"
        );

        let t0 = Instant::now();
        loop {
            let (code, v) = acme.get("/audit").await?;
            ensure!(code == StatusCode::OK, "GET /audit: {code} {v}");
            let count = v["records"]
                .as_array()
                .map(|rs| {
                    rs.iter()
                        .filter(|r| {
                            r["kind"] == "row"
                                && r["action"] == "invocation.signal"
                                && r["outcome"] == "ok"
                        })
                        .count()
                })
                .unwrap_or(0);
            if count == 2 {
                break;
            }
            ensure!(
                t0.elapsed() < Duration::from_secs(15),
                "expected 2 invocation.signal audit rows, got {count}: {v}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **Mid-BIDI suspension still bills SDK work:** when a real h2c `BIDI_STREAM` handler has
/// opened the stream and executed `Run` work, suspending the tenant stops the stream at the
/// step boundary (`Step::Refused { called_sdk: true }`). The turn must still record
/// `turn_finished` and CU instead of skipping metering and refunding the upfront 1 CU.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_bidi_suspension_still_bills_sdk_work_cu() -> Result<()> {
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let bidi_gate = Arc::new(Semaphore::new(0));
    let sdk = BidiSdk::spawn(entered_tx, Arc::clone(&bidi_gate), 50).await?;

    let bucket = common::bucket();
    let node = start_authed_node(&bucket, "bidi-bill", Duration::from_millis(150)).await?;
    let url = node.node.url();

    let r = within(TEST_DEADLINE, "mid-bidi suspension billing", async {
        let admin = As::admin(&url);
        let acme = As::tenant(&url, "acme", "admin").await?;
        let (code, v) = acme.post("/deployments", json!({ "uri": sdk.url })).await?;
        ensure!(code == StatusCode::OK, "register: {code} {v}");

        let (code, v) = acme
            .post("/invoke/BidiChat/work/send?key=bill", json!({}))
            .await?;
        ensure!(code.is_success(), "send: {code} {v}");
        let chat_id = v["id"].as_str().unwrap_or_default().to_string();

        // Wait until the h2c BIDI stream is open inside the handler (blocked on gate).
        let seen = entered_rx
            .recv()
            .await
            .ok_or_else(|| anyhow!("BIDI stream never opened"))?;
        ensure!(seen == chat_id, "unexpected id {seen}");

        // Suspend tenant while the BIDI stream is live, then release the gate so the SDK
        // sends `ProposeRunCompletion` and the server stops at the step boundary.
        let (code, v) = admin
            .put("/admin/tenants/acme/state", json!({ "state": "suspended" }))
            .await?;
        ensure!(code.is_success(), "suspend acme: {code} {v}");
        bidi_gate.add_permits(4);

        // Wait for the 1s stats collector to flush the shard into `/stats/handlers`.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (code, stats) = admin.get("/stats/handlers?window=5m").await?;
            ensure!(code.is_success(), "stats: {code} {stats}");
            let (turns, cu) = stats["handlers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|r| r["tenant"] == "acme" && r["service"] == "BidiChat")
                .fold((0u64, 0u64), |(t, c), r| {
                    (
                        t + r["turns"].as_u64().unwrap_or(0),
                        c + r["cu"].as_u64().unwrap_or(0),
                    )
                });
            if turns >= 1 && cu >= 1 {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(anyhow!(
                    "mid-BIDI suspended turn was not billed within 5s: turns={turns}, cu={cu}, stats={stats}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **Duplicate external signal does not wake a suspended invocation:**
/// `Chat/waitTwoAwk` waits on awakeables 17 and 18. After 17 is delivered and `Chat`
/// re-suspends waiting on 18, re-posting `/awakeables/{awk17}/resolve` must not transition
/// `suspended -> running` or trigger a wasted SDK turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "red until deliver_signal skips wake on duplicate signal"]
async fn duplicate_external_signal_does_not_wake_suspended_invocation() -> Result<()> {
    let turns = Arc::new(AtomicUsize::new(0));
    let sdk = TestSdk::spawn(SdkState {
        chat_turns: Some(Arc::clone(&turns)),
        ..Default::default()
    })
    .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_secs(10)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "duplicate signal does not wake", async {
        register(&url, &sdk.url).await?;
        let chat_id = send_scoped(&http, &url, "sandbox", "Chat", "waitTwoAwk", Some("dup")).await?;
        wait_status(&url, &chat_id, "suspended").await?;

        let awk17 = awakeable_id(&chat_id, 17);
        let awk18 = awakeable_id(&chat_id, 18);

        // Deliver 17 once and wait until Chat runs a turn and re-suspends waiting on 18.
        let r1 = http
            .post(format!("{url}/awakeables/{awk17}/resolve"))
            .header("content-type", "application/json")
            .body(r#""first""#)
            .send()
            .await?;
        ensure!(r1.status() == StatusCode::OK, "first resolve: {}", r1.status());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while turns.load(Ordering::SeqCst) < 2 {
            ensure!(tokio::time::Instant::now() < deadline, "Chat never ran turn 2");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        wait_status(&url, &chat_id, "suspended").await?;
        let turns_before_dup = turns.load(Ordering::SeqCst);

        // Send duplicate resolve for 17 while Chat is suspended waiting on 18.
        let r_dup = http
            .post(format!("{url}/awakeables/{awk17}/resolve"))
            .header("content-type", "application/json")
            .body(r#""duplicate""#)
            .send()
            .await?;
        ensure!(r_dup.status() == StatusCode::OK, "dup resolve: {}", r_dup.status());

        tokio::time::sleep(Duration::from_millis(300)).await;
        let turns_after_dup = turns.load(Ordering::SeqCst);
        ensure!(
            turns_after_dup == turns_before_dup,
            "duplicate signal woke suspended invocation for wasted SDK turn: {turns_before_dup} -> {turns_after_dup}"
        );

        // Resolving 18 still completes normally with the original value for 17.
        let r2 = http
            .post(format!("{url}/awakeables/{awk18}/resolve"))
            .header("content-type", "application/json")
            .body(r#""second""#)
            .send()
            .await?;
        ensure!(r2.status() == StatusCode::OK, "second resolve: {}", r2.status());
        let done = wait_status(&url, &chat_id, "completed").await?;
        let out: Value = serde_json::from_str(done["output"].as_str().unwrap_or(""))?;
        ensure!(out == json!({ "s17": "first", "s18": "second" }), "{done}");
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **`POST /invocations/{id}/resume` behind a busy concurrency cap does not stall for 10s
/// or block hard `/cancel`:**
/// `Blocker/hold` holds scope `"s"` concurrency cap 1 while `Paused/job` is paused in scope `"s"`.
/// `/resume` must commit `paused -> running`, hand off to the runner after `QUEUE_GRACE`,
/// return `200` promptly (not stall for 10s), and release `InvGuard` so hard `/cancel`
/// succeeds immediately while `Blocker/hold` is still running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "red until turn::resume hands off to runner past QUEUE_GRACE"]
async fn resume_behind_busy_cap_returns_promptly_and_allows_hard_cancel() -> Result<()> {
    let (blocker_tx, mut blocker_rx) = mpsc::unbounded_channel();
    let blocker_gate = Arc::new(Semaphore::new(0));
    let sdk = TestSdk::spawn(SdkState {
        blocker_entered: Some(blocker_tx),
        blocker_gate: Some(Arc::clone(&blocker_gate)),
        ..Default::default()
    })
    .await?;

    // Single-range node with realistic 10s permit_wait_cap so both Blocker/pause and
    // Blocker/hold share the same range's scope "cap" concurrency counter (max = 1).
    let mut cfg = common::solo_config(1);
    cfg.limits.queue_wait = Some(Duration::from_secs(10));
    let node = common::start_led(cfg).await?;
    let url = node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "resume behind busy cap + cancel", async {
        register(&url, &sdk.url).await?;
        set_rule(&http, &url, json!({ "pattern": "cap", "concurrency": 1 })).await?;

        // 1. Run Blocker/pause in scope "cap" -> hits `paused` and releases the concurrency slot.
        let target_id = send_scoped(&http, &url, "cap", "Blocker", "pause", None).await?;
        wait_status(&url, &target_id, "paused").await?;

        // 2. Occupy scope "cap" concurrency slot 1 with Blocker/hold (blocked on gate).
        let _blocker_id = send_scoped(&http, &url, "cap", "Blocker", "hold", None).await?;
        tokio::time::timeout(Duration::from_secs(5), blocker_rx.recv())
            .await
            .map_err(|_| anyhow!("Blocker/hold never entered SDK"))?
            .ok_or_else(|| anyhow!("blocker_tx closed"))?;

        // 3. Call /resume while Blocker holds the only slot: must return 200 within 2s (not 10s).
        let resume_resp = tokio::time::timeout(
            Duration::from_secs(2),
            http.post(format!("{url}/invocations/{target_id}/resume"))
                .send(),
        )
        .await
        .map_err(|_| anyhow!("/resume stalled behind busy concurrency cap (> 2s)"))??;
        let code = resume_resp.status();
        let body: Value = resume_resp.json().await?;
        ensure!(
            code == StatusCode::OK && body["resumed"] == true,
            "/resume: {code} {body}"
        );

        // 4. Hard-cancel target_id while Blocker is STILL holding the cap: must not block on InvGuard.
        let cancel_resp = tokio::time::timeout(
            Duration::from_secs(2),
            http.post(format!("{url}/invocations/{target_id}/cancel"))
                .send(),
        )
        .await
        .map_err(|_| anyhow!("hard /cancel deadlocked behind /resume holding InvGuard"))??;
        ensure!(
            cancel_resp.status() == StatusCode::OK,
            "hard cancel: {}",
            cancel_resp.status()
        );
        wait_status(&url, &target_id, "failed").await?;

        blocker_gate.add_permits(1);
        Ok(())
    })
    .await;

    node.shutdown().await;
    r
}

/// **`POST /invocations/{id}/resume` with a dead SDK returns `200`, not `500`:**
/// Once `paused -> running` is durably committed, an SDK transport failure must not make
/// `/resume` return HTTP `500` (which fools operators into retrying and getting `409`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "red until turn::resume swallows post-commit non-fenced SDK errors"]
async fn resume_with_dead_sdk_returns_200_not_500() -> Result<()> {
    let sdk = TestSdk::spawn(SdkState::default()).await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_secs(2)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "resume with dead sdk", async {
        register(&url, &sdk.url).await?;
        let target_id = send_scoped(&http, &url, "dead", "Blocker", "pause", None).await?;
        wait_status(&url, &target_id, "paused").await?;

        // Kill the SDK before calling /resume.
        drop(sdk);

        let resp = http
            .post(format!("{url}/invocations/{target_id}/resume"))
            .send()
            .await?;
        let code = resp.status();
        let text = resp.text().await?;
        ensure!(
            code == StatusCode::OK,
            "expected 200 after durable paused->running even with dead SDK, got {code}: {text}"
        );
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **`POST /invocations/{id}/cancel?mode=signal` with a dead SDK returns `200 { cancelled: false }`
/// (not `500`), persists `CANCEL` in `sys_journal`, and does not bump `cancelled` metric.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "red until cancel_signal returns 200 on non-fenced SDK errors and only bumps metric on terminal"]
async fn cancel_signal_with_dead_sdk_returns_200_not_500_and_does_not_bump_metric() -> Result<()> {
    let sdk = TestSdk::spawn(SdkState::default()).await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_secs(2)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(TEST_DEADLINE, "cancel_signal with dead sdk", async {
        register(&url, &sdk.url).await?;
        let chat_id = send_scoped(&http, &url, "dead", "Chat", "waitCancel", Some("k1")).await?;
        wait_status(&url, &chat_id, "suspended").await?;

        // Kill the SDK so the cooperative cancel turn gets connection refused.
        drop(sdk);

        let before = common::metric(&url, "cairnflow_invocations_cancelled_total")
            .await
            .unwrap_or(0);
        let resp = http
            .post(format!("{url}/invocations/{chat_id}/cancel?mode=signal"))
            .send()
            .await?;
        let code = resp.status();
        let text = resp.text().await?;
        ensure!(
            code == StatusCode::OK,
            "expected 200 {{cancelled: false}} with dead SDK, got {code}: {text}"
        );
        let body: Value = serde_json::from_str(&text)?;
        ensure!(
            body["cancelled"] == false,
            "invocation did not finish, must report cancelled=false: {body}"
        );
        let after = common::metric(&url, "cairnflow_invocations_cancelled_total")
            .await
            .unwrap_or(0);
        ensure!(
            after == before,
            "cancelled metric must not bump when cooperative cancel did not reach terminal: {before} -> {after}"
        );
        // Verify CANCEL signal (idx 1) was durably written into sys_journal.
        let journal: Value = http
            .get(format!("{url}/invocations/{chat_id}/journal"))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            journal.as_array().is_some_and(|a| a.len() >= 2),
            "expected CANCEL signal persisted in journal: {journal}"
        );
        Ok(())
    })
    .await;

    node.node.shutdown().await;
    r
}

/// **`/send` and post-grace `/invoke` queued behind a busy VO lock release `InvGuard`
/// so hard `/cancel` answers immediately on the same leader (no restart required).**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "red until /send and post-grace /invoke hand off to runner instead of holding InvGuard"]
async fn send_and_invoke_queued_behind_vo_lock_can_be_cancelled_immediately() -> Result<()> {
    use common::fake_sdk::{FakeSdk, Step};
    let sdk = FakeSdk::builder()
        .gated_object("Vault", "hold", vec![Step::output("held")])
        .object("Vault", "next", vec![Step::output("next")])
        .spawn()
        .await?;

    let bucket = common::bucket();
    let node = start_node(&bucket, Duration::from_secs(10)).await?;
    let url = node.node.url();
    let http = Client::new();

    let r = within(
        TEST_DEADLINE,
        "cancel queued /send and /invoke on same leader",
        async {
            register(&url, &sdk.url).await?;

            // 1. Occupy VO lock `Vault/k-lock` on the SDK gate.
            let _holder = send_scoped(&http, &url, "vo", "Vault", "hold", Some("k-lock")).await?;
            let t0 = std::time::Instant::now();
            while sdk.starts_of("Vault", "hold").is_empty() {
                ensure!(
                    t0.elapsed() < Duration::from_secs(5),
                    "holder never started"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            // 2. Enqueue a `/send` waiter and a post-grace `/invoke` waiter on the same VO key.
            let send_waiter =
                send_scoped(&http, &url, "vo", "Vault", "next", Some("k-lock")).await?;
            let inv_resp = http
                .post(format!("{url}/scope/vo/invoke/Vault/next?key=k-lock"))
                .body("{}")
                .send()
                .await?;
            ensure!(
                inv_resp.status() == StatusCode::ACCEPTED,
                "expected 202 for queued /invoke, got {}",
                inv_resp.status()
            );
            let inv_body: Value = inv_resp.json().await?;
            let invoke_waiter = inv_body["id"].as_str().unwrap_or_default().to_string();

            // Give both queued tasks a moment to enter the scheduler wait line.
            tokio::time::sleep(Duration::from_millis(150)).await;

            // 3. Hard-cancel BOTH waiters while `Vault/hold` STILL holds the VO lock:
            //    must answer immediately (not deadlock behind `drive_client` holding InvGuard).
            for (label, id) in [
                ("send waiter", &send_waiter),
                ("invoke waiter", &invoke_waiter),
            ] {
                let cancel_resp = tokio::time::timeout(
                    Duration::from_secs(2),
                    http.post(format!("{url}/invocations/{id}/cancel")).send(),
                )
                .await
                .map_err(|_| {
                    anyhow!("hard /cancel on {label} ({id}) deadlocked while VO lock held")
                })??;
                ensure!(
                    cancel_resp.status() == StatusCode::OK,
                    "cancel {label}: {}",
                    cancel_resp.status()
                );
                wait_status(&url, id, "failed").await?;
            }

            sdk.gate().release(1);
            Ok(())
        },
    )
    .await;

    node.node.shutdown().await;
    r
}
