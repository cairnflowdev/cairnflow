// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! External signals and awakeable resolution (`POST /awakeables/{id}/resolve`,
//! `POST /invocations/{id}/signal`, `POST /invocations/{id}/cancel?mode=signal`).
//!
//! Covers:
//! - Budget throttling (`Rate` / `Concurrency`) must never silently drop an
//!   awakeable or external signal while returning HTTP 200.
//! - Concurrent resolves arriving while the target invocation is still running
//!   must be recorded durably without blocking or overwriting each other, and
//!   must survive immediate post-turn rate throttling.
//! - Resolving an awakeable returns immediately once durable instead of holding
//!   the HTTP caller open for the target's resumed turn.
//! - Cooperative cancel (`?mode=signal`) does not drop `CANCEL` when throttled.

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
    bytes::Bytes,
    cairn_protocol::{pb, Message},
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
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    },
    tokio::{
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
                ],
                contract: Default::default(),
            },
            ServiceManifest {
                name: "Blocker".into(),
                ty: ServiceType::Service,
                handlers: vec![HandlerManifest {
                    name: "hold".into(),
                    ty: None,
                    contract: Default::default(),
                }],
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
    let mut idx_signals: BTreeMap<u32, String> = BTreeMap::new();
    for frame in incoming {
        match cairn_protocol::decode(&frame).expect("valid protocol frame") {
            Message::Start(s) => {
                debug_id = s.id.iter().map(|b| format!("{b:02x}")).collect();
            }
            Message::Signal(sig) => {
                if let Some(pb::signal_notification_message::SignalId::Idx(i)) = &sig.signal_id {
                    let val = match &sig.result {
                        Some(pb::signal_notification_message::Result::Value(v)) => {
                            String::from_utf8_lossy(&v.content).into_owned()
                        }
                        Some(pb::signal_notification_message::Result::Failure(f)) => {
                            format!("err:{}:{}", f.code, f.message)
                        }
                        _ => "void".into(),
                    };
                    idx_signals.insert(*i, val);
                }
            }
            _ => {}
        }
    }

    let out = match (service.as_str(), handler.as_str()) {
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
                vec![
                    output(format!("{{\"got\":{v}}}").as_bytes()),
                    Message::End(pb::EndMessage {}),
                ]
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
                vec![
                    output(format!("{{\"s17\":{v17},\"s18\":{v18}}}").as_bytes()),
                    Message::End(pb::EndMessage {}),
                ]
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
#[ignore = "red until durable external-signal delivery"]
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
#[ignore = "red until durable external-signal delivery"]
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
#[ignore = "red until durable external-signal delivery"]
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
#[ignore = "red until durable external-signal delivery"]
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
