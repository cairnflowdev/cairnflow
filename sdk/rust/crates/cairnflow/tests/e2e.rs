// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests against the real `cairnflow` runtime binary in both `REQUEST_RESPONSE`
//! and `BIDI_STREAM` modes with verified request identity (`GET /identity`).

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairnflow::prelude::*;
use cairnflow::{Client, ClientError};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn runtime_binary() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("CAIRNFLOW_BINARY") {
        let pb = PathBuf::from(p);
        if pb.exists() {
            return Some(pb);
        }
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../..");
    let candidate = root.join("target/debug/cairnflow");
    if candidate.exists() {
        Some(candidate)
    } else if std::env::var("CAIRNFLOW_E2E_REQUIRE").as_deref() == Ok("1") {
        panic!(
            "missing runtime binary {}; build with `cargo build --bin cairnflow`",
            candidate.display()
        );
    } else {
        None
    }
}

struct RunningNode {
    child: Child,
    url: String,
    admin_key: String,
    _data_dir: PathBuf,
}

impl Drop for RunningNode {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self._data_dir);
    }
}

async fn start_runtime(bin: &PathBuf) -> RunningNode {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let uniq = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let data_dir = std::env::temp_dir().join(format!("cairn-rust-e2e-{uniq}"));
    std::fs::create_dir_all(&data_dir).expect("create temp data dir");

    let admin_key = format!("cf_rust_e2e_{uniq:032x}");
    let identity_master = format!("rust-e2e-identity-master-secret-{uniq:032x}");

    let mut child = Command::new(bin)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--tick-interval-ms",
            "50",
            "--port",
            "0",
            "--node-id",
            "rust-e2e",
        ])
        .env("CAIRNFLOW_ADMIN_KEY", &admin_key)
        .env("CAIRNFLOW_IDENTITY_MASTER", &identity_master)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn cairnflow binary");

    let stdout = child.stdout.take().expect("stdout");
    let stderr = child.stderr.take().expect("stderr");

    let (url_tx, url_rx) = oneshot::channel::<String>();
    let url_tx = Arc::new(std::sync::Mutex::new(Some(url_tx)));

    for stream in [
        Box::new(stdout) as Box<dyn std::io::Read + Send>,
        Box::new(stderr) as Box<dyn std::io::Read + Send>,
    ] {
        let tx = url_tx.clone();
        std::thread::spawn(move || {
            let reader = BufReader::new(stream);
            for line in reader.lines().map_while(Result::ok) {
                if let Some(idx) = line.find("listening on http://") {
                    let rest = &line[idx + "listening on ".len()..];
                    let addr = rest.split_whitespace().next().unwrap_or(rest).to_string();
                    if let Some(sender) = tx.lock().unwrap().take() {
                        let _ = sender.send(addr);
                    }
                }
            }
        });
    }

    let url = tokio::time::timeout(Duration::from_secs(30), url_rx)
        .await
        .expect("runtime startup timeout")
        .expect("runtime exited before listening");

    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(r) = http.get(format!("{url}/health")).send().await {
            if r.status().is_success() {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "runtime /health did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    RunningNode {
        child,
        url,
        admin_key,
        _data_dir: data_dir,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Order {
    amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Receipt {
    receipt: String,
    total: i64,
}

struct E2eOrders {
    charges: Arc<AtomicUsize>,
}

#[cairnflow::object(name = "OrderService")]
impl E2eOrders {
    #[handler]
    async fn submit(&self, ctx: ObjectContext<'_>, order: Order) -> HandlerResult<Receipt> {
        if order.amount <= 0 {
            return Err(TerminalError::with_code(400, "amount must be positive").into());
        }
        let total = ctx.get::<i64>("total").await?.unwrap_or(0);
        ctx.sleep(Duration::from_millis(50)).await?;
        let charges = self.charges.clone();
        let amount = order.amount;
        let mut span = ctx
            .trace()
            .enter_with("charge_order", &serde_json::json!({"amount": amount}));
        ctx.log().info("charging order");
        let receipt: String = ctx
            .run("charge", move |rc| async move {
                let _inner = rc.trace().enter("payment_gateway");
                charges.fetch_add(1, Ordering::SeqCst);
                Ok(format!("rcpt-{amount}"))
            })
            .await?;
        span.set_attr("receipt", &receipt);
        span.finish();
        let next = total + order.amount;
        ctx.set("total", &next)?;
        Ok(Receipt {
            receipt,
            total: next,
        })
    }

    #[shared]
    async fn total(&self, ctx: SharedObjectContext<'_>) -> HandlerResult<i64> {
        Ok(ctx.get::<i64>("total").await?.unwrap_or(0))
    }
}

struct E2eSignup;

#[cairnflow::workflow(name = "Signup")]
impl E2eSignup {
    #[main]
    async fn run(&self, ctx: WorkflowContext<'_>, email: String) -> HandlerResult<String> {
        let code = ctx.promise::<String>("code").get().await?;
        Ok(format!("{email}:{code}"))
    }

    #[shared]
    async fn verify(&self, ctx: SharedWorkflowContext<'_>, code: String) -> HandlerResult<()> {
        ctx.promise::<String>("code").resolve(&code).await
    }
}

async fn run_e2e_mode(bin: &PathBuf, bidi: bool) {
    let node = start_runtime(bin).await;
    let http = reqwest::Client::new();

    // Fetch the runtime's Ed25519 request identity key ID (GET /identity).
    let id_resp: serde_json::Value = http
        .get(format!("{}/identity", node.url))
        .header("authorization", format!("Bearer {}", node.admin_key))
        .send()
        .await
        .expect("GET /identity")
        .error_for_status()
        .expect("GET /identity 200")
        .json()
        .await
        .expect("parse /identity");

    let kids: Vec<String> = id_resp["keys"]
        .as_array()
        .expect("identity keys array")
        .iter()
        .filter_map(|v| {
            v.as_str().map(ToString::to_string).or_else(|| {
                v.get("kid")
                    .and_then(|k| k.as_str())
                    .map(ToString::to_string)
            })
        })
        .collect();
    assert!(
        !kids.is_empty(),
        "expected at least one identity kid in {id_resp}"
    );

    let charges = Arc::new(AtomicUsize::new(0));
    let ep = Endpoint::builder()
        .bind(E2eOrders {
            charges: charges.clone(),
        })
        .bind(E2eSignup)
        .bidi(bidi)
        .identity_keys(kids)
        .build()
        .expect("build verified endpoint");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind sdk");
    let sdk_addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = HttpServer::new(ep)
            .serve_with_listener(listener, async move {
                let _ = stop_rx.await;
            })
            .await;
    });

    // Register the Rust SDK deployment with the runtime.
    let reg = http
        .post(format!("{}/deployments", node.url))
        .header("authorization", format!("Bearer {}", node.admin_key))
        .json(&serde_json::json!({ "uri": format!("http://{sdk_addr}") }))
        .send()
        .await
        .expect("POST /deployments");
    let reg_status = reg.status();
    let reg_body = reg.text().await.unwrap_or_default();
    assert!(
        reg_status.is_success(),
        "register deployment failed ({reg_status}): {reg_body}"
    );

    // Invoke through the Rust HTTP Client!
    eprintln!("e2e(bidi={bidi}): registered deployment at {sdk_addr}");
    let client = Client::builder(&node.url)
        .api_key(&node.admin_key)
        .timeout(Duration::from_secs(15))
        .build();

    let r1: Receipt = client
        .object("OrderService", "order-1")
        .call_with(
            "submit",
            &Order { amount: 40 },
            cairnflow::InvokeOptions::new().timeout(Duration::from_secs(10)),
        )
        .await
        .expect("first submit");
    eprintln!("e2e(bidi={bidi}): r1 ok");
    assert_eq!(
        r1,
        Receipt {
            receipt: "rcpt-40".into(),
            total: 40
        }
    );

    let r2: Receipt = client
        .object("OrderService", "order-1")
        .call("submit", &Order { amount: 60 })
        .await
        .expect("second submit");
    assert_eq!(
        r2,
        Receipt {
            receipt: "rcpt-60".into(),
            total: 100
        }
    );
    assert_eq!(charges.load(Ordering::SeqCst), 2);

    // Shared handler reads accumulated state.
    let total: i64 = client
        .object("OrderService", "order-1")
        .call("total", &())
        .await
        .expect("shared total");
    assert_eq!(total, 100);

    // Terminal error surfaces as ClientError::InvocationFailed(400).
    let err = client
        .object("OrderService", "order-1")
        .call::<_, Receipt>("submit", &Order { amount: -1 })
        .await
        .unwrap_err();
    match err {
        ClientError::InvocationFailed { code, .. } => assert_eq!(code, 400),
        other => panic!("expected InvocationFailed(400), got {other:?}"),
    }

    // Workflow + durable promise resolved via shared handler.
    let wf = client.workflow("Signup", "user-42");
    let handle = wf
        .send("run", &"alice@example.com".to_string())
        .await
        .expect("start workflow");
    wf.call::<_, ()>("verify", &"998877".to_string())
        .await
        .expect("verify promise");
    let wf_out: String = handle
        .attach(Some(Duration::from_secs(10)))
        .await
        .expect("attach workflow");
    assert_eq!(wf_out, "alice@example.com:998877");

    // Verify `$trace` spans emitted by E2eOrders::submit are served at `/invocations/{id}/spans`.
    let sent = client
        .object("OrderService", "order-spans")
        .send("submit", &Order { amount: 7 })
        .await
        .expect("send order for spans");
    let _: Receipt = sent
        .attach(Some(Duration::from_secs(10)))
        .await
        .expect("attach order for spans");
    let spans_resp = http
        .get(format!("{}/invocations/{}/spans", node.url, sent.id()))
        .bearer_auth(&node.admin_key)
        .send()
        .await
        .expect("GET /invocations/{id}/spans");
    assert_eq!(spans_resp.status(), 200);
    let spans_json: serde_json::Value = spans_resp.json().await.expect("parse spans JSON");
    let spans = spans_json["spans"].as_array().expect("spans array");
    let root = spans
        .iter()
        .find(|s| s["name"] == "charge_order" && s["status"] == "ok")
        .unwrap_or_else(|| panic!("expected charge_order root span in {spans_json}"));
    assert_eq!(root["attrs"]["amount"], 7);
    assert_eq!(root["attrs"]["receipt"], "rcpt-7");
    let children = root["children"].as_array().expect("children array");
    assert!(
        children.iter().any(|c| {
            c["name"] == "payment_gateway"
                && c["status"] == "ok"
                && c["parent_id"] == root["span_id"]
        }),
        "expected nested payment_gateway child span in {spans_json}"
    );

    // Typed client: InvocationHandle::output(), SchedulesClient, QueuesClient + EnqueueOptions.
    let polled: Option<Receipt> = sent.output().await.expect("poll completed output");
    assert_eq!(polled.expect("output ready").total, 7);

    let sched = client
        .schedules()
        .put(
            "e2e-sched",
            &cairnflow::ScheduleDefinition {
                every_ms: Some(60_000),
                target: Some(cairnflow::ScheduleTarget {
                    service: "OrderService".to_string(),
                    handler: "submit".to_string(),
                    key: Some("sched-key".to_string()),
                }),
                input: Some(serde_json::json!({"amount": 1})),
                paused: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("schedules().put");
    assert_eq!(sched.name, "e2e-sched");
    assert!(sched.paused);
    let got_sched = client
        .schedules()
        .get("e2e-sched")
        .await
        .expect("schedules().get")
        .expect("schedule exists");
    assert_eq!(got_sched.name, "e2e-sched");
    let sched_list = client.schedules().list().await.expect("schedules().list");
    assert!(sched_list.schedules.iter().any(|s| s.name == "e2e-sched"));
    assert!(client
        .schedules()
        .delete("e2e-sched")
        .await
        .expect("schedules().delete"));

    let qv = client
        .queues()
        .put(
            "e2e-q",
            &cairnflow::QueueDefinition {
                target: Some(cairnflow::QueueTarget {
                    service: "OrderService".to_string(),
                    handler: "submit".to_string(),
                    key: Some("q-key".to_string()),
                }),
                paused: Some(true),
                ..Default::default()
            },
        )
        .await
        .expect("queues().put");
    assert_eq!(qv.name, "e2e-q");
    assert!(qv.paused);
    let ack = client
        .queue("e2e-q")
        .enqueue_with(
            &[cairnflow::QueueMessage {
                body: Some(serde_json::json!({"amount": 2})),
                ..Default::default()
            }],
            cairnflow::EnqueueOptions::new()
                .idempotency_key("rust-e2e-enq-1")
                .match_seq(0),
        )
        .await
        .expect("queue enqueue_with");
    assert_eq!(ack.start_seq, 0);
    assert_eq!(ack.end_seq, 1);
    let qlist = client.queues().list().await.expect("queues().list");
    assert!(qlist.queues.iter().any(|q| q.name == "e2e-q"));
    let qdel = client
        .queues()
        .delete("e2e-q")
        .await
        .expect("queues().delete");
    assert!(qdel.deleted || qdel.deleting);

    let _ = stop_tx.send(());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_real_runtime_rr_and_bidi() {
    let Some(bin) = runtime_binary() else {
        eprintln!("skipping e2e_real_runtime_rr_and_bidi: target/debug/cairnflow not built");
        return;
    };
    run_e2e_mode(&bin, false).await;
    run_e2e_mode(&bin, true).await;
}

async fn run_pull_e2e_mode(bin: &PathBuf, bidi: bool) {
    let node = start_runtime(bin).await;
    let http = reqwest::Client::new();

    // Fetch tenant Ed25519 request-identity public keys (verified inside the pull tunnel too!).
    let id_resp: serde_json::Value = http
        .get(format!("{}/identity", node.url))
        .header("authorization", format!("Bearer {}", node.admin_key))
        .send()
        .await
        .expect("GET /identity")
        .json()
        .await
        .expect("identity JSON");
    let kids: Vec<String> = id_resp["keys"]
        .as_array()
        .expect("keys array")
        .iter()
        .filter_map(|v| {
            v.as_str().map(ToString::to_string).or_else(|| {
                v.get("kid")
                    .and_then(|k| k.as_str())
                    .map(ToString::to_string)
            })
        })
        .collect();
    assert!(
        !kids.is_empty(),
        "runtime published no identity keys: {id_resp}"
    );

    let charges = Arc::new(AtomicUsize::new(0));
    let ep = Endpoint::builder()
        .bind(E2eOrders {
            charges: charges.clone(),
        })
        .bind(E2eSignup)
        .bidi(bidi)
        .identity_keys(kids)
        .build()
        .expect("build verified pull endpoint");

    // Bad API key must fail fast with PullError::Rejected(401) instead of spinning.
    let bad_err = ep
        .connect(
            &node.url,
            cairnflow::WorkerOptions::new("bad-pool").api_key("cf_wrong_key"),
        )
        .run_until(std::future::pending())
        .await
        .unwrap_err();
    match bad_err {
        cairnflow::PullError::Rejected { status, .. } => assert_eq!(status, 401),
        other => panic!("expected PullError::Rejected(401), got {other:?}"),
    }

    // Connect pull worker outbound — NO inbound TCP listener opened by the SDK!
    let pool = if bidi {
        "orders-pull-bidi"
    } else {
        "orders-pull-rr"
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let worker_ep = ep.clone();
    let worker_url = node.url.clone();
    let worker_key = node.admin_key.clone();
    let pool_str = pool.to_string();
    let worker_task = tokio::spawn(async move {
        worker_ep
            .connect(
                worker_url,
                cairnflow::WorkerOptions::new(pool_str)
                    .api_key(worker_key)
                    .max_concurrency(32),
            )
            .run_until(async move {
                let _ = stop_rx.await;
            })
            .await
            .expect("pull worker clean exit");
    });

    // Wait until auto-discovery registers `pull://<pool>`.
    let want_ep = format!("pull://{pool}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let deps: Vec<serde_json::Value> = http
            .get(format!("{}/deployments", node.url))
            .header("authorization", format!("Bearer {}", node.admin_key))
            .send()
            .await
            .expect("GET /deployments")
            .json()
            .await
            .expect("deployments JSON");
        if deps
            .iter()
            .any(|d| d["endpoint"].as_str() == Some(want_ep.as_str()))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "pull deployment {want_ep} did not register within 10s (got {deps:?})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let client = Client::builder(&node.url)
        .api_key(&node.admin_key)
        .timeout(Duration::from_secs(15))
        .build();

    let r1: Receipt = client
        .object("OrderService", "pull-order-1")
        .call("submit", &Order { amount: 45 })
        .await
        .expect("pull first submit");
    assert_eq!(
        r1,
        Receipt {
            receipt: "rcpt-45".into(),
            total: 45,
        }
    );

    let r2: Receipt = client
        .object("OrderService", "pull-order-1")
        .call("submit", &Order { amount: 55 })
        .await
        .expect("pull second submit");
    assert_eq!(
        r2,
        Receipt {
            receipt: "rcpt-55".into(),
            total: 100,
        }
    );
    assert_eq!(charges.load(Ordering::SeqCst), 2);

    let total: i64 = client
        .object("OrderService", "pull-order-1")
        .call("total", &())
        .await
        .expect("pull shared total");
    assert_eq!(total, 100);

    let wf = client.workflow("Signup", "pull-user-7");
    let handle = wf
        .send("run", &"bob@example.com".to_string())
        .await
        .expect("start pull workflow");
    wf.call::<_, ()>("verify", &"123456".to_string())
        .await
        .expect("verify pull promise");
    let wf_out: String = handle
        .attach(Some(Duration::from_secs(10)))
        .await
        .expect("attach pull workflow");
    assert_eq!(wf_out, "bob@example.com:123456");

    let _ = stop_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), worker_task)
        .await
        .expect("pull worker graceful shutdown timed out")
        .expect("pull worker join");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_real_runtime_pull_rr_and_bidi() {
    let Some(bin) = runtime_binary() else {
        eprintln!("skipping e2e_real_runtime_pull_rr_and_bidi: target/debug/cairnflow not built");
        return;
    };
    run_pull_e2e_mode(&bin, false).await;
    run_pull_e2e_mode(&bin, true).await;
}
