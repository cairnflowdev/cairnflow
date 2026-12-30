// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Pull-mode worker reverse tunnel integration tests (RFC 0009):
//! - single-node RR & BIDI execution over `GET /workers/connect` (`cairnflow.pull.v1`)
//! - revision reuse across identical replicas and immutable revision bump on manifest change
//! - rejection of `pull://` URIs on `POST /deployments` and auth/role enforcement
//! - worker disconnect + reconnect recovery for waiting invocations
//! - 2-node cluster 1-hop internal proxy (`POST /internal/pull/rr` & `GET /internal/pull/bidi`)

#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests outside deterministic simulation may use real sockets and timers"
)]

mod common;

use {
    anyhow::{anyhow, ensure, Result},
    bytes::Bytes,
    cairn_protocol::{decode as decode_frame, pb, FrameDecoder, Message, MessageType},
    cairn_server::{
        auth::AuthConfig,
        discovery::{DISCOVERY_V1, WIRE_MAX},
        identity::{self, Master},
        invoker::{encode_stream, invocation_content_type},
        tunnel::PULL_SUBPROTOCOL,
    },
    common::{
        key_on_partition, load_of, single_leaders, start_cluster_node_tweaked, start_led,
        test_config, wait_probe, within, ClusterNode, TEST_DEADLINE,
    },
    futures::{Sink, Stream},
    http::{header, Request, Response, StatusCode},
    http_body_util::{BodyExt, Full},
    hyper::body::Incoming,
    hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer},
    reqwest::Client,
    serde_json::{json, Value},
    std::{
        convert::Infallible,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpStream,
        sync::oneshot,
    },
    tokio_tungstenite::{
        tungstenite::{client::IntoClientRequest, Message as WsMessage},
        MaybeTlsStream, WebSocketStream,
    },
};

const BOOT_KEY: &str = "cf_test_pull_workers_bootstrap_key_01234";
const CLUSTER_SECRET: &str = "cf_test_pull_cluster_secret_32bytes!";
const TTL: Duration = Duration::from_secs(2);

/// Minimal HTTP/2-over-WebSocket test worker returning `prefix + input`.
struct TestPullWorker {
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
    close_code: Arc<std::sync::atomic::AtomicU16>,
}

impl TestPullWorker {
    async fn stop(mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(3), self.task).await;
    }

    async fn wait_closed(self, limit: Duration) -> Result<()> {
        tokio::time::timeout(limit, self.task)
            .await
            .map_err(|_| anyhow!("pull worker tunnel did not close within {limit:?}"))?
            .map_err(|e| anyhow!("pull worker task panicked: {e}"))?;
        Ok(())
    }

    async fn wait_closed_code(self, limit: Duration) -> Result<u16> {
        let code = Arc::clone(&self.close_code);
        self.wait_closed(limit).await?;
        Ok(code.load(std::sync::atomic::Ordering::Acquire))
    }
}

#[derive(Clone, Default)]
struct WorkerHooks {
    /// When `Some(kid)`, `/discover` advertises `requestIdentity: "v1"` and every `/invoke/`
    /// must carry valid `x-cairn-signature-scheme` + `x-cairn-jwt-v1` verifiable with `kid`
    /// AND must NEVER carry internal `ClusterSecret` HMAC headers.
    verify_identity_kid: Option<String>,
    /// Optional query parameter `&tenant=<t>`.
    tenant: Option<String>,
    /// Optional query parameter `&revision=<rev>`.
    revision: Option<String>,
    /// Optional query parameter `&activate=<true|false|force>`.
    activate: Option<String>,
    /// Optional number of initial `/invoke/` calls to reject with HTTP 401 before succeeding
    /// (verifies 1-hop BIDI/RR proxy propagates worker HTTP status errors).
    fail_first_invokes: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

struct ClientWsIo {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    buf: Bytes,
    eof: bool,
    close_code: Arc<std::sync::atomic::AtomicU16>,
}

impl AsyncRead for ClientWsIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.buf.is_empty() {
            let n = self.buf.len().min(out.remaining());
            out.put_slice(&self.buf.split_to(n));
            return Poll::Ready(Ok(()));
        }
        if self.eof {
            return Poll::Ready(Ok(()));
        }
        loop {
            match Pin::new(&mut self.ws).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(WsMessage::Close(frame)))) => {
                    if let Some(cf) = frame {
                        let code: u16 = cf.code.into();
                        self.close_code
                            .store(code, std::sync::atomic::Ordering::Release);
                    }
                    self.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Err(e))) => {
                    self.eof = true;
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        e.to_string(),
                    )));
                }
                Poll::Ready(Some(Ok(WsMessage::Binary(data)))) => {
                    if data.is_empty() {
                        continue;
                    }
                    let n = data.len().min(out.remaining());
                    out.put_slice(&data[..n]);
                    if n < data.len() {
                        self.buf = data.slice(n..);
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(_))) => continue,
            }
        }
    }
}

impl AsyncWrite for ClientWsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        match Pin::new(&mut self.ws).poll_ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    e.to_string(),
                )));
            }
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut self.ws)
            .start_send(WsMessage::Binary(Bytes::copy_from_slice(data)))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::BrokenPipe, e.to_string()))?;
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.ws)
            .poll_flush(cx)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::BrokenPipe, e.to_string()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.ws)
            .poll_close(cx)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::BrokenPipe, e.to_string()))
    }
}

async fn connect_test_worker(
    node_url: &str,
    api_key: &str,
    pool: &str,
    bidi: bool,
    service_name: &str,
    reply_prefix: &str,
) -> Result<TestPullWorker> {
    connect_test_worker_with(
        node_url,
        api_key,
        pool,
        bidi,
        service_name,
        reply_prefix,
        WorkerHooks::default(),
    )
    .await
}

async fn connect_test_worker_with(
    node_url: &str,
    api_key: &str,
    pool: &str,
    bidi: bool,
    service_name: &str,
    reply_prefix: &str,
    hooks: WorkerHooks,
) -> Result<TestPullWorker> {
    let mut ws_url = format!(
        "{}/workers/connect?pool={pool}",
        node_url.replacen("http://", "ws://", 1)
    );
    if let Some(ref t) = hooks.tenant {
        ws_url.push_str(&format!("&tenant={t}"));
    }
    if let Some(ref rev) = hooks.revision {
        ws_url.push_str(&format!("&revision={rev}"));
    }
    if let Some(ref act) = hooks.activate {
        ws_url.push_str(&format!("&activate={act}"));
    }
    let mut req = ws_url.into_client_request()?;
    req.headers_mut()
        .insert(header::AUTHORIZATION, format!("Bearer {api_key}").parse()?);
    req.headers_mut()
        .insert(header::SEC_WEBSOCKET_PROTOCOL, PULL_SUBPROTOCOL.parse()?);
    let (ws, _) = tokio_tungstenite::connect_async(req).await?;

    let mode = if bidi {
        "BIDI_STREAM"
    } else {
        "REQUEST_RESPONSE"
    };
    let mut manifest_val = json!({
        "protocolMode": mode,
        "minProtocolVersion": 1,
        "maxProtocolVersion": WIRE_MAX,
        "services": [{
            "name": service_name,
            "ty": "VIRTUAL_OBJECT",
            "handlers": [{ "name": "echo", "ty": "EXCLUSIVE" }]
        }]
    });
    if hooks.verify_identity_kid.is_some() {
        manifest_val["requestIdentity"] = json!("v1");
    }
    let manifest = Arc::new(manifest_val.to_string());
    let prefix = Arc::new(reply_prefix.to_string());
    let hooks = Arc::new(hooks);
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let close_code = Arc::new(std::sync::atomic::AtomicU16::new(0));
    let close_code_io = Arc::clone(&close_code);

    let task = tokio::spawn(async move {
        let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
            let manifest = Arc::clone(&manifest);
            let prefix = Arc::clone(&prefix);
            let hooks = Arc::clone(&hooks);
            async move {
                let path = req.uri().path().to_string();
                // Security invariant: internal ClusterSecret HMAC headers must NEVER reach workers.
                for forbidden in [
                    "x-cairn-timestamp",
                    "x-cairn-signature",
                    "x-cairn-content-sha256",
                ] {
                    if req.headers().contains_key(forbidden) {
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::INTERNAL_SERVER_ERROR)
                                .body(Full::new(Bytes::from(format!(
                                    "leaked internal header {forbidden}"
                                ))))
                                .unwrap(),
                        );
                    }
                }
                if let Some(ref kid) = hooks.verify_identity_kid {
                    let scheme = req
                        .headers()
                        .get(identity::SCHEME_HEADER)
                        .and_then(|v| v.to_str().ok());
                    let jwt = req
                        .headers()
                        .get(identity::JWT_HEADER)
                        .and_then(|v| v.to_str().ok());
                    let verified = scheme == Some(identity::SCHEME_V1)
                        && jwt.is_some_and(|tok| identity::verify(tok, kid).is_ok());
                    if !verified {
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::UNAUTHORIZED)
                                .body(Full::new(Bytes::from(
                                    "missing or invalid request identity",
                                )))
                                .unwrap(),
                        );
                    }
                }
                let resp = if path == "/discover" {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, DISCOVERY_V1)
                        .body(Full::new(Bytes::from((*manifest).clone())))
                        .unwrap()
                } else if path.starts_with("/invoke/") {
                    if let Some(ref fail_left) = hooks.fail_first_invokes {
                        let prev = fail_left.fetch_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |n| n.checked_sub(1),
                        );
                        if prev.is_ok() {
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .body(Full::new(Bytes::from("simulated transient 401")))
                                    .unwrap(),
                            );
                        }
                    }
                    let wire = req
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.rsplit_once(".v"))
                        .and_then(|(_, v)| v.parse::<u32>().ok())
                        .unwrap_or(1);
                    let ct = invocation_content_type(wire);
                    let mut body = req.into_body();
                    let dec = FrameDecoder::new();
                    let mut buf = bytes::BytesMut::new();
                    let mut input_bytes = Bytes::new();
                    let mut known_left: Option<u32> = None;
                    let mut replay_only = false;
                    while let Some(Ok(frame)) = body.frame().await {
                        if let Ok(data) = frame.into_data() {
                            buf.extend_from_slice(&data);
                            while let Ok(Some(f)) = dec.decode(&mut buf) {
                                match f.ty {
                                    MessageType::START => {
                                        if let Ok(Message::Start(st)) = decode_frame(&f) {
                                            known_left = Some(st.known_entries);
                                            replay_only = st.replay_only;
                                        }
                                    }
                                    MessageType::INPUT => {
                                        if let Ok(Message::Input(inp)) = decode_frame(&f) {
                                            if let Some(v) = inp.value {
                                                input_bytes = v.content;
                                            }
                                        }
                                        if let Some(ref mut k) = known_left {
                                            *k = k.saturating_sub(1);
                                        }
                                    }
                                    _ => {
                                        if let Some(ref mut k) = known_left {
                                            *k = k.saturating_sub(1);
                                        }
                                    }
                                }
                            }
                            if known_left == Some(0) {
                                break;
                            }
                        }
                    }
                    let out_bytes = if replay_only {
                        encode_stream(&[
                            Message::ReplayReport(pb::ReplayReportMessage {
                                matched: 1,
                                mismatch: false,
                                ..Default::default()
                            }),
                            Message::End(pb::EndMessage {}),
                        ])
                    } else {
                        let val: Value =
                            serde_json::from_slice(&input_bytes).unwrap_or(Value::Null);
                        let out_json = json!({
                            "prefix": prefix.as_str(),
                            "in": val,
                        });
                        encode_stream(&[
                            Message::Output(pb::OutputCommandMessage {
                                result: Some(pb::output_command_message::Result::Value(
                                    pb::Value {
                                        content: Bytes::from(out_json.to_string()),
                                        ..Default::default()
                                    },
                                )),
                                ..Default::default()
                            }),
                            Message::End(pb::EndMessage {}),
                        ])
                    };
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, ct)
                        .body(Full::new(out_bytes))
                        .unwrap()
                } else {
                    Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Full::new(Bytes::new()))
                        .unwrap()
                };
                Ok::<_, Infallible>(resp)
            }
        });
        let io = TokioIo::new(ClientWsIo {
            ws,
            buf: Bytes::new(),
            eof: false,
            close_code: close_code_io,
        });
        let mut h2 = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
        h2.timer(TokioTimer::new());
        let conn = h2.serve_connection(io, svc);
        tokio::pin!(conn);
        tokio::select! {
            _ = &mut conn => {}
            _ = stop_rx => {
                conn.as_mut().graceful_shutdown();
                let _ = tokio::time::timeout(Duration::from_secs(2), conn).await;
            }
        }
    });

    Ok(TestPullWorker {
        stop: Some(stop_tx),
        task,
        close_code,
    })
}

async fn wait_deployment_count(
    http: &Client,
    node_url: &str,
    api_key: &str,
    want_endpoint: &str,
    want_mode: Option<&str>,
) -> Result<Vec<Value>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let list: Vec<Value> = http
            .get(format!("{node_url}/deployments"))
            .bearer_auth(api_key)
            .send()
            .await?
            .json()
            .await?;
        let matched = list.iter().any(|d| {
            d["endpoint"].as_str() == Some(want_endpoint)
                && want_mode.is_none_or(|m| d["protocolMode"].as_str() == Some(m))
        });
        if matched {
            return Ok(list);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(anyhow!(
                "timed out waiting for deployment {want_endpoint} (mode={want_mode:?}); got {list:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn output_json(res: &Value) -> Value {
    res["output"]
        .as_str()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_else(|| res["output"].clone())
}

#[tokio::test]
async fn pull_single_node_rr_bidi_revision_reuse_and_security() -> Result<()> {
    within(TEST_DEADLINE, "pull single node", async {
        let mut cfg = test_config(cairn_server::node::NodeMode::single(1));
        cfg.auth = AuthConfig {
            required: true,
            admin_key: Some(BOOT_KEY.into()),
            ..Default::default()
        };
        let node = start_led(cfg).await?;
        let http = Client::new();

        // 1. `POST /deployments` must refuse `pull://` URIs.
        let bad_reg = http
            .post(format!("{}/deployments", node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "uri": "pull://orders" }))
            .send()
            .await?;
        ensure!(
            bad_reg.status() == StatusCode::BAD_REQUEST,
            "POST /deployments with pull:// must return 400, got {}",
            bad_reg.status()
        );

        // 2. An `invoke`-only key must get 403 on `GET /workers/connect`.
        let created_resp = http
            .post(format!("{}/admin/keys", node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "tenant": "default", "role": "invoke" }))
            .send()
            .await?;
        ensure!(
            created_resp.status() == StatusCode::OK,
            "create invoke key failed: {}",
            created_resp.status()
        );
        let created: Value = created_resp.json().await?;
        let invoke_key = created["secret"].as_str().expect("key secret");
        let ws_unauth = http
            .get(format!("{}/workers/connect?pool=orders", node.url()))
            .bearer_auth(invoke_key)
            .send()
            .await?;
        ensure!(
            ws_unauth.status() == StatusCode::FORBIDDEN,
            "invoke key on /workers/connect must return 403, got {}",
            ws_unauth.status()
        );

        // 3. Connect RR pull worker → auto-registers `pull://orders` and serves invocations.
        let w1 =
            connect_test_worker(&node.url(), BOOT_KEY, "orders", false, "PullObj", "rr-v1").await?;
        let deps1 = wait_deployment_count(
            &http,
            &node.url(),
            BOOT_KEY,
            "pull://orders",
            Some("REQUEST_RESPONSE"),
        )
        .await?;
        ensure!(
            deps1.len() == 1,
            "expected 1 deployment, got {}",
            deps1.len()
        );
        let dep1_id = deps1[0]["id"].as_str().unwrap().to_string();

        let res1: Value = http
            .post(format!("{}/invoke/PullObj/echo?key=k1", node.url()))
            .bearer_auth(invoke_key)
            .json(&json!("hello"))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            res1["status"] == "completed"
                && output_json(&res1) == json!({"prefix": "rr-v1", "in": "hello"}),
            "unexpected RR pull response: {res1}"
        );

        // 4. Second replica with identical manifest reuses the exact same `deployment.id`.
        let w2 =
            connect_test_worker(&node.url(), BOOT_KEY, "orders", false, "PullObj", "rr-v1").await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let deps2: Vec<Value> = http
            .get(format!("{}/deployments", node.url()))
            .bearer_auth(BOOT_KEY)
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            deps2.len() == 1 && deps2[0]["id"].as_str() == Some(dep1_id.as_str()),
            "second identical pull worker must reuse existing deployment id; got {deps2:?}"
        );

        // 5. Connect upgraded worker switching to BIDI_STREAM → mints new immutable revision.
        let w3 = connect_test_worker(&node.url(), BOOT_KEY, "orders", true, "PullObj", "bidi-v2")
            .await?;
        let deps3 = wait_deployment_count(
            &http,
            &node.url(),
            BOOT_KEY,
            "pull://orders",
            Some("BIDI_STREAM"),
        )
        .await?;
        ensure!(
            deps3.len() == 2,
            "expected 2 revisions, got {}",
            deps3.len()
        );

        let res2: Value = http
            .post(format!("{}/invoke/PullObj/echo?key=k2", node.url()))
            .bearer_auth(invoke_key)
            .json(&json!("world"))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            res2["status"] == "completed"
                && output_json(&res2) == json!({"prefix": "bidi-v2", "in": "world"}),
            "unexpected BIDI pull response: {res2}"
        );

        // 6. Disconnect BIDI worker, enqueue an invocation while offline, then reconnect → completes!
        w1.stop().await;
        w2.stop().await;
        w3.stop().await;

        let sent: Value = http
            .post(format!("{}/invoke/PullObj/echo/send?key=k3", node.url()))
            .bearer_auth(invoke_key)
            .json(&json!("after-reconnect"))
            .send()
            .await?
            .json()
            .await?;
        let inv_id = sent["id"].as_str().expect("invocation id").to_string();

        tokio::time::sleep(Duration::from_millis(150)).await;
        let w4 = connect_test_worker(&node.url(), BOOT_KEY, "orders", true, "PullObj", "bidi-v2")
            .await?;

        let attached: Value = http
            .post(format!(
                "{}/invocations/{inv_id}/attach?wait_ms=10000",
                node.url()
            ))
            .bearer_auth(invoke_key)
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            attached["status"] == "completed"
                && output_json(&attached) == json!({"prefix": "bidi-v2", "in": "after-reconnect"}),
            "queued invocation did not complete after worker reconnected: {attached}"
        );

        w4.stop().await;
        node.shutdown().await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn pull_multi_node_one_hop_proxy_rr_and_bidi() -> Result<()> {
    within(Duration::from_secs(60), "pull multi node", async {
        let shared = Arc::new(slatedb::object_store::memory::InMemory::new());
        let tweak = |cfg: &mut cairn_server::node::NodeConfig| {
            cfg.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                cluster_secret: Some(CLUSTER_SECRET.into()),
                ..Default::default()
            };
        };
        let alpha = start_cluster_node_tweaked(&shared, "alpha", 2, TTL, tweak).await?;
        let beta = start_cluster_node_tweaked(&shared, "beta", 2, TTL, tweak).await?;
        let nodes: [&ClusterNode; 2] = [&alpha, &beta];

        // Wait until the 2 ranges balance cleanly: 1 led by alpha, 1 led by beta.
        let deadline = cairn_server::balance::settle_for(TTL) + TTL * 8 + Duration::from_secs(10);
        let probe = wait_probe(&nodes, deadline, "balanced 2-node cluster", |p| {
            single_leaders(p).is_some_and(|m| load_of(&m, 2) == [1, 1])
        })
        .await?;
        let leaders = single_leaders(&probe).expect("balanced");
        let alpha_range = *leaders
            .iter()
            .find(|(_, idx)| **idx == 0)
            .expect("alpha range")
            .0;

        let http = Client::new();

        // 1. Connect an RR pull worker ONLY to `beta`. Invoke a key on `alpha`'s range directly
        //    on `alpha` → forces 1-hop `POST /internal/pull/rr` from alpha → beta → worker!
        let w_rr = connect_test_worker(
            &beta.node.url(),
            BOOT_KEY,
            "cross-rr",
            false,
            "CrossRr",
            "from-beta-rr",
        )
        .await?;
        wait_deployment_count(
            &http,
            &alpha.node.url(),
            BOOT_KEY,
            "pull://cross-rr",
            Some("REQUEST_RESPONSE"),
        )
        .await?;

        let key_rr = key_on_partition(&alpha.node, "CrossRr", alpha_range, "rr");
        let res_rr: Value = http
            .post(format!(
                "{}/invoke/CrossRr/echo?key={key_rr}",
                alpha.node.url()
            ))
            .bearer_auth(BOOT_KEY)
            .json(&json!("hop-rr"))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            res_rr["status"] == "completed"
                && output_json(&res_rr) == json!({"prefix": "from-beta-rr", "in": "hop-rr"}),
            "cross-node RR pull proxy failed: {res_rr}"
        );

        // 2. Connect a BIDI pull worker ONLY to `beta`. Invoke a key on `alpha`'s range directly
        //    on `alpha` → forces 1-hop `GET /internal/pull/bidi` WebSocket from alpha → beta → worker!
        let w_bidi = connect_test_worker(
            &beta.node.url(),
            BOOT_KEY,
            "cross-bidi",
            true,
            "CrossBidi",
            "from-beta-bidi",
        )
        .await?;
        wait_deployment_count(
            &http,
            &alpha.node.url(),
            BOOT_KEY,
            "pull://cross-bidi",
            Some("BIDI_STREAM"),
        )
        .await?;

        let key_bidi = key_on_partition(&alpha.node, "CrossBidi", alpha_range, "bidi");
        let res_bidi: Value = http
            .post(format!(
                "{}/invoke/CrossBidi/echo?key={key_bidi}",
                alpha.node.url()
            ))
            .bearer_auth(BOOT_KEY)
            .json(&json!("hop-bidi"))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            res_bidi["status"] == "completed"
                && output_json(&res_bidi) == json!({"prefix": "from-beta-bidi", "in": "hop-bidi"}),
            "cross-node BIDI pull proxy failed: {res_bidi}"
        );

        w_rr.stop().await;
        w_bidi.stop().await;
        alpha.node.shutdown().await;
        beta.node.shutdown().await;
        Ok(())
    })
    .await
}

/// Regression test covering review P0-1, P0-2, P0-3, P0-4:
/// - 2-node cluster with 1 range: `leader` owns the range, `zero_range` owns 0 ranges.
/// - Workers connect ONLY to `zero_range` and verify Ed25519 request identity (`x-cairn-jwt-v1`)
///   plus assert zero leakage of internal `ClusterSecret` HMAC headers.
/// - First BIDI invoke simulates HTTP 401 so we verify 1-hop BIDI proxy propagates open errors
///   (causing runtime retry -> second attempt succeeds).
/// - `zero_range.node.shutdown()` cleanly closes still-connected worker WebSockets promptly.
#[tokio::test]
async fn pull_multi_node_identity_zero_range_peer_and_shutdown_drain() -> Result<()> {
    within(
        Duration::from_secs(60),
        "pull multi-node identity + 0-range peer + shutdown drain",
        async {
            let shared = Arc::new(slatedb::object_store::memory::InMemory::new());
            let master = Master::new(&[0x5Au8; 32]).expect("identity master");
            let tweak = move |cfg: &mut cairn_server::node::NodeConfig| {
                cfg.auth = AuthConfig {
                    required: true,
                    admin_key: Some(BOOT_KEY.into()),
                    cluster_secret: Some(CLUSTER_SECRET.into()),
                    ..Default::default()
                };
                cfg.identity_master = Some(master.clone());
            };
            // Only 1 partition across 2 nodes → one node leads 1 range, the other leads 0 ranges!
            let alpha = start_cluster_node_tweaked(&shared, "alpha", 1, TTL, tweak.clone()).await?;
            let beta = start_cluster_node_tweaked(&shared, "beta", 1, TTL, tweak).await?;
            let nodes: [&ClusterNode; 2] = [&alpha, &beta];

            let deadline = TTL * 6 + Duration::from_secs(10);
            let probe = wait_probe(&nodes, deadline, "1-range cluster with 0-range peer", |p| {
                single_leaders(p).is_some_and(|m| m.len() == 1)
            })
            .await?;
            let leaders = single_leaders(&probe).expect("1 leader");
            let leader_idx = *leaders.values().next().expect("leader idx");
            let (leader, zero_range) = if leader_idx == 0 {
                (alpha, beta)
            } else {
                (beta, alpha)
            };

            let http = Client::new();
            let id_resp: Value = http
                .get(format!("{}/identity", leader.node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            let kid = id_resp["keys"][0]["kid"]
                .as_str()
                .expect("published identity kid")
                .to_string();

            // 1. Connect RR worker ONLY to `zero_range` (0 ranges) with strict Ed25519 JWT verify.
            let w_rr = connect_test_worker_with(
                &zero_range.node.url(),
                BOOT_KEY,
                "zero-rr",
                false,
                "ZeroRr",
                "verified-rr",
                WorkerHooks {
                    verify_identity_kid: Some(kid.clone()),
                    ..Default::default()
                },
            )
            .await?;
            wait_deployment_count(
                &http,
                &leader.node.url(),
                BOOT_KEY,
                "pull://zero-rr",
                Some("REQUEST_RESPONSE"),
            )
            .await?;

            let res_rr: Value = http
                .post(format!("{}/invoke/ZeroRr/echo?key=k1", leader.node.url()))
                .bearer_auth(BOOT_KEY)
                .json(&json!("signed-rr"))
                .send()
                .await?
                .json()
                .await?;
            ensure!(
                res_rr["status"] == "completed"
                    && output_json(&res_rr) == json!({"prefix": "verified-rr", "in": "signed-rr"}),
                "0-range peer RR proxy with Ed25519 identity failed: {res_rr}"
            );

            // 2. Connect BIDI worker ONLY to `zero_range` with strict Ed25519 JWT verify +
            //    simulated 401 on the first invoke to verify 1-hop BIDI open error propagation.
            let fail_once = Arc::new(std::sync::atomic::AtomicUsize::new(1));
            let w_bidi = connect_test_worker_with(
                &zero_range.node.url(),
                BOOT_KEY,
                "zero-bidi",
                true,
                "ZeroBidi",
                "verified-bidi",
                WorkerHooks {
                    verify_identity_kid: Some(kid),
                    fail_first_invokes: Some(Arc::clone(&fail_once)),
                    ..Default::default()
                },
            )
            .await?;
            wait_deployment_count(
                &http,
                &leader.node.url(),
                BOOT_KEY,
                "pull://zero-bidi",
                Some("BIDI_STREAM"),
            )
            .await?;

            let res_bidi: Value = http
                .post(format!("{}/invoke/ZeroBidi/echo?key=k2", leader.node.url()))
                .bearer_auth(BOOT_KEY)
                .json(&json!("signed-bidi"))
                .send()
                .await?
                .json()
                .await?;
            // First attempt got the propagated HTTP 401 from the worker → runtime schedules a retry.
            let res_bidi = if res_bidi["status"] == "completed" {
                res_bidi
            } else {
                let id = res_bidi["id"].as_str().expect("bidi invocation id");
                http.post(format!(
                    "{}/invocations/{id}/attach?wait_ms=10000",
                    leader.node.url()
                ))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?
            };
            ensure!(
                res_bidi["status"] == "completed"
                    && output_json(&res_bidi)
                        == json!({"prefix": "verified-bidi", "in": "signed-bidi"}),
                "0-range peer BIDI proxy with Ed25519 identity + 401 retry failed: {res_bidi}"
            );
            ensure!(
                fail_once.load(std::sync::atomic::Ordering::SeqCst) == 0,
                "expected simulated transient 401 to have fired"
            );

            // 3. Shut down `zero_range` while BOTH workers are still connected: both worker
            //    WebSockets must close promptly (RFC 0009 §5; no leaked tunnels/AppState).
            zero_range.node.shutdown().await;
            w_rr.wait_closed(Duration::from_secs(3)).await?;
            w_bidi.wait_closed(Duration::from_secs(3)).await?;

            leader.node.shutdown().await;
            Ok(())
        },
    )
    .await
}

/// Regression test covering review P1-2, P1-3, P2-5, multi-tenant isolation, and trial replay:
/// - Missing `Sec-WebSocket-Protocol: cairnflow.pull.v1` is rejected with 400.
/// - 4 concurrent replicas connecting to a brand-new pool create exactly 1 deployment revision.
/// - `GET /audit` records `"deployment.register"` for pull worker deployment creation.
/// - Two tenants (`acme` and `zeta`) connecting to the same pool name `"shared-pool"` are
///   strictly isolated.
/// - `POST /invocations/{id}/replay` succeeds against a pull-mode deployment.
#[tokio::test]
async fn pull_concurrent_replicas_audit_isolation_subprotocol_and_replay() -> Result<()> {
    within(
        TEST_DEADLINE,
        "pull concurrent replicas + audit + isolation + replay",
        async {
            let mut cfg = test_config(cairn_server::node::NodeMode::single(1));
            cfg.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                ..Default::default()
            };
            let node = start_led(cfg).await?;
            let http = Client::new();

            // 1. Missing `Sec-WebSocket-Protocol: cairnflow.pull.v1` must return HTTP 400.
            let ws_url = format!(
                "{}/workers/connect?pool=nosub",
                node.url().replacen("http://", "ws://", 1)
            );
            let mut bad_req = ws_url.into_client_request()?;
            bad_req
                .headers_mut()
                .insert(header::AUTHORIZATION, format!("Bearer {BOOT_KEY}").parse()?);
            let bad_res = tokio_tungstenite::connect_async(bad_req).await;
            match bad_res {
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                    ensure!(
                        resp.status() == StatusCode::BAD_REQUEST,
                        "expected 400 without Sec-WebSocket-Protocol, got {}",
                        resp.status()
                    );
                }
                other => {
                    return Err(anyhow!(
                        "expected HTTP 400 rejection without subprotocol, got {other:?}"
                    ));
                }
            }

            // 2. Connect 4 identical replicas simultaneously to a brand-new pool → exactly 1 revision!
            let url = node.url();
            let futs = (0..4).map(|_| {
                connect_test_worker(&url, BOOT_KEY, "burst", false, "BurstSvc", "burst-v1")
            });
            let workers: Vec<TestPullWorker> = futures::future::try_join_all(futs).await?;
            let deps = wait_deployment_count(
                &http,
                &node.url(),
                BOOT_KEY,
                "pull://burst",
                Some("REQUEST_RESPONSE"),
            )
            .await?;
            tokio::time::sleep(Duration::from_millis(150)).await;
            let deps_after: Vec<Value> = http
                .get(format!("{}/deployments", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            ensure!(
                deps.len() == 1 && deps_after.len() == 1,
                "4 concurrent replicas must create exactly 1 revision, got {}",
                deps_after.len()
            );

            // 3. Audit trail must record `deployment.register` for the pull worker deployment.
            let audit_resp: Value = http
                .get(format!("{}/audit?action=deployment.register", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            let audit_rows = audit_resp["records"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            ensure!(
                audit_rows.iter().any(|e| {
                    e["action"].as_str() == Some("deployment.register")
                        && e["kind"].as_str() == Some("done")
                        && e["outcome"].as_str() == Some("ok")
                        && e["target"]["pool"].as_str() == Some("burst")
                }),
                "expected deployment.register audit event for pull worker; got {audit_resp}"
            );

            // 4. Trial replay against the pull-mode deployment succeeds (`matches: true`).
            let inv: Value = http
                .post(format!("{}/invoke/BurstSvc/echo?key=rep1", node.url()))
                .bearer_auth(BOOT_KEY)
                .json(&json!("replay-me"))
                .send()
                .await?
                .json()
                .await?;
            ensure!(inv["status"] == "completed", "invoke failed: {inv}");
            let inv_id = inv["id"].as_str().expect("invocation id");
            let replay_resp = http
                .post(format!("{}/invocations/{inv_id}/replay", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?;
            ensure!(
                replay_resp.status() == StatusCode::OK,
                "trial replay over pull deployment failed: {}",
                replay_resp.status()
            );
            let replay_json: Value = replay_resp.json().await?;
            ensure!(
                replay_json["matches"] == true,
                "expected replay matches=true, got {replay_json}"
            );

            // 5. Multi-tenant isolation: `acme` and `zeta` both use pool `"shared-pool"`.
            let make_key = |tenant: &'static str, role: &'static str| {
                let http = http.clone();
                let url = node.url();
                async move {
                    let v: Value = http
                        .post(format!("{url}/admin/keys"))
                        .bearer_auth(BOOT_KEY)
                        .json(&json!({ "tenant": tenant, "role": role }))
                        .send()
                        .await?
                        .json()
                        .await?;
                    Ok::<String, anyhow::Error>(v["secret"].as_str().expect("secret").to_string())
                }
            };
            let acme_admin = make_key("acme", "admin").await?;
            let acme_invoke = make_key("acme", "invoke").await?;
            let zeta_admin = make_key("zeta", "admin").await?;
            let zeta_invoke = make_key("zeta", "invoke").await?;

            let w_acme = connect_test_worker(
                &node.url(),
                &acme_admin,
                "shared-pool",
                false,
                "SharedSvc",
                "from-acme",
            )
            .await?;
            let w_zeta = connect_test_worker(
                &node.url(),
                &zeta_admin,
                "shared-pool",
                false,
                "SharedSvc",
                "from-zeta",
            )
            .await?;
            wait_deployment_count(
                &http,
                &node.url(),
                &acme_admin,
                "pull://shared-pool",
                Some("REQUEST_RESPONSE"),
            )
            .await?;
            wait_deployment_count(
                &http,
                &node.url(),
                &zeta_admin,
                "pull://shared-pool",
                Some("REQUEST_RESPONSE"),
            )
            .await?;

            let res_acme: Value = http
                .post(format!("{}/invoke/SharedSvc/echo?key=k", node.url()))
                .bearer_auth(&acme_invoke)
                .json(&json!("ping"))
                .send()
                .await?
                .json()
                .await?;
            let res_zeta: Value = http
                .post(format!("{}/invoke/SharedSvc/echo?key=k", node.url()))
                .bearer_auth(&zeta_invoke)
                .json(&json!("ping"))
                .send()
                .await?
                .json()
                .await?;
            ensure!(
                output_json(&res_acme) == json!({"prefix": "from-acme", "in": "ping"}),
                "acme got wrong tenant output: {res_acme}"
            );
            ensure!(
                output_json(&res_zeta) == json!({"prefix": "from-zeta", "in": "ping"}),
                "zeta got wrong tenant output: {res_zeta}"
            );

            for w in workers {
                w.stop().await;
            }
            w_acme.stop().await;
            w_zeta.stop().await;
            node.shutdown().await;
            Ok(())
        },
    )
    .await
}

/// M3a.1: revoking an API key, suspending a tenant, or deleting a deployment synchronously
/// closes connected pull workers with explicit WS close codes `4401`, `4403`, and `4410`
/// (including cross-node via `POST /internal/registry/apply`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_worker_revocation_closes_with_4401_4403_4410_and_cross_node_sync() -> Result<()> {
    within(TEST_DEADLINE, "pull worker revocation close codes", async {
        let bucket = common::bucket();
        let node_a = start_cluster_node_tweaked(&bucket, "rev-a", 1, TTL, |c| {
            c.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                cluster_secret: Some(CLUSTER_SECRET.into()),
                ..Default::default()
            };
        })
        .await?;
        let node_b = start_cluster_node_tweaked(&bucket, "rev-b", 1, TTL, |c| {
            c.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                cluster_secret: Some(CLUSTER_SECRET.into()),
                ..Default::default()
            };
        })
        .await?;
        let http = Client::new();

        // Create tenant `acme` admin key on node_a.
        let k1: Value = http
            .post(format!("{}/admin/keys", node_a.node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "tenant": "acme", "role": "admin" }))
            .send()
            .await?
            .json()
            .await?;
        let k1_id = k1["id"].as_str().unwrap().to_string();
        let k1_secret = k1["secret"].as_str().unwrap().to_string();

        // Wait until node_b's refresh loop observes the newly created key.
        let wait_key_ready = |url: &str, secret: &str| {
            let http = http.clone();
            let url = url.to_string();
            let secret = secret.to_string();
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let r = http
                        .get(format!("{url}/auth/whoami"))
                        .bearer_auth(&secret)
                        .send()
                        .await?;
                    if r.status() == StatusCode::OK {
                        return Ok::<(), anyhow::Error>(());
                    }
                    ensure!(
                        tokio::time::Instant::now() < deadline,
                        "key did not propagate to {url}: {}",
                        r.status()
                    );
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        };
        wait_key_ready(&node_b.node.url(), &k1_secret).await?;

        // Connect worker to node_b using k1.
        let w1 = connect_test_worker(
            &node_b.node.url(),
            &k1_secret,
            "rev-pool",
            true,
            "RevSvc",
            "v1",
        )
        .await?;
        wait_deployment_count(
            &http,
            &node_a.node.url(),
            &k1_secret,
            "pull://rev-pool",
            Some("BIDI_STREAM"),
        )
        .await?;

        // Revoke k1 on node_a -> node_b must synchronously close w1 with 4401!
        let del = http
            .delete(format!("{}/admin/keys/{k1_id}", node_a.node.url()))
            .bearer_auth(BOOT_KEY)
            .send()
            .await?;
        ensure!(del.status().is_success(), "delete key: {}", del.status());
        let code_4401 = w1.wait_closed_code(Duration::from_secs(5)).await?;
        ensure!(
            code_4401 == 4401,
            "expected close code 4401, got {code_4401}"
        );

        // Create second key for acme, connect worker, then suspend acme -> 4403!
        let k2: Value = http
            .post(format!("{}/admin/keys", node_a.node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "tenant": "acme", "role": "admin" }))
            .send()
            .await?
            .json()
            .await?;
        let k2_secret = k2["secret"].as_str().unwrap().to_string();
        wait_key_ready(&node_b.node.url(), &k2_secret).await?;
        let w2 = connect_test_worker(
            &node_b.node.url(),
            &k2_secret,
            "rev-pool",
            true,
            "RevSvc",
            "v1",
        )
        .await?;

        let susp = http
            .put(format!("{}/admin/tenants/acme/state", node_a.node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "state": "suspended" }))
            .send()
            .await?;
        ensure!(susp.status().is_success(), "suspend: {}", susp.status());
        let code_4403 = w2.wait_closed_code(Duration::from_secs(5)).await?;
        ensure!(
            code_4403 == 4403,
            "expected close code 4403, got {code_4403}"
        );

        // Reactivate acme, attach worker to a non-current deployment, delete it -> 4410!
        let act = http
            .put(format!("{}/admin/tenants/acme/state", node_a.node.url()))
            .bearer_auth(BOOT_KEY)
            .json(&json!({ "state": "active" }))
            .send()
            .await?;
        ensure!(act.status().is_success());

        let w_old = connect_test_worker_with(
            &node_a.node.url(),
            &k2_secret,
            "del-pool",
            true,
            "DelSvc",
            "v1",
            WorkerHooks {
                revision: Some("rev-1".into()),
                ..Default::default()
            },
        )
        .await?;
        let dps1 = wait_deployment_count(
            &http,
            &node_a.node.url(),
            &k2_secret,
            "pull://del-pool",
            Some("BIDI_STREAM"),
        )
        .await?;
        let dp_old_id = dps1
            .iter()
            .find(|d| d["endpoint"] == "pull://del-pool")
            .unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();

        let w_new = connect_test_worker_with(
            &node_a.node.url(),
            &k2_secret,
            "del-pool",
            true,
            "DelSvc",
            "v2",
            WorkerHooks {
                revision: Some("rev-2".into()),
                ..Default::default()
            },
        )
        .await?;
        // Wait until rev-2 becomes current so dp_old_id is deletable.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let svcs: Value = http
                .get(format!("{}/services", node_a.node.url()))
                .bearer_auth(&k2_secret)
                .send()
                .await?
                .json()
                .await?;
            let cur = svcs
                .as_array()
                .and_then(|a| a.iter().find(|s| s["name"] == "DelSvc"))
                .and_then(|s| s["deploymentId"].as_str());
            if cur.is_some() && cur != Some(dp_old_id.as_str()) {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "rev-2 did not become current"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let del_dp = http
            .delete(format!("{}/deployments/{dp_old_id}", node_a.node.url()))
            .bearer_auth(&k2_secret)
            .send()
            .await?;
        ensure!(
            del_dp.status().is_success(),
            "delete dp: {}",
            del_dp.status()
        );
        let code_4410 = w_old.wait_closed_code(Duration::from_secs(5)).await?;
        ensure!(
            code_4410 == 4410,
            "expected close code 4410, got {code_4410}"
        );

        w_new.stop().await;
        node_b.node.shutdown().await;
        node_a.node.shutdown().await;
        Ok(())
    })
    .await
}

/// M3a.1: first-class `revision` isolates code-only deploys, prevents silent rollback when a
/// draining v1 pod reconnects while v2 is healthy, supports intentional rollback (`activate=force`
/// and `PUT /services/{s}/revision`), and `GET /workers` reports `attachedToNonCurrent`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_worker_revision_safe_rolling_deploy_rollback_and_get_workers() -> Result<()> {
    within(
        TEST_DEADLINE,
        "pull worker revision, rollback, and GET /workers",
        async {
            let mut cfg = test_config(cairn_server::node::NodeMode::single(1));
            cfg.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                ..Default::default()
            };
            let node = start_led(cfg).await?;
            let http = Client::new();

            // (a) Code-only rolling deploy: identical manifest, distinct revision => two deployments!
            let w_v1 = connect_test_worker_with(
                &node.url(),
                BOOT_KEY,
                "roll-pool",
                true,
                "RollSvc",
                "v1",
                WorkerHooks {
                    revision: Some("git-aaa111".into()),
                    ..Default::default()
                },
            )
            .await?;
            let dps = wait_deployment_count(&http, &node.url(), BOOT_KEY, "pull://roll-pool", None)
                .await?;
            ensure!(dps.len() == 1);
            let dp_v1 = dps[0]["id"].as_str().unwrap().to_string();

            let w_v2 = connect_test_worker_with(
                &node.url(),
                BOOT_KEY,
                "roll-pool",
                true,
                "RollSvc",
                "v2",
                WorkerHooks {
                    revision: Some("git-bbb222".into()),
                    ..Default::default()
                },
            )
            .await?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let dp_v2 = loop {
                let list: Vec<Value> = http
                    .get(format!("{}/deployments", node.url()))
                    .bearer_auth(BOOT_KEY)
                    .send()
                    .await?
                    .json()
                    .await?;
                let pull_dps: Vec<_> = list
                    .into_iter()
                    .filter(|d| d["endpoint"] == "pull://roll-pool")
                    .collect();
                if pull_dps.len() == 2 {
                    let id = pull_dps
                        .iter()
                        .find(|d| d["id"].as_str() != Some(dp_v1.as_str()))
                        .unwrap()["id"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    break id;
                }
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "v2 revision did not mint a new deployment"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };

            let current_dp = || async {
                let svcs: Vec<Value> = http
                    .get(format!("{}/services", node.url()))
                    .bearer_auth(BOOT_KEY)
                    .send()
                    .await?
                    .json()
                    .await?;
                Ok::<Option<String>, anyhow::Error>(
                    svcs.into_iter()
                        .find(|s| s["name"] == "RollSvc")
                        .and_then(|s| s["deploymentId"].as_str().map(str::to_string)),
                )
            };
            ensure!(current_dp().await?.as_deref() == Some(dp_v2.as_str()));

            // (b) Draining v1 pod reconnects while v2 is healthy online -> must NOT silently flip
            //     current pointer back to dp_v1!
            let w_v1_reconn = connect_test_worker_with(
                &node.url(),
                BOOT_KEY,
                "roll-pool",
                true,
                "RollSvc",
                "v1",
                WorkerHooks {
                    revision: Some("git-aaa111".into()),
                    activate: Some("true".into()),
                    ..Default::default()
                },
            )
            .await?;
            tokio::time::sleep(Duration::from_millis(150)).await;
            ensure!(
                current_dp().await?.as_deref() == Some(dp_v2.as_str()),
                "draining v1 reconnect silently rolled back current deployment!"
            );

            // GET /workers shows all 3 workers, none flagged attachedToNonCurrent while v2 is live.
            let wk: Value = http
                .get(format!("{}/workers", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            let arr = wk["workers"]
                .as_array()
                .ok_or_else(|| anyhow!("missing workers: {wk}"))?;
            ensure!(arr.len() == 3, "expected 3 workers: {wk}");
            ensure!(
                arr.iter().all(|w| w["attachedToNonCurrent"] == false),
                "{wk}"
            );

            // Stop v2 -> now current (dp_v2) has 0 online workers while v1 has 2 -> GET /workers
            // must flag attachedToNonCurrent: true!
            w_v2.stop().await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let wk: Value = http
                    .get(format!("{}/workers", node.url()))
                    .bearer_auth(BOOT_KEY)
                    .send()
                    .await?
                    .json()
                    .await?;
                let arr = wk["workers"].as_array().unwrap();
                if arr.len() == 2 && arr.iter().all(|w| w["attachedToNonCurrent"] == true) {
                    break;
                }
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "expected attachedToNonCurrent: true when current has 0 workers: {wk}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // (c) Intentional rollback via ?activate=force promotes dp_v1 back to current!
            let w_v1_force = connect_test_worker_with(
                &node.url(),
                BOOT_KEY,
                "roll-pool",
                true,
                "RollSvc",
                "v1",
                WorkerHooks {
                    revision: Some("git-aaa111".into()),
                    activate: Some("force".into()),
                    ..Default::default()
                },
            )
            .await?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                if current_dp().await?.as_deref() == Some(dp_v1.as_str()) {
                    break;
                }
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "activate=force did not promote dp_v1 back to current"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            w_v1_force.stop().await;
            w_v1_reconn.stop().await;
            w_v1.stop().await;
            node.shutdown().await;
            Ok(())
        },
    )
    .await
}

/// M3b.1:
/// 1. Worker connections use dedicated `--max-workers-per-tenant` (returning `429
///    too_many_workers`) independent of SSE `streams.tenant_max`.
/// 2. Reconnecting replicas to an existing deployment revision do NOT burn the tenant's
///    `deploy-rate=` quota (only minting a brand-new revision charges `deploy-rate=`).
#[tokio::test]
async fn pull_worker_cap_and_reconnect_deploy_rate_isolation() -> Result<()> {
    within(
        Duration::from_secs(30),
        "M3b.1 worker cap + deploy-rate isolation",
        async {
            let bucket = common::bucket();
            let stores = cairn_store::ObjectStores::single(cairn_store::StoreLocation::from_store(
                (*bucket).clone(),
                "",
                "memory://",
            ));
            let mut cfg = cairn_server::node::NodeConfig::new(
                stores,
                cairn_server::node::NodeMode::single(1),
            );
            cfg.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                cluster_secret: Some(CLUSTER_SECRET.into()),
                ..Default::default()
            };
            cfg.max_workers_per_tenant = 2;
            cfg.streams.tenant_max = 10;
            let node = common::start_led(cfg).await?;
            let http = Client::new();

            // Set tight deploy-rate=1/60 on default tenant.
            let put = http
                .put(format!("{}/admin/tenants/default", node.url()))
                .bearer_auth(BOOT_KEY)
                .json(&json!({ "deployRate": "1/60" }))
                .send()
                .await?;
            ensure!(
                put.status().is_success(),
                "set deployRate: {}",
                put.status()
            );

            // First worker mints revision 1 (consumes the 1/60 deploy-rate token).
            let w1 = connect_test_worker(&node.url(), BOOT_KEY, "iso-pool", true, "IsoSvc", "v1")
                .await?;
            wait_deployment_count(&http, &node.url(), BOOT_KEY, "pull://iso-pool", None).await?;

            // Second replica connecting to the SAME revision must succeed without hitting 429
            // deploy_rate_limited (proving reconnects do not burn deploy-rate=).
            let w2 = connect_test_worker(&node.url(), BOOT_KEY, "iso-pool", true, "IsoSvc", "v1")
                .await?;

            // Wait until both workers are registered so worker_open == 2.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let wk: Value = http
                    .get(format!("{}/workers", node.url()))
                    .bearer_auth(BOOT_KEY)
                    .send()
                    .await?
                    .json()
                    .await?;
                if wk["workers"].as_array().is_some_and(|a| a.len() == 2) {
                    break;
                }
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "expected 2 workers: {wk}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // Third worker must be rejected with 429 too_many_workers (max_workers_per_tenant=2).
            let ws_url = format!(
                "{}/workers/connect?pool=iso-pool",
                node.url().replacen("http://", "ws://", 1)
            );
            let mut req =
                tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
                    ws_url.as_str(),
                )?;
            req.headers_mut().insert(
                axum::http::header::AUTHORIZATION,
                format!("Bearer {BOOT_KEY}").parse()?,
            );
            req.headers_mut().insert(
                axum::http::header::SEC_WEBSOCKET_PROTOCOL,
                "cairnflow.pull.v1".parse()?,
            );
            match tokio_tungstenite::connect_async(req).await {
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                    ensure!(
                        resp.status().as_u16() == 429,
                        "expected 429 too_many_workers, got {}",
                        resp.status()
                    );
                    let body = resp
                        .into_body()
                        .map(|b| String::from_utf8_lossy(&b).into_owned())
                        .unwrap_or_default();
                    ensure!(
                        body.contains("too_many_workers"),
                        "expected code too_many_workers, got {body}"
                    );
                }
                other => anyhow::bail!("expected 429 HTTP rejection, got {other:?}"),
            }

            w2.stop().await;
            w1.stop().await;
            node.shutdown().await;
            Ok(())
        },
    )
    .await
}

/// A reconnecting pull worker (`activate=true`) must NOT silently hijack a service whose
/// current deployment is a push (`http://`/`https://`) endpoint (which naturally has zero
/// pull workers). Only `activate=force` may replace a push deployment.
#[tokio::test]
async fn pull_worker_auto_promote_does_not_hijack_push_deployment() -> Result<()> {
    within(
        Duration::from_secs(30),
        "pull auto-promote vs push deployment",
        async {
            let bucket = common::bucket();
            let stores = cairn_store::ObjectStores::single(cairn_store::StoreLocation::from_store(
                (*bucket).clone(),
                "",
                "memory://",
            ));
            let mut cfg = cairn_server::node::NodeConfig::new(
                stores,
                cairn_server::node::NodeMode::single(1),
            );
            cfg.auth = AuthConfig {
                required: true,
                admin_key: Some(BOOT_KEY.into()),
                cluster_secret: Some(CLUSTER_SECRET.into()),
                ..Default::default()
            };
            let node = common::start_led(cfg).await?;
            let http = Client::new();

            // 1. Connect a pull worker for `HybridSvc` (v1) so its pull deployment exists.
            let w1 = connect_test_worker(
                &node.url(),
                BOOT_KEY,
                "hybrid-pool",
                true,
                "HybridSvc",
                "v1",
            )
            .await?;
            let dp_pull =
                wait_deployment_count(&http, &node.url(), BOOT_KEY, "pull://hybrid-pool", None)
                    .await?;

            // 2. Register a push HTTP deployment for `HybridSvc` (becomes current revision).
            let push_ep = common::fake_sdk::FakeSdk::builder()
                .service("HybridSvc", "run", vec![common::fake_sdk::Step::output("ok")])
                .spawn()
                .await?;
            let reg = http
                .post(format!("{}/deployments", node.url()))
                .bearer_auth(BOOT_KEY)
                .json(&json!({ "uri": push_ep.url }))
                .send()
                .await?;
            ensure!(reg.status().is_success(), "register push: {}", reg.status());
            let reg_v: Value = reg.json().await?;
            let dp_push = reg_v["id"]
                .as_str()
                .ok_or_else(|| anyhow!("missing push deployment id: {reg_v}"))?
                .to_string();

            // 3. Reconnect the v1 pull worker with `activate=true`: must NOT hijack dp_push!
            let w1_reconn = connect_test_worker(
                &node.url(),
                BOOT_KEY,
                "hybrid-pool",
                true,
                "HybridSvc",
                "v1",
            )
            .await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let svcs: Value = http
                .get(format!("{}/services", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            let cur = svcs
                .as_array()
                .and_then(|a| a.iter().find(|s| s["name"] == "HybridSvc"))
                .and_then(|s| s["deployment"].as_str())
                .map(str::to_string);
            ensure!(
                cur.as_deref() == Some(push_ep.url.as_str()),
                "pull reconnect hijacked push deployment {} (id {dp_push}) -> {cur:?} (pull={dp_pull:?})",
                push_ep.url
            );

            // 4. GET /workers must NOT report attachedToNonCurrent=true when current is push.
            let wk: Value = http
                .get(format!("{}/workers?scope=cluster", node.url()))
                .bearer_auth(BOOT_KEY)
                .send()
                .await?
                .json()
                .await?;
            for w in wk["workers"].as_array().into_iter().flatten() {
                ensure!(
                    w["attachedToNonCurrent"] == json!(false),
                    "worker falsely flagged attachedToNonCurrent when current is push: {w}"
                );
            }

            w1_reconn.stop().await;
            w1.stop().await;
            drop(push_ep);
            node.shutdown().await;
            Ok(())
        },
    )
    .await
}
