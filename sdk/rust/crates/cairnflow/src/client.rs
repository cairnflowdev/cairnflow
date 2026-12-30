// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! HTTP ingress client for calling Cairnflow services, virtual objects, workflows,
//! awakeables, promises, streams, schedules, and durable ingestion queues.

use std::collections::HashMap;
use std::pin::Pin;
use std::time::{Duration, Instant};

use cairnflow_core::TerminalError;
use futures::{Stream, StreamExt};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use url::Url;

/// Errors returned by [`Client`] operations.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invocation {invocation_id} failed: {terminal}")]
    InvocationFailed {
        invocation_id: String,
        code: u32,
        message: String,
        #[source]
        terminal: TerminalError,
    },

    #[error("invocation {invocation_id} is paused: {message}")]
    InvocationPaused {
        invocation_id: String,
        message: String,
    },

    #[error("workflow already invoked ({invocation_id})")]
    AlreadyInvoked { invocation_id: String },

    #[error("attach timed out for {target}")]
    AttachTimeout { target: String },

    #[error("HTTP {status}: {body}")]
    Http { status: u16, body: String },

    #[error("network error: {0}")]
    Network(String),

    #[error("serialization error: {0}")]
    Codec(String),
}

/// Configuration builder for [`Client`].
pub struct ClientBuilder {
    base_url: String,
    headers: HeaderMap,
    follow_leader: bool,
    max_attempts: usize,
    max_elapsed: Duration,
    attach_wait: Duration,
    timeout: Option<Duration>,
}

impl ClientBuilder {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: normalize_base_url(&base_url.into()),
            headers: HeaderMap::new(),
            follow_leader: true,
            max_attempts: 8,
            max_elapsed: Duration::from_secs(30),
            attach_wait: Duration::from_secs(25),
            timeout: None,
        }
    }

    pub fn api_key(mut self, key: impl AsRef<str>) -> Self {
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", key.as_ref())) {
            self.headers.insert(AUTHORIZATION, v);
        }
        self
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        if let (Ok(n), Ok(v)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            self.headers.insert(n, v);
        }
        self
    }

    pub fn follow_leader(mut self, enabled: bool) -> Self {
        self.follow_leader = enabled;
        self
    }

    pub fn max_attempts(mut self, attempts: usize) -> Self {
        self.max_attempts = attempts.max(1);
        self
    }

    pub fn max_elapsed(mut self, d: Duration) -> Self {
        self.max_elapsed = d;
        self
    }

    pub fn attach_wait(mut self, wait: Duration) -> Self {
        self.attach_wait = wait;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn build(self) -> Client {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut b = reqwest::Client::builder();
        if let Some(t) = self.timeout {
            b = b.timeout(t);
        }
        let http = b.build().expect("building reqwest client");
        // Separate client without a whole-request timeout for long-lived SSE streams.
        let stream_http = reqwest::Client::builder()
            .build()
            .expect("building streaming reqwest client");
        Client {
            base_url: self.base_url,
            headers: self.headers,
            follow_leader: self.follow_leader,
            max_attempts: self.max_attempts,
            max_elapsed: self.max_elapsed,
            attach_wait: self.attach_wait,
            http,
            stream_http,
        }
    }
}

/// Thread-safe Cairnflow HTTP ingress client.
#[derive(Clone)]
pub struct Client {
    base_url: String,
    headers: HeaderMap,
    follow_leader: bool,
    max_attempts: usize,
    max_elapsed: Duration,
    attach_wait: Duration,
    http: reqwest::Client,
    stream_http: reqwest::Client,
}

impl Client {
    pub fn connect(base_url: impl Into<String>) -> Self {
        ClientBuilder::new(base_url).build()
    }

    pub fn builder(base_url: impl Into<String>) -> ClientBuilder {
        ClientBuilder::new(base_url)
    }

    pub fn url(&self) -> &str {
        &self.base_url
    }

    pub fn service(&self, name: impl Into<String>) -> Target {
        Target {
            client: self.clone(),
            service: name.into(),
            key: None,
            scope: None,
            workflow: false,
        }
    }

    pub fn object(&self, name: impl Into<String>, key: impl Into<String>) -> Target {
        Target {
            client: self.clone(),
            service: name.into(),
            key: Some(key.into()),
            scope: None,
            workflow: false,
        }
    }

    pub fn workflow(&self, name: impl Into<String>, key: impl Into<String>) -> Target {
        Target {
            client: self.clone(),
            service: name.into(),
            key: Some(key.into()),
            scope: None,
            workflow: true,
        }
    }

    pub fn invocation(&self, id: impl Into<String>) -> InvocationHandle {
        InvocationHandle {
            client: self.clone(),
            id: id.into(),
        }
    }

    pub fn awakeable(&self, id: impl Into<String>) -> AwakeableHandle {
        AwakeableHandle {
            client: self.clone(),
            id: id.into(),
        }
    }

    pub fn promise(
        &self,
        service: impl Into<String>,
        key: impl Into<String>,
        name: impl Into<String>,
    ) -> PromiseHandle {
        PromiseHandle {
            client: self.clone(),
            service: service.into(),
            key: key.into(),
            name: name.into(),
            scope: None,
        }
    }

    pub fn schedules(&self) -> SchedulesClient {
        SchedulesClient {
            client: self.clone(),
            scope: None,
        }
    }

    pub fn queues(&self) -> QueuesClient {
        QueuesClient {
            client: self.clone(),
            scope: None,
        }
    }

    pub fn queue(&self, name: impl Into<String>) -> QueueHandle {
        QueueHandle {
            client: self.clone(),
            name: name.into(),
            scope: None,
        }
    }

    async fn request_raw(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
        extra_headers: Option<HeaderMap>,
    ) -> Result<(RawResponse, bool), ClientError> {
        let mut base = self.base_url.clone();
        let mut dead_leaders: std::collections::HashSet<String> = std::collections::HashSet::new();
        let has_idem_key = extra_headers
            .as_ref()
            .is_some_and(|h| h.contains_key("idempotency-key"));
        let retryable_net =
            has_idem_key || matches!(method, Method::GET | Method::PUT | Method::DELETE);
        let started = Instant::now();
        let mut attempt = 0usize;
        let mut resent = false;

        loop {
            attempt += 1;
            let url = format!("{base}{path}");
            let mut req = self.http.request(method.clone(), &url);
            req = req.headers(self.headers.clone());
            if let Some(ref extra) = extra_headers {
                for (k, v) in extra {
                    req = req.header(k, v);
                }
            }
            if let Some(ref b) = body {
                req = req.header(CONTENT_TYPE, "application/json").body(b.clone());
            }

            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    let leader_connect_fallback = base != self.base_url && e.is_connect();
                    if (retryable_net || leader_connect_fallback)
                        && attempt < self.max_attempts
                        && started.elapsed() < self.max_elapsed
                    {
                        // If a followed leader is unreachable, mark it dead and fall back to base URL.
                        if base != self.base_url {
                            dead_leaders.insert(base.clone());
                            base = self.base_url.clone();
                        }
                        resent = true;
                        let rem = self.max_elapsed.saturating_sub(started.elapsed());
                        tokio::time::sleep(backoff(attempt).min(rem)).await;
                        continue;
                    }
                    return Err(ClientError::Network(e.to_string()));
                }
            };

            let status = resp.status();
            let resp_headers = resp.headers().clone();
            let resp_bytes = resp
                .bytes()
                .await
                .map_err(|e| ClientError::Network(e.to_string()))?
                .to_vec();

            if status == StatusCode::SERVICE_UNAVAILABLE
                && attempt < self.max_attempts
                && started.elapsed() < self.max_elapsed
            {
                if base != self.base_url {
                    dead_leaders.insert(base.clone());
                }
                let mut switched = false;
                if self.follow_leader {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&resp_bytes) {
                        if let Some(leader) = v.get("leader").and_then(|l| l.as_str()) {
                            if let Some(safe) = safe_leader_url(&self.base_url, leader) {
                                if !dead_leaders.contains(&safe) {
                                    base = safe;
                                    switched = true;
                                }
                            }
                        }
                    }
                }
                if !switched {
                    base = self.base_url.clone();
                }
                resent = true;
                let rem = self.max_elapsed.saturating_sub(started.elapsed());
                tokio::time::sleep(backoff(attempt).min(rem)).await;
                continue;
            }

            if status == StatusCode::GATEWAY_TIMEOUT
                && (has_idem_key || method == Method::GET)
                && attempt < self.max_attempts
                && started.elapsed() < self.max_elapsed
            {
                resent = true;
                let rem = self.max_elapsed.saturating_sub(started.elapsed());
                tokio::time::sleep(backoff(attempt).min(rem)).await;
                continue;
            }

            if status == StatusCode::TOO_MANY_REQUESTS
                && attempt < self.max_attempts
                && started.elapsed() < self.max_elapsed
            {
                // Do NOT retry 429 when the invocation is already durable (`throttled` carrying an id)
                // or when the queue rejected the enqueue due to `queue_bytes_limit`.
                let json: Option<serde_json::Value> = serde_json::from_slice(&resp_bytes).ok();
                let carries_id = resp_headers.contains_key("x-cairn-invocation-id")
                    || json
                        .as_ref()
                        .and_then(|o| o.get("id").and_then(|s| s.as_str()))
                        .is_some_and(|s| !s.is_empty());
                let is_queue_bytes_limit = json
                    .as_ref()
                    .and_then(|o| o.get("code").and_then(|s| s.as_str()))
                    == Some("queue_bytes_limit");
                if !carries_id && !is_queue_bytes_limit {
                    let delay =
                        parse_retry_after(&resp_headers).unwrap_or_else(|| backoff(attempt));
                    let rem = self.max_elapsed.saturating_sub(started.elapsed());
                    if !rem.is_zero() {
                        resent = true;
                        tokio::time::sleep(delay.min(rem)).await;
                        continue;
                    }
                }
            }

            return Ok((
                RawResponse {
                    status: status.as_u16(),
                    headers: resp_headers,
                    body: resp_bytes,
                },
                resent,
            ));
        }
    }

    async fn do_json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<T, ClientError> {
        let (res, _) = self.request_raw(method, path, body, None).await?;
        if (200..300).contains(&res.status) {
            let slice = if res.body.is_empty() {
                b"null".as_slice()
            } else {
                &res.body
            };
            serde_json::from_slice(slice).map_err(|e| ClientError::Codec(e.to_string()))
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }

    async fn attach_loop(
        &self,
        target: &str,
        path: &str,
        timeout: Option<Duration>,
    ) -> Result<String, ClientError> {
        let deadline = timeout.map(|t| Instant::now() + t);
        loop {
            let wait_ms = match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(ClientError::AttachTimeout {
                            target: target.to_string(),
                        });
                    }
                    (rem.min(self.attach_wait).as_millis() as u64).max(1)
                }
                None => (self.attach_wait.as_millis() as u64).max(1),
            };
            let iter_start = Instant::now();
            let full_path = format!("{path}?wait_ms={wait_ms}");
            let (res, _) = self
                .request_raw(Method::POST, &full_path, None, None)
                .await?;
            match settle(&res)? {
                Settled::Done(output) => return Ok(output),
                Settled::Pending(_) => {
                    if let Some(dl) = deadline {
                        let rem = dl.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            return Err(ClientError::AttachTimeout {
                                target: target.to_string(),
                            });
                        }
                        if iter_start.elapsed() < Duration::from_millis(50) {
                            tokio::time::sleep(Duration::from_millis(50).min(rem)).await;
                        }
                    } else if iter_start.elapsed() < Duration::from_millis(50) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        }
    }
}

struct RawResponse {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
}

enum Settled {
    Done(String),
    Pending(String),
}

fn settle(res: &RawResponse) -> Result<Settled, ClientError> {
    let header_id = res
        .headers
        .get("x-cairn-invocation-id")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let json: Option<serde_json::Value> = serde_json::from_slice(&res.body).ok();
    let id = header_id
        .or_else(|| {
            json.as_ref()
                .and_then(|o| o.get("id").and_then(|s| s.as_str()))
                .map(ToString::to_string)
        })
        .unwrap_or_default();
    let status_str = json
        .as_ref()
        .and_then(|o| o.get("status").and_then(|s| s.as_str()))
        .unwrap_or("");

    match res.status {
        200 => {
            if status_str == "completed" {
                let out = json
                    .as_ref()
                    .and_then(|o| o.get("output").and_then(|v| v.as_str()))
                    .unwrap_or("")
                    .to_string();
                return Ok(Settled::Done(out));
            }
            Ok(Settled::Done(
                String::from_utf8_lossy(&res.body).into_owned(),
            ))
        }
        202 => Ok(Settled::Pending(id)),
        429 if status_str == "throttled" && !id.is_empty() => Ok(Settled::Pending(id)),
        409 => {
            if status_str == "already_invoked" {
                return Err(ClientError::AlreadyInvoked { invocation_id: id });
            }
            if status_str == "paused" {
                let msg = json
                    .as_ref()
                    .and_then(|o| o.get("message").and_then(|s| s.as_str()))
                    .unwrap_or("invocation paused")
                    .to_string();
                return Err(ClientError::InvocationPaused {
                    invocation_id: id,
                    message: msg,
                });
            }
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
        500 if status_str == "failed" => {
            let code = json
                .as_ref()
                .and_then(|o| o.get("code").and_then(|c| c.as_u64()))
                .unwrap_or(500) as u32;
            let msg = json
                .as_ref()
                .and_then(|o| o.get("message").and_then(|m| m.as_str()))
                .unwrap_or("invocation failed")
                .to_string();
            let terminal = TerminalError::with_code(code, msg.clone());
            Err(ClientError::InvocationFailed {
                invocation_id: id,
                code,
                message: msg,
                terminal,
            })
        }
        _ => Err(ClientError::Http {
            status: res.status,
            body: String::from_utf8_lossy(&res.body).into_owned(),
        }),
    }
}

/// Options for client `call` and `send`.
#[derive(Clone, Debug, Default)]
pub struct InvokeOptions {
    pub idempotency_key: Option<String>,
    pub disable_idempotency_key: bool,
    pub limit_key: Option<String>,
    pub log_level: Option<String>,
    pub timeout: Option<Duration>,
}

impl InvokeOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn no_idempotency_key(mut self) -> Self {
        self.disable_idempotency_key = true;
        self
    }

    pub fn limit_key(mut self, key: impl Into<String>) -> Self {
        self.limit_key = Some(key.into());
        self
    }

    pub fn log_level(mut self, level: impl Into<String>) -> Self {
        self.log_level = Some(level.into());
        self
    }

    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }
}

/// Target for calling or sending to a Service, Virtual Object, or Workflow.
#[derive(Clone)]
pub struct Target {
    client: Client,
    service: String,
    key: Option<String>,
    scope: Option<String>,
    workflow: bool,
}

impl Target {
    pub fn in_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    fn invoke_path(&self, handler: &str, send: bool) -> String {
        let mut p = format!(
            "{}/invoke/{}/{}",
            scope_prefix(self.scope.as_deref()),
            url_encode(&self.service),
            url_encode(handler)
        );
        if send {
            p.push_str("/send");
        }
        if let Some(ref k) = self.key {
            p.push_str("?key=");
            p.push_str(&url_encode(k));
        }
        p
    }

    fn build_headers(
        &self,
        handler: &str,
        opts: &InvokeOptions,
    ) -> Result<(HeaderMap, bool), ClientError> {
        let auto = !(self.workflow && handler == "run");
        let mut h = HeaderMap::new();
        if let Some(ref k) = opts.idempotency_key {
            let v = HeaderValue::from_str(k)
                .map_err(|e| ClientError::Codec(format!("invalid idempotency-key header: {e}")))?;
            h.insert("idempotency-key", v);
        } else if !opts.disable_idempotency_key && auto {
            if let Ok(v) = HeaderValue::from_str(&random_uuid_v4()) {
                h.insert("idempotency-key", v);
            }
        }
        if let Some(ref lk) = opts.limit_key {
            let v = HeaderValue::from_str(lk)
                .map_err(|e| ClientError::Codec(format!("invalid x-cairn-limit-key header: {e}")))?;
            h.insert("x-cairn-limit-key", v);
        }
        if let Some(ref ll) = opts.log_level {
            let v = HeaderValue::from_str(ll)
                .map_err(|e| ClientError::Codec(format!("invalid x-cairn-log-level header: {e}")))?;
            h.insert("x-cairn-log-level", v);
        }
        Ok((h, auto))
    }

    pub async fn call<I: Serialize, O: DeserializeOwned>(
        &self,
        handler: &str,
        input: &I,
    ) -> Result<O, ClientError> {
        self.call_with(handler, input, InvokeOptions::default())
            .await
    }

    pub async fn call_with<I: Serialize, O: DeserializeOwned>(
        &self,
        handler: &str,
        input: &I,
        opts: InvokeOptions,
    ) -> Result<O, ClientError> {
        let body = serde_json::to_vec(input).map_err(|e| ClientError::Codec(e.to_string()))?;
        let (headers, auto) = self.build_headers(handler, &opts)?;
        let (res, resent) = self
            .client
            .request_raw(
                Method::POST,
                &self.invoke_path(handler, false),
                Some(body),
                Some(headers),
            )
            .await?;

        let raw_output = match settle(&res) {
            Ok(Settled::Done(out)) => out,
            Ok(Settled::Pending(id)) => {
                let attach_path = format!("/invocations/{}/attach", url_encode(&id));
                self.client
                    .attach_loop(&id, &attach_path, opts.timeout)
                    .await?
            }
            Err(ClientError::AlreadyInvoked { invocation_id }) if resent && !auto => {
                let attach_path = format!("/invocations/{}/attach", url_encode(&invocation_id));
                self.client
                    .attach_loop(&invocation_id, &attach_path, opts.timeout)
                    .await?
            }
            Err(e) => return Err(e),
        };
        let slice = if raw_output.is_empty() {
            "null"
        } else {
            &raw_output
        };
        serde_json::from_str(slice).map_err(|e| ClientError::Codec(e.to_string()))
    }

    pub async fn run_workflow<I: Serialize, O: DeserializeOwned>(
        &self,
        input: &I,
    ) -> Result<O, ClientError> {
        self.call("run", input).await
    }

    pub async fn send<I: Serialize>(
        &self,
        handler: &str,
        input: &I,
    ) -> Result<InvocationHandle, ClientError> {
        self.send_with(handler, input, InvokeOptions::default())
            .await
    }

    pub async fn send_with<I: Serialize>(
        &self,
        handler: &str,
        input: &I,
        opts: InvokeOptions,
    ) -> Result<InvocationHandle, ClientError> {
        let body = serde_json::to_vec(input).map_err(|e| ClientError::Codec(e.to_string()))?;
        let (headers, auto) = self.build_headers(handler, &opts)?;
        let (res, resent) = self
            .client
            .request_raw(
                Method::POST,
                &self.invoke_path(handler, true),
                Some(body),
                Some(headers),
            )
            .await?;
        if let Some(id) = res
            .headers
            .get("x-cairn-invocation-id")
            .and_then(|v| v.to_str().ok())
        {
            if matches!(res.status, 200 | 202 | 409 | 429 | 500) {
                if res.status == 409 && !(auto || resent) {
                    let is_already_invoked = serde_json::from_slice::<serde_json::Value>(&res.body)
                        .ok()
                        .and_then(|o| {
                            o.get("status")
                                .and_then(|s| s.as_str())
                                .map(|s| s == "already_invoked")
                        })
                        .unwrap_or(false);
                    if is_already_invoked {
                        settle(&res)?;
                    }
                }
                return Ok(self.client.invocation(id));
            }
        }
        Err(ClientError::Http {
            status: res.status,
            body: String::from_utf8_lossy(&res.body).into_owned(),
        })
    }

    pub async fn attach_workflow<O: DeserializeOwned>(
        &self,
        timeout: Option<Duration>,
    ) -> Result<O, ClientError> {
        let key = self.key.as_deref().unwrap_or("");
        let path = format!(
            "{}/workflow/{}/{}/attach",
            scope_prefix(self.scope.as_deref()),
            url_encode(&self.service),
            url_encode(key)
        );
        let raw = self
            .client
            .attach_loop(&format!("{}/{key}", self.service), &path, timeout)
            .await?;
        let slice = if raw.is_empty() { "null" } else { &raw };
        serde_json::from_str(slice).map_err(|e| ClientError::Codec(e.to_string()))
    }
}

// ── Invocation, Awakeable, Promise handles ───────────────────────────────

/// Most recent failed attempt error for a still-running/suspended/paused invocation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LastFailure {
    pub code: u32,
    pub message: String,
    pub attempt: u32,
    pub at_ms: Option<i64>,
    #[serde(default)]
    pub next_attempt_at_ms: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationStatusView {
    pub id: String,
    pub status: String,
    pub output: Option<String>,
    pub code: Option<u32>,
    pub message: Option<String>,
    pub last_failure: Option<LastFailure>,
    pub created_at: Option<i64>,
    pub modified_at: Option<i64>,
    pub ended_at: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SignalAck {
    pub id: String,
    pub status: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CancelAck {
    pub id: String,
    pub cancelled: bool,
    pub status: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PromiseAck {
    pub service: String,
    pub key: String,
    pub name: String,
    pub completed: bool,
    pub woken: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PromiseView {
    pub service: String,
    pub key: String,
    pub name: String,
    pub completed: bool,
    pub value: Option<String>,
    pub failure: Option<String>,
}

#[derive(Clone)]
pub struct InvocationHandle {
    client: Client,
    id: String,
}

impl InvocationHandle {
    pub fn id(&self) -> &str {
        &self.id
    }

    fn base(&self) -> String {
        format!("/invocations/{}", url_encode(&self.id))
    }

    pub async fn status(&self) -> Result<InvocationStatusView, ClientError> {
        self.client.do_json(Method::GET, &self.base(), None).await
    }

    /// Reads the invocation's output if completed without waiting (`Ok(None)` while still running).
    /// Returns `Err(ClientError::InvocationFailed)` or `Err(ClientError::InvocationPaused)` if failed/paused.
    pub async fn output<O: DeserializeOwned>(&self) -> Result<Option<O>, ClientError> {
        let (res, _) = self
            .client
            .request_raw(
                Method::POST,
                &format!("{}/attach?wait_ms=0", self.base()),
                None,
                None,
            )
            .await?;
        match settle(&res)? {
            Settled::Done(raw) => {
                let slice = if raw.is_empty() { "null" } else { &raw };
                let val =
                    serde_json::from_str(slice).map_err(|e| ClientError::Codec(e.to_string()))?;
                Ok(Some(val))
            }
            Settled::Pending(_) => Ok(None),
        }
    }

    pub async fn attach<O: DeserializeOwned>(
        &self,
        timeout: Option<Duration>,
    ) -> Result<O, ClientError> {
        let raw = self
            .client
            .attach_loop(&self.id, &format!("{}/attach", self.base()), timeout)
            .await?;
        let slice = if raw.is_empty() { "null" } else { &raw };
        serde_json::from_str(slice).map_err(|e| ClientError::Codec(e.to_string()))
    }

    pub async fn signal<T: Serialize>(
        &self,
        name: &str,
        value: &T,
    ) -> Result<SignalAck, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({ "signal": name, "value": value }))
            .map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(Method::POST, &format!("{}/signal", self.base()), Some(body))
            .await
    }

    pub async fn cancel(&self) -> Result<CancelAck, ClientError> {
        self.client
            .do_json(
                Method::POST,
                &format!("{}/cancel?mode=signal", self.base()),
                None,
            )
            .await
    }

    pub async fn cancel_hard(&self) -> Result<CancelAck, ClientError> {
        self.client
            .do_json(Method::POST, &format!("{}/cancel", self.base()), None)
            .await
    }

    /// Reads an invocation's SSE stream (`GET /invocations/{id}/streams/{name}`) with
    /// automatic reconnection (`?from=`), leader following on `moved` (scheme-checked),
    /// `reset` handling, CRLF/LF delimiter support, and chunk-safe UTF-8 decoding.
    pub async fn read_stream(
        &self,
        name: &str,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<StreamEvent, ClientError>> + Send>>, ClientError>
    {
        let client = self.client.clone();
        let stream_path = format!("{}/streams/{}", self.base(), url_encode(name));

        type ByteChunkStream =
            Pin<Box<dyn Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>;

        struct SseState {
            client: Client,
            base: String,
            stream_path: String,
            from_offset: Option<i64>,
            active: Option<ByteChunkStream>,
            buf: Vec<u8>,
            queued: std::collections::VecDeque<StreamEvent>,
            done: bool,
            reconnect_attempts: usize,
        }

        let init = SseState {
            base: client.base_url.clone(),
            client,
            stream_path,
            from_offset: None,
            active: None,
            buf: Vec::new(),
            queued: std::collections::VecDeque::new(),
            done: false,
            reconnect_attempts: 0,
        };

        let stream = futures::stream::unfold(init, |mut st| async move {
            loop {
                if let Some(ev) = st.queued.pop_front() {
                    if ev.kind == "end" {
                        st.done = true;
                        st.active = None;
                    }
                    return Some((Ok(ev), st));
                }
                if st.done {
                    return None;
                }

                // Connect or reconnect if no active stream.
                if st.active.is_none() {
                    let query = match st.from_offset {
                        Some(off) => format!("?from={off}"),
                        None => String::new(),
                    };
                    let url = format!("{}{}{query}", st.base, st.stream_path);
                    let resp = match st
                        .client
                        .stream_http
                        .get(&url)
                        .headers(st.client.headers.clone())
                        .header("accept", "text/event-stream")
                        .send()
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            st.reconnect_attempts += 1;
                            if st.reconnect_attempts <= st.client.max_attempts {
                                st.base = st.client.base_url.clone();
                                tokio::time::sleep(backoff(st.reconnect_attempts)).await;
                                continue;
                            }
                            st.done = true;
                            return Some((Err(ClientError::Network(e.to_string())), st));
                        }
                    };

                    let status = resp.status();
                    if status == StatusCode::SERVICE_UNAVAILABLE
                        && st.reconnect_attempts < st.client.max_attempts
                    {
                        st.reconnect_attempts += 1;
                        let body = resp.bytes().await.unwrap_or_default();
                        if st.client.follow_leader {
                            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body) {
                                if let Some(leader) = v.get("leader").and_then(|l| l.as_str()) {
                                    if let Some(safe) = safe_leader_url(&st.client.base_url, leader)
                                    {
                                        st.base = safe;
                                    }
                                }
                            }
                        }
                        tokio::time::sleep(backoff(st.reconnect_attempts)).await;
                        continue;
                    }
                    if status == StatusCode::TOO_MANY_REQUESTS
                        && st.reconnect_attempts < st.client.max_attempts
                    {
                        st.reconnect_attempts += 1;
                        let delay = parse_retry_after(resp.headers())
                            .unwrap_or_else(|| backoff(st.reconnect_attempts));
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    if !status.is_success() {
                        let code = status.as_u16();
                        let body = resp.text().await.unwrap_or_default();
                        st.done = true;
                        return Some((Err(ClientError::Http { status: code, body }), st));
                    }
                    st.buf.clear();
                    st.active = Some(Box::pin(resp.bytes_stream()));
                }

                const MAX_SSE_EVENT_BYTES: usize = 16 << 20;
                let next_chunk = st.active.as_mut().unwrap().next().await;
                match next_chunk {
                    Some(Ok(chunk)) => {
                        if st.buf.len().saturating_add(chunk.len()) > MAX_SSE_EVENT_BYTES {
                            st.done = true;
                            return Some((
                                Err(ClientError::Network(
                                    "SSE event exceeded maximum buffer size".into(),
                                )),
                                st,
                            ));
                        }
                        st.buf.extend_from_slice(&chunk);
                        while let Some((end_idx, sep_len)) = find_sse_delimiter(&st.buf) {
                            let block_bytes = st.buf[..end_idx].to_vec();
                            st.buf.drain(..end_idx + sep_len);
                            let block_str = String::from_utf8_lossy(&block_bytes);
                            if let Some(ev) = parse_sse_block(&block_str) {
                                // Only reset reconnect budget once an actual SSE event is received.
                                st.reconnect_attempts = 0;
                                match ev.kind.as_str() {
                                    "record" => {
                                        if let Some(off) = ev.offset {
                                            st.from_offset = Some(off + 1);
                                        }
                                        st.queued.push_back(ev);
                                    }
                                    "gap" => {
                                        if let (Some(off), Some(drop_n)) = (ev.offset, ev.dropped) {
                                            st.from_offset = Some(off + drop_n);
                                        }
                                        st.queued.push_back(ev);
                                    }
                                    "moved" => {
                                        if st.client.follow_leader {
                                            if let Some(safe) = ev
                                                .leader
                                                .as_deref()
                                                .and_then(|l| {
                                                    safe_leader_url(&st.client.base_url, l)
                                                })
                                            {
                                                st.base = safe;
                                            } else {
                                                st.base = st.client.base_url.clone();
                                            }
                                        }
                                        st.active = None;
                                        st.queued.push_back(ev);
                                        break;
                                    }
                                    "reset" => {
                                        st.from_offset = Some(0);
                                        st.queued.push_back(ev);
                                    }
                                    "end" => {
                                        st.queued.push_back(ev);
                                        break;
                                    }
                                    _ => st.queued.push_back(ev),
                                }
                            }
                        }
                    }
                    Some(Err(e)) => {
                        st.active = None;
                        st.reconnect_attempts += 1;
                        if st.reconnect_attempts <= st.client.max_attempts {
                            tokio::time::sleep(backoff(st.reconnect_attempts)).await;
                            continue;
                        }
                        st.done = true;
                        return Some((Err(ClientError::Network(e.to_string())), st));
                    }
                    None => {
                        // Server closed connection cleanly without `end` event: end stream if
                        // no offset was established or after bounded consecutive empty EOFs.
                        st.active = None;
                        if st.from_offset.is_none() || st.reconnect_attempts >= 2 {
                            return None;
                        }
                        st.reconnect_attempts += 1;
                        tokio::time::sleep(backoff(st.reconnect_attempts)).await;
                    }
                }
            }
        });
        Ok(Box::pin(stream))
    }
}

/// Finds the first SSE event boundary (`\n\n` or `\r\n\r\n`) in raw bytes.
fn find_sse_delimiter(buf: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < buf.len()
            && buf[i] == b'\r'
            && buf[i + 1] == b'\n'
            && buf[i + 2] == b'\r'
            && buf[i + 3] == b'\n'
        {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StreamEvent {
    pub kind: String,
    pub offset: Option<i64>,
    pub durable: Option<bool>,
    pub step: Option<i64>,
    pub attempt: Option<i64>,
    pub k: Option<i64>,
    pub data: Option<serde_json::Value>,
    pub dropped: Option<i64>,
    pub leader: Option<String>,
    pub next: Option<i64>,
}

fn parse_sse_block(block: &str) -> Option<StreamEvent> {
    let mut kind = "message".to_string();
    let mut data_lines = Vec::new();
    let mut has = false;
    for raw_line in block.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let (field, val) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "event" => {
                kind = val.to_string();
                has = true;
            }
            "data" => {
                data_lines.push(val);
                has = true;
            }
            _ => {}
        }
    }
    if !has {
        return None;
    }
    let joined = data_lines.join("\n");
    let obj: serde_json::Value = serde_json::from_str(&joined).unwrap_or(serde_json::Value::Null);
    Some(StreamEvent {
        kind,
        offset: obj.get("offset").and_then(|v| v.as_i64()),
        durable: obj.get("durable").and_then(|v| v.as_bool()),
        step: obj.get("step").and_then(|v| v.as_i64()),
        attempt: obj.get("attempt").and_then(|v| v.as_i64()),
        k: obj.get("k").and_then(|v| v.as_i64()),
        data: obj.get("data").cloned(),
        dropped: obj.get("dropped").and_then(|v| v.as_i64()),
        leader: obj
            .get("leader")
            .and_then(|v| v.as_str())
            .map(ToString::to_string),
        next: obj.get("next").and_then(|v| v.as_i64()),
    })
}

#[derive(Clone)]
pub struct AwakeableHandle {
    client: Client,
    id: String,
}

impl AwakeableHandle {
    pub async fn resolve<T: Serialize>(&self, value: &T) -> Result<SignalAck, ClientError> {
        let body = serde_json::to_vec(value).map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::POST,
                &format!("/awakeables/{}/resolve", url_encode(&self.id)),
                Some(body),
            )
            .await
    }

    pub async fn reject(&self, code: u32, message: &str) -> Result<SignalAck, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({ "code": code, "message": message }))
            .map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::POST,
                &format!("/awakeables/{}/reject", url_encode(&self.id)),
                Some(body),
            )
            .await
    }
}

#[derive(Clone)]
pub struct PromiseHandle {
    client: Client,
    service: String,
    key: String,
    name: String,
    scope: Option<String>,
}

impl PromiseHandle {
    pub fn in_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    fn base(&self) -> String {
        format!(
            "{}/promises/{}/{}/{}",
            scope_prefix(self.scope.as_deref()),
            url_encode(&self.service),
            url_encode(&self.key),
            url_encode(&self.name)
        )
    }

    pub async fn resolve<T: Serialize>(&self, value: &T) -> Result<PromiseAck, ClientError> {
        let body = serde_json::to_vec(value).map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::POST,
                &format!("{}/resolve", self.base()),
                Some(body),
            )
            .await
    }

    pub async fn reject(&self, code: u32, message: &str) -> Result<PromiseAck, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({ "code": code, "message": message }))
            .map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(Method::POST, &format!("{}/reject", self.base()), Some(body))
            .await
    }

    pub async fn peek(&self) -> Result<PromiseView, ClientError> {
        self.client.do_json(Method::GET, &self.base(), None).await
    }
}

// ── Schedules & Queues ───────────────────────────────────────────────────

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ScheduleTarget {
    pub service: String,
    pub handler: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDefinition {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub every_ms: Option<u64>,
    pub target: Option<ScheduleTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlap: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleLast {
    pub at: i64,
    pub id: String,
    pub outcome: String,
    pub status: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleView {
    pub name: String,
    pub id: String,
    pub scope: Option<String>,
    pub cron: Option<String>,
    pub time_zone: Option<String>,
    pub every_ms: Option<u64>,
    pub target: ScheduleTarget,
    pub input: Option<serde_json::Value>,
    pub limit_key: Option<String>,
    pub overlap: String,
    pub paused: bool,
    pub jitter_ms: u64,
    pub next_at: Option<i64>,
    pub fire_at: Option<i64>,
    pub upcoming: Option<Vec<i64>>,
    #[serde(default)]
    pub last: Vec<ScheduleLast>,
    #[serde(default)]
    pub fired: u64,
    #[serde(default)]
    pub missed: u64,
    #[serde(default)]
    pub skipped: u64,
    pub created_at: i64,
    pub updated_at: i64,
    pub created: Option<bool>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleList {
    pub schedules: Vec<ScheduleView>,
    #[serde(default)]
    pub partial: bool,
    #[serde(default)]
    pub missing: Vec<String>,
    #[serde(default)]
    pub missing_ranges: Vec<u32>,
}

#[derive(Clone)]
pub struct SchedulesClient {
    client: Client,
    scope: Option<String>,
}

impl SchedulesClient {
    pub fn in_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    fn base(&self) -> String {
        format!("{}/schedules", scope_prefix(self.scope.as_deref()))
    }

    pub async fn put(
        &self,
        name: &str,
        def: &ScheduleDefinition,
    ) -> Result<ScheduleView, ClientError> {
        let body = serde_json::to_vec(def).map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::PUT,
                &format!("{}/{}", self.base(), url_encode(name)),
                Some(body),
            )
            .await
    }

    pub async fn get(&self, name: &str) -> Result<Option<ScheduleView>, ClientError> {
        let (res, _) = self
            .client
            .request_raw(
                Method::GET,
                &format!("{}/{}", self.base(), url_encode(name)),
                None,
                None,
            )
            .await?;
        if res.status == 404 {
            return Ok(None);
        }
        if (200..300).contains(&res.status) {
            let v =
                serde_json::from_slice(&res.body).map_err(|e| ClientError::Codec(e.to_string()))?;
            Ok(Some(v))
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }

    pub async fn list(&self) -> Result<ScheduleList, ClientError> {
        self.client.do_json(Method::GET, &self.base(), None).await
    }

    pub async fn pause(&self, name: &str) -> Result<ScheduleView, ClientError> {
        self.client
            .do_json(
                Method::POST,
                &format!("{}/{}/pause", self.base(), url_encode(name)),
                None,
            )
            .await
    }

    pub async fn resume(&self, name: &str) -> Result<ScheduleView, ClientError> {
        self.client
            .do_json(
                Method::POST,
                &format!("{}/{}/resume", self.base(), url_encode(name)),
                None,
            )
            .await
    }

    pub async fn trigger(
        &self,
        name: &str,
        idempotency_key: Option<&str>,
    ) -> Result<InvocationHandle, ClientError> {
        let mut h = HeaderMap::new();
        let key = idempotency_key
            .map(ToString::to_string)
            .unwrap_or_else(random_uuid_v4);
        let header_val = HeaderValue::from_str(&key)
            .map_err(|e| ClientError::Codec(format!("invalid idempotency-key header: {e}")))?;
        h.insert("idempotency-key", header_val);
        let (res, _) = self
            .client
            .request_raw(
                Method::POST,
                &format!("{}/{}/trigger", self.base(), url_encode(name)),
                None,
                Some(h),
            )
            .await?;
        if (200..300).contains(&res.status) {
            let v: serde_json::Value =
                serde_json::from_slice(&res.body).map_err(|e| ClientError::Codec(e.to_string()))?;
            let id = v
                .get("id")
                .and_then(|s| s.as_str())
                .unwrap_or_default()
                .to_string();
            Ok(InvocationHandle {
                client: self.client.clone(),
                id,
            })
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }

    pub async fn delete(&self, name: &str) -> Result<bool, ClientError> {
        let (res, _) = self
            .client
            .request_raw(
                Method::DELETE,
                &format!("{}/{}", self.base(), url_encode(name)),
                None,
                None,
            )
            .await?;
        if res.status == 404 {
            return Ok(false);
        }
        if (200..300).contains(&res.status) {
            Ok(true)
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct QueueTarget {
    pub service: String,
    pub handler: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueDefinition {
    pub target: Option<QueueTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_window_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_in_flight: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_backlog_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<QueueTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub debounce_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub debounce_max_wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub singleton_mode: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_base64: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_timestamp_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct EnqueueOptions {
    pub idempotency_key: Option<String>,
    pub match_seq: Option<u64>,
}

impl EnqueueOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn match_seq(mut self, seq: u64) -> Self {
        self.match_seq = Some(seq);
        self
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueAck {
    pub start_seq: u64,
    pub end_seq: u64,
    pub tail_seq: u64,
    pub deduplicated: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueView {
    pub name: String,
    pub id: String,
    pub scope: Option<String>,
    pub target: QueueTarget,
    pub limit_key: Option<String>,
    pub rate_per_sec: u32,
    pub burst: u32,
    pub rate_unit: String,
    pub batch_size: u32,
    pub batch_window_ms: u64,
    pub max_in_flight: u32,
    pub max_backlog_bytes: u64,
    pub paused: bool,
    pub deleting: bool,
    pub tail_seq: u64,
    pub cursor_seq: u64,
    pub backlog: u64,
    pub in_flight: u32,
    pub backlog_bytes: u64,
    pub chunk_count: u64,
    pub last_error: Option<String>,
    pub dead_letter_queue: Option<String>,
    pub on_failure: Option<QueueTarget>,
    pub debounce_ms: Option<u64>,
    pub debounce_max_wait_ms: Option<u64>,
    pub singleton_mode: Option<String>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueList {
    pub queues: Vec<QueueView>,
    #[serde(default)]
    pub partial: bool,
    #[serde(default)]
    pub missing: Vec<String>,
    #[serde(default)]
    pub missing_ranges: Vec<u32>,
    #[serde(default)]
    pub truncated_ranges: Option<Vec<u32>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueDeleteAck {
    pub deleted: bool,
    pub deleting: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueAdvanceAck {
    pub applied: bool,
    pub start_seq: u64,
    pub end_seq: u64,
    pub count: u64,
    #[serde(default)]
    pub next_cursor_chunk_start: Option<u64>,
}

#[derive(Clone)]
pub struct QueuesClient {
    client: Client,
    scope: Option<String>,
}

impl QueuesClient {
    pub fn in_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    fn base(&self) -> String {
        format!("{}/queues", scope_prefix(self.scope.as_deref()))
    }

    pub async fn put(&self, name: &str, def: &QueueDefinition) -> Result<QueueView, ClientError> {
        let body = serde_json::to_vec(def).map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::PUT,
                &format!("{}/{}", self.base(), url_encode(name)),
                Some(body),
            )
            .await
    }

    pub async fn get(&self, name: &str) -> Result<Option<QueueView>, ClientError> {
        let (res, _) = self
            .client
            .request_raw(
                Method::GET,
                &format!("{}/{}", self.base(), url_encode(name)),
                None,
                None,
            )
            .await?;
        if res.status == 404 {
            return Ok(None);
        }
        if (200..300).contains(&res.status) {
            let v =
                serde_json::from_slice(&res.body).map_err(|e| ClientError::Codec(e.to_string()))?;
            Ok(Some(v))
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }

    pub async fn list(&self) -> Result<QueueList, ClientError> {
        self.client.do_json(Method::GET, &self.base(), None).await
    }

    pub async fn pause(&self, name: &str) -> Result<QueueView, ClientError> {
        self.client
            .do_json(
                Method::POST,
                &format!("{}/{}/pause", self.base(), url_encode(name)),
                None,
            )
            .await
    }

    pub async fn resume(&self, name: &str) -> Result<QueueView, ClientError> {
        self.client
            .do_json(
                Method::POST,
                &format!("{}/{}/resume", self.base(), url_encode(name)),
                None,
            )
            .await
    }

    pub async fn advance(
        &self,
        name: &str,
        past_chunk: u64,
        apply: bool,
    ) -> Result<QueueAdvanceAck, ClientError> {
        let body = serde_json::to_vec(&serde_json::json!({
            "pastChunk": past_chunk,
            "apply": apply,
        }))
        .map_err(|e| ClientError::Codec(e.to_string()))?;
        self.client
            .do_json(
                Method::POST,
                &format!("{}/{}/advance", self.base(), url_encode(name)),
                Some(body),
            )
            .await
    }

    pub async fn enqueue(
        &self,
        name: &str,
        messages: &[QueueMessage],
    ) -> Result<EnqueueAck, ClientError> {
        self.enqueue_with(name, messages, EnqueueOptions::default())
            .await
    }

    pub async fn enqueue_with(
        &self,
        name: &str,
        messages: &[QueueMessage],
        opts: EnqueueOptions,
    ) -> Result<EnqueueAck, ClientError> {
        let mut payload = serde_json::json!({ "messages": messages });
        if let Some(seq) = opts.match_seq {
            payload["matchSeq"] = serde_json::json!(seq);
        }
        let body = serde_json::to_vec(&payload).map_err(|e| ClientError::Codec(e.to_string()))?;
        let mut h = HeaderMap::new();
        let key = opts.idempotency_key.unwrap_or_else(random_uuid_v4);
        let header_val = HeaderValue::from_str(&key)
            .map_err(|e| ClientError::Codec(format!("invalid idempotency-key header: {e}")))?;
        h.insert("idempotency-key", header_val);
        let (res, _) = self
            .client
            .request_raw(
                Method::POST,
                &format!("{}/{}/messages", self.base(), url_encode(name)),
                Some(body),
                Some(h),
            )
            .await?;
        if (200..300).contains(&res.status) {
            serde_json::from_slice(&res.body).map_err(|e| ClientError::Codec(e.to_string()))
        } else {
            Err(ClientError::Http {
                status: res.status,
                body: String::from_utf8_lossy(&res.body).into_owned(),
            })
        }
    }

    pub async fn delete(&self, name: &str) -> Result<QueueDeleteAck, ClientError> {
        self.client
            .do_json(
                Method::DELETE,
                &format!("{}/{}", self.base(), url_encode(name)),
                None,
            )
            .await
    }
}

#[derive(Clone)]
pub struct QueueHandle {
    client: Client,
    name: String,
    scope: Option<String>,
}

impl QueueHandle {
    pub fn in_scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    pub async fn enqueue(&self, messages: &[QueueMessage]) -> Result<EnqueueAck, ClientError> {
        self.enqueue_with(messages, EnqueueOptions::default()).await
    }

    pub async fn enqueue_with(
        &self,
        messages: &[QueueMessage],
        opts: EnqueueOptions,
    ) -> Result<EnqueueAck, ClientError> {
        QueuesClient {
            client: self.client.clone(),
            scope: self.scope.clone(),
        }
        .enqueue_with(&self.name, messages, opts)
        .await
    }

    pub async fn advance(
        &self,
        past_chunk: u64,
        apply: bool,
    ) -> Result<QueueAdvanceAck, ClientError> {
        QueuesClient {
            client: self.client.clone(),
            scope: self.scope.clone(),
        }
        .advance(&self.name, past_chunk, apply)
        .await
    }
}

// ── Helpers ──────────────────────────────────────────────────────────────

fn normalize_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

/// Validates that a `503` / `moved` leader URL is a strict `http`/`https` origin matching
/// `base_url`'s scheme, with no userinfo, path prefix, query, or fragment. Bare `host:port`
/// (requiring an explicit port) is accepted only when `base_url` is `http://`.
fn safe_leader_url(base_url: &str, leader: &str) -> Option<String> {
    let trimmed = leader.trim();
    if trimmed.is_empty()
        || trimmed
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || b == b'\\')
    {
        return None;
    }
    let base_parsed = Url::parse(base_url.trim()).ok()?;
    if !matches!(base_parsed.scheme(), "http" | "https") {
        return None;
    }
    let bare = !trimmed.contains("://");
    let raw = if bare {
        if base_parsed.scheme() != "http"
            || trimmed.contains(['/', '?', '#', '@'])
            || trimmed.ends_with(':')
        {
            return None;
        }
        format!("http://{trimmed}")
    } else {
        trimmed.to_string()
    };
    let cand_parsed = Url::parse(&raw).ok()?;
    if cand_parsed.scheme() != base_parsed.scheme() {
        return None;
    }
    if bare && cand_parsed.port().is_none() {
        return None;
    }
    cand_parsed.host_str()?;
    if !cand_parsed.username().is_empty()
        || cand_parsed.password().is_some()
        || cand_parsed.query().is_some()
        || cand_parsed.fragment().is_some()
        || !matches!(cand_parsed.path(), "" | "/")
    {
        return None;
    }
    Some(cand_parsed.origin().ascii_serialization())
}

fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    let secs: f64 = raw.parse().ok()?;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Some(Duration::from_secs_f64(secs.min(300.0)))
}

fn scope_prefix(scope: Option<&str>) -> String {
    match scope {
        Some(s) if !s.is_empty() => format!("/scope/{}", url_encode(s)),
        _ => String::new(),
    }
}

fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn backoff(attempt: usize) -> Duration {
    let ms = 50u64.saturating_mul(1u64 << attempt.min(6));
    Duration::from_millis(ms.min(2_000))
}

fn random_uuid_v4() -> String {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut bytes = [0u8; 16];
    SystemRandom::new()
        .fill(&mut bytes)
        .expect("OS CSPRNG unavailable");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_leader_url_blocks_scheme_downgrade() {
        assert_eq!(
            safe_leader_url("https://node-a.example", "https://node-b.example/"),
            Some("https://node-b.example".to_string())
        );
        assert_eq!(
            safe_leader_url("https://node-a.example", "http://node-b.example"),
            None,
            "HTTPS client must refuse HTTP leader redirect"
        );
        assert_eq!(
            safe_leader_url("http://node-a.local:8080", "http://node-b.local:8080"),
            Some("http://node-b.local:8080".to_string())
        );
        assert_eq!(safe_leader_url("https://node-a.example", "not-a-url"), None);
        assert_eq!(
            safe_leader_url("http://node-a.local:8080", "not-a-url"),
            None
        );
        assert_eq!(
            safe_leader_url("https://node-a.example", "https://user:pw@node-b.example"),
            None
        );
        assert_eq!(
            safe_leader_url("https://node-a.example", "https://node-b.example?x=1#"),
            None
        );
        assert_eq!(
            safe_leader_url("https://node-a.example", "https://node-b.example/evil"),
            None
        );
    }
}
