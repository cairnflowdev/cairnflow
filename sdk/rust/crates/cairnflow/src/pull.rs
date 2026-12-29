// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Pull-mode worker transport (RFC 0009): HTTP/2-over-WebSocket (`cairnflow.pull.v1`).
//!
//! Allows an [`Endpoint`] running behind NAT, a corporate firewall, or on `localhost` to
//! serve Cairnflow invocations by opening an outbound WebSocket connection to
//! `GET /workers/connect?pool=<name>` without exposing any inbound port.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::{Sink, Stream};
use http::header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL};
use http::{HeaderName, HeaderValue, Request};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use url::Url;

use crate::endpoint::Endpoint;

/// WebSocket subprotocol negotiated with Cairnflow's `GET /workers/connect`.
pub const PULL_SUBPROTOCOL: &str = "cairnflow.pull.v1";

/// Minimum session lifetime before resetting exponential reconnect backoff. Prevents
/// fast-retry storms when the server upgrades to 101 and then rejects the worker during
/// `/discover` or policy checks.
const HEALTHY_SESSION_MIN: Duration = Duration::from_secs(5);

/// Maximum binary payload written per WebSocket frame (matches server frame bounds).
const WS_WRITE_CHUNK: usize = 64 << 10;

/// Timeout for establishing the outbound WebSocket connection and HTTP 101 upgrade.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Errors returned by [`PullWorker`].
#[derive(Debug, Error)]
pub enum PullError {
    #[error("invalid pull worker configuration: {0}")]
    InvalidConfig(String),

    #[error("server rejected pull worker with HTTP {status}: {body}")]
    Rejected { status: u16, body: String },
}

/// Configuration for connecting an [`Endpoint`] in pull mode.
#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub pool: String,
    pub api_key: Option<String>,
    pub tenant: Option<String>,
    pub revision: Option<String>,
    pub activate: bool,
    pub max_concurrency: u32,
    pub reconnect_min_backoff: Duration,
    pub reconnect_max_backoff: Duration,
    pub drain_timeout: Duration,
}

impl WorkerOptions {
    /// Creates options for the named worker pool (`pull://<pool>`).
    ///
    /// Automatically reads `CAIRNFLOW_WORKER_REVISION` from the environment as the default
    /// `revision` tag when present and non-empty.
    pub fn new(pool: impl Into<String>) -> Self {
        let revision = std::env::var("CAIRNFLOW_WORKER_REVISION")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        Self {
            pool: pool.into(),
            api_key: None,
            tenant: None,
            revision,
            activate: true,
            max_concurrency: 100,
            reconnect_min_backoff: Duration::from_millis(250),
            reconnect_max_backoff: Duration::from_secs(15),
            drain_timeout: Duration::from_secs(30),
        }
    }

    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn revision(mut self, revision: impl Into<String>) -> Self {
        let trimmed = revision.into().trim().to_string();
        self.revision = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
        self
    }

    pub fn activate(mut self, activate: bool) -> Self {
        self.activate = activate;
        self
    }

    pub fn max_concurrency(mut self, max: u32) -> Self {
        self.max_concurrency = max.max(1);
        self
    }

    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain_timeout = timeout;
        self
    }
}

/// Outbound pull-mode worker driving an [`Endpoint`] over HTTP/2-over-WebSocket.
pub struct PullWorker {
    endpoint: Endpoint,
    server_url: String,
    opts: WorkerOptions,
}

impl Endpoint {
    /// Creates a [`PullWorker`] that connects this endpoint outbound to a Cairnflow server
    /// (`http://`, `https://`, `ws://`, or `wss://`).
    pub fn connect(&self, server_url: impl Into<String>, opts: WorkerOptions) -> PullWorker {
        PullWorker::new(self.clone(), server_url, opts)
    }
}

impl PullWorker {
    pub fn new(endpoint: Endpoint, server_url: impl Into<String>, opts: WorkerOptions) -> Self {
        Self {
            endpoint: endpoint.with_pull_defaults(),
            server_url: server_url.into(),
            opts,
        }
    }

    /// Connects and serves turns until Ctrl+C / SIGTERM, automatically reconnecting on
    /// transient disconnects and draining in-flight turns with HTTP/2 `GOAWAY` on shutdown.
    pub async fn run(self) -> Result<(), PullError> {
        self.run_until(shutdown_signal()).await
    }

    /// Connects and serves turns until `shutdown` resolves.
    pub async fn run_until<F>(self, shutdown: F) -> Result<(), PullError>
    where
        F: Future<Output = ()> + Send,
    {
        let ws_url = build_worker_ws_url(&self.server_url, &self.opts)?;
        tokio::pin!(shutdown);
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut attempt: u32 = 0;

        loop {
            let req = build_ws_request(&ws_url, &self.opts)?;
            let ws_config = WebSocketConfig::default()
                .max_frame_size(Some(256 << 10))
                .max_message_size(Some(1 << 20))
                .max_write_buffer_size(512 << 10);
            let connected = tokio::select! {
                _ = &mut shutdown => return Ok(()),
                res = tokio::time::timeout(
                    CONNECT_TIMEOUT,
                    tokio_tungstenite::connect_async_with_config(req, Some(ws_config), false),
                ) => match res {
                    Ok(inner) => inner,
                    Err(_) => Err(tokio_tungstenite::tungstenite::Error::Io(
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "pull worker WebSocket connect timed out",
                        ),
                    )),
                },
            };

            let (ws, connected_at) = match connected {
                Ok((ws, resp)) => {
                    let negotiated = resp
                        .headers()
                        .get(SEC_WEBSOCKET_PROTOCOL)
                        .and_then(|v| v.to_str().ok())
                        .map(str::trim);
                    if negotiated != Some(PULL_SUBPROTOCOL) {
                        return Err(PullError::Rejected {
                            status: resp.status().as_u16(),
                            body: format!(
                                "server did not negotiate subprotocol {PULL_SUBPROTOCOL} (got {negotiated:?})"
                            ),
                        });
                    }
                    tracing::info!(pool = %self.opts.pool, url = %ws_url, "pull worker connected");
                    (ws, tokio::time::Instant::now())
                }
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                    let status = resp.status().as_u16();
                    let body = resp
                        .into_body()
                        .map(|b| String::from_utf8_lossy(&b).into_owned())
                        .unwrap_or_default();
                    if matches!(status, 400 | 401 | 403 | 404) {
                        return Err(PullError::Rejected { status, body });
                    }
                    attempt = attempt.saturating_add(1);
                    let delay = reconnect_delay(
                        attempt,
                        self.opts.reconnect_min_backoff,
                        self.opts.reconnect_max_backoff,
                    );
                    tracing::warn!(
                        pool = %self.opts.pool,
                        status,
                        retry_ms = delay.as_millis() as u64,
                        "pull worker connection returned HTTP error; reconnecting"
                    );
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = tokio::time::sleep(delay) => continue,
                    }
                }
                Err(e) => {
                    attempt = attempt.saturating_add(1);
                    let delay = reconnect_delay(
                        attempt,
                        self.opts.reconnect_min_backoff,
                        self.opts.reconnect_max_backoff,
                    );
                    tracing::warn!(
                        pool = %self.opts.pool,
                        error = %e,
                        retry_ms = delay.as_millis() as u64,
                        "pull worker connect failed; reconnecting"
                    );
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = tokio::time::sleep(delay) => continue,
                    }
                }
            };

            let ep = self.endpoint.clone();
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                let ep = ep.clone();
                async move { Ok::<_, Infallible>(ep.handle_hyper(req).await) }
            });
            let close_info = std::sync::Arc::new(std::sync::Mutex::new(None::<(u16, String)>));
            let io = TokioIo::new(ClientWsByteStream::new(ws, close_info.clone()));
            let mut h2 = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
            h2.timer(TokioTimer::new())
                .max_concurrent_streams(self.opts.max_concurrency)
                .keep_alive_interval(Some(Duration::from_secs(20)))
                .keep_alive_timeout(Duration::from_secs(10));

            let conn = h2.serve_connection(io, service);
            tokio::pin!(conn);

            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(pool = %self.opts.pool, "pull worker draining via HTTP/2 GOAWAY");
                    conn.as_mut().graceful_shutdown();
                    let _ = tokio::time::timeout(self.opts.drain_timeout, conn).await;
                    return Ok(());
                }
                res = &mut conn => {
                    if let Err(e) = res {
                        tracing::debug!(pool = %self.opts.pool, error = %e, "pull worker tunnel ended");
                    }
                    if let Some((code, reason)) = close_info.lock().unwrap().clone() {
                        if matches!(code, 4401 | 4403 | 4410) {
                            return Err(PullError::Rejected {
                                status: code,
                                body: reason,
                            });
                        }
                    }
                    if connected_at.elapsed() >= HEALTHY_SESSION_MIN {
                        attempt = 1;
                    } else {
                        attempt = attempt.saturating_add(1);
                    }
                    let delay = reconnect_delay(
                        attempt,
                        self.opts.reconnect_min_backoff,
                        self.opts.reconnect_max_backoff,
                    );
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }
        }
    }
}

fn build_worker_ws_url(server_url: &str, opts: &WorkerOptions) -> Result<String, PullError> {
    if opts.pool.is_empty()
        || opts.pool.len() > 128
        || !opts
            .pool
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(PullError::InvalidConfig(
            "pool name must be 1..=128 ASCII characters in [A-Za-z0-9._-]".into(),
        ));
    }
    let mut url =
        Url::parse(server_url.trim()).map_err(|e| PullError::InvalidConfig(e.to_string()))?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err(PullError::InvalidConfig(
            "server_url must not contain a query string or fragment".into(),
        ));
    }
    let ws_scheme = match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        "ws" => "ws",
        "wss" => "wss",
        other => {
            return Err(PullError::InvalidConfig(format!(
                "server_url scheme must be http, https, ws, or wss (got {other:?})"
            )));
        }
    };
    url.set_scheme(ws_scheme)
        .map_err(|()| PullError::InvalidConfig("failed to switch URL scheme".into()))?;
    let trimmed_path = url.path().trim_end_matches('/');
    let next_path = if trimmed_path.ends_with("/workers/connect") {
        trimmed_path.to_string()
    } else if trimmed_path.is_empty() {
        "/workers/connect".to_string()
    } else {
        format!("{trimmed_path}/workers/connect")
    };
    if let Some(ref rev) = opts.revision {
        if rev.is_empty()
            || rev.len() > 128
            || !rev
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(PullError::InvalidConfig(
                "revision must be 1..=128 ASCII characters in [A-Za-z0-9._-]".into(),
            ));
        }
    }
    url.set_path(&next_path);
    {
        let mut q = url.query_pairs_mut();
        q.append_pair("pool", &opts.pool);
        q.append_pair("activate", if opts.activate { "true" } else { "false" });
        if let Some(ref tenant) = opts.tenant {
            q.append_pair("tenant", tenant);
        }
        if let Some(ref rev) = opts.revision {
            q.append_pair("revision", rev);
        }
    }
    Ok(url.into())
}

fn build_ws_request(ws_url: &str, opts: &WorkerOptions) -> Result<http::Request<()>, PullError> {
    let mut req = ws_url
        .into_client_request()
        .map_err(|e| PullError::InvalidConfig(e.to_string()))?;
    req.headers_mut().insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(PULL_SUBPROTOCOL),
    );
    req.headers_mut().insert(
        HeaderName::from_static("x-cairn-max-concurrency"),
        HeaderValue::from_str(&opts.max_concurrency.to_string())
            .map_err(|e| PullError::InvalidConfig(e.to_string()))?,
    );
    if let Some(ref key) = opts.api_key {
        let val = HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|e| PullError::InvalidConfig(e.to_string()))?;
        req.headers_mut().insert(AUTHORIZATION, val);
    }
    Ok(req)
}

fn reconnect_delay(attempt: u32, min: Duration, max: Duration) -> Duration {
    let shift = attempt.saturating_sub(1).min(10);
    let base = min.saturating_mul(1u32 << shift).min(max);
    // Lightweight deterministic-free jitter (±15%) using OS CSPRNG.
    use ring::rand::{SecureRandom, SystemRandom};
    let mut b = [0u8; 1];
    let jitter_pct = if SystemRandom::new().fill(&mut b).is_ok() {
        85 + (u64::from(b[0]) % 31)
    } else {
        100
    };
    Duration::from_millis((base.as_millis() as u64).saturating_mul(jitter_pct) / 100)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    let _ = s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Adapts a `tokio-tungstenite` client WebSocket into an `AsyncRead + AsyncWrite` byte stream
/// for running an HTTP/2 server inside the reverse tunnel.
struct ClientWsByteStream {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    read_buf: Bytes,
    eof: bool,
    close_info: std::sync::Arc<std::sync::Mutex<Option<(u16, String)>>>,
}

impl ClientWsByteStream {
    fn new(
        ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
        close_info: std::sync::Arc<std::sync::Mutex<Option<(u16, String)>>>,
    ) -> Self {
        Self {
            ws,
            read_buf: Bytes::new(),
            eof: false,
            close_info,
        }
    }
}

impl AsyncRead for ClientWsByteStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.read_buf.is_empty() {
            let n = self.read_buf.len().min(buf.remaining());
            buf.put_slice(&self.read_buf.split_to(n));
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
                    let n = data.len().min(buf.remaining());
                    buf.put_slice(&data[..n]);
                    if n < data.len() {
                        self.read_buf = data.slice(n..);
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(WsMessage::Close(frame)))) => {
                    if let Some(cf) = frame {
                        let mut guard = self.close_info.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some((u16::from(cf.code), cf.reason.to_string()));
                        }
                    }
                    self.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(
                    WsMessage::Text(_)
                    | WsMessage::Ping(_)
                    | WsMessage::Pong(_)
                    | WsMessage::Frame(_),
                ))) => {
                    continue;
                }
            }
        }
    }
}

impl AsyncWrite for ClientWsByteStream {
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
        let n = data.len().min(WS_WRITE_CHUNK);
        let msg = WsMessage::Binary(Bytes::copy_from_slice(&data[..n]));
        if let Err(e) = Pin::new(&mut self.ws).start_send(msg) {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                e.to_string(),
            )));
        }
        Poll::Ready(Ok(n))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_worker_ws_url_handles_schemes_prefixes_and_rejects_bad_inputs() {
        let opts = WorkerOptions::new("orders-1");
        assert_eq!(
            build_worker_ws_url("HTTPS://api.example.com/", &opts).unwrap(),
            "wss://api.example.com/workers/connect?pool=orders-1&activate=true"
        );
        assert_eq!(
            build_worker_ws_url("http://127.0.0.1:8080/cairn/", &opts).unwrap(),
            "ws://127.0.0.1:8080/cairn/workers/connect?pool=orders-1&activate=true"
        );
        assert_eq!(
            build_worker_ws_url("wss://api.example.com/workers/connect", &opts).unwrap(),
            "wss://api.example.com/workers/connect?pool=orders-1&activate=true"
        );
        assert!(build_worker_ws_url("https://api.example.com?foo=bar", &opts).is_err());
        assert!(build_worker_ws_url("https://api.example.com#frag", &opts).is_err());
        assert!(build_worker_ws_url("ftp://api.example.com", &opts).is_err());
        assert!(
            build_worker_ws_url("https://api.example.com", &WorkerOptions::new("bad/pool"))
                .is_err()
        );
        let with_rev = WorkerOptions::new("orders-1").revision("sha-abc");
        assert_eq!(
            build_worker_ws_url("https://api.example.com", &with_rev).unwrap(),
            "wss://api.example.com/workers/connect?pool=orders-1&activate=true&revision=sha-abc"
        );
        assert!(build_worker_ws_url(
            "https://api.example.com",
            &WorkerOptions::new("orders-1").revision("bad/rev"),
        )
        .is_err());
    }

    #[test]
    fn pull_worker_defaults_to_bidi_without_breaking_explicit_rr() {
        let svc = crate::service::ServiceBuilder::new("S")
            .handler_no_input("h", |_| async { Ok("ok".to_string()) })
            .build();
        let default_ep = Endpoint::builder().bind(svc.clone()).build().unwrap();
        assert!(
            !default_ep.is_bidi(),
            "HTTP push default remains REQUEST_RESPONSE"
        );
        let pull_ep = default_ep.with_pull_defaults();
        assert!(pull_ep.is_bidi(), "pull worker defaults to BIDI_STREAM");

        let explicit_rr = Endpoint::builder().bind(svc).bidi(false).build().unwrap();
        assert!(
            !explicit_rr.with_pull_defaults().is_bidi(),
            "explicit bidi(false) is preserved"
        );
    }
}
