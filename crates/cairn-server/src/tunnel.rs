// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Pull-mode worker reverse tunnel (RFC 0009): HTTP/2-over-WebSocket (`cairnflow.pull.v1`).
//!
//! Workers behind NAT, firewalls, or local development laptops initiate an outbound
//! WebSocket to `GET /workers/connect?pool=<name>`. Once upgraded, HTTP/2 roles are
//! reversed on the WebSocket binary stream:
//!
//! - The **worker** runs an HTTP/2 server (`GET /discover`, `POST /invoke/{service}/{handler}`).
//! - This **node** runs an HTTP/2 client (`hyper::client::conn::http2`), multiplexing both
//!   `REQUEST_RESPONSE` and `BIDI_STREAM` turns with full flow control and PING keepalives.
//!
//! In a multi-node cluster, if a range leader has no local worker connected for
//! `(tenant, deployment_id)`, [`TunnelPool`] locates peers holding one via
//! `GET /internal/pull/workers` and proxies the turn in **one** signed internal hop
//! (`POST /internal/pull/rr` or `GET /internal/pull/bidi`).

use {
    crate::{
        auth::ClusterSecret,
        discovery::{self, Deployment, DiscoveryError, DISCOVERY_BODY_MAX, DISCOVERY_TIMEOUT},
        identity,
        invoker::{
            self, Affinity, BidiSession, InvokeError, RrReply, Signing, BIDI_HEADERS_TIMEOUT,
            RESPONSE_BODY_MAX,
        },
        metrics::sdk::{Dir::*, Mode::*},
        routing::RoutingTable,
    },
    axum::{
        extract::ws::{CloseFrame, Message as WsMessage, WebSocket},
        http::{header, HeaderMap, Request, StatusCode},
    },
    bytes::{Bytes, BytesMut},
    futures::{Sink, SinkExt, Stream, StreamExt},
    http_body_util::{BodyExt, Full},
    hyper::body::{Body as HttpBody, Frame as BodyFrame, Incoming},
    hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer},
    serde::{Deserialize, Serialize},
    std::{
        collections::{BTreeMap, BTreeSet},
        pin::Pin,
        sync::{
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
            Arc, Mutex, RwLock,
        },
        task::{Context, Poll},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        sync::{mpsc, oneshot, watch, Notify},
    },
};

/// RFC 6455 application close codes sent to pull-mode workers (RFC 0009 §7).
pub const WS_CLOSE_KEY_REVOKED: u16 = 4401;
pub const WS_CLOSE_TENANT_FORBIDDEN: u16 = 4403;
pub const WS_CLOSE_CONFLICT: u16 = 4409;
pub const WS_CLOSE_DEPLOYMENT_DELETED: u16 = 4410;
pub const WS_CLOSE_GOING_AWAY: u16 = 1001;

/// Reason attached to a server-initiated WebSocket Close frame on a worker tunnel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CloseReason {
    pub code: u16,
    pub reason: &'static str,
}

/// URI scheme for pull-mode deployments stored in `Deployment::endpoint`.
pub const PULL_SCHEME: &str = "pull://";

/// WebSocket subprotocol negotiated on `GET /workers/connect`.
pub const PULL_SUBPROTOCOL: &str = "cairnflow.pull.v1";

/// Default concurrency limit advertised by a worker when `x-cairn-max-concurrency` is absent.
pub const DEFAULT_MAX_CONCURRENCY: usize = 100;

/// Upper bound on `x-cairn-max-concurrency` accepted per worker connection.
pub const MAX_WORKER_CONCURRENCY: usize = 4_096;

/// Tight WebSocket frame/message bounds for `GET /workers/connect` (HTTP/2 frames are small,
/// typically <= 16 KiB; capping WS frames prevents memory amplification before H2 flow control).
pub const WS_MAX_FRAME_SIZE: usize = 256 << 10;
pub const WS_MAX_MESSAGE_SIZE: usize = 1 << 20;
pub const WS_MAX_WRITE_BUFFER_SIZE: usize = 512 << 10;

/// Maximum binary payload written per WebSocket frame by [`WsByteStream`].
const WS_WRITE_CHUNK: usize = 64 << 10;

/// Internal header set by `/internal/pull/rr` when the error originated at the proxy hop
/// rather than the worker SDK (`"transport"` or `"too_large"`).
pub(crate) const INTERNAL_PULL_PROXY_ERR_HEADER: &str = "x-cairn-pull-proxy-err";
pub(crate) const INTERNAL_PULL_PROXY_ERR_TRANSPORT: &str = "transport";
pub(crate) const INTERNAL_PULL_PROXY_ERR_TOO_LARGE: &str = "too_large";

/// Control text frame sent over `/internal/pull/bidi` to signal HTTP/2 request half-close
/// without tearing down the WebSocket (so the worker's response drains without `RST_STREAM`).
pub(crate) const INTERNAL_BIDI_END_STREAM: &str = "END_STREAM";

/// Control text frame terminating a chunked opening batch on `/internal/pull/bidi?opening=chunked`.
pub(crate) const INTERNAL_BIDI_OPENING_END: &str = "OPENING_END";

/// Response header echoed on `/internal/pull/bidi` `101` upgrade when the peer supports chunked
/// opening frames (absent on N-1 peers so callers fall back to a single binary frame).
pub(crate) const INTERNAL_BIDI_OPENING_HEADER: &str = "x-cairn-pull-opening";
pub(crate) const INTERNAL_BIDI_OPENING_CHUNKED: &str = "chunked";

/// Per-tenant worker WebSocket connect rate cap (GCRA: burst 100, 100/s) — separate from
/// `deploy-rate=` so mass worker reconnects to an existing revision do not starve deploys.
const WORKER_CONNECT_BURST: u64 = 100;
const WORKER_CONNECT_WINDOW_MS: u64 = 1_000;
const WORKER_CONNECT_TAT_CAP: usize = 4_096;

/// First control frame sent back by `/internal/pull/bidi` after opening the stream on the worker.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum InternalBidiOpenReply {
    Ok,
    Status { status: u16, body: String },
    WrongContentType { content_type: String },
    NoResponseHeaders { url: String },
    Transport { message: String },
}

impl InternalBidiOpenReply {
    pub(crate) fn from_error(err: &InvokeError) -> Self {
        match err {
            InvokeError::Status { status, body } => Self::Status {
                status: *status,
                body: body.clone(),
            },
            InvokeError::WrongContentType(ct) => Self::WrongContentType {
                content_type: ct.clone(),
            },
            InvokeError::NoResponseHeaders { url } => Self::NoResponseHeaders { url: url.clone() },
            other => Self::Transport {
                message: other.to_string(),
            },
        }
    }

    fn into_result(self) -> Result<(), InvokeError> {
        match self {
            Self::Ok => Ok(()),
            Self::Status { status, body } => Err(InvokeError::Status { status, body }),
            Self::WrongContentType { content_type } => {
                Err(InvokeError::WrongContentType(content_type))
            }
            Self::NoResponseHeaders { url } => Err(InvokeError::NoResponseHeaders { url }),
            Self::Transport { message } => Err(InvokeError::Transport(message)),
        }
    }
}

/// HTTP/2 PING interval on idle/active worker tunnels to detect dead TCP connections.
const H2_PING_INTERVAL: Duration = Duration::from_secs(20);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(10);

/// TTL for the in-memory cache of peer nodes holding pull workers.
const PEER_CACHE_TTL: Duration = Duration::from_secs(2);
const PEER_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

/// Returns `true` when `endpoint` is a pull-mode deployment URI (`pull://<pool>`).
pub fn is_pull_endpoint(endpoint: &str) -> bool {
    endpoint.starts_with(PULL_SCHEME)
}

/// Canonical deployment endpoint string for a pull worker pool.
pub fn pull_endpoint(pool: &str) -> String {
    format!("{PULL_SCHEME}{pool}")
}

/// Extracts the pool name from a `pull://<pool>` endpoint.
pub fn pull_pool_name(endpoint: &str) -> Option<&str> {
    endpoint
        .strip_prefix(PULL_SCHEME)
        .map(|s| s.trim_end_matches('/'))
        .filter(|s| !s.is_empty())
}

/// Virtual HTTP/2 `:authority` / `Host` used inside a pull tunnel (also signed in Ed25519 JWTs).
pub fn pull_host(pool: &str) -> String {
    format!("pull.{pool}")
}

/// Validates a pull worker pool name (1–128 ASCII chars in `[A-Za-z0-9._-]`).
pub fn validate_pool_name(pool: &str) -> Result<(), &'static str> {
    if pool.is_empty() || pool.len() > 128 {
        return Err("pool name must be between 1 and 128 characters");
    }
    if !pool
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("pool name may contain only ASCII letters, digits, '.', '_' and '-'");
    }
    Ok(())
}

/// Validates an optional pull worker `revision` identifier (1–128 ASCII chars in
/// `[A-Za-z0-9._:@/-]`, such as a git SHA or container image digest).
pub fn validate_revision_name(rev: &str) -> Result<(), &'static str> {
    if rev.is_empty() || rev.len() > 128 {
        return Err("revision must be between 1 and 128 characters");
    }
    if !rev
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'@' | b'/' | b'-'))
    {
        return Err(
            "revision may contain only ASCII letters, digits, '.', '_', ':', '@', '/' and '-'",
        );
    }
    Ok(())
}

/// Copies ONLY Cairnflow Ed25519 request-identity headers into a worker-bound request.
/// Never copies `x-cairn-timestamp` / `x-cairn-signature` / `x-cairn-content-sha256`
/// (those carry internal `ClusterSecret` HMACs and must never be exposed to customer workers).
fn copy_identity_headers(
    forward_headers: &HeaderMap,
    mut req: axum::http::request::Builder,
) -> axum::http::request::Builder {
    for name in [identity::SCHEME_HEADER, identity::JWT_HEADER] {
        if let Some(v) = forward_headers.get(name) {
            req = req.header(name, v);
        }
    }
    req
}

// ── Streaming HTTP/2 request body for hyper client ────────────────────────

/// Request body sent over an HTTP/2 client connection inside a pull tunnel.
pub(crate) enum TunnelReqBody {
    Full(Option<Bytes>),
    Stream {
        rx: mpsc::Receiver<Bytes>,
        /// When `Some`, every chunk pulled onto the wire is billed to `Bidi/ToSdk`
        /// metrics and tenant metering (including the opening `Start` batch).
        metered: Option<String>,
        count_metrics: bool,
    },
}

impl TunnelReqBody {
    fn full(bytes: Bytes) -> Self {
        if bytes.is_empty() {
            Self::Full(None)
        } else {
            Self::Full(Some(bytes))
        }
    }

    fn stream(rx: mpsc::Receiver<Bytes>, metered: Option<&str>, count_metrics: bool) -> Self {
        Self::Stream {
            rx,
            metered: metered.map(str::to_string),
            count_metrics,
        }
    }
}

impl HttpBody for TunnelReqBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<BodyFrame<Self::Data>, Self::Error>>> {
        match &mut *self {
            TunnelReqBody::Full(opt) => Poll::Ready(opt.take().map(|b| Ok(BodyFrame::data(b)))),
            TunnelReqBody::Stream {
                rx,
                metered,
                count_metrics,
            } => match rx.poll_recv(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(b)) => {
                    if *count_metrics {
                        crate::metrics::sdk::add_bytes(Bidi, ToSdk, b.len());
                    }
                    if let Some(t) = metered.as_deref() {
                        crate::metering::sdk_bytes(t, b.len() as u64, 0);
                    }
                    Poll::Ready(Some(Ok(BodyFrame::data(b))))
                }
                Poll::Ready(None) => Poll::Ready(None),
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        matches!(self, TunnelReqBody::Full(None))
    }
}

// ── WebSocket → AsyncRead + AsyncWrite adapter ────────────────────────────

enum WsCloseState {
    Open,
    Sending(CloseReason),
    Flushing,
    Done,
}

/// Adapts an axum [`WebSocket`] into a continuous binary byte stream for HTTP/2.
/// Watches `evict_rx` so server-initiated evictions send an explicit RFC 6455 Close
/// frame with a 2-byte application code (`4401`/`4403`/`4409`/`4410`) before closing.
pub(crate) struct WsByteStream {
    ws: WebSocket,
    read_buf: Bytes,
    eof: bool,
    evict_rx: oneshot::Receiver<CloseReason>,
    close_state: WsCloseState,
}

impl WsByteStream {
    pub(crate) fn new(ws: WebSocket, evict_rx: oneshot::Receiver<CloseReason>) -> Self {
        Self {
            ws,
            read_buf: Bytes::new(),
            eof: false,
            evict_rx,
            close_state: WsCloseState::Open,
        }
    }

    fn poll_evict(&mut self, cx: &mut Context<'_>) -> Option<Poll<std::io::Result<()>>> {
        loop {
            match self.close_state {
                WsCloseState::Open => {
                    if let Poll::Ready(Ok(reason)) =
                        std::future::Future::poll(Pin::new(&mut self.evict_rx), cx)
                    {
                        self.close_state = WsCloseState::Sending(reason);
                    } else {
                        return None;
                    }
                }
                WsCloseState::Sending(reason) => {
                    match Pin::new(&mut self.ws).poll_ready(cx) {
                        Poll::Pending => return Some(Poll::Pending),
                        Poll::Ready(Err(_)) => {
                            self.close_state = WsCloseState::Done;
                            self.eof = true;
                            return Some(Poll::Ready(Ok(())));
                        }
                        Poll::Ready(Ok(())) => {}
                    }
                    let frame = CloseFrame {
                        code: reason.code,
                        reason: reason.reason.into(),
                    };
                    let _ = Pin::new(&mut self.ws).start_send(WsMessage::Close(Some(frame)));
                    self.close_state = WsCloseState::Flushing;
                }
                WsCloseState::Flushing => match Pin::new(&mut self.ws).poll_flush(cx) {
                    Poll::Pending => return Some(Poll::Pending),
                    Poll::Ready(_) => {
                        self.close_state = WsCloseState::Done;
                        self.eof = true;
                        return Some(Poll::Ready(Ok(())));
                    }
                },
                WsCloseState::Done => {
                    self.eof = true;
                    return Some(Poll::Ready(Ok(())));
                }
            }
        }
    }
}

impl AsyncRead for WsByteStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(p) = self.poll_evict(cx) {
            return p;
        }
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
                Poll::Ready(Some(Ok(WsMessage::Close(_)))) => {
                    self.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(
                    WsMessage::Text(_) | WsMessage::Ping(_) | WsMessage::Pong(_),
                ))) => {
                    continue;
                }
            }
        }
    }
}

impl AsyncWrite for WsByteStream {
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

// ── Worker connection & pool ──────────────────────────────────────────────

/// One live HTTP/2-over-WebSocket worker connection attached to a deployment.
pub struct WorkerConn {
    id: u64,
    tenant: String,
    key_id: Option<String>,
    pool: String,
    max_concurrency: usize,
    connected_at_ms: u64,
    revision: RwLock<Option<String>>,
    services: RwLock<Vec<String>>,
    inflight: Arc<AtomicUsize>,
    inflight_zero: Arc<Notify>,
    sender: hyper::client::conn::http2::SendRequest<TunnelReqBody>,
    closed: Arc<AtomicBool>,
    evict_tx: Mutex<Option<oneshot::Sender<CloseReason>>>,
}

impl WorkerConn {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn key_id(&self) -> Option<&str> {
        self.key_id.as_deref()
    }

    pub fn pool(&self) -> &str {
        &self.pool
    }

    pub fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    pub fn connected_at_ms(&self) -> u64 {
        self.connected_at_ms
    }

    pub fn set_attached(&self, revision: Option<String>, services: Vec<String>) {
        *self.revision.write().unwrap() = revision;
        *self.services.write().unwrap() = services;
    }

    pub fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Acquire)
    }

    pub async fn wait_inflight_zero(&self) {
        loop {
            let notified = self.inflight_zero.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inflight.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    pub fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Marks the worker closed and triggers an explicit RFC 6455 WebSocket Close frame on
    /// the tunnel driver.
    pub fn evict(&self, reason: CloseReason) {
        self.mark_closed();
        if let Some(tx) = self.evict_tx.lock().unwrap().take() {
            let _ = tx.send(reason);
        }
    }

    pub fn is_alive(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && !self.sender.is_closed()
    }
}

/// Detailed snapshot of one connected pull worker returned by `GET /workers` (RFC 0009 §7).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PullWorkerDetail {
    pub worker_id: String,
    pub node: String,
    pub pool: String,
    pub deployment_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub services: Vec<String>,
    pub inflight: usize,
    pub max_concurrency: usize,
    pub connected_at_ms: u64,
    pub attached_to_non_current: bool,
}

pub struct InflightGuard {
    inflight: Arc<AtomicUsize>,
    zero: Arc<Notify>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.inflight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.zero.notify_waiters();
        }
    }
}

/// Summary of connected local pull workers for one `(tenant, deployment_id)`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PullWorkerSummary {
    pub tenant: String,
    pub deployment_id: String,
    pub pool: String,
    pub workers: usize,
}

struct PeerCluster {
    node_id: String,
    self_addr: String,
    routing: RoutingTable,
    session: cairn_store::Session,
    secret: ClusterSecret,
    http: reqwest::Client,
    cache: Mutex<PeerCache>,
    /// Singleflight mutex serializing peer discovery refreshes across concurrent turns.
    refresh_lock: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct PeerCache {
    fetched_at: Option<tokio::time::Instant>,
    /// `(tenant, deployment_id) -> Vec<internal_addr>`.
    by_deployment: BTreeMap<(String, String), Vec<String>>,
}

type WorkerMap = BTreeMap<(String, String), Vec<Arc<WorkerConn>>>;
type RegLockMap = BTreeMap<(String, String), std::sync::Weak<tokio::sync::Mutex<()>>>;

struct TunnelPoolInner {
    next_id: AtomicU64,
    peer_rr: AtomicUsize,
    /// `(tenant, deployment_id) -> live worker connections`.
    workers: RwLock<WorkerMap>,
    cluster: RwLock<Option<Arc<PeerCluster>>>,
    /// Serializes `register_or_reuse_pull_deployment` per `(tenant, pool)` on this node.
    reg_locks: Mutex<RegLockMap>,
    /// Per-tenant GCRA TAT for `GET /workers/connect` (separate from `deploy-rate=`).
    connect_tat: Mutex<BTreeMap<String, u64>>,
    /// Broadcasts node shutdown to all upgraded worker sessions and internal BIDI bridges.
    shutdown_tx: watch::Sender<bool>,
    /// Live upgraded tasks (`run_worker_session` + `internal_pull_bidi`).
    active_sessions: AtomicUsize,
    drained: Notify,
}

/// RAII tracker for an upgraded WebSocket task so [`TunnelPool::shutdown`] can await drain.
pub struct SessionGuard {
    pool: TunnelPool,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if self
            .pool
            .inner
            .active_sessions
            .fetch_sub(1, Ordering::AcqRel)
            == 1
        {
            self.pool.inner.drained.notify_waiters();
        }
    }
}

/// Node-wide registry of connected pull-mode workers and optional 1-hop cluster proxy.
#[derive(Clone)]
pub struct TunnelPool {
    inner: Arc<TunnelPoolInner>,
}

impl std::fmt::Debug for TunnelPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total: usize = self
            .inner
            .workers
            .read()
            .map(|m| m.values().map(Vec::len).sum())
            .unwrap_or(0);
        f.debug_struct("TunnelPool")
            .field("connected_workers", &total)
            .finish()
    }
}

impl Default for TunnelPool {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII handle removing a worker from [`TunnelPool`] when its WebSocket closes.
pub struct WorkerGuard {
    pool: TunnelPool,
    tenant: String,
    deployment_id: String,
    worker: Arc<WorkerConn>,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.worker.mark_closed();
        self.pool
            .remove_worker(&self.tenant, &self.deployment_id, self.worker.id);
    }
}

impl TunnelPool {
    pub fn new() -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            inner: Arc::new(TunnelPoolInner {
                next_id: AtomicU64::new(1),
                peer_rr: AtomicUsize::new(0),
                workers: RwLock::new(BTreeMap::new()),
                cluster: RwLock::new(None),
                reg_locks: Mutex::new(BTreeMap::new()),
                connect_tat: Mutex::new(BTreeMap::new()),
                shutdown_tx,
                active_sessions: AtomicUsize::new(0),
                drained: Notify::new(),
            }),
        }
    }

    /// Attaches cluster routing, membership session, and secret so [`TunnelPool`] can proxy
    /// pull turns across nodes (including nodes currently leading 0 ranges).
    pub fn attach_cluster(
        &self,
        node_id: String,
        self_addr: String,
        routing: RoutingTable,
        session: cairn_store::Session,
        secret: ClusterSecret,
    ) {
        let peer = Arc::new(PeerCluster {
            node_id,
            self_addr: self_addr.trim_end_matches('/').to_string(),
            routing,
            session,
            secret,
            http: invoker::internal_http(),
            cache: Mutex::new(PeerCache::default()),
            refresh_lock: tokio::sync::Mutex::new(()),
        });
        *self.inner.cluster.write().unwrap() = Some(peer);
    }

    /// Per-tenant GCRA admission for `GET /workers/connect` (burst 100, 100/s). Kept
    /// separate from `TenantSettings::admit_deploy` so reconnecting replicas do not burn
    /// the tenant's `deploy-rate=` quota.
    pub fn admit_connect(&self, tenant: &str, now_ms: u64) -> Result<(), u64> {
        let interval = (WORKER_CONNECT_WINDOW_MS / WORKER_CONNECT_BURST).max(1);
        let tolerance = WORKER_CONNECT_WINDOW_MS.saturating_sub(interval);
        let mut tat = self
            .inner
            .connect_tat
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if tat.len() >= WORKER_CONNECT_TAT_CAP && !tat.contains_key(tenant) {
            tat.retain(|_, v| *v > now_ms);
            if tat.len() >= WORKER_CONNECT_TAT_CAP {
                if let Some(oldest) = tat.iter().min_by_key(|(_, v)| **v).map(|(k, _)| k.clone()) {
                    tat.remove(&oldest);
                }
            }
        }
        let t = tat.get(tenant).copied().unwrap_or(0).max(now_ms);
        if t.saturating_sub(tolerance) > now_ms {
            return Err(t - tolerance - now_ms);
        }
        tat.insert(tenant.to_string(), t.saturating_add(interval));
        Ok(())
    }

    /// Returns `true` once node shutdown has been triggered on this pool.
    pub fn is_shutting_down(&self) -> bool {
        *self.inner.shutdown_tx.borrow()
    }

    /// Subscribes to the node shutdown signal.
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.inner.shutdown_tx.subscribe()
    }

    /// Tracks an upgraded WebSocket session until it exits.
    pub fn track_session(&self) -> SessionGuard {
        self.inner.active_sessions.fetch_add(1, Ordering::AcqRel);
        SessionGuard { pool: self.clone() }
    }

    /// Serializes pull deployment registration/promotion for `(tenant, pool)` on this node.
    pub async fn lock_registration(
        &self,
        tenant: &str,
        pool: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut map = self.inner.reg_locks.lock().unwrap();
            map.retain(|_, v| v.strong_count() > 0);
            let key = (tenant.to_string(), pool.to_string());
            if let Some(existing) = map.get(&key).and_then(std::sync::Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(tokio::sync::Mutex::new(()));
                map.insert(key, Arc::downgrade(&fresh));
                fresh
            }
        };
        lock.lock_owned().await
    }

    /// Signals all live worker sessions and internal BIDI bridges to close without blocking.
    pub fn trigger_shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
        let mut map = self.inner.workers.write().unwrap();
        for list in map.values() {
            for w in list {
                w.mark_closed();
            }
        }
        map.clear();
    }

    /// Synchronously evicts all connected workers authenticated with `key_id` using WS close
    /// code `4401` (`key_revoked`).
    pub fn evict_key(&self, key_id: &str) -> usize {
        let mut evicted = 0usize;
        let mut map = self.inner.workers.write().unwrap();
        map.retain(|_, list| {
            list.retain(|w| {
                if w.key_id() == Some(key_id) {
                    w.evict(CloseReason {
                        code: WS_CLOSE_KEY_REVOKED,
                        reason: "key_revoked",
                    });
                    evicted += 1;
                    false
                } else {
                    w.is_alive()
                }
            });
            !list.is_empty()
        });
        evicted
    }

    /// Synchronously evicts all connected workers belonging to `tenant`.
    pub fn evict_tenant(&self, tenant: &str, code: u16, reason: &'static str) -> usize {
        let mut evicted = 0usize;
        let mut map = self.inner.workers.write().unwrap();
        map.retain(|(t, _), list| {
            if t == tenant {
                for w in list.iter() {
                    w.evict(CloseReason { code, reason });
                    evicted += 1;
                }
                false
            } else {
                true
            }
        });
        evicted
    }

    /// Synchronously evicts all connected workers attached to `(tenant, deployment_id)` using
    /// WS close code `4410` (`deployment_deleted`).
    pub fn evict_deployment(&self, tenant: &str, deployment_id: &str) -> usize {
        let mut evicted = 0usize;
        let mut map = self.inner.workers.write().unwrap();
        if let Some(list) = map.remove(&(tenant.to_string(), deployment_id.to_string())) {
            for w in list {
                w.evict(CloseReason {
                    code: WS_CLOSE_DEPLOYMENT_DELETED,
                    reason: "deployment_deleted",
                });
                evicted += 1;
            }
        }
        evicted
    }

    /// Re-validates every connected worker against the current key registry, tenant states,
    /// and deployment registry, synchronously evicting any revoked/suspended/deleted tunnels.
    /// Env/bootstrap keys (`key_id == None`) are never evicted as missing from the key book.
    pub fn evict_stale(
        &self,
        auth_required: bool,
        keys: &crate::auth::Keys,
        settings: Option<&crate::tenants::TenantSettings>,
        registry: &crate::registry::Registry,
    ) -> usize {
        let mut evicted = 0usize;
        let mut map = self.inner.workers.write().unwrap();
        map.retain(|(tenant, deployment_id), list| {
            let tenant_forbidden = settings.is_some_and(|s| {
                cairn_store::TenantId::new(tenant)
                    .ok()
                    .is_some_and(|tid| s.flags(&tid).state().refuses_turns())
            });
            let deployment_gone = !registry.contains(deployment_id);
            list.retain(|w| {
                if auth_required {
                    if let Some(kid) = w.key_id() {
                        if keys.identify(kid).is_none() {
                            w.evict(CloseReason {
                                code: WS_CLOSE_KEY_REVOKED,
                                reason: "key_revoked",
                            });
                            evicted += 1;
                            return false;
                        }
                    }
                }
                if tenant_forbidden {
                    w.evict(CloseReason {
                        code: WS_CLOSE_TENANT_FORBIDDEN,
                        reason: "tenant_suspended",
                    });
                    evicted += 1;
                    return false;
                }
                if deployment_gone {
                    w.evict(CloseReason {
                        code: WS_CLOSE_DEPLOYMENT_DELETED,
                        reason: "deployment_deleted",
                    });
                    evicted += 1;
                    return false;
                }
                w.is_alive()
            });
            !list.is_empty()
        });
        evicted
    }

    /// Returns detailed snapshots of live local workers for `GET /workers` and cluster fan-out.
    pub fn local_worker_details(&self, node: &str, tenant: Option<&str>) -> Vec<PullWorkerDetail> {
        let map = self.inner.workers.read().unwrap();
        let mut out = Vec::new();
        for ((t, deployment_id), list) in map.iter() {
            if let Some(want) = tenant {
                if t != want {
                    continue;
                }
            }
            for w in list.iter().filter(|w| w.is_alive()) {
                out.push(PullWorkerDetail {
                    worker_id: format!("{node}-{}", w.id),
                    node: node.to_string(),
                    pool: w.pool.clone(),
                    deployment_id: deployment_id.clone(),
                    revision: w.revision.read().unwrap().clone(),
                    services: w.services.read().unwrap().clone(),
                    inflight: w.inflight(),
                    max_concurrency: w.max_concurrency,
                    connected_at_ms: w.connected_at_ms,
                    attached_to_non_current: false,
                });
            }
        }
        out
    }

    /// Discovers all peer HTTP base addresses from both `RoutingTable` and live cluster
    /// membership (including 0-range peers), excluding this node's own address.
    pub async fn discover_peer_addrs(&self) -> Vec<String> {
        let Some(cluster) = self.inner.cluster.read().unwrap().clone() else {
            return Vec::new();
        };
        Self::collect_peer_addrs(&cluster).await
    }

    async fn collect_peer_addrs(cluster: &PeerCluster) -> Vec<String> {
        let mut peer_addrs: BTreeSet<String> = BTreeSet::new();
        for (_, leader) in cluster.routing.snapshot() {
            if leader.node_id == cluster.node_id {
                continue;
            }
            if let Some(addr) = leader.address {
                let norm = addr.trim_end_matches('/').to_string();
                if !norm.is_empty() && norm != cluster.self_addr {
                    peer_addrs.insert(norm);
                }
            }
        }
        let members = cluster.session.membership();
        let member_addrs = tokio::time::timeout(PEER_QUERY_TIMEOUT, members.discover_peers())
            .await
            .unwrap_or_else(|_| members.peer_addresses());
        for addr in member_addrs {
            let norm = addr.trim_end_matches('/').to_string();
            if !norm.is_empty() && norm != cluster.self_addr {
                peer_addrs.insert(norm);
            }
        }
        peer_addrs.into_iter().collect()
    }

    /// Fans out `GET /internal/pull/workers/details?tenant=<tenant>` to every discovered
    /// peer (including 0-range peers). Returns `(workers, missing_peer_addrs)`.
    pub async fn cluster_worker_details(
        &self,
        tenant: &str,
    ) -> (Vec<PullWorkerDetail>, Vec<String>) {
        let Some(cluster) = self.inner.cluster.read().unwrap().clone() else {
            return (Vec::new(), Vec::new());
        };
        let peers = Self::collect_peer_addrs(&cluster).await;
        if peers.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let asks = peers.into_iter().map(|addr| {
            let http = cluster.http.clone();
            let secret = cluster.secret.clone();
            let tenant = tenant.to_string();
            async move {
                let Ok(url) = reqwest::Url::parse_with_params(
                    &format!("{addr}/internal/pull/workers/details"),
                    &[("tenant", tenant.as_str())],
                ) else {
                    return (addr, None);
                };
                let req = http.get(url).timeout(PEER_QUERY_TIMEOUT);
                match secret.send(&http, req).await {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<Vec<PullWorkerDetail>>().await {
                            Ok(list) => (addr, Some(list)),
                            Err(_) => (addr, None),
                        }
                    }
                    _ => (addr, None),
                }
            }
        });
        let mut workers = Vec::new();
        let mut missing = Vec::new();
        for (addr, res) in futures::future::join_all(asks).await {
            match res {
                Some(list) => workers.extend(list),
                None => missing.push(addr),
            }
        }
        (workers, missing)
    }

    /// Returns `true` if `(tenant, deployment_id)` has at least one live worker locally or on
    /// any cluster peer (force-refreshes the peer map on local miss and fails closed to `true`
    /// if any peer poll errors so transient peer failures cannot trigger a silent rollback).
    pub async fn has_any_workers(&self, tenant: &str, deployment_id: &str) -> bool {
        if self.worker_count(tenant, deployment_id) > 0 {
            return true;
        }
        let (peers, had_error) = self.find_peers_for_inner(tenant, deployment_id, true).await;
        had_error || !peers.is_empty()
    }

    /// Gracefully shuts down all connected pull workers and internal BIDI bridges, awaiting
    /// clean closure up to `max_wait` so workers immediately fail over to surviving nodes and
    /// `AppState` references drop cleanly (RFC 0009 §5).
    pub async fn shutdown(&self, max_wait: Duration) {
        self.trigger_shutdown();
        let drain = async {
            loop {
                let notified = self.inner.drained.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inner.active_sessions.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        };
        if tokio::time::timeout(max_wait, drain).await.is_err() {
            let remaining = self.inner.active_sessions.load(Ordering::Acquire);
            tracing::warn!(
                remaining,
                "pull worker tunnel drain exceeded shutdown budget"
            );
        }
    }

    /// Performs the HTTP/2 client handshake over an upgraded worker WebSocket, spawns the
    /// HTTP/2 connection driver, and runs `GET /discover` inside the tunnel.
    pub async fn handshake_and_discover(
        &self,
        ws: WebSocket,
        tenant: &str,
        key_id: Option<String>,
        pool: &str,
        max_concurrency: usize,
        signing: Option<(&crate::identity::Identity, &str)>,
    ) -> Result<(Arc<WorkerConn>, Deployment, tokio::task::JoinHandle<()>), DiscoveryError> {
        let (evict_tx, evict_rx) = oneshot::channel();
        let io = TokioIo::new(WsByteStream::new(ws, evict_rx));
        let mut h2_builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
        h2_builder
            .timer(TokioTimer::new())
            .keep_alive_interval(Some(H2_PING_INTERVAL))
            .keep_alive_timeout(H2_PING_TIMEOUT)
            .keep_alive_while_idle(true);

        let (sender, conn) = tokio::time::timeout(
            DISCOVERY_TIMEOUT,
            h2_builder.handshake::<_, TunnelReqBody>(io),
        )
        .await
        .map_err(|_| DiscoveryError::Malformed("HTTP/2 tunnel handshake timed out".into()))?
        .map_err(|e| DiscoveryError::Malformed(format!("HTTP/2 tunnel handshake failed: {e}")))?;

        let closed = Arc::new(AtomicBool::new(false));
        let closed_for_task = Arc::clone(&closed);
        let pool_name = pool.to_string();
        let driver = tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::debug!(pool = %pool_name, error = %e, "pull worker HTTP/2 tunnel closed");
            }
            closed_for_task.store(true, Ordering::Release);
        });

        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let worker = Arc::new(WorkerConn {
            id,
            tenant: tenant.to_string(),
            key_id,
            pool: pool.to_string(),
            max_concurrency: max_concurrency.clamp(1, MAX_WORKER_CONCURRENCY),
            connected_at_ms: cairn_store::entropy::now_ms(),
            revision: RwLock::new(None),
            services: RwLock::new(Vec::new()),
            inflight: Arc::new(AtomicUsize::new(0)),
            inflight_zero: Arc::new(Notify::new()),
            sender,
            closed,
            evict_tx: Mutex::new(Some(evict_tx)),
        });

        let deployment = match discover_over_worker(&worker, pool, signing).await {
            Ok(d) => d,
            Err(e) => {
                worker.mark_closed();
                driver.abort();
                return Err(e);
            }
        };

        Ok((worker, deployment, driver))
    }

    /// Registers an authenticated, discovered worker under `(tenant, deployment_id)`.
    pub fn register_worker(
        &self,
        tenant: &str,
        deployment_id: &str,
        worker: Arc<WorkerConn>,
    ) -> WorkerGuard {
        let key = (tenant.to_string(), deployment_id.to_string());
        if !self.is_shutting_down() {
            let mut map = self.inner.workers.write().unwrap();
            let list = map.entry(key).or_default();
            list.retain(|w| w.is_alive());
            list.push(Arc::clone(&worker));
        } else {
            worker.mark_closed();
        }
        WorkerGuard {
            pool: self.clone(),
            tenant: tenant.to_string(),
            deployment_id: deployment_id.to_string(),
            worker,
        }
    }

    fn remove_worker(&self, tenant: &str, deployment_id: &str, worker_id: u64) {
        let mut map = self.inner.workers.write().unwrap();
        let key = (tenant.to_string(), deployment_id.to_string());
        if let Some(list) = map.get_mut(&key) {
            list.retain(|w| w.id != worker_id && w.is_alive());
            if list.is_empty() {
                map.remove(&key);
            }
        }
    }

    /// Lists all `(tenant, deployment_id)` pairs that currently have at least one live local worker.
    pub fn connected_deployments(&self) -> Vec<PullWorkerSummary> {
        let map = self.inner.workers.read().unwrap();
        let mut out = Vec::new();
        for ((tenant, deployment_id), list) in map.iter() {
            let live: Vec<&Arc<WorkerConn>> = list.iter().filter(|w| w.is_alive()).collect();
            if let Some(first) = live.first() {
                out.push(PullWorkerSummary {
                    tenant: tenant.clone(),
                    deployment_id: deployment_id.clone(),
                    pool: first.pool.clone(),
                    workers: live.len(),
                });
            }
        }
        out
    }

    /// Number of live local workers connected for `(tenant, deployment_id)`.
    pub fn worker_count(&self, tenant: &str, deployment_id: &str) -> usize {
        let map = self.inner.workers.read().unwrap();
        map.get(&(tenant.to_string(), deployment_id.to_string()))
            .map(|list| list.iter().filter(|w| w.is_alive()).count())
            .unwrap_or(0)
    }

    /// Picks a live local worker for `(tenant, deployment_id)`.
    ///
    /// When `require_capacity` is `true`, only workers with `inflight < max_concurrency`
    /// are eligible so saturated nodes spill over to peers before overloading local tunnels.
    /// When `affinity` is provided (Wire v5 RR incremental replay), prefers the pinned
    /// worker (`pullw<id>`) or deterministic consistent-hash slot among eligible workers.
    fn pick_local(
        &self,
        tenant: &str,
        deployment_id: &str,
        require_capacity: bool,
        affinity: Option<&Affinity>,
    ) -> Option<(Arc<WorkerConn>, InflightGuard)> {
        if self.is_shutting_down() {
            return None;
        }
        let map = self.inner.workers.read().unwrap();
        let list = map.get(&(tenant.to_string(), deployment_id.to_string()))?;
        let mut eligible: Vec<&Arc<WorkerConn>> = list
            .iter()
            .filter(|w| {
                w.is_alive()
                    && (!require_capacity || w.inflight.load(Ordering::Acquire) < w.max_concurrency)
            })
            .collect();
        if eligible.is_empty() {
            return None;
        }
        let best = pick_by_affinity(&mut eligible, affinity)
            .unwrap_or_else(|| {
                eligible
                    .iter()
                    .copied()
                    .min_by_key(|w| {
                        let n = w.inflight.load(Ordering::Acquire);
                        let over = usize::from(n >= w.max_concurrency);
                        (over, n)
                    })
                    .expect("eligible is non-empty")
            })
            .clone();
        best.inflight.fetch_add(1, Ordering::AcqRel);
        let guard = InflightGuard {
            inflight: Arc::clone(&best.inflight),
            zero: Arc::clone(&best.inflight_zero),
        };
        Some((best, guard))
    }

    /// Executes a `REQUEST_RESPONSE` turn against a pull-mode deployment (local fast path
    /// when a local worker has spare capacity, spilling to peers when local workers are
    /// saturated or absent, and falling back to an overloaded local worker if no peer can
    /// serve it).
    #[allow(clippy::too_many_arguments)]
    pub async fn call_rr(
        &self,
        tenant: &str,
        deployment_id: &str,
        pool: &str,
        service: &str,
        handler: &str,
        wire_version: u32,
        body: Bytes,
        signing: Option<Signing<'_>>,
        metered: Option<&str>,
        gzip: bool,
        affinity: &Affinity,
        allow_peer_proxy: bool,
    ) -> Result<RrReply, InvokeError> {
        if let Some((worker, _guard)) = self.pick_local(tenant, deployment_id, true, Some(affinity))
        {
            return call_rr_on_worker(
                &worker,
                pool,
                service,
                handler,
                wire_version,
                body,
                signing,
                metered,
                gzip,
                affinity,
            )
            .await;
        }
        let mut last_err: Option<InvokeError> = None;
        if allow_peer_proxy {
            let peers = self.find_peers_for(tenant, deployment_id).await;
            for peer_addr in peers {
                match self
                    .proxy_rr_to_peer(
                        &peer_addr,
                        tenant,
                        deployment_id,
                        pool,
                        service,
                        handler,
                        wire_version,
                        body.clone(),
                        signing,
                        metered,
                        gzip,
                        affinity,
                    )
                    .await
                {
                    Ok(reply) => return Ok(reply),
                    Err(e @ InvokeError::Transport(_)) => {
                        self.invalidate_peer_cache();
                        last_err = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        // Fallback: if all peers were saturated/absent but a local worker is still alive
        // at/above `max_concurrency`, use it rather than failing the turn outright.
        if let Some((worker, _guard)) =
            self.pick_local(tenant, deployment_id, false, Some(affinity))
        {
            return call_rr_on_worker(
                &worker,
                pool,
                service,
                handler,
                wire_version,
                body,
                signing,
                metered,
                gzip,
                affinity,
            )
            .await;
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Err(InvokeError::Transport(format!(
            "no connected pull worker for pool {pool:?} (deployment {deployment_id})"
        )))
    }

    /// Opens a `BIDI_STREAM` turn against a pull-mode deployment (local fast path when a
    /// local worker has spare capacity, spilling to peers when saturated or absent, and
    /// falling back to an overloaded local worker if no peer can take it).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_bidi(
        &self,
        tenant: &str,
        deployment_id: &str,
        pool: &str,
        service: &str,
        handler: &str,
        wire_version: u32,
        opening: Bytes,
        signing: Option<Signing<'_>>,
        metered: Option<&str>,
        allow_peer_proxy: bool,
    ) -> Result<BidiSession, InvokeError> {
        if let Some((worker, guard)) = self.pick_local(tenant, deployment_id, true, None) {
            return open_bidi_on_worker(
                &worker,
                guard,
                pool,
                service,
                handler,
                wire_version,
                opening,
                signing,
                metered,
            )
            .await;
        }
        let mut last_err: Option<InvokeError> = None;
        if allow_peer_proxy {
            let peers = self.find_peers_for(tenant, deployment_id).await;
            for peer_addr in peers {
                match self
                    .proxy_bidi_to_peer(
                        &peer_addr,
                        tenant,
                        deployment_id,
                        pool,
                        service,
                        handler,
                        wire_version,
                        opening.clone(),
                        signing,
                        metered,
                    )
                    .await
                {
                    Ok(session) => return Ok(session),
                    Err(e @ InvokeError::Transport(_)) => {
                        self.invalidate_peer_cache();
                        last_err = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        if let Some((worker, guard)) = self.pick_local(tenant, deployment_id, false, None) {
            return open_bidi_on_worker(
                &worker,
                guard,
                pool,
                service,
                handler,
                wire_version,
                opening,
                signing,
                metered,
            )
            .await;
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Err(InvokeError::Transport(format!(
            "no connected pull worker for pool {pool:?} (deployment {deployment_id})"
        )))
    }

    /// Executes a local-only raw RR request for `/internal/pull/rr` (preserves raw HTTP
    /// status, headers, and body without double decompression/decoding).
    #[allow(clippy::too_many_arguments)]
    pub async fn local_proxy_raw_rr(
        &self,
        tenant: &str,
        deployment_id: &str,
        pool: &str,
        service: &str,
        handler: &str,
        forward_headers: &HeaderMap,
        body: Bytes,
    ) -> Result<(StatusCode, HeaderMap, Bytes), InvokeError> {
        let aff = Affinity {
            cookie: forward_headers
                .get(header::COOKIE)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
            fly: forward_headers
                .get("fly-force-instance-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
        };
        let Some((worker, _guard)) = self.pick_local(tenant, deployment_id, true, Some(&aff))
        else {
            return Err(InvokeError::Transport(format!(
                "no local pull worker with spare capacity for pool {pool:?} (deployment {deployment_id})"
            )));
        };
        if worker.pool() != pool {
            return Err(InvokeError::Transport(format!(
                "worker pool mismatch: expected {:?}, connected {:?}",
                pool,
                worker.pool()
            )));
        }
        let host = pull_host(worker.pool());
        let uri = format!("http://{host}/invoke/{service}/{handler}");
        let mut req_builder = Request::builder().method("POST").uri(&uri);
        for name in [
            header::CONTENT_TYPE,
            header::ACCEPT,
            header::ACCEPT_ENCODING,
            header::CONTENT_ENCODING,
            header::COOKIE,
        ] {
            if let Some(v) = forward_headers.get(&name) {
                req_builder = req_builder.header(name, v);
            }
        }
        if let Some(v) = forward_headers.get("fly-force-instance-id") {
            req_builder = req_builder.header("fly-force-instance-id", v);
        }
        req_builder = copy_identity_headers(forward_headers, req_builder);
        let req = req_builder
            .body(TunnelReqBody::full(body))
            .map_err(|e| InvokeError::Transport(e.to_string()))?;

        let mut sender = worker.sender.clone();
        sender
            .ready()
            .await
            .map_err(|e| InvokeError::Transport(format!("pull tunnel not ready: {e}")))?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| InvokeError::Transport(format!("pull tunnel send failed: {e}")))?;
        let status = resp.status();
        let mut headers = resp.headers().clone();
        if headers.contains_key(invoker::REPLAY_CACHE_HEADER)
            && !headers.contains_key(invoker::AFFINITY_HEADER)
        {
            if let Ok(val) = axum::http::HeaderValue::from_str(&format!("fly=pullw{}", worker.id()))
            {
                headers.insert(invoker::AFFINITY_HEADER, val);
            }
        }
        let bytes = read_hyper_capped(resp.into_body(), RESPONSE_BODY_MAX).await?;
        Ok((status, headers, bytes))
    }

    /// Picks a live local worker with spare capacity (`inflight < max_concurrency`).
    pub fn pick_local_worker(
        &self,
        tenant: &str,
        deployment_id: &str,
    ) -> Option<(Arc<WorkerConn>, InflightGuard)> {
        self.pick_local(tenant, deployment_id, true, None)
    }

    /// Opens a raw HTTP/2 BIDI stream on a pre-selected local worker (for `/internal/pull/bidi`).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_raw_bidi_on_worker(
        worker: &WorkerConn,
        pool: &str,
        service: &str,
        handler: &str,
        forward_headers: &HeaderMap,
        opening: Bytes,
    ) -> Result<(mpsc::Sender<Bytes>, Incoming, HeaderMap), InvokeError> {
        if worker.pool() != pool {
            return Err(InvokeError::Transport(format!(
                "worker pool mismatch: expected {:?}, connected {:?}",
                pool,
                worker.pool()
            )));
        }
        let host = pull_host(worker.pool());
        let uri = format!("http://{host}/invoke/{service}/{handler}");
        let (tx, rx) = mpsc::channel::<Bytes>(invoker::BIDI_QUEUE);
        if !opening.is_empty() {
            let _ = tx.try_send(opening);
        }
        let mut req_builder = Request::builder().method("POST").uri(&uri);
        for name in [header::CONTENT_TYPE, header::ACCEPT] {
            if let Some(v) = forward_headers.get(&name) {
                req_builder = req_builder.header(name, v);
            }
        }
        req_builder = copy_identity_headers(forward_headers, req_builder);
        let req = req_builder
            .body(TunnelReqBody::stream(rx, None, false))
            .map_err(|e| InvokeError::Transport(e.to_string()))?;

        let mut sender = worker.sender.clone();
        let resp = tokio::time::timeout(BIDI_HEADERS_TIMEOUT, async {
            sender
                .ready()
                .await
                .map_err(|e| InvokeError::Transport(format!("pull tunnel not ready: {e}")))?;
            sender
                .send_request(req)
                .await
                .map_err(|e| InvokeError::Transport(format!("pull tunnel bidi open failed: {e}")))
        })
        .await
        .map_err(|_| InvokeError::NoResponseHeaders { url: uri.clone() })??;

        let status = resp.status();
        let headers = resp.headers().clone();
        if !status.is_success() {
            let err_body = read_hyper_capped(resp.into_body(), 4096)
                .await
                .unwrap_or_default();
            return Err(InvokeError::Status {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&err_body).into_owned(),
            });
        }
        let resp_ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if !invoker::known_invocation_type(&resp_ct) {
            return Err(InvokeError::WrongContentType(resp_ct));
        }
        Ok((tx, resp.into_body(), headers))
    }

    fn invalidate_peer_cache(&self) {
        if let Some(peer) = self.inner.cluster.read().unwrap().as_ref() {
            let mut cache = peer.cache.lock().unwrap();
            cache.fetched_at = None;
            cache.by_deployment.clear();
        }
    }

    fn rotate_peers(&self, mut addrs: Vec<String>) -> Vec<String> {
        if addrs.len() > 1 {
            let off = self.inner.peer_rr.fetch_add(1, Ordering::Relaxed) % addrs.len();
            addrs.rotate_left(off);
        }
        addrs
    }

    async fn find_peers_for(&self, tenant: &str, deployment_id: &str) -> Vec<String> {
        self.find_peers_for_inner(tenant, deployment_id, false)
            .await
            .0
    }

    async fn find_peers_for_inner(
        &self,
        tenant: &str,
        deployment_id: &str,
        force_refresh: bool,
    ) -> (Vec<String>, bool) {
        let Some(cluster) = self.inner.cluster.read().unwrap().clone() else {
            return (Vec::new(), false);
        };
        let key = (tenant.to_string(), deployment_id.to_string());
        if !force_refresh {
            let cache = cluster.cache.lock().unwrap();
            if cache
                .fetched_at
                .is_some_and(|t| t.elapsed() < PEER_CACHE_TTL)
            {
                return (
                    cache
                        .by_deployment
                        .get(&key)
                        .cloned()
                        .map(|v| self.rotate_peers(v))
                        .unwrap_or_default(),
                    false,
                );
            }
        }

        // Singleflight peer cache refresh so concurrent cache misses share one cluster poll.
        let _refresh_guard = cluster.refresh_lock.lock().await;
        if !force_refresh {
            let cache = cluster.cache.lock().unwrap();
            if cache
                .fetched_at
                .is_some_and(|t| t.elapsed() < PEER_CACHE_TTL)
            {
                return (
                    cache
                        .by_deployment
                        .get(&key)
                        .cloned()
                        .map(|v| self.rotate_peers(v))
                        .unwrap_or_default(),
                    false,
                );
            }
        }

        // Union peers from RoutingTable AND live cluster membership so nodes leading 0 ranges
        // are always discovered.
        let peer_addrs = Self::collect_peer_addrs(&cluster).await;

        if peer_addrs.is_empty() {
            let mut cache = cluster.cache.lock().unwrap();
            cache.fetched_at = Some(tokio::time::Instant::now());
            cache.by_deployment.clear();
            return (Vec::new(), false);
        }

        let asks = peer_addrs.into_iter().map(|addr| {
            let http = cluster.http.clone();
            let secret = cluster.secret.clone();
            async move {
                let url = format!("{addr}/internal/pull/workers");
                let req = http.get(&url).timeout(PEER_QUERY_TIMEOUT);
                match secret.send(&http, req).await {
                    Ok(resp) if resp.status().is_success() => {
                        match resp.json::<Vec<PullWorkerSummary>>().await {
                            Ok(list) => (addr, Ok(list)),
                            Err(_) => (addr, Err(())),
                        }
                    }
                    _ => (addr, Err(())),
                }
            }
        });
        let results = futures::future::join_all(asks).await;

        let mut next_map: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        let mut had_error = false;
        for (addr, res) in results {
            match res {
                Ok(list) => {
                    for item in list {
                        if item.workers > 0 {
                            next_map
                                .entry((item.tenant, item.deployment_id))
                                .or_default()
                                .push(addr.clone());
                        }
                    }
                }
                Err(()) => had_error = true,
            }
        }
        let found = next_map
            .get(&key)
            .cloned()
            .map(|v| self.rotate_peers(v))
            .unwrap_or_default();
        {
            let mut cache = cluster.cache.lock().unwrap();
            cache.fetched_at = Some(tokio::time::Instant::now());
            cache.by_deployment = next_map;
        }
        (found, had_error)
    }

    #[allow(clippy::too_many_arguments)]
    async fn proxy_rr_to_peer(
        &self,
        peer_addr: &str,
        tenant: &str,
        deployment_id: &str,
        pool: &str,
        service: &str,
        handler: &str,
        wire_version: u32,
        body: Bytes,
        signing: Option<Signing<'_>>,
        metered: Option<&str>,
        gzip: bool,
        affinity: &Affinity,
    ) -> Result<RrReply, InvokeError> {
        let cluster =
            self.inner.cluster.read().unwrap().clone().ok_or_else(|| {
                InvokeError::Transport("cluster peer proxy not configured".into())
            })?;

        let base = format!("{}/internal/pull/rr", peer_addr.trim_end_matches('/'));
        let url = reqwest::Url::parse_with_params(
            &base,
            &[
                ("tenant", tenant),
                ("deployment_id", deployment_id),
                ("pool", pool),
                ("service", service),
                ("handler", handler),
            ],
        )
        .map_err(|e| InvokeError::Transport(e.to_string()))?;

        let ct = invoker::invocation_content_type(wire_version);
        let mut req = cluster
            .http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, ct)
            .header(reqwest::header::ACCEPT, ct);
        if let Some(s) = signing {
            let host = pull_host(pool);
            let path = format!("/invoke/{service}/{handler}");
            for (k, v) in s.headers(&path, Some(&host), Some(body.as_ref())) {
                req = req.header(k, v);
            }
        }
        let body = if gzip {
            req = req.header(reqwest::header::ACCEPT_ENCODING, invoker::GZIP);
            match invoker::compress_off_engine(body).await {
                Ok(z) => {
                    req = req.header(reqwest::header::CONTENT_ENCODING, invoker::GZIP);
                    z
                }
                Err(body) => body,
            }
        } else {
            body
        };
        let sent = body.len();
        req = req.body(body);
        if let Some(c) = &affinity.cookie {
            req = req.header(reqwest::header::COOKIE, c);
        }
        if let Some(f) = &affinity.fly {
            req = req.header("fly-force-instance-id", f);
        }

        let resp = cluster
            .secret
            .send(&cluster.http, req)
            .await
            .map_err(|e| InvokeError::Transport(format!("pull peer proxy failed: {e}")))?;

        let status = resp.status();
        let headers = resp.headers().clone();
        if let Some(kind) = headers
            .get(INTERNAL_PULL_PROXY_ERR_HEADER)
            .and_then(|v| v.to_str().ok())
        {
            let msg = invoker::read_capped(resp, 4096)
                .await
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default();
            return match kind {
                INTERNAL_PULL_PROXY_ERR_TOO_LARGE => Err(InvokeError::TooLarge(RESPONSE_BODY_MAX)),
                _ => Err(InvokeError::Transport(if msg.is_empty() {
                    format!("pull peer proxy returned HTTP {status}")
                } else {
                    msg
                })),
            };
        }

        crate::metrics::sdk::add_bytes(Rr, ToSdk, sent);
        if let Some(t) = metered {
            crate::metering::sdk_bytes(t, sent as u64, 0);
        }

        let raw_body = invoker::read_capped(resp, RESPONSE_BODY_MAX).await?;
        invoker::parse_rr_response(status, &headers, raw_body, gzip, metered).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn proxy_bidi_to_peer(
        &self,
        peer_addr: &str,
        tenant: &str,
        deployment_id: &str,
        pool: &str,
        service: &str,
        handler: &str,
        wire_version: u32,
        opening: Bytes,
        signing: Option<Signing<'_>>,
        metered: Option<&str>,
    ) -> Result<BidiSession, InvokeError> {
        let cluster =
            self.inner.cluster.read().unwrap().clone().ok_or_else(|| {
                InvokeError::Transport("cluster peer proxy not configured".into())
            })?;

        let http_base = format!("{}/internal/pull/bidi", peer_addr.trim_end_matches('/'));
        let parsed = reqwest::Url::parse_with_params(
            &http_base,
            &[
                ("tenant", tenant),
                ("deployment_id", deployment_id),
                ("pool", pool),
                ("service", service),
                ("handler", handler),
                ("opening", INTERNAL_BIDI_OPENING_CHUNKED),
            ],
        )
        .map_err(|e| InvokeError::Transport(e.to_string()))?;
        let path_and_query = match parsed.query() {
            Some(q) => format!("{}?{q}", parsed.path()),
            None => parsed.path().to_string(),
        };
        let ws_url = if let Some(rest) = parsed.as_str().strip_prefix("http://") {
            format!("ws://{rest}")
        } else if let Some(rest) = parsed.as_str().strip_prefix("https://") {
            format!("wss://{rest}")
        } else {
            return Err(InvokeError::Transport(format!(
                "internal pull bidi proxy requires http:// or https:// peer internal address, got {peer_addr:?}"
            )));
        };

        let mut ws_req =
            tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
                ws_url.as_str(),
            )
            .map_err(|e| InvokeError::Transport(e.to_string()))?;

        let ct = invoker::invocation_content_type(wire_version);
        ws_req
            .headers_mut()
            .insert(header::CONTENT_TYPE, ct.parse().unwrap());
        ws_req
            .headers_mut()
            .insert(header::ACCEPT, ct.parse().unwrap());
        if let Some(s) = signing {
            let host = pull_host(pool);
            let path = format!("/invoke/{service}/{handler}");
            for (k, v) in s.headers(&path, Some(&host), Some(opening.as_ref())) {
                if let (Ok(hn), Ok(hv)) = (
                    header::HeaderName::from_bytes(k.as_bytes()),
                    header::HeaderValue::from_str(&v),
                ) {
                    ws_req.headers_mut().insert(hn, hv);
                }
            }
        }
        // Sign the internal WebSocket upgrade request with ClusterSecret (empty body).
        for (k, v) in cluster.secret.sign_headers("GET", &path_and_query, &[]) {
            if let (Ok(hn), Ok(hv)) = (
                header::HeaderName::from_bytes(k.as_bytes()),
                header::HeaderValue::from_str(&v),
            ) {
                ws_req.headers_mut().insert(hn, hv);
            }
        }

        let (mut ws_stream, resp) = tokio::time::timeout(
            BIDI_HEADERS_TIMEOUT,
            tokio_tungstenite::connect_async(ws_req),
        )
        .await
        .map_err(|_| InvokeError::NoResponseHeaders {
            url: ws_url.clone(),
        })?
        .map_err(|e| match e {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                let status = resp.status().as_u16();
                let body = resp
                    .into_body()
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                    .unwrap_or_default();
                if status == StatusCode::SERVICE_UNAVAILABLE.as_u16() {
                    InvokeError::Transport(format!("pull peer proxy returned 503: {body}"))
                } else {
                    InvokeError::Status { status, body }
                }
            }
            other => InvokeError::Transport(format!("pull peer bidi connect failed: {other}")),
        })?;

        // Negotiated chunked opening frames: if the peer echoed `x-cairn-pull-opening: chunked`,
        // split `opening` into `WS_WRITE_CHUNK` binary frames followed by `OPENING_END`; otherwise
        // fall back to a single binary frame for N-1 rolling-upgrade compatibility.
        let chunked_opening = resp
            .headers()
            .get(INTERNAL_BIDI_OPENING_HEADER)
            .and_then(|v| v.to_str().ok())
            == Some(INTERNAL_BIDI_OPENING_CHUNKED);
        let opening_len = opening.len();
        if chunked_opening {
            let mut offset = 0usize;
            while offset < opening.len() {
                let end = (offset + WS_WRITE_CHUNK).min(opening.len());
                ws_stream
                    .send(tokio_tungstenite::tungstenite::Message::Binary(
                        opening.slice(offset..end),
                    ))
                    .await
                    .map_err(|e| {
                        InvokeError::Transport(format!("pull peer bidi opening chunk failed: {e}"))
                    })?;
                offset = end;
            }
            ws_stream
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    INTERNAL_BIDI_OPENING_END.into(),
                ))
                .await
                .map_err(|e| {
                    InvokeError::Transport(format!("pull peer bidi opening end failed: {e}"))
                })?;
        } else {
            ws_stream
                .send(tokio_tungstenite::tungstenite::Message::Binary(opening))
                .await
                .map_err(|e| {
                    InvokeError::Transport(format!("pull peer bidi opening failed: {e}"))
                })?;
        }

        let open_reply = tokio::time::timeout(BIDI_HEADERS_TIMEOUT, async {
            while let Some(item) = ws_stream.next().await {
                match item {
                    Ok(tokio_tungstenite::tungstenite::Message::Text(txt)) => {
                        return serde_json::from_str::<InternalBidiOpenReply>(txt.as_str())
                            .map_err(|e| {
                                InvokeError::Transport(format!(
                                    "malformed pull peer bidi open reply: {e}"
                                ))
                            });
                    }
                    Ok(tokio_tungstenite::tungstenite::Message::Ping(_))
                    | Ok(tokio_tungstenite::tungstenite::Message::Pong(_)) => continue,
                    Ok(tokio_tungstenite::tungstenite::Message::Close(_)) => {
                        return Err(InvokeError::Transport(
                            "pull peer closed internal bidi socket before open reply".into(),
                        ));
                    }
                    Ok(_) => {
                        return Err(InvokeError::Transport(
                            "unexpected frame from pull peer before open reply".into(),
                        ));
                    }
                    Err(e) => {
                        return Err(InvokeError::Transport(format!(
                            "pull peer bidi open read failed: {e}"
                        )));
                    }
                }
            }
            Err(InvokeError::Transport(
                "pull peer closed internal bidi socket before open reply".into(),
            ))
        })
        .await
        .map_err(|_| InvokeError::NoResponseHeaders {
            url: ws_url.clone(),
        })??;

        open_reply.into_result()?;

        crate::metrics::sdk::add_bytes(Bidi, ToSdk, opening_len);
        if let Some(t) = metered {
            crate::metering::sdk_bytes(t, opening_len as u64, 0);
        }

        let (mut ws_sink, mut ws_rx) = ws_stream.split();
        let (to_tx, mut to_rx) = mpsc::channel::<Bytes>(invoker::BIDI_QUEUE);
        let (from_tx, from_rx) = mpsc::channel::<Result<Bytes, String>>(invoker::BIDI_QUEUE);
        let metered_out = metered.map(str::to_string);

        tokio::spawn(async move {
            while let Some(chunk) = to_rx.recv().await {
                let n = chunk.len();
                if ws_sink
                    .send(tokio_tungstenite::tungstenite::Message::Binary(chunk))
                    .await
                    .is_err()
                {
                    break;
                }
                crate::metrics::sdk::add_bytes(Bidi, ToSdk, n);
                if let Some(ref t) = metered_out {
                    crate::metering::sdk_bytes(t, n as u64, 0);
                }
            }
            // Half-close the request side via a control text frame (NOT WsMessage::Close) so
            // the peer can finish draining the worker's HTTP/2 response without RST_STREAM.
            let _ = ws_sink
                .send(tokio_tungstenite::tungstenite::Message::Text(
                    INTERNAL_BIDI_END_STREAM.into(),
                ))
                .await;
            let _ = ws_sink.flush().await;
        });

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = from_tx.closed() => break,
                    item = ws_rx.next() => match item {
                        Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(b))) => {
                            if !b.is_empty() && from_tx.send(Ok(b)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(tokio_tungstenite::tungstenite::Message::Close(_))) | None => break,
                        Some(Ok(_)) => continue,
                        Some(Err(e)) => {
                            let _ = from_tx.send(Err(e.to_string())).await;
                            break;
                        }
                    },
                }
            }
        });

        let stream = futures::stream::unfold(from_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(BidiSession::from_parts(to_tx, Box::pin(stream), metered))
    }
}

// ── Local worker HTTP/2 operations ────────────────────────────────────────

async fn discover_over_worker(
    worker: &WorkerConn,
    pool: &str,
    signing: Option<(&crate::identity::Identity, &str)>,
) -> Result<Deployment, DiscoveryError> {
    let host = pull_host(pool);
    let uri = format!("http://{host}/discover");
    let mut req_builder = Request::builder()
        .method("GET")
        .uri(&uri)
        .header(header::ACCEPT, discovery::DISCOVERY_V1);
    if let Some((identity, tenant)) = signing {
        let s = Signing {
            identity,
            tenant,
            jti: crate::identity::DISCOVER_JTI,
            key: None,
            now_ms: cairn_store::entropy::now_ms(),
        };
        for (k, v) in s.headers("/discover", Some(&host), None) {
            req_builder = req_builder.header(k, v);
        }
    }
    let req = req_builder
        .body(TunnelReqBody::Full(None))
        .map_err(|e| DiscoveryError::Malformed(e.to_string()))?;

    let mut sender = worker.sender.clone();
    // Bound the ENTIRE /discover exchange — headers AND body — under DISCOVERY_TIMEOUT.
    let (ct, body) = tokio::time::timeout(DISCOVERY_TIMEOUT, async {
        sender
            .ready()
            .await
            .map_err(|e| DiscoveryError::Malformed(format!("tunnel not ready: {e}")))?;
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| DiscoveryError::Malformed(format!("/discover failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(DiscoveryError::Malformed(format!(
                "/discover returned HTTP {}",
                resp.status()
            )));
        }
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = read_hyper_capped(resp.into_body(), DISCOVERY_BODY_MAX)
            .await
            .map_err(|e| match e {
                InvokeError::TooLarge(_) => DiscoveryError::TooLarge,
                other => DiscoveryError::Malformed(other.to_string()),
            })?;
        Ok::<_, DiscoveryError>((ct, body))
    })
    .await
    .map_err(|_| DiscoveryError::Malformed("/discover timed out over pull tunnel".into()))??;

    discovery::accept_discovered(&pull_endpoint(pool), &ct, &body, "HTTP/2")
}

#[allow(clippy::too_many_arguments)]
async fn call_rr_on_worker(
    worker: &WorkerConn,
    pool: &str,
    service: &str,
    handler: &str,
    wire_version: u32,
    body: Bytes,
    signing: Option<Signing<'_>>,
    metered: Option<&str>,
    gzip: bool,
    affinity: &Affinity,
) -> Result<RrReply, InvokeError> {
    let host = pull_host(pool);
    let path = format!("/invoke/{service}/{handler}");
    let uri = format!("http://{host}{path}");
    let ct = invoker::invocation_content_type(wire_version);
    let mut req_builder = Request::builder()
        .method("POST")
        .uri(&uri)
        .header(header::CONTENT_TYPE, ct)
        .header(header::ACCEPT, ct);

    if let Some(s) = signing {
        for (k, v) in s.headers(&path, Some(&host), Some(body.as_ref())) {
            req_builder = req_builder.header(k, v);
        }
    }
    let body = if gzip {
        req_builder = req_builder.header(header::ACCEPT_ENCODING, invoker::GZIP);
        match invoker::compress_off_engine(body).await {
            Ok(z) => {
                req_builder = req_builder.header(header::CONTENT_ENCODING, invoker::GZIP);
                z
            }
            Err(body) => body,
        }
    } else {
        body
    };
    if let Some(c) = &affinity.cookie {
        req_builder = req_builder.header(header::COOKIE, c);
    }
    if let Some(f) = &affinity.fly {
        req_builder = req_builder.header("fly-force-instance-id", f);
    }
    let sent = body.len();
    let req = req_builder
        .body(TunnelReqBody::full(body))
        .map_err(|e| InvokeError::Transport(e.to_string()))?;

    let mut sender = worker.sender.clone();
    sender
        .ready()
        .await
        .map_err(|e| InvokeError::Transport(format!("pull tunnel closed: {e}")))?;
    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| InvokeError::Transport(format!("pull tunnel send failed: {e}")))?;

    crate::metrics::sdk::add_bytes(Rr, ToSdk, sent);
    if let Some(t) = metered {
        crate::metering::sdk_bytes(t, sent as u64, 0);
    }

    let status = resp.status();
    let headers = resp.headers().clone();
    let raw_body = read_hyper_capped(resp.into_body(), RESPONSE_BODY_MAX).await?;
    let mut reply = invoker::parse_rr_response(status, &headers, raw_body, gzip, metered).await?;
    if reply.cache.is_some() && reply.affinity.fly.is_none() {
        reply.affinity.fly = Some(format!("pullw{}", worker.id()));
    }
    Ok(reply)
}

/// Selects an eligible local worker honoring Wire v5 RR affinity (`pullw<id>` exact match,
/// otherwise deterministic FNV-1a hash over `fly` / `cookie` sorted by worker id).
fn pick_by_affinity<'a>(
    eligible: &mut [&'a Arc<WorkerConn>],
    affinity: Option<&Affinity>,
) -> Option<&'a Arc<WorkerConn>> {
    let aff = affinity?;
    if let Some(fly) = aff.fly.as_deref() {
        if let Some(id) = fly
            .strip_prefix("pullw")
            .and_then(|s| s.parse::<u64>().ok())
        {
            if let Some(&w) = eligible.iter().find(|w| w.id() == id) {
                return Some(w);
            }
        }
    }
    let key = aff.fly.as_deref().or(aff.cookie.as_deref())?;
    if key.is_empty() {
        return None;
    }
    eligible.sort_by_key(|w| w.id());
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    Some(eligible[(h as usize) % eligible.len()])
}

#[allow(clippy::too_many_arguments)]
async fn open_bidi_on_worker(
    worker: &WorkerConn,
    inflight_guard: InflightGuard,
    pool: &str,
    service: &str,
    handler: &str,
    wire_version: u32,
    opening: Bytes,
    signing: Option<Signing<'_>>,
    metered: Option<&str>,
) -> Result<BidiSession, InvokeError> {
    let host = pull_host(pool);
    let path = format!("/invoke/{service}/{handler}");
    let uri = format!("http://{host}{path}");
    let (tx, rx) = mpsc::channel::<Bytes>(invoker::BIDI_QUEUE);
    let signed_opening = opening.clone();
    tx.try_send(opening).expect("a fresh queue has room");

    let ct = invoker::invocation_content_type(wire_version);
    let mut req_builder = Request::builder()
        .method("POST")
        .uri(&uri)
        .header(header::CONTENT_TYPE, ct)
        .header(header::ACCEPT, ct);
    if let Some(s) = signing {
        for (k, v) in s.headers(&path, Some(&host), Some(signed_opening.as_ref())) {
            req_builder = req_builder.header(k, v);
        }
    }
    let req = req_builder
        .body(TunnelReqBody::stream(rx, metered, true))
        .map_err(|e| InvokeError::Transport(e.to_string()))?;

    let mut sender = worker.sender.clone();
    let resp = tokio::time::timeout(BIDI_HEADERS_TIMEOUT, async {
        sender
            .ready()
            .await
            .map_err(|e| InvokeError::Transport(format!("pull tunnel closed: {e}")))?;
        sender
            .send_request(req)
            .await
            .map_err(|e| InvokeError::Transport(format!("pull tunnel bidi open failed: {e}")))
    })
    .await
    .map_err(|_| InvokeError::NoResponseHeaders { url: uri.clone() })??;

    let status = resp.status();
    if !status.is_success() {
        let err_body = read_hyper_capped(resp.into_body(), 4096)
            .await
            .unwrap_or_default();
        return Err(InvokeError::Status {
            status: status.as_u16(),
            body: String::from_utf8_lossy(&err_body).into_owned(),
        });
    }
    let resp_ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !invoker::known_invocation_type(&resp_ct) {
        return Err(InvokeError::WrongContentType(resp_ct));
    }

    let incoming = resp.into_body();
    // Hold `inflight_guard` inside the stream state so it drops automatically when the
    // `BidiSession` ends or is dropped.
    let stream =
        futures::stream::unfold((incoming, inflight_guard), |(mut body, guard)| async move {
            loop {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            if !data.is_empty() {
                                return Some((Ok(data), (body, guard)));
                            }
                        }
                    }
                    Some(Err(e)) => return Some((Err(e.to_string()), (body, guard))),
                    None => return None,
                }
            }
        });

    Ok(BidiSession::from_parts(tx, Box::pin(stream), metered))
}

async fn read_hyper_capped(mut body: Incoming, max: usize) -> Result<Bytes, InvokeError> {
    let mut out = BytesMut::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| InvokeError::Transport(e.to_string()))?;
        if let Ok(data) = frame.into_data() {
            if out.len() + data.len() > max {
                return Err(InvokeError::TooLarge(max));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out.freeze())
}

/// Bridges an axum server-side internal WebSocket with a local worker's raw HTTP/2 BIDI stream.
///
/// Request half-close is signaled via [`INTERNAL_BIDI_END_STREAM`] (text frame) rather than
/// closing the WebSocket, allowing the worker's response stream to finish draining cleanly
/// without sending HTTP/2 `RST_STREAM(CANCEL)`.
pub async fn bridge_internal_bidi_ws(
    ws: WebSocket,
    to_sdk: mpsc::Sender<Bytes>,
    mut from_sdk: Incoming,
    _guard: InflightGuard,
    mut shutdown: watch::Receiver<bool>,
) {
    let (mut ws_sink, mut ws_rx) = ws.split();

    let mut send_task = tokio::spawn(async move {
        while let Some(frame_res) = from_sdk.frame().await {
            match frame_res {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        if !data.is_empty() && ws_sink.send(WsMessage::Binary(data)).await.is_err()
                        {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        let _ = ws_sink.send(WsMessage::Close(None)).await;
    });

    let mut to_sdk = Some(to_sdk);
    loop {
        let stop_wait = async {
            let _ = shutdown.wait_for(|v| *v).await;
        };
        tokio::select! {
            biased;
            _ = stop_wait => {
                to_sdk.take();
                break;
            }
            item = ws_rx.next() => {
                match item {
                    Some(Ok(WsMessage::Binary(b))) => {
                        if !b.is_empty() {
                            if let Some(ref tx) = to_sdk {
                                if tx.send(b).await.is_err() {
                                    to_sdk.take();
                                }
                            }
                        }
                    }
                    Some(Ok(WsMessage::Text(t))) if t.as_str() == INTERNAL_BIDI_END_STREAM => {
                        // Half-close the HTTP/2 request body; let `send_task` drain response frames.
                        to_sdk.take();
                        break;
                    }
                    Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => {
                        to_sdk.take();
                        break;
                    }
                    Some(Ok(_)) => continue,
                }
            }
        }
    }
    drop(to_sdk);
    if tokio::time::timeout(invoker::BIDI_CLOSE_GRACE, &mut send_task)
        .await
        .is_err()
    {
        send_task.abort();
        let _ = send_task.await;
    }
}

/// Helper for converting a `Full<Bytes>` response in tests.
#[allow(dead_code)]
fn _assert_full_body(_: Full<Bytes>) {}
