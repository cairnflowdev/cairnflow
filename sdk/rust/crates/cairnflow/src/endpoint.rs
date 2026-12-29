// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! HTTP/1.1 + h2c (`BIDI_STREAM`) endpoint router, Hyper server, Tower integration,
//! request identity verification, wire v5 replay cache, and wire v6 segmented values.

use std::collections::HashSet;
use std::convert::Infallible;
use std::future::Future;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Once};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use cairnflow_core::bidi::{serve_bidi, BidiConfig};
use cairnflow_core::identity::{
    body_hash, expected_jti, jwt_signature_part, unix_now_secs, BoundRequest, IdentityClaims,
    IdentityVerifier, UsedTokens, DISCOVER_JTI, JWT_HEADER,
};
use cairnflow_core::replay::{keep, rejoin, ReplayCache, ReplayCacheLimits};
use cairnflow_core::values::{
    normalize_origin, SegmentCache, SegmentTransport, ValueLimits, ValuesSession,
    DEFAULT_VALUE_CACHE_BYTES, WIRE_SEGMENTED,
};
use cairnflow_core::{request_response, ClockFn, FetchArtifactFn, TurnConfig};
use cairnflow_wire::{
    decode_frames, encode_frames, pb, Frame, FrameError, FrameHeader, FrameSplitter, MessageType,
    HEADER_LEN,
};
use flate2::read::MultiGzDecoder;
use flate2::write::{GzEncoder, MultiGzDecoder as WriteMultiGzDecoder};
use flate2::Compression;
use http::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, HOST};
use http::{HeaderMap, Method, Request, Response, StatusCode, Version};
use http_body::{Body as HttpBody, Frame as BodyFrame};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use prost::Message as ProstMessage;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::manifest::{
    manifest_json, ManifestOptions, DISCOVERY_V1, MAX_PROTOCOL_VERSION, MIN_PROTOCOL_VERSION,
    REPLAY_DELTA_VERSION,
};
use crate::service::{BindableService, HandlerDef, HandlerKind, ServiceDef, ServiceKind};

const MAX_REQUEST_BODY: usize = 256 << 20;
const GZIP_MIN_BYTES: usize = 8 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const RR_BODY_READ_TIMEOUT: Duration = Duration::from_secs(60);
const SHUTDOWN_GRACE_PERIOD: Duration = Duration::from_secs(30);
const BIDI_INBOUND_CHANNEL_CAP: usize = 64;
const BIDI_OUTBOUND_CHANNEL_CAP: usize = 64;

static UNVERIFIED_WARN: Once = Once::new();

/// Configuration error returned by [`EndpointBuilder::build`].
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ConfigError(pub String);

/// Default production HTTP transport for wire-v6 segmented values (no redirects, no gzip, 60s timeout).
#[cfg(feature = "client")]
struct ReqwestSegmentTransport {
    client: reqwest::Client,
}

#[cfg(feature = "client")]
impl ReqwestSegmentTransport {
    fn new() -> Self {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_gzip()
            .timeout(Duration::from_secs(60))
            .build()
            .expect("building segment reqwest client");
        Self { client }
    }
}

#[cfg(feature = "client")]
impl SegmentTransport for ReqwestSegmentTransport {
    fn fetch(
        &self,
        url: String,
        max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send + '_>> {
        Box::pin(async move {
            let mut resp = self.client.get(&url).send().await.map_err(|e| {
                if e.is_timeout() {
                    "timeout".to_string()
                } else if e.is_connect() {
                    "network error (connect)".to_string()
                } else {
                    "network error".to_string()
                }
            })?;
            let status = resp.status().as_u16();
            if !(200..=299).contains(&status) {
                return Err(format!("read returned HTTP {status}"));
            }
            if let Some(cl) = resp.content_length() {
                if cl > max_bytes {
                    return Err(format!("got more than the {max_bytes} bytes the ref says"));
                }
            }
            let mut buf = BytesMut::new();
            while let Some(chunk) = resp
                .chunk()
                .await
                .map_err(|_| "reading body failed".to_string())?
            {
                if (buf.len() + chunk.len()) as u64 > max_bytes {
                    return Err(format!("got more than the {max_bytes} bytes the ref says"));
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(buf.freeze())
        })
    }
}

/// Builder for a Cairnflow [`Endpoint`].
pub struct EndpointBuilder {
    services: Vec<ServiceDef>,
    bidi: Option<bool>,
    identity_configured: bool,
    identity_keys: Vec<String>,
    identity_hosts: Vec<String>,
    max_protocol_version: Option<u32>,
    replay_cache_opt: Option<Option<ReplayCacheLimits>>,
    allow_unverified_replay_cache: bool,
    segment_origins: Vec<String>,
    value_cache_bytes: usize,
    value_limits: ValueLimits,
    segment_transport: Option<Arc<dyn SegmentTransport>>,
    compression: bool,
    clock: Option<ClockFn>,
    fetch_artifact: Option<FetchArtifactFn>,
}

impl Default for EndpointBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EndpointBuilder {
    pub fn new() -> Self {
        Self {
            services: Vec::new(),
            bidi: None,
            identity_configured: false,
            identity_keys: Vec::new(),
            identity_hosts: Vec::new(),
            max_protocol_version: None,
            replay_cache_opt: None,
            allow_unverified_replay_cache: false,
            segment_origins: Vec::new(),
            value_cache_bytes: DEFAULT_VALUE_CACHE_BYTES,
            value_limits: ValueLimits::default(),
            segment_transport: None,
            compression: true,
            clock: None,
            fetch_artifact: None,
        }
    }

    pub fn bind(mut self, service: impl BindableService) -> Self {
        self.services.push(service.into_service_def());
        self
    }

    /// Enables or disables `BIDI_STREAM` over HTTP/2 h2c.
    /// Defaults to `false` (`REQUEST_RESPONSE`) for HTTP/1.1 push / Lambda endpoints,
    /// and `true` (`BIDI_STREAM`) when connected in pull mode via [`Endpoint::connect`].
    pub fn bidi(mut self, enabled: bool) -> Self {
        self.bidi = Some(enabled);
        self
    }

    /// Configures trusted runtime Ed25519 identity key IDs (`publickeyv1_...`).
    ///
    /// Passing an empty list is rejected at [`EndpointBuilder::build`] (fail-closed).
    pub fn identity_keys<I, S>(mut self, kids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.identity_configured = true;
        self.identity_keys = kids.into_iter().map(Into::into).collect();
        self
    }

    /// Configures trusted public hosts when behind a proxy rewriting `Host`.
    pub fn identity_hosts<I, S>(mut self, hosts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.identity_hosts = hosts.into_iter().map(Into::into).collect();
        self
    }

    /// Pins the maximum wire protocol version declared in `/discover` (1..=6).
    pub fn max_protocol_version(mut self, version: u32) -> Self {
        self.max_protocol_version = Some(version);
        self
    }

    /// Configures the wire v5 `REQUEST_RESPONSE` replay cache limits.
    pub fn replay_cache(mut self, limits: ReplayCacheLimits) -> Self {
        self.replay_cache_opt = Some(Some(limits));
        self
    }

    /// Disables the wire v5 replay cache.
    pub fn without_replay_cache(mut self) -> Self {
        self.replay_cache_opt = Some(None);
        self
    }

    /// Test-only helper enabling the replay cache without identity verification.
    #[doc(hidden)]
    pub fn replay_cache_unverified(mut self, limits: ReplayCacheLimits) -> Self {
        self.replay_cache_opt = Some(Some(limits));
        self.allow_unverified_replay_cache = true;
        self
    }

    /// Allowed HTTP(S) origins for wire v6 segmented value downloads.
    pub fn segment_origins<I, S>(mut self, origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.segment_origins = origins.into_iter().map(Into::into).collect();
        self
    }

    pub fn value_cache_bytes(mut self, bytes: usize) -> Self {
        self.value_cache_bytes = bytes;
        self
    }

    pub fn max_value_bytes(mut self, bytes: u64) -> Self {
        self.value_limits.max_value_bytes = bytes;
        self
    }

    pub fn max_turn_value_bytes(mut self, bytes: u64) -> Self {
        self.value_limits.max_turn_value_bytes = bytes;
        self
    }

    /// Plugs a custom [`SegmentTransport`] (used by tests and custom HTTP stacks).
    pub fn segment_transport(mut self, transport: Arc<dyn SegmentTransport>) -> Self {
        self.segment_transport = Some(transport);
        self
    }

    pub fn without_compression(mut self) -> Self {
        self.compression = false;
        self
    }

    /// Overrides the SDK wall clock (primarily for deterministic testing / conformance).
    pub fn clock(mut self, clock: ClockFn) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn fetch_artifact(mut self, f: FetchArtifactFn) -> Self {
        self.fetch_artifact = Some(f);
        self
    }

    pub fn build(self) -> Result<Endpoint, ConfigError> {
        validate_services(&self.services)?;

        let verifier = if self.identity_configured {
            Some(
                IdentityVerifier::new(&self.identity_keys)
                    .map_err(|e| ConfigError(e.to_string()))?,
            )
        } else {
            None
        };

        let mut normalized_origins = Vec::with_capacity(self.segment_origins.len());
        for o in &self.segment_origins {
            normalized_origins.push(normalize_origin(o).map_err(ConfigError)?);
        }

        let segment_transport = self.segment_transport.or_else(|| {
            #[cfg(feature = "client")]
            {
                Some(Arc::new(ReqwestSegmentTransport::new()))
            }
            #[cfg(not(feature = "client"))]
            {
                None
            }
        });

        let has_identity = verifier.is_some();
        let has_origins = !normalized_origins.is_empty();
        let has_transport = segment_transport.is_some();

        let max_wire = match self.max_protocol_version {
            Some(v) => {
                if !(MIN_PROTOCOL_VERSION..=MAX_PROTOCOL_VERSION).contains(&v) {
                    return Err(ConfigError(format!(
                        "max_protocol_version {v} must be between {MIN_PROTOCOL_VERSION} and {MAX_PROTOCOL_VERSION}"
                    )));
                }
                if v >= WIRE_SEGMENTED {
                    if !has_identity && !has_origins {
                        return Err(ConfigError(
                            "wire v6 segmented values require identity_keys or segment_origins"
                                .into(),
                        ));
                    }
                    if !has_transport {
                        return Err(ConfigError(
                            "wire v6 segmented values require a segment transport (enable the `client` feature or call `.segment_transport(...)`)"
                                .into(),
                        ));
                    }
                }
                v
            }
            None => {
                if (has_identity || has_origins) && has_transport {
                    MAX_PROTOCOL_VERSION
                } else {
                    5
                }
            }
        };

        let bidi_explicit = self.bidi.is_some();
        let bidi = self.bidi.unwrap_or(false);

        let replay_cache = match self.replay_cache_opt {
            Some(None) => None,
            Some(Some(limits)) => {
                if !has_identity && !self.allow_unverified_replay_cache {
                    return Err(ConfigError("replay_cache requires identity_keys".into()));
                }
                if bidi || max_wire < REPLAY_DELTA_VERSION {
                    None
                } else {
                    Some(Arc::new(ReplayCache::new(limits)))
                }
            }
            None => {
                if has_identity && !bidi && max_wire >= REPLAY_DELTA_VERSION {
                    Some(Arc::new(ReplayCache::new(ReplayCacheLimits::default())))
                } else {
                    None
                }
            }
        };

        if !has_identity {
            UNVERIFIED_WARN.call_once(|| {
                tracing::warn!(
                    code = "CAIRNFLOW_UNVERIFIED",
                    "cairnflow endpoint has no identity_keys configured; set identity_keys in production"
                );
            });
        }

        let manifest = manifest_json(
            &ManifestOptions {
                bidi,
                max_protocol_version: max_wire,
                request_identity: has_identity,
                compression: self.compression,
                replay_cache: replay_cache.is_some(),
            },
            &self.services,
        );

        let affinity = std::env::var("FLY_MACHINE_ID")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|id| format!("fly={id}"));

        Ok(Endpoint {
            inner: Arc::new(EndpointInner {
                services: self.services,
                bidi,
                bidi_explicit,
                max_wire,
                manifest: Bytes::from(manifest),
                verifier,
                used_tokens: UsedTokens::new(0),
                identity_hosts: self.identity_hosts,
                replay_cache,
                segment_cache: Arc::new(SegmentCache::new(self.value_cache_bytes)),
                segment_origins: normalized_origins,
                value_limits: self.value_limits,
                segment_transport,
                compression: self.compression,
                clock: self.clock,
                fetch_artifact: self.fetch_artifact,
                affinity,
            }),
        })
    }
}

fn validate_services(services: &[ServiceDef]) -> Result<(), ConfigError> {
    if services.is_empty() {
        return Err(ConfigError(
            "endpoint must bind at least one service".into(),
        ));
    }
    let mut svc_names = HashSet::new();
    for s in services {
        if s.name.is_empty() {
            return Err(ConfigError("service name must not be empty".into()));
        }
        if !svc_names.insert(&s.name) {
            return Err(ConfigError(format!("duplicate service name {:?}", s.name)));
        }
        if s.handlers.is_empty() {
            return Err(ConfigError(format!(
                "service {:?} must declare at least one handler",
                s.name
            )));
        }
        let mut h_names = HashSet::new();
        let mut workflow_mains = 0usize;
        for h in &s.handlers {
            if h.name.is_empty() {
                return Err(ConfigError(format!(
                    "service {:?} has a handler with an empty name",
                    s.name
                )));
            }
            if !h_names.insert(&h.name) {
                return Err(ConfigError(format!(
                    "service {:?} has duplicate handler name {:?}",
                    s.name, h.name
                )));
            }
            if h.kind == HandlerKind::Workflow {
                workflow_mains += 1;
            }
        }
        if s.kind == ServiceKind::Workflow && workflow_mains != 1 {
            return Err(ConfigError(format!(
                "workflow {:?} must declare exactly one main workflow handler (found {workflow_mains})",
                s.name
            )));
        }
    }
    Ok(())
}

struct EndpointInner {
    services: Vec<ServiceDef>,
    bidi: bool,
    bidi_explicit: bool,
    max_wire: u32,
    manifest: Bytes,
    verifier: Option<IdentityVerifier>,
    used_tokens: UsedTokens,
    identity_hosts: Vec<String>,
    replay_cache: Option<Arc<ReplayCache>>,
    segment_cache: Arc<SegmentCache>,
    segment_origins: Vec<String>,
    value_limits: ValueLimits,
    segment_transport: Option<Arc<dyn SegmentTransport>>,
    compression: bool,
    clock: Option<ClockFn>,
    fetch_artifact: Option<FetchArtifactFn>,
    affinity: Option<String>,
}

impl EndpointInner {
    fn find(&self, service: &str, handler: &str) -> Option<(&ServiceDef, &HandlerDef)> {
        let svc = self.services.iter().find(|s| s.name == service)?;
        let h = svc.find_handler(handler)?;
        Some((svc, h))
    }

    fn value_session(&self, wire: u32) -> Option<Arc<ValuesSession>> {
        if wire < WIRE_SEGMENTED || self.max_wire < WIRE_SEGMENTED {
            return None;
        }
        Some(Arc::new(ValuesSession::new(
            self.segment_cache.clone(),
            self.segment_transport.clone(),
            self.segment_origins.clone(),
            self.value_limits,
        )))
    }
}

/// Configured Cairnflow endpoint capable of serving HTTP/1.1, HTTP/2 h2c, Tower, and Lambda.
#[derive(Clone)]
pub struct Endpoint {
    inner: Arc<EndpointInner>,
}

impl Endpoint {
    pub fn builder() -> EndpointBuilder {
        EndpointBuilder::new()
    }

    pub fn is_bidi(&self) -> bool {
        self.inner.bidi
    }

    /// Returns a view of this endpoint with `BIDI_STREAM` enabled when the caller did not
    /// explicitly call [`EndpointBuilder::bidi`], preserving explicit `.bidi(false)` overrides.
    pub(crate) fn with_pull_defaults(&self) -> Self {
        if self.inner.bidi_explicit || self.inner.bidi {
            return self.clone();
        }
        let manifest = manifest_json(
            &ManifestOptions {
                bidi: true,
                max_protocol_version: self.inner.max_wire,
                request_identity: self.inner.verifier.is_some(),
                compression: self.inner.compression,
                replay_cache: false,
            },
            &self.inner.services,
        );
        Endpoint {
            inner: Arc::new(EndpointInner {
                services: self.inner.services.clone(),
                bidi: true,
                bidi_explicit: false,
                max_wire: self.inner.max_wire,
                manifest: Bytes::from(manifest),
                verifier: self.inner.verifier.clone(),
                used_tokens: UsedTokens::new(0),
                identity_hosts: self.inner.identity_hosts.clone(),
                replay_cache: None,
                segment_cache: self.inner.segment_cache.clone(),
                segment_origins: self.inner.segment_origins.clone(),
                value_limits: self.inner.value_limits,
                segment_transport: self.inner.segment_transport.clone(),
                compression: self.inner.compression,
                clock: self.inner.clock.clone(),
                fetch_artifact: self.inner.fetch_artifact.clone(),
                affinity: self.inner.affinity.clone(),
            }),
        }
    }

    pub fn manifest_bytes(&self) -> Bytes {
        self.inner.manifest.clone()
    }

    /// Handles a buffered `REQUEST_RESPONSE` or `/discover` HTTP request (also used by Lambda).
    pub async fn handle_buffered(
        &self,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Response<EndpointBody> {
        let route = parse_route(path);
        match (method, route) {
            (&Method::GET, Some(Route::Discover)) => self.handle_discover(path, None, headers),
            (&Method::POST, Some(Route::Invoke { service, handler })) => {
                self.handle_rr_invoke(path, None, headers, &service, &handler, body, None)
                    .await
            }
            _ => text_response(StatusCode::NOT_FOUND, "not found"),
        }
    }

    /// Handles a live Hyper HTTP request (HTTP/1.1 `REQUEST_RESPONSE` or HTTP/2 `BIDI_STREAM`).
    pub async fn handle_hyper(&self, req: Request<Incoming>) -> Response<EndpointBody> {
        let method = req.method().clone();
        let version = req.version();
        let authority = req.uri().authority().map(|a| a.as_str().to_string());
        let path = req.uri().path().to_string();
        let headers = req.headers().clone();

        let route = parse_route(&path);
        match (method, route) {
            (Method::GET, Some(Route::Discover)) => {
                self.handle_discover(&path, authority.as_deref(), &headers)
            }
            (Method::POST, Some(Route::Invoke { service, handler })) => {
                // Authenticate BEFORE route/version lookup or reading the body to prevent
                // unauthenticated route enumeration and body-buffering/gunzip DoS, and avoid
                // redundant Ed25519 verifications on the same request.
                let claims = match self.verify_invoke_headers(&path, authority.as_deref(), &headers)
                {
                    Ok(c) => c,
                    Err(resp) => return resp,
                };
                let wire = match parse_invocation_wire_version(&headers) {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };
                if wire > self.inner.max_wire {
                    return empty_response(StatusCode::UNSUPPORTED_MEDIA_TYPE);
                }
                let Some((svc, h)) = self.inner.find(&service, &handler) else {
                    return text_response(StatusCode::NOT_FOUND, "service or handler not found");
                };
                let svc_log = svc.effective_log_level(h);
                let handler_fn = h.body.clone();

                if self.inner.bidi && version == Version::HTTP_2 {
                    self.handle_bidi_invoke(
                        &headers,
                        handler_fn,
                        svc_log,
                        wire,
                        claims,
                        req.into_body(),
                    )
                } else {
                    let body = match tokio::time::timeout(
                        RR_BODY_READ_TIMEOUT,
                        collect_bounded(req.into_body(), MAX_REQUEST_BODY),
                    )
                    .await
                    {
                        Ok(Ok(b)) => b,
                        Ok(Err(CollectError::TooLarge(msg))) => {
                            return text_response(StatusCode::PAYLOAD_TOO_LARGE, &msg)
                        }
                        Ok(Err(CollectError::Io(msg))) => {
                            return text_response(StatusCode::BAD_REQUEST, &msg)
                        }
                        Err(_) => {
                            return text_response(
                                StatusCode::REQUEST_TIMEOUT,
                                "request body read timed out",
                            )
                        }
                    };
                    self.handle_rr_invoke(
                        &path,
                        authority.as_deref(),
                        &headers,
                        &service,
                        &handler,
                        body,
                        Some(claims),
                    )
                    .await
                }
            }
            _ => text_response(StatusCode::NOT_FOUND, "not found"),
        }
    }

    fn handle_discover(
        &self,
        path: &str,
        authority: Option<&str>,
        headers: &HeaderMap,
    ) -> Response<EndpointBody> {
        if let Some(ref verifier) = self.inner.verifier {
            let host = extract_host(authority, headers);
            if let Err(e) = verifier.check(
                |name| header_str(headers, name),
                path,
                |jti| jti == DISCOVER_JTI,
                BoundRequest {
                    host: &host,
                    trusted_hosts: &self.inner.identity_hosts,
                    body: None,
                },
                unix_now_secs(),
            ) {
                return text_response(StatusCode::UNAUTHORIZED, &e.to_string());
            }
        }
        if let Some(accept) = header_str(headers, ACCEPT.as_str()) {
            let ok = accept
                .split(',')
                .map(|part| part.split(';').next().unwrap_or("").trim())
                .any(|mt| mt == DISCOVERY_V1 || mt == "*/*" || mt == "application/*");
            if !ok {
                return text_response(StatusCode::NOT_ACCEPTABLE, "unsupported discovery version");
            }
        }
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, DISCOVERY_V1)
            .body(EndpointBody::Full(self.inner.manifest.clone()))
            .unwrap()
    }

    fn verify_invoke_headers(
        &self,
        path: &str,
        authority: Option<&str>,
        headers: &HeaderMap,
    ) -> Result<Option<IdentityClaims>, Response<EndpointBody>> {
        let Some(ref verifier) = self.inner.verifier else {
            return Ok(None);
        };
        let host = extract_host(authority, headers);
        verifier
            .check(
                |name| header_str(headers, name),
                path,
                |_| true,
                BoundRequest {
                    host: &host,
                    trusted_hosts: &self.inner.identity_hosts,
                    body: None,
                },
                unix_now_secs(),
            )
            .map(Some)
            .map_err(|e| text_response(StatusCode::UNAUTHORIZED, &e.to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_rr_invoke(
        &self,
        path: &str,
        authority: Option<&str>,
        headers: &HeaderMap,
        service: &str,
        handler: &str,
        raw_body: Bytes,
        pre_verified: Option<Option<IdentityClaims>>,
    ) -> Response<EndpointBody> {
        // Authenticate before version/route lookup or gunzip (including buffered/Lambda calls).
        let claims = match pre_verified {
            Some(c) => c,
            None => match self.verify_invoke_headers(path, authority, headers) {
                Ok(c) => c,
                Err(resp) => return resp,
            },
        };

        let wire = match parse_invocation_wire_version(headers) {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        if wire > self.inner.max_wire {
            return empty_response(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
        let Some((svc, h)) = self.inner.find(service, handler) else {
            return text_response(StatusCode::NOT_FOUND, "service or handler not found");
        };
        let log_level = svc.effective_log_level(h);
        let handler_fn = h.body.clone();

        // Optional gzip decompression of request body (multi-member RFC 1952 + magic byte check).
        let body = match maybe_gunzip(headers, raw_body, self.inner.compression) {
            Ok(b) => b,
            Err(resp) => return resp,
        };

        // Bind `jti` from `Start` and `bsh` over decompressed body against the already-verified JWT.
        if let Some(ref c) = claims {
            let expected = extract_start_jti(&body);
            if expected.as_deref() != Some(c.jti.as_str()) {
                return text_response(StatusCode::UNAUTHORIZED, "jti does not match the request");
            }
            if let Some(ref signed_bsh) = c.bsh {
                if body_hash(&body) != *signed_bsh {
                    return text_response(
                        StatusCode::UNAUTHORIZED,
                        "body does not match the signed hash",
                    );
                }
            }
        }

        // Wire v5 incremental replay rejoin (only active when wire >= 5).
        let cache = if wire >= REPLAY_DELTA_VERSION {
            self.inner.replay_cache.as_deref()
        } else {
            None
        };
        let rejoined = rejoin(cache, body);
        if rejoined.miss {
            let mut builder = Response::builder()
                .status(StatusCode::CONFLICT)
                .header("cairn-replay", "miss");
            if let Some(held) = rejoined.held_header() {
                builder = builder.header("cairn-replay-held", held);
            }
            if let Some(ref aff) = self.inner.affinity {
                builder = builder.header("cairn-affinity", aff);
            }
            return builder.body(EndpointBody::Full(Bytes::new())).unwrap();
        }

        let cfg = TurnConfig {
            wire_version: wire,
            now: self.inner.clock.clone(),
            log_level,
            request_ack: false,
            fetch_artifact: self.inner.fetch_artifact.clone(),
            live: None,
            values: self.inner.value_session(wire),
        };

        let req_bytes = rejoined.body.clone();
        let response_bytes = request_response(handler_fn, req_bytes, cfg).await;
        let cached_count = keep(cache, rejoined, &response_bytes);

        let content_type = format!("application/vnd.cairnflow.invocation.v{wire}");
        let mut builder = Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, content_type);

        if let Some(n) = cached_count {
            builder = builder.header("cairn-replay-cache", n.to_string());
        }
        if let Some(ref aff) = self.inner.affinity {
            builder = builder.header("cairn-affinity", aff);
        }

        let final_body = if self.inner.compression
            && response_bytes.len() >= GZIP_MIN_BYTES
            && accepts_gzip(headers)
        {
            match gzip_per_frame(&response_bytes) {
                Ok(gz) if gz.len() < response_bytes.len() => {
                    builder = builder.header(CONTENT_ENCODING, "gzip");
                    gz
                }
                _ => response_bytes,
            }
        } else {
            response_bytes
        };

        builder.body(EndpointBody::Full(final_body)).unwrap()
    }

    fn handle_bidi_invoke(
        &self,
        headers: &HeaderMap,
        handler_fn: cairnflow_core::HandlerFn,
        log_level: String,
        wire: u32,
        claims: Option<IdentityClaims>,
        mut req_body: Incoming,
    ) -> Response<EndpointBody> {
        if let Some(ref c) = claims {
            let now = unix_now_secs();
            let sig = header_str(headers, JWT_HEADER).and_then(jwt_signature_part);
            let Some(sig) = sig else {
                return text_response(StatusCode::UNAUTHORIZED, "missing JWT signature");
            };
            if !self.inner.used_tokens.claim(sig, c.exp, now) {
                return text_response(
                    StatusCode::UNAUTHORIZED,
                    "this request identity token has already opened a stream",
                );
            }
        }

        let gzipped = match header_str(headers, CONTENT_ENCODING.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref()
        {
            None | Some("") | Some("identity") => false,
            Some("gzip") if self.inner.compression => true,
            Some(other) => {
                return text_response(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    &format!("content-encoding {other} is not enabled"),
                );
            }
        };

        // Bounded inbound and outbound channels preserve HTTP/2 stream flow-control backpressure.
        let (in_tx, in_rx) = mpsc::channel::<Result<Frame, FrameError>>(BIDI_INBOUND_CHANNEL_CAP);
        let (out_tx, mut out_rx) = mpsc::channel::<Vec<Frame>>(BIDI_OUTBOUND_CHANNEL_CAP);
        let (bytes_tx, bytes_rx) =
            mpsc::channel::<Result<Bytes, StreamAbort>>(BIDI_OUTBOUND_CHANNEL_CAP);

        // Pump incoming HTTP/2 DATA frames → optional multi-member streaming gunzip → FrameSplitter → in_tx.
        tokio::spawn(async move {
            let mut splitter = FrameSplitter::new();
            let mut gz_decoder = if gzipped {
                Some(WriteMultiGzDecoder::new(BoundedSink::new(MAX_REQUEST_BODY)))
            } else {
                None
            };
            let mut transport_err = false;
            while let Some(frame_res) = req_body.frame().await {
                let Ok(frame) = frame_res else {
                    transport_err = true;
                    break;
                };
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                let decoded_chunk: Vec<u8> = if let Some(ref mut dec) = gz_decoder {
                    if let Err(e) = dec.write_all(&data).and_then(|()| dec.flush()) {
                        let _ = in_tx
                            .send(Err(FrameError::Truncated(format!(
                                "invalid gzip stream: {e}"
                            ))))
                            .await;
                        return;
                    }
                    dec.get_mut().take_chunk()
                } else {
                    data.to_vec()
                };
                if decoded_chunk.is_empty() {
                    continue;
                }
                match splitter.push(&decoded_chunk) {
                    Ok(frames) => {
                        for f in frames {
                            if in_tx.send(Ok(f)).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(fe) => {
                        let _ = in_tx.send(Err(fe)).await;
                        return;
                    }
                }
            }
            if !transport_err {
                if let Some(mut dec) = gz_decoder {
                    if let Err(e) = dec.try_finish() {
                        let _ = in_tx
                            .send(Err(FrameError::Truncated(format!(
                                "truncated gzip stream: {e}"
                            ))))
                            .await;
                        return;
                    }
                    let tail = dec.get_mut().take_chunk();
                    if !tail.is_empty() {
                        match splitter.push(&tail) {
                            Ok(frames) => {
                                for f in frames {
                                    if in_tx.send(Ok(f)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(fe) => {
                                let _ = in_tx.send(Err(fe)).await;
                                return;
                            }
                        }
                    }
                }
                if let Err(fe) = splitter.close() {
                    let _ = in_tx.send(Err(fe)).await;
                }
            }
        });

        // Pump outgoing frame batches → encoded bytes → HTTP/2 response stream.
        let bytes_tx_for_out = bytes_tx.clone();
        tokio::spawn(async move {
            while let Some(batch) = out_rx.recv().await {
                if !batch.is_empty() {
                    let raw = encode_frames(&batch);
                    if bytes_tx_for_out.send(Ok(raw)).await.is_err() {
                        break;
                    }
                }
            }
        });

        let mut bidi_cfg = BidiConfig {
            turn: TurnConfig {
                wire_version: wire,
                now: self.inner.clock.clone(),
                log_level,
                request_ack: true,
                fetch_artifact: self.inner.fetch_artifact.clone(),
                live: None,
                values: self.inner.value_session(wire),
            },
            check_start: None,
            check_opening: None,
            max_opening: MAX_REQUEST_BODY,
        };

        if let Some(c) = claims {
            let want_jti = c.jti.clone();
            bidi_cfg.check_start = Some(Box::new(move |st: &pb::StartMessage| {
                expected_jti(&st.id, st.retry_count_since_last_stored_entry) == want_jti
            }));
            if let Some(want_bsh) = c.bsh {
                bidi_cfg.check_opening = Some(Box::new(move |opening: &[u8]| {
                    body_hash(opening) == want_bsh
                }));
            }
        }

        tokio::spawn(async move {
            if serve_bidi(handler_fn, in_rx, out_tx, bidi_cfg)
                .await
                .is_err()
            {
                let _ = bytes_tx.send(Err(StreamAbort)).await;
            }
        });

        let content_type = format!("application/vnd.cairnflow.invocation.v{wire}");
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, content_type)
            .body(EndpointBody::Stream(bytes_rx))
            .unwrap()
    }
}

/// Bounded sink for stateful streaming gzip decompression (prevents gzip-bomb OOM).
struct BoundedSink {
    buf: Vec<u8>,
    remaining: usize,
}

impl BoundedSink {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            remaining: limit,
        }
    }

    fn take_chunk(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.buf)
    }
}

impl Write for BoundedSink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if data.len() > self.remaining {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "decompressed stream exceeds maximum body limit",
            ));
        }
        self.remaining -= data.len();
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Tower `Service` implementation so [`Endpoint`] mounts directly into Axum/Hyper/Tower stacks.
impl tower::Service<Request<Incoming>> for Endpoint {
    type Response = Response<EndpointBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<Incoming>) -> Self::Future {
        let ep = self.clone();
        Box::pin(async move { Ok(ep.handle_hyper(req).await) })
    }
}

/// Built-in HTTP/1.1 + h2c server (modeled after Restate's `HttpServer`).
pub struct HttpServer {
    endpoint: Endpoint,
}

impl HttpServer {
    pub fn new(endpoint: Endpoint) -> Self {
        Self { endpoint }
    }

    /// Listens on `addr` and serves both HTTP/1.1 (`REQUEST_RESPONSE`) and HTTP/2 h2c
    /// (`BIDI_STREAM`) on the same port until Ctrl+C / SIGTERM.
    pub async fn listen_and_serve(self, addr: SocketAddr) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        self.serve_with_listener(listener, shutdown_signal()).await
    }

    /// Serves using a pre-bound [`TcpListener`] until `shutdown` resolves.
    pub async fn serve_with_listener<F>(
        self,
        listener: TcpListener,
        shutdown: F,
    ) -> std::io::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let graceful = hyper_util::server::graceful::GracefulShutdown::new();
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                accepted = listener.accept() => {
                    let (stream, _) = match accepted {
                        Ok(pair) => pair,
                        Err(e) => {
                            tracing::warn!(error = %e, "accept error; backing off briefly");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let io = TokioIo::new(stream);
                    let ep = self.endpoint.clone();
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let ep = ep.clone();
                        async move { Ok::<_, Infallible>(ep.handle_hyper(req).await) }
                    });
                    let mut auto = AutoConnBuilder::new(TokioExecutor::new());
                    auto.http1()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(HEADER_READ_TIMEOUT);
                    auto.http2().timer(hyper_util::rt::TokioTimer::new());
                    let conn = auto.serve_connection_with_upgrades(io, service);
                    let fut = graceful.watch(conn.into_owned());
                    tokio::spawn(async move {
                        let _ = fut.await;
                    });
                }
            }
        }
        let _ = tokio::time::timeout(SHUTDOWN_GRACE_PERIOD, graceful.shutdown()).await;
        Ok(())
    }
}

/// Response body type supporting both buffered (`REQUEST_RESPONSE`) and streaming (`BIDI_STREAM`).
pub enum EndpointBody {
    Full(Bytes),
    Stream(mpsc::Receiver<Result<Bytes, StreamAbort>>),
}

#[derive(Debug, thiserror::Error)]
#[error("stream aborted")]
pub struct StreamAbort;

impl HttpBody for EndpointBody {
    type Data = Bytes;
    type Error = StreamAbort;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<BodyFrame<Self::Data>, Self::Error>>> {
        match &mut *self {
            EndpointBody::Full(b) => {
                if b.is_empty() {
                    Poll::Ready(None)
                } else {
                    let out = std::mem::take(b);
                    Poll::Ready(Some(Ok(BodyFrame::data(out))))
                }
            }
            EndpointBody::Stream(rx) => match rx.poll_recv(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(Ok(BodyFrame::data(bytes)))),
                Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            },
        }
    }
}

// ── Route & header helpers ───────────────────────────────────────────────

enum Route {
    Discover,
    Invoke { service: String, handler: String },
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

fn parse_route(path: &str) -> Option<Route> {
    let trimmed = path.trim_end_matches('/');
    // Match `/invoke/{service}/{handler}` BEFORE `/discover` so a handler named `discover`
    // is never shadowed by the discovery endpoint.
    if let Some((_, rest)) = trimmed.rsplit_once("/invoke/") {
        let (service, handler) = rest.split_once('/')?;
        if service.is_empty() || handler.is_empty() || handler.contains('/') {
            return None;
        }
        return Some(Route::Invoke {
            service: percent_decode(service)?,
            handler: percent_decode(handler)?,
        });
    }
    if trimmed == "/discover" || trimmed.ends_with("/discover") {
        return Some(Route::Discover);
    }
    None
}

fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_invocation_wire_version(headers: &HeaderMap) -> Result<u32, Response<EndpointBody>> {
    let Some(ct) = header_str(headers, CONTENT_TYPE.as_str()) else {
        return Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "missing Content-Type",
        ));
    };
    let media = ct.split(';').next().unwrap_or("").trim();
    let Some(ver_str) = media.strip_prefix("application/vnd.cairnflow.invocation.v") else {
        return Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported invocation Content-Type",
        ));
    };
    let Ok(v) = ver_str.parse::<u32>() else {
        return Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid invocation wire version",
        ));
    };
    if v < MIN_PROTOCOL_VERSION {
        return Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "wire version below minimum",
        ));
    }
    Ok(v)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn extract_host(authority: Option<&str>, headers: &HeaderMap) -> String {
    header_str(headers, HOST.as_str())
        .or(authority)
        .unwrap_or("")
        .to_string()
}

fn accepts_gzip(headers: &HeaderMap) -> bool {
    header_str(headers, ACCEPT_ENCODING.as_str()).is_some_and(|v| {
        v.split(',').any(|p| {
            let mut parts = p.split(';');
            let enc = parts.next().unwrap_or("").trim();
            if !enc.eq_ignore_ascii_case("gzip") {
                return false;
            }
            for param in parts {
                if let Some((k, q)) = param.split_once('=') {
                    if k.trim().eq_ignore_ascii_case("q") {
                        if let Ok(val) = q.trim().parse::<f32>() {
                            if val <= 0.0 {
                                return false;
                            }
                        }
                    }
                }
            }
            true
        })
    })
}

fn maybe_gunzip(
    headers: &HeaderMap,
    raw: Bytes,
    compression_enabled: bool,
) -> Result<Bytes, Response<EndpointBody>> {
    match header_str(headers, CONTENT_ENCODING.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        None | Some("") | Some("identity") => Ok(raw),
        Some("gzip") if compression_enabled => {
            // If an upstream proxy/Lambda already decompressed the body while leaving the
            // header intact, gzip magic bytes (0x1f 0x8b) will be absent.
            if raw.len() < 2 || raw[0] != 0x1f || raw[1] != 0x8b {
                return Ok(raw);
            }
            let mut dec = MultiGzDecoder::new(&raw[..]).take((MAX_REQUEST_BODY + 1) as u64);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|_| text_response(StatusCode::BAD_REQUEST, "invalid gzip request body"))?;
            if out.len() > MAX_REQUEST_BODY {
                return Err(text_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "decompressed request exceeds size limit",
                ));
            }
            Ok(Bytes::from(out))
        }
        Some(other) => Err(text_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            &format!("content-encoding {other} is not enabled"),
        )),
    }
}

/// Compresses each frame into its own gzip member (RFC 1952 concatenated members) for
/// BREACH isolation between distinct journal entries/secrets.
fn gzip_per_frame(raw: &Bytes) -> std::io::Result<Bytes> {
    let frames = decode_frames(raw.clone()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid frame stream")
    })?;
    let mut out = Vec::with_capacity(raw.len());
    for f in frames {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&f.encode())?;
        out.extend_from_slice(&enc.finish()?);
    }
    Ok(Bytes::from(out))
}

fn extract_start_jti(body: &[u8]) -> Option<String> {
    if body.len() < HEADER_LEN {
        return None;
    }
    let hdr = FrameHeader::parse(body).ok()?;
    if hdr.ty != MessageType::START {
        return None;
    }
    let end = HEADER_LEN + hdr.length as usize;
    if end > body.len() {
        return None;
    }
    let start = pb::StartMessage::decode(&body[HEADER_LEN..end]).ok()?;
    Some(expected_jti(
        &start.id,
        start.retry_count_since_last_stored_entry,
    ))
}

enum CollectError {
    TooLarge(String),
    Io(String),
}

async fn collect_bounded(mut body: Incoming, max: usize) -> Result<Bytes, CollectError> {
    let mut buf = BytesMut::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| CollectError::Io(format!("reading body: {e}")))?;
        if let Ok(data) = frame.into_data() {
            if buf.len() + data.len() > max {
                return Err(CollectError::TooLarge(format!(
                    "request body exceeds {max} bytes"
                )));
            }
            buf.extend_from_slice(&data);
        }
    }
    Ok(buf.freeze())
}

fn text_response(status: StatusCode, msg: &str) -> Response<EndpointBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(EndpointBody::Full(Bytes::from(msg.to_string())))
        .unwrap()
}

fn empty_response(status: StatusCode) -> Response<EndpointBody> {
    Response::builder()
        .status(status)
        .body(EndpointBody::Full(Bytes::new()))
        .unwrap()
}
