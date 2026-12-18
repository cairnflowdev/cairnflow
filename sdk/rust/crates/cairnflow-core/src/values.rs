// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Wire v6 segmented values: assembly, caching, origin checks, and prefix reuse
//! (docs/protocol-v1.md §9.1).
//!
//! Security invariant: a read URL is a capability; this module never logs one and never
//! embeds one in an error message.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use cairnflow_wire::{decode_message, pb, Frame, Message, MessageType};
use futures::stream::{self, StreamExt};
use prost::Message as ProstMessage;
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use url::Url;

use crate::error::SegmentedValueError;

pub const WIRE_SEGMENTED: u32 = 6;
pub const DEFAULT_VALUE_CACHE_BYTES: usize = 64 << 20;
pub const MAX_SEGMENT_BYTES: u64 = 16 << 20;
pub const DEFAULT_MAX_VALUE_BYTES: u64 = 64 << 20;
pub const DEFAULT_MAX_TURN_VALUE_BYTES: u64 = 256 << 20;
pub const MAX_SEGMENT_REFS: usize = 2048;
pub const MAX_TURN_SEGMENT_REFS: usize = 2 * MAX_SEGMENT_REFS;
pub const FETCH_CONCURRENCY: usize = 8;
pub const MAX_CONCURRENT_FETCHES: usize = 8 * FETCH_CONCURRENCY;
pub const ERR_NOT_ASSEMBLED: &str = "segmented value was not assembled before the turn";

static FETCH_SEMAPHORE: Semaphore = Semaphore::const_new(MAX_CONCURRENT_FETCHES);

/// Transport abstraction for downloading segment bytes by URL.
///
/// Production uses a no-redirect, no-gzip HTTP client; conformance tests plug in an in-memory map.
pub trait SegmentTransport: Send + Sync + 'static {
    fn fetch(
        &self,
        url: String,
        max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send + '_>>;
}

/// Thread-safe LRU cache of verified segment bytes keyed by lowercase hex SHA-256.
pub struct SegmentCache {
    max_bytes: usize,
    inner: Mutex<SegmentCacheInner>,
}

struct SegmentCacheInner {
    items: HashMap<String, (Bytes, u64)>,
    order: VecDeque<(String, u64)>,
    total: usize,
    seq: u64,
}

fn compact_segment_order(inner: &mut SegmentCacheInner) {
    let limit = inner.items.len().saturating_mul(2).max(64);
    if inner.order.len() > limit {
        inner
            .order
            .retain(|(sha, seq)| inner.items.get(sha).is_some_and(|(_, s)| *s == *seq));
    }
}

impl SegmentCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Mutex::new(SegmentCacheInner {
                items: HashMap::new(),
                order: VecDeque::new(),
                total: 0,
                seq: 0,
            }),
        }
    }

    pub fn get(&self, sha_hex: &str) -> Option<Bytes> {
        let mut inner = self.inner.lock().unwrap();
        let bytes = inner.items.get(sha_hex)?.0.clone();
        inner.seq += 1;
        let seq = inner.seq;
        inner.items.get_mut(sha_hex).unwrap().1 = seq;
        inner.order.push_back((sha_hex.to_string(), seq));
        compact_segment_order(&mut inner);
        Some(bytes)
    }

    pub fn put(&self, sha_hex: String, bytes: Bytes) {
        let mut inner = self.inner.lock().unwrap();
        if let Some((old, _)) = inner.items.remove(&sha_hex) {
            inner.total -= old.len();
        }
        if bytes.len() > self.max_bytes {
            compact_segment_order(&mut inner);
            return;
        }
        inner.seq += 1;
        let seq = inner.seq;
        inner.total += bytes.len();
        inner.items.insert(sha_hex.clone(), (bytes, seq));
        inner.order.push_back((sha_hex, seq));
        while inner.total > self.max_bytes {
            let Some((old_sha, old_seq)) = inner.order.pop_front() else {
                break;
            };
            if inner
                .items
                .get(&old_sha)
                .is_some_and(|(_, s)| *s == old_seq)
            {
                if let Some((old, _)) = inner.items.remove(&old_sha) {
                    inner.total -= old.len();
                }
            }
        }
        compact_segment_order(&mut inner);
    }

    pub fn bytes(&self) -> usize {
        self.inner.lock().unwrap().total
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Normalizes an allowed origin (`scheme://host[:port]`, lowercased, default port stripped)
/// using the WHATWG URL parser (`url::Url`) to match `reqwest` exactly.
pub fn normalize_origin(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let parsed = Url::parse(trimmed)
        .map_err(|e| format!("segment origin {raw:?}: {e}"))?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(format!("segment origin {raw:?} is not an http(s) origin"));
    }
    if parsed.cannot_be_a_base()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || (parsed.path() != "" && parsed.path() != "/")
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(format!(
            "segment origin {raw:?} must be scheme://host[:port] with nothing after it"
        ));
    }
    let origin = parsed.origin().ascii_serialization();
    if origin == "null" {
        return Err(format!("segment origin {raw:?} is not an http(s) origin"));
    }
    Ok(origin)
}

fn origin_of_url(raw: &str) -> Option<String> {
    if raw != raw.trim() {
        return None;
    }
    let parsed = Url::parse(raw).ok()?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let origin = parsed.origin().ascii_serialization();
    if origin == "null" {
        None
    } else {
        Some(origin)
    }
}

pub fn url_allowed(raw: &str, allowed_origins: &[String]) -> bool {
    let Some(origin) = origin_of_url(raw) else {
        return false;
    };
    if allowed_origins.is_empty() {
        return true;
    }
    allowed_origins.iter().any(|a| a == &origin)
}

#[derive(Clone, Copy, Debug)]
pub struct ValueLimits {
    pub max_value_bytes: u64,
    pub max_turn_value_bytes: u64,
}

impl Default for ValueLimits {
    fn default() -> Self {
        Self {
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            max_turn_value_bytes: DEFAULT_MAX_TURN_VALUE_BYTES,
        }
    }
}

/// An assembled segmented value: full logical bytes and the segment refs forming its prefix.
#[derive(Clone, Debug)]
pub struct AssembledValue {
    pub bytes: Bytes,
    pub refs: Vec<pb::SegmentRef>,
}

/// Checks whether a protobuf `Value` carries segment references.
#[inline]
pub fn is_segmented(v: &pb::Value) -> bool {
    !v.segments.is_empty()
}

fn check_value_layout(v: &pb::Value) -> Result<(), SegmentedValueError> {
    let mut sum = 0u64;
    for (i, r) in v.segments.iter().enumerate() {
        if r.sha256.len() != 32 {
            return Err(SegmentedValueError::new(format!(
                "segment {i}: sha256 must be 32 bytes, got {}",
                r.sha256.len()
            )));
        }
        if r.len == 0 {
            return Err(SegmentedValueError::new(format!(
                "segment {i}: length must be positive"
            )));
        }
        sum = sum
            .checked_add(r.len)
            .ok_or_else(|| SegmentedValueError::new("segmented value length overflow"))?;
    }
    let total = sum
        .checked_add(v.content.len() as u64)
        .ok_or_else(|| SegmentedValueError::new("segmented value length overflow"))?;
    if v.len != total {
        return Err(SegmentedValueError::new(format!(
            "segmented value declares len {}, but segments + tail sum to {total}",
            v.len
        )));
    }
    Ok(())
}

/// Extracts the segmented `pb::Value` from a frame if it carries one.
pub fn segmented_value_of(frame: &Frame) -> Option<pb::Value> {
    let v = match frame.ty {
        MessageType::GET_EAGER_STATE => {
            let m = pb::GetEagerStateCommandMessage::decode(frame.payload.clone()).ok()?;
            match m.result? {
                pb::get_eager_state_command_message::Result::Value(v) => Some(v),
                pb::get_eager_state_command_message::Result::Void(_) => None,
            }
        }
        t if t.is_notification() && t != MessageType::SIGNAL => match decode_message(frame).ok()? {
            Message::GetStateCompletion(m) => match m.result? {
                pb::get_state_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::GetPromiseCompletion(m) => match m.result? {
                pb::get_promise_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::PeekPromiseCompletion(m) => match m.result? {
                pb::peek_promise_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::RunCompletion(m) => match m.result? {
                pb::run_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::CallCompletion(m) => match m.result? {
                pb::call_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::AttachInvocationCompletion(m) => match m.result? {
                pb::attach_invocation_completion_notification_message::Result::Value(v) => Some(v),
                _ => None,
            },
            Message::GetInvocationOutputCompletion(m) => match m.result? {
                pb::get_invocation_output_completion_notification_message::Result::Value(v) => {
                    Some(v)
                }
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }?;
    if is_segmented(&v) {
        Some(v)
    } else {
        None
    }
}

/// Per-turn/per-stream segmented value state: URL table and assembled values.
pub struct ValuesSession {
    cache: Arc<SegmentCache>,
    transport: Option<Arc<dyn SegmentTransport>>,
    allowed_origins: Vec<String>,
    max_value_bytes: u64,
    inner: Mutex<SessionInner>,
}

struct SessionInner {
    urls: HashMap<(Bytes, u64), String>,
    /// Keyed by `(payload_ptr, payload_len)` while retaining a strong `Bytes` ref so the
    /// backing allocation cannot be freed/reused (eliminates pointer ABA hazards).
    assembled: HashMap<(usize, usize), (Bytes, AssembledValue)>,
    all: Vec<AssembledValue>,
    budget: u64,
    ref_budget: usize,
}

impl ValuesSession {
    pub fn new(
        cache: Arc<SegmentCache>,
        transport: Option<Arc<dyn SegmentTransport>>,
        allowed_origins: Vec<String>,
        limits: ValueLimits,
    ) -> Self {
        let max_value = if limits.max_value_bytes == 0 {
            DEFAULT_MAX_VALUE_BYTES
        } else {
            limits.max_value_bytes
        };
        let budget = if limits.max_turn_value_bytes == 0 {
            DEFAULT_MAX_TURN_VALUE_BYTES
        } else {
            limits.max_turn_value_bytes
        };
        Self {
            cache,
            transport,
            allowed_origins,
            max_value_bytes: max_value,
            inner: Mutex::new(SessionInner {
                urls: HashMap::new(),
                assembled: HashMap::new(),
                all: Vec::new(),
                budget,
                ref_budget: MAX_TURN_SEGMENT_REFS,
            }),
        }
    }

    pub fn add_urls(&self, urls: &[pb::SegmentUrl]) {
        let mut inner = self.inner.lock().unwrap();
        for u in urls {
            inner
                .urls
                .insert((u.sha256.clone(), u.gen), u.url.clone());
        }
    }

    fn frame_key(frame: &Frame) -> Option<(usize, usize)> {
        if frame.payload.is_empty() {
            None
        } else {
            Some((frame.payload.as_ptr() as usize, frame.payload.len()))
        }
    }

    pub fn of(&self, frame: &Frame) -> Option<AssembledValue> {
        let k = Self::frame_key(frame)?;
        self.inner
            .lock()
            .unwrap()
            .assembled
            .get(&k)
            .map(|(_, v)| v.clone())
    }

    pub async fn admit_frame(&self, frame: &Frame) -> Result<(), SegmentedValueError> {
        if frame.ty == MessageType::SEGMENT_URLS {
            let m = pb::SegmentUrlsMessage::decode(frame.payload.clone())
                .map_err(|_| SegmentedValueError::new("invalid SegmentUrls frame"))?;
            self.add_urls(&m.urls);
            return Ok(());
        }
        if frame.ty.is_side_channel() {
            return Ok(());
        }
        if frame.ty == MessageType::INPUT {
            if let Ok(in_msg) = pb::InputCommandMessage::decode(frame.payload.clone()) {
                if let Some(ref v) = in_msg.value {
                    if is_segmented(v) {
                        return Err(SegmentedValueError::new(
                            "the input carries segment refs; an input is always inline",
                        ));
                    }
                }
            }
            return Ok(());
        }
        let Some(v) = segmented_value_of(frame) else {
            return Ok(());
        };
        let key = Self::frame_key(frame);
        if let Some(k) = key {
            if self.inner.lock().unwrap().assembled.contains_key(&k) {
                return Ok(());
            }
        }
        let assembled_bytes = self.assemble(&v).await?;
        let assembled = AssembledValue {
            bytes: assembled_bytes,
            refs: v.segments,
        };
        let mut inner = self.inner.lock().unwrap();
        if let Some(k) = key {
            inner
                .assembled
                .insert(k, (frame.payload.clone(), assembled.clone()));
        }
        inner.all.push(assembled);
        Ok(())
    }

    async fn assemble(&self, v: &pb::Value) -> Result<Bytes, SegmentedValueError> {
        if v.len > self.max_value_bytes {
            return Err(SegmentedValueError::new(format!(
                "segmented value declares {} bytes, over the {}-byte value limit (MaxValueBytes)",
                v.len, self.max_value_bytes
            )));
        }
        if v.segments.len() > MAX_SEGMENT_REFS {
            return Err(SegmentedValueError::new(format!(
                "segmented value carries {} refs, over the {MAX_SEGMENT_REFS}-ref value limit",
                v.segments.len()
            )));
        }
        {
            let mut inner = self.inner.lock().unwrap();
            if v.len > inner.budget {
                return Err(SegmentedValueError::new(
                    "segmented values of this turn exceed the per-turn assembled-bytes limit (MaxTurnValueBytes)",
                ));
            }
            if v.segments.len() > inner.ref_budget {
                return Err(SegmentedValueError::new(format!(
                    "segmented values of this turn exceed the per-turn limit of {MAX_TURN_SEGMENT_REFS} refs"
                )));
            }
            inner.budget -= v.len;
            inner.ref_budget -= v.segments.len();
        }
        check_value_layout(v)?;

        let mut parts: Vec<Option<Bytes>> = vec![None; v.segments.len()];

        struct FetchJob {
            indices: Vec<usize>,
            sha_hex: String,
            sha_bytes: Bytes,
            len: u64,
            url: String,
        }

        let mut jobs: Vec<FetchJob> = Vec::new();
        let mut job_by_sha: HashMap<(String, u64), usize> = HashMap::new();

        for (i, r) in v.segments.iter().enumerate() {
            let sha_hex = hex_lower(&r.sha256);
            if let Some(hit) = self.cache.get(&sha_hex) {
                if hit.len() as u64 == r.len {
                    parts[i] = Some(hit);
                    continue;
                }
            }
            let what = format!("segment {i} (sha256 {sha_hex})");
            if r.len > MAX_SEGMENT_BYTES {
                return Err(SegmentedValueError::new(format!(
                    "{what}: the ref declares {} bytes, over the {MAX_SEGMENT_BYTES}-byte segment limit",
                    r.len
                )));
            }
            // Deduplicate by (sha256, len) so two refs with matching sha256 but mismatched
            // declared len cannot bypass length validation!
            if let Some(&job_idx) = job_by_sha.get(&(sha_hex.clone(), r.len)) {
                jobs[job_idx].indices.push(i);
                continue;
            }
            let url = self
                .inner
                .lock()
                .unwrap()
                .urls
                .get(&(r.sha256.clone(), r.gen))
                .cloned()
                .ok_or_else(|| {
                    SegmentedValueError::new(format!(
                        "{what} is not cached and has no read URL"
                    ))
                })?;
            if !url_allowed(&url, &self.allowed_origins) {
                return Err(SegmentedValueError::new(format!(
                    "{what}: read URL is not an allowed http(s) origin (SegmentOrigins)"
                )));
            }
            let idx = jobs.len();
            job_by_sha.insert((sha_hex.clone(), r.len), idx);
            jobs.push(FetchJob {
                indices: vec![i],
                sha_hex,
                sha_bytes: r.sha256.clone(),
                len: r.len,
                url,
            });
        }

        if !jobs.is_empty() {
            let transport = self.transport.as_ref().ok_or_else(|| {
                let first = &jobs[0];
                SegmentedValueError::new(format!(
                    "segment {} (sha256 {}) is not cached and fetching is off",
                    first.indices[0], first.sha_hex
                ))
            })?;

            let mut results = stream::iter(jobs.into_iter().map(|job| {
                let transport = transport.clone();
                let cache = self.cache.clone();
                async move {
                    let what = format!("segment {} (sha256 {})", job.indices[0], job.sha_hex);
                    let _permit = FETCH_SEMAPHORE
                        .acquire()
                        .await
                        .map_err(|_| SegmentedValueError::fetch_failed("fetch semaphore closed"))?;
                    let data = transport
                        .fetch(job.url, job.len)
                        .await
                        .map_err(|detail| {
                            SegmentedValueError::fetch_failed(format!("{what}: {detail}"))
                        })?;
                    if data.len() as u64 != job.len {
                        return Err(SegmentedValueError::fetch_failed(format!(
                            "{what}: got {} bytes, the ref says {}",
                            data.len(),
                            job.len
                        )));
                    }
                    let sum: [u8; 32] = Sha256::digest(&data).into();
                    if !ct_eq(&sum, &job.sha_bytes) {
                        return Err(SegmentedValueError::fetch_failed(format!(
                            "{what}: content does not match its sha256"
                        )));
                    }
                    cache.put(job.sha_hex, data.clone());
                    Ok::<(Vec<usize>, Bytes), SegmentedValueError>((job.indices, data))
                }
            }))
            .buffer_unordered(FETCH_CONCURRENCY);

            while let Some(res) = results.next().await {
                let (indices, data) = res?;
                for i in indices {
                    parts[i] = Some(data.clone());
                }
            }
        }

        let mut out = BytesMut::with_capacity(v.len as usize);
        for p in parts {
            out.extend_from_slice(&p.expect("all parts populated"));
        }
        out.extend_from_slice(&v.content);
        Ok(out.freeze())
    }

    /// Finds the longest segment-ref prefix matching `next` across values assembled in this session.
    pub fn reuse_for(&self, next: &[u8]) -> Vec<pb::SegmentRef> {
        let all = self.inner.lock().unwrap().all.clone();
        let mut best: Vec<pb::SegmentRef> = Vec::new();
        let mut best_len = 0u64;
        for a in &all {
            let k = reusable_prefix(a, next);
            let refs = &a.refs[..k];
            let n = prefix_len(refs);
            if n > best_len {
                best = refs.to_vec();
                best_len = n;
            }
        }
        best
    }
}

/// Largest `k` such that `next` starts with the bytes covered by `known.refs[..k]`.
pub fn reusable_prefix(known: &AssembledValue, next: &[u8]) -> usize {
    let mut k = 0usize;
    let mut off = 0u64;
    for r in &known.refs {
        let Some(end) = off.checked_add(r.len) else {
            break;
        };
        if end as usize > next.len() || end as usize > known.bytes.len() {
            break;
        }
        if next[off as usize..end as usize] != known.bytes[off as usize..end as usize] {
            return k;
        }
        k += 1;
        off = end;
    }
    k
}

pub fn prefix_len(refs: &[pb::SegmentRef]) -> u64 {
    refs.iter().map(|r| r.len).sum()
}

/// Builds a `pb::Value` reusing `refs` for the prefix and placing the remaining bytes in `content`.
pub fn build_segmented_value(bytes: Bytes, refs: Vec<pb::SegmentRef>) -> pb::Value {
    if refs.is_empty() {
        return pb::Value {
            content: bytes,
            ..pb::Value::default()
        };
    }
    let n = prefix_len(&refs) as usize;
    let total = bytes.len() as u64;
    pb::Value {
        content: bytes.slice(n..),
        segments: refs,
        len: total,
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
