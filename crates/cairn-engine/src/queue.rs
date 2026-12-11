// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Durable ingestion queue rows and helpers (RFC 0001).
//!
//! Row codecs are read **strictly**, version byte first (D27):
//! - [`QueueRow`] in `Table::Queues` (`0x1F`, Hot, no due prefix).
//! - [`QueueHeadRow`] in `Table::QueueHead` (`0x20`, Hot, stored prefixed with
//!   `keyspace::encode_due(next_due_ms, head_row)`).
//! - [`QueueChunkRow`] in `Table::QueueChunks` (`0x21`, Bulk).
//! - [`QueueIdempRow`] in `Table::QueueIdempotency` (`0x22`, Bulk).

use {
    crate::engine::InvocationId,
    bytes::{Buf, BufMut, Bytes, BytesMut},
    sha2::{Digest, Sha256},
};

/// Current row format version for all four queue tables (v1); `QueueRow` uses v2 only when
/// `dead_letter_queue` or `on_failure` is set (RFC 0003, gated by `queues/dlq`).
const ROW_VERSION: u8 = 1;
const ROW_VERSION_V2: u8 = 2;

/// Entry-0 header naming the queue that spawned an invocation.
pub const HDR_QUEUE: &str = "cairnflow-queue";

/// Entry-0 header naming the inclusive..exclusive sequence span (`"<from>..<to>"`).
pub const HDR_QUEUE_SEQ: &str = "cairnflow-queue-seq";

/// Entry-0 header identifying the scoped queue epoch owning a `Table::QueueInFlight` row:
/// `"<queue_id_hex>@<epoch:016x>"`.
pub const HDR_QUEUE_ORIGIN: &str = "cairnflow-queue-origin";

/// Entry-0 header naming the opt-in physical dead-letter queue for terminal failures (RFC 0003).
pub const HDR_QUEUE_DLQ: &str = "cairnflow-queue-dlq";

/// Entry-0 header carrying the JSON-encoded `FailureTarget` callback for terminal failures (RFC 0003).
pub const HDR_QUEUE_ON_FAILURE: &str = "cairnflow-queue-on-failure";

/// Loop-prevention header stamped on every DLQ envelope and `onFailure` invocation (RFC 0003).
/// Any invocation carrying this header never triggers downstream DLQ or `onFailure` routing.
pub const HDR_DLQ_ORIGIN: &str = "cairnflow-dlq-origin";

/// Maximum original input size embedded verbatim inside a DLQ/onFailure JSON envelope (256 KiB).
pub const MAX_DLQ_INPUT_BYTES: usize = 256 * 1024;

/// Maximum total DLQ/onFailure JSON envelope size (512 KiB).
pub const MAX_DLQ_ENVELOPE_BYTES: usize = 512 * 1024;

/// Default request-level enqueue idempotency TTL (24 hours).
pub const DEFAULT_IDEMP_TTL_MS: u64 = 24 * 60 * 60 * 1_000;

/// Default chunk sweep minimum object age (1 hour, matching `value_sweep::DEFAULT_MIN_AGE`).
pub const DEFAULT_MIN_AGE_MS: u64 = 60 * 60 * 1_000;

/// Maximum elapsed time between chunk S3 upload start and engine commit (`DEFAULT_MIN_AGE / 2`).
/// Prevents any race between an in-flight upload and the periodic orphan sweep.
pub const UPLOAD_FRESHNESS_MS: u64 = DEFAULT_MIN_AGE_MS / 2;

/// Default maximum rendered fire payload size (1 MiB, matching `--profile saas` `max-payload=`).
pub const DEFAULT_MAX_FIRE_BYTES: usize = 1024 * 1024;

/// Default maximum single enqueue request body (2 MiB, matching axum & `forward::BODY_MAX`).
pub const DEFAULT_MAX_BATCH_BYTES: u64 = 2 * 1024 * 1024;

/// Maximum inline chunks scanned in one fire commit (zero S3 GETs).
pub const MAX_INLINE_CHUNKS_PER_FIRE: usize = 256;

/// Maximum segment chunks fetched from S3 in one fire commit.
pub const MAX_SEGMENT_CHUNKS_PER_FIRE: usize = 8;

/// Maximum rows deleted per bounded deletion step (`queue_delete_step`).
pub const DELETE_CHUNK_LIMIT: usize = 512;

/// Maximum expired idempotency rows scrubbed per bounded engine commit.
pub const IDEMP_SCRUB_LIMIT: usize = 512;

/// Maximum batch size allowed for a queue (`1..=1000`).
pub const MAX_BATCH_SIZE: u32 = 1_000;

/// Formats the `cairnflow-queue-seq` entry-0 header value (`"<from>..<to>"`).
pub fn format_seq_header(from_seq: u64, to_seq: u64) -> String {
    format!("{from_seq}..{to_seq}")
}

/// Formats the `cairnflow-queue-origin` entry-0 header value (`"<queue_id_hex>@<epoch:016x>"`).
pub fn format_origin_header(queue_id: &InvocationId, epoch: u64) -> String {
    format!("{}@{epoch:016x}", cairn_store::id_hex(queue_id))
}

/// Parses a `cairnflow-queue-origin` header value back into `(queue_id, queue_epoch)`.
pub fn parse_origin_header(s: &str) -> Option<(InvocationId, u64)> {
    let (id_hex, epoch_hex) = s.split_once('@')?;
    if epoch_hex.len() != 16 {
        return None;
    }
    let id = cairn_store::id_from_hex(id_hex)?;
    let epoch = u64::from_str_radix(epoch_hex, 16).ok()?;
    Some((id, epoch))
}

/// Deterministic invocation idempotency key for a queue fire (`Service`/`VirtualObject`).
pub fn fire_idempotency_key(
    queue_id: &InvocationId,
    epoch: u64,
    from_seq: u64,
    to_seq: u64,
) -> String {
    format!(
        "queue/{}/{epoch:016x}/{from_seq}-{to_seq}",
        cairn_store::id_hex(queue_id)
    )
}

/// 16-byte hash key for `Table::QueueIdempotency`.
pub fn enqueue_idempotency_hash(key: &str) -> [u8; 16] {
    let mut h = Sha256::new();
    h.update(b"cairnflow-queue-idem/1");
    h.update(key.as_bytes());
    let d = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&d[..16]);
    out
}

/// Whether `rate_per_sec` counts fired invocations (default) or drained messages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum RateUnit {
    #[default]
    Invocations = 0,
    Messages = 1,
}

impl RateUnit {
    pub fn as_str(self) -> &'static str {
        match self {
            RateUnit::Invocations => "invocations",
            RateUnit::Messages => "messages",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "invocations" => Some(RateUnit::Invocations),
            "messages" => Some(RateUnit::Messages),
            _ => None,
        }
    }
}

/// Error decoding a queue table row.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum QueueRowError {
    #[error("queue row version {0}; this binary reads {ROW_VERSION}")]
    UnknownVersion(u8),
    #[error("truncated queue row")]
    Truncated,
    #[error("corrupt queue row: {0}")]
    Corrupt(&'static str),
}

/// Opt-in failure callback target invoked when a queue-spawned invocation fails terminally (RFC 0003).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureTarget {
    pub service: String,
    pub handler: String,
    pub key: String,
}

/// Encodes a [`FailureTarget`] into an unambiguous length-prefixed UTF-8 header value:
/// `"<service_len>:<service>:<handler_len>:<handler>:<key>"`.
pub fn format_failure_target(ft: &FailureTarget) -> String {
    format!(
        "{}:{}:{}:{}:{}",
        ft.service.len(),
        ft.service,
        ft.handler.len(),
        ft.handler,
        ft.key
    )
}

/// Parses a [`FailureTarget`] previously encoded by [`format_failure_target`].
pub fn parse_failure_target(s: &str) -> Option<FailureTarget> {
    let (slen, rest) = s.split_once(':')?;
    let slen: usize = slen.parse().ok()?;
    if rest.len() <= slen || !rest.is_char_boundary(slen) {
        return None;
    }
    let service = &rest[..slen];
    let rest = rest[slen..].strip_prefix(':')?;
    let (hlen, rest) = rest.split_once(':')?;
    let hlen: usize = hlen.parse().ok()?;
    if rest.len() <= hlen || !rest.is_char_boundary(hlen) {
        return None;
    }
    let handler = &rest[..hlen];
    let key = rest[hlen..].strip_prefix(':')?;
    if service.is_empty() || handler.is_empty() {
        return None;
    }
    Some(FailureTarget {
        service: service.to_string(),
        handler: handler.to_string(),
        key: key.to_string(),
    })
}

/// Escapes a Rust `&str` as a JSON string literal (including surrounding quotes) per RFC 8259.
fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Minimal standard base64 encoder (RFC 4648) used only when embedding non-UTF8 / non-JSON
/// raw bytes in a DLQ envelope without adding external crate dependencies to `cairn-engine`.
fn encode_b64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Builds the structured JSON envelope delivered to a physical DLQ queue or `onFailure` handler
/// (RFC 0003 §5.1). Never assembles segmented values (`inline_input: None` ⇒ `inputTruncated: true`).
#[allow(clippy::too_many_arguments)]
pub fn build_dlq_envelope(
    queue: &str,
    scope: Option<&str>,
    invocation_id: &InvocationId,
    service: &str,
    handler: &str,
    key: &str,
    seq: &str,
    err_code: u32,
    err_message: &str,
    failed_at_ms: u64,
    inline_input: Option<&[u8]>,
) -> Bytes {
    let mut out = String::with_capacity(256);
    out.push_str("{\"queue\":");
    push_json_str(&mut out, queue);
    out.push_str(",\"scope\":");
    match scope {
        Some(s) => push_json_str(&mut out, s),
        None => out.push_str("null"),
    }
    out.push_str(",\"invocationId\":");
    push_json_str(&mut out, &cairn_store::id_hex(invocation_id));
    out.push_str(",\"target\":{\"service\":");
    push_json_str(&mut out, service);
    out.push_str(",\"handler\":");
    push_json_str(&mut out, handler);
    if !key.is_empty() {
        out.push_str(",\"key\":");
        push_json_str(&mut out, key);
    }
    out.push_str("},\"seq\":");
    push_json_str(&mut out, seq);
    out.push_str(&format!(",\"error\":{{\"code\":{err_code},\"message\":"));
    push_json_str(&mut out, err_message);
    out.push_str(&format!("}},\"failedAtMs\":{failed_at_ms}"));

    match inline_input {
        Some(raw) if raw.len() <= MAX_DLQ_INPUT_BYTES => {
            if let Ok(text) = std::str::from_utf8(raw) {
                let trimmed = text.trim();
                let looks_json = matches!(
                    trimmed.as_bytes().first(),
                    Some(b'{' | b'[' | b'"' | b't' | b'f' | b'n' | b'-' | b'0'..=b'9')
                );
                if looks_json {
                    out.push_str(",\"input\":");
                    out.push_str(trimmed);
                } else {
                    out.push_str(",\"inputBase64\":");
                    push_json_str(&mut out, &encode_b64(raw));
                }
            } else {
                out.push_str(",\"inputBase64\":");
                push_json_str(&mut out, &encode_b64(raw));
            }
            out.push_str(",\"inputTruncated\":false}");
        }
        _ => {
            out.push_str(",\"input\":null,\"inputTruncated\":true}");
        }
    }
    Bytes::from(out)
}

/// Queue definition row stored in `Table::Queues` (`0x1F`, Hot, no due prefix).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueRow {
    pub name: String,
    /// `None` = `"default"`.
    pub tenant: Option<String>,
    pub scope: Option<String>,
    pub queue_epoch: u64,
    pub service: String,
    pub handler: String,
    pub default_key: String,
    pub limit_key: Option<String>,
    /// 0 = unlimited.
    pub rate_per_sec: u32,
    /// Burst capacity when `rate_per_sec > 0` (at least 1).
    pub burst: u32,
    pub rate_unit: RateUnit,
    /// 1..=1000.
    pub batch_size: u32,
    pub batch_window_ms: u64,
    /// 0 = unlimited; > 0 allowed only on scoped queues.
    pub max_in_flight: u32,
    /// 0 = unlimited; optional strict per-queue cap on uncompressed `backlog_bytes`.
    pub max_backlog_bytes: u64,
    pub paused: bool,
    pub deleting: bool,
    pub last_error: Option<String>,
    /// Hash of mutable configuration fields for idempotent `PUT` no-op detection.
    pub hash: [u8; 16],
    pub created_ms: u64,
    pub updated_ms: u64,
    /// Opt-in physical dead-letter queue in the same tenant (and scope, if scoped) — RFC 0003.
    pub dead_letter_queue: Option<String>,
    /// Opt-in failure callback handler fired on terminal failure — RFC 0003.
    pub on_failure: Option<FailureTarget>,
}

impl QueueRow {
    /// Deterministic 16-byte hash of mutable configuration fields.
    pub fn config_hash(&self) -> [u8; 16] {
        let mut b = BytesMut::new();
        put_str(&mut b, &self.service);
        put_str(&mut b, &self.handler);
        put_str(&mut b, &self.default_key);
        put_opt_str(&mut b, self.limit_key.as_deref());
        b.put_u32(self.rate_per_sec);
        b.put_u32(self.burst);
        b.put_u8(self.rate_unit as u8);
        b.put_u32(self.batch_size);
        b.put_u64(self.batch_window_ms);
        b.put_u32(self.max_in_flight);
        b.put_u64(self.max_backlog_bytes);
        b.put_u8(u8::from(self.paused));
        if self.dead_letter_queue.is_some() || self.on_failure.is_some() {
            b.put_slice(b"\x00dlq/2");
            put_opt_str(&mut b, self.dead_letter_queue.as_deref());
            match &self.on_failure {
                Some(ft) => {
                    b.put_u8(1);
                    put_str(&mut b, &ft.service);
                    put_str(&mut b, &ft.handler);
                    put_str(&mut b, &ft.key);
                }
                None => b.put_u8(0),
            }
        }
        let mut h = Sha256::new();
        h.update(b"cairnflow-queue-def/1");
        h.update(&b);
        let d = h.finalize();
        let mut out = [0u8; 16];
        out.copy_from_slice(&d[..16]);
        out
    }

    pub fn tenant_id(&self) -> cairn_store::TenantId {
        self.tenant
            .as_deref()
            .and_then(|t| cairn_store::TenantId::new(t).ok())
            .unwrap_or_default()
    }

    pub fn encode(&self) -> Vec<u8> {
        let v2 = self.dead_letter_queue.is_some() || self.on_failure.is_some();
        let mut b = BytesMut::with_capacity(192);
        b.put_u8(if v2 { ROW_VERSION_V2 } else { ROW_VERSION });
        put_str(&mut b, &self.name);
        put_opt_str(&mut b, self.tenant.as_deref());
        put_opt_str(&mut b, self.scope.as_deref());
        b.put_u64(self.queue_epoch);
        put_str(&mut b, &self.service);
        put_str(&mut b, &self.handler);
        put_str(&mut b, &self.default_key);
        put_opt_str(&mut b, self.limit_key.as_deref());
        b.put_u32(self.rate_per_sec);
        b.put_u32(self.burst);
        b.put_u8(self.rate_unit as u8);
        b.put_u32(self.batch_size);
        b.put_u64(self.batch_window_ms);
        b.put_u32(self.max_in_flight);
        b.put_u64(self.max_backlog_bytes);
        b.put_u8(u8::from(self.paused));
        b.put_u8(u8::from(self.deleting));
        put_opt_str(&mut b, self.last_error.as_deref());
        b.put_slice(&self.hash);
        b.put_u64(self.created_ms);
        b.put_u64(self.updated_ms);
        if v2 {
            put_opt_str(&mut b, self.dead_letter_queue.as_deref());
            match &self.on_failure {
                Some(ft) => {
                    b.put_u8(1);
                    put_str(&mut b, &ft.service);
                    put_str(&mut b, &ft.handler);
                    put_str(&mut b, &ft.key);
                }
                None => b.put_u8(0),
            }
        }
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        let ver = get_u8(&mut b)?;
        if ver != ROW_VERSION && ver != ROW_VERSION_V2 {
            return Err(QueueRowError::UnknownVersion(ver));
        }
        let name = get_str(&mut b)?;
        let tenant = get_opt_str(&mut b)?;
        let scope = get_opt_str(&mut b)?;
        let queue_epoch = get_u64(&mut b)?;
        let service = get_str(&mut b)?;
        let handler = get_str(&mut b)?;
        let default_key = get_str(&mut b)?;
        let limit_key = get_opt_str(&mut b)?;
        let rate_per_sec = get_u32(&mut b)?;
        let burst = get_u32(&mut b)?;
        let rate_unit = match get_u8(&mut b)? {
            0 => RateUnit::Invocations,
            1 => RateUnit::Messages,
            _ => return Err(QueueRowError::Corrupt("unknown rate_unit")),
        };
        let batch_size = get_u32(&mut b)?;
        if batch_size == 0 || batch_size > MAX_BATCH_SIZE {
            return Err(QueueRowError::Corrupt("invalid batch_size"));
        }
        let batch_window_ms = get_u64(&mut b)?;
        let max_in_flight = get_u32(&mut b)?;
        let max_backlog_bytes = get_u64(&mut b)?;
        let paused = get_bool(&mut b)?;
        let deleting = get_bool(&mut b)?;
        let last_error = get_opt_str(&mut b)?;
        let hash = get_fixed::<16>(&mut b)?;
        let created_ms = get_u64(&mut b)?;
        let updated_ms = get_u64(&mut b)?;
        let (dead_letter_queue, on_failure) = if ver == ROW_VERSION_V2 {
            let dlq = get_opt_str(&mut b)?;
            let on_f = match get_u8(&mut b)? {
                0 => None,
                1 => Some(FailureTarget {
                    service: get_str(&mut b)?,
                    handler: get_str(&mut b)?,
                    key: get_str(&mut b)?,
                }),
                _ => return Err(QueueRowError::Corrupt("bad on_failure tag")),
            };
            (dlq, on_f)
        } else {
            (None, None)
        };
        check_eof(b)?;
        Ok(Self {
            name,
            tenant,
            scope,
            queue_epoch,
            service,
            handler,
            default_key,
            limit_key,
            rate_per_sec,
            burst,
            rate_unit,
            batch_size,
            batch_window_ms,
            max_in_flight,
            max_backlog_bytes,
            paused,
            deleting,
            last_error,
            hash,
            created_ms,
            updated_ms,
            dead_letter_queue,
            on_failure,
        })
    }
}

/// Queue head state stored in `Table::QueueHead` (`0x20`, Hot, prefixed with `encode_due`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueHeadRow {
    pub queue_epoch: u64,
    pub tail_seq: u64,
    pub cursor_seq: u64,
    pub cursor_chunk_start: Option<u64>,
    pub tokens_milli: u64,
    pub last_refill_ms: u64,
    pub fire_seq: u32,
    pub in_flight: u32,
    pub backlog_bytes: u64,
    pub chunk_count: u64,
}

impl QueueHeadRow {
    pub fn backlog(&self) -> u64 {
        self.tail_seq.saturating_sub(self.cursor_seq)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = BytesMut::with_capacity(80);
        b.put_u8(ROW_VERSION);
        b.put_u64(self.queue_epoch);
        b.put_u64(self.tail_seq);
        b.put_u64(self.cursor_seq);
        match self.cursor_chunk_start {
            Some(s) => {
                b.put_u8(1);
                b.put_u64(s);
            }
            None => b.put_u8(0),
        }
        b.put_u64(self.tokens_milli);
        b.put_u64(self.last_refill_ms);
        b.put_u32(self.fire_seq);
        b.put_u32(self.in_flight);
        b.put_u64(self.backlog_bytes);
        b.put_u64(self.chunk_count);
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        check_version(&mut b)?;
        let queue_epoch = get_u64(&mut b)?;
        let tail_seq = get_u64(&mut b)?;
        let cursor_seq = get_u64(&mut b)?;
        let cursor_chunk_start = match get_u8(&mut b)? {
            0 => None,
            1 => Some(get_u64(&mut b)?),
            _ => return Err(QueueRowError::Corrupt("bad cursor_chunk_start flag")),
        };
        let tokens_milli = get_u64(&mut b)?;
        let last_refill_ms = get_u64(&mut b)?;
        let fire_seq = get_u32(&mut b)?;
        let in_flight = get_u32(&mut b)?;
        let backlog_bytes = get_u64(&mut b)?;
        let chunk_count = get_u64(&mut b)?;
        check_eof(b)?;
        Ok(Self {
            queue_epoch,
            tail_seq,
            cursor_seq,
            cursor_chunk_start,
            tokens_milli,
            last_refill_ms,
            fire_seq,
            in_flight,
            backlog_bytes,
            chunk_count,
        })
    }
}

/// Where a chunk's `cairnflow-qchunk/1` bytes live.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChunkStorage {
    /// Stored inline in `Table::QueueChunks` (fast path: `<= 4 KiB` and `< 32` items).
    Inline(Bytes),
    /// Stored as an immutable S3 chunk object under `queues/<tenant>/<pk>/<queue>/<epoch>/<gen>`.
    Segment {
        chunk_gen: u64,
        stored_bytes: u64,
        sha256: [u8; 32],
    },
}

/// Chunk metadata row stored in `Table::QueueChunks` (`0x21`, Bulk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueChunkRow {
    pub count: u32,
    pub committed_ms: u64,
    pub raw_bytes: u64,
    pub storage: ChunkStorage,
}

impl QueueChunkRow {
    pub fn encode(&self) -> Vec<u8> {
        let extra = match &self.storage {
            ChunkStorage::Inline(b) => 5 + b.len(),
            ChunkStorage::Segment { .. } => 1 + 8 + 8 + 32,
        };
        let mut b = BytesMut::with_capacity(24 + extra);
        b.put_u8(ROW_VERSION);
        b.put_u32(self.count);
        b.put_u64(self.committed_ms);
        b.put_u64(self.raw_bytes);
        match &self.storage {
            ChunkStorage::Inline(raw) => {
                b.put_u8(0);
                b.put_u32(raw.len() as u32);
                b.put_slice(raw);
            }
            ChunkStorage::Segment {
                chunk_gen,
                stored_bytes,
                sha256,
            } => {
                b.put_u8(1);
                b.put_u64(*chunk_gen);
                b.put_u64(*stored_bytes);
                b.put_slice(sha256);
            }
        }
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        check_version(&mut b)?;
        let count = get_u32(&mut b)?;
        if count == 0 || count > cairn_store::queue_chunk::MAX_CHUNK_ITEMS {
            return Err(QueueRowError::Corrupt("invalid chunk count"));
        }
        let committed_ms = get_u64(&mut b)?;
        let raw_bytes = get_u64(&mut b)?;
        let storage = match get_u8(&mut b)? {
            0 => {
                let raw = get_bytes(&mut b)?;
                ChunkStorage::Inline(raw)
            }
            1 => {
                let chunk_gen = get_u64(&mut b)?;
                let stored_bytes = get_u64(&mut b)?;
                let sha256 = get_fixed::<32>(&mut b)?;
                ChunkStorage::Segment {
                    chunk_gen,
                    stored_bytes,
                    sha256,
                }
            }
            _ => return Err(QueueRowError::Corrupt("unknown chunk storage tag")),
        };
        check_eof(b)?;
        Ok(Self {
            count,
            committed_ms,
            raw_bytes,
            storage,
        })
    }
}

/// Request-level enqueue idempotency row stored in `Table::QueueIdempotency` (`0x22`, Bulk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueIdempRow {
    pub start_seq: u64,
    pub end_seq: u64,
    pub expires_at_ms: u64,
}

impl QueueIdempRow {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = BytesMut::with_capacity(25);
        b.put_u8(ROW_VERSION);
        b.put_u64(self.start_seq);
        b.put_u64(self.end_seq);
        b.put_u64(self.expires_at_ms);
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        check_version(&mut b)?;
        let start_seq = get_u64(&mut b)?;
        let end_seq = get_u64(&mut b)?;
        let expires_at_ms = get_u64(&mut b)?;
        check_eof(b)?;
        Ok(Self {
            start_seq,
            end_seq,
            expires_at_ms,
        })
    }
}

/// Refills token bucket (`tokens_milli`) from `last_refill_ms` to `now_ms`.
/// Returns `(tokens_milli, last_refill_ms)`. When `rate_per_sec == 0`, returns `(u64::MAX, now_ms)`.
pub fn refill_tokens(
    tokens_milli: u64,
    last_refill_ms: u64,
    now_ms: u64,
    rate_per_sec: u32,
    burst: u32,
) -> (u64, u64) {
    if rate_per_sec == 0 {
        return (u64::MAX, now_ms);
    }
    let cap_milli = (burst.max(1) as u64).saturating_mul(1_000);
    let elapsed_ms = now_ms.saturating_sub(last_refill_ms);
    let add = elapsed_ms.saturating_mul(rate_per_sec as u64);
    let next_tokens = tokens_milli.saturating_add(add).min(cap_milli);
    let next_refill = last_refill_ms.max(now_ms);
    (next_tokens, next_refill)
}

/// Computes the earliest timestamp (ms) at which the token bucket will hold at least
/// `needed_milli` milli-tokens (1_000 = 1 token).
pub fn next_refill_due_ms(
    tokens_milli: u64,
    last_refill_ms: u64,
    now_ms: u64,
    rate_per_sec: u32,
    burst: u32,
    needed_milli: u64,
) -> u64 {
    if rate_per_sec == 0 {
        return now_ms;
    }
    let (avail, _) = refill_tokens(tokens_milli, last_refill_ms, now_ms, rate_per_sec, burst);
    if avail >= needed_milli {
        return now_ms;
    }
    let deficit = needed_milli - avail;
    let wait_ms = deficit.div_ceil(rate_per_sec as u64).max(1);
    now_ms.saturating_add(wait_ms)
}

// ─────────────────────────────────────────────────────── binary codec helpers

fn check_version(b: &mut &[u8]) -> Result<(), QueueRowError> {
    let v = get_u8(b)?;
    if v != ROW_VERSION {
        return Err(QueueRowError::UnknownVersion(v));
    }
    Ok(())
}

fn check_eof(b: &[u8]) -> Result<(), QueueRowError> {
    if b.has_remaining() {
        return Err(QueueRowError::Corrupt("trailing bytes"));
    }
    Ok(())
}

fn put_str(b: &mut BytesMut, s: &str) {
    b.put_u32(s.len() as u32);
    b.put_slice(s.as_bytes());
}

fn put_opt_str(b: &mut BytesMut, s: Option<&str>) {
    match s {
        Some(s) => {
            b.put_u8(1);
            put_str(b, s);
        }
        None => b.put_u8(0),
    }
}

fn get_u8(b: &mut &[u8]) -> Result<u8, QueueRowError> {
    if b.remaining() < 1 {
        return Err(QueueRowError::Truncated);
    }
    Ok(b.get_u8())
}

fn get_bool(b: &mut &[u8]) -> Result<bool, QueueRowError> {
    match get_u8(b)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(QueueRowError::Corrupt("bad bool")),
    }
}

fn get_u32(b: &mut &[u8]) -> Result<u32, QueueRowError> {
    if b.remaining() < 4 {
        return Err(QueueRowError::Truncated);
    }
    Ok(b.get_u32())
}

fn get_u64(b: &mut &[u8]) -> Result<u64, QueueRowError> {
    if b.remaining() < 8 {
        return Err(QueueRowError::Truncated);
    }
    Ok(b.get_u64())
}

fn get_fixed<const N: usize>(b: &mut &[u8]) -> Result<[u8; N], QueueRowError> {
    if b.remaining() < N {
        return Err(QueueRowError::Truncated);
    }
    let mut out = [0u8; N];
    b.copy_to_slice(&mut out);
    Ok(out)
}

fn get_bytes(b: &mut &[u8]) -> Result<Bytes, QueueRowError> {
    let n = get_u32(b)? as usize;
    if b.remaining() < n {
        return Err(QueueRowError::Truncated);
    }
    let out = Bytes::copy_from_slice(&b[..n]);
    b.advance(n);
    Ok(out)
}

fn get_str(b: &mut &[u8]) -> Result<String, QueueRowError> {
    let raw = get_bytes(b)?;
    String::from_utf8(raw.to_vec()).map_err(|_| QueueRowError::Corrupt("invalid UTF-8"))
}

fn get_opt_str(b: &mut &[u8]) -> Result<Option<String>, QueueRowError> {
    match get_u8(b)? {
        0 => Ok(None),
        1 => Ok(Some(get_str(b)?)),
        _ => Err(QueueRowError::Corrupt("bad option flag")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_rows_round_trip_and_reject_trailing_or_bad_version() {
        let mut row = QueueRow {
            name: "enrich-users".into(),
            tenant: Some("acme".into()),
            scope: Some("enrichment".into()),
            queue_epoch: 0x0102_0304_0506_0708,
            service: "EnrichSvc".into(),
            handler: "run".into(),
            default_key: "default".into(),
            limit_key: Some("llm-tier".into()),
            rate_per_sec: 50,
            burst: 100,
            rate_unit: RateUnit::Messages,
            batch_size: 25,
            batch_window_ms: 500,
            max_in_flight: 10,
            max_backlog_bytes: 1_000_000,
            paused: false,
            deleting: false,
            last_error: Some("missing_chunk:deadbeef".into()),
            hash: [0u8; 16],
            created_ms: 1000,
            updated_ms: 2000,
            dead_letter_queue: None,
            on_failure: None,
        };
        row.hash = row.config_hash();
        let enc = row.encode();
        assert_eq!(enc[0], ROW_VERSION);
        assert_eq!(QueueRow::decode(&enc), Ok(row.clone()));

        let mut bad_ver = enc.clone();
        bad_ver[0] = 3;
        assert_eq!(
            QueueRow::decode(&bad_ver),
            Err(QueueRowError::UnknownVersion(3))
        );

        let mut row_v2 = row.clone();
        row_v2.dead_letter_queue = Some("enrich-dlq".into());
        row_v2.on_failure = Some(FailureTarget {
            service: "Alerts".into(),
            handler: "onFailed".into(),
            key: "ops".into(),
        });
        row_v2.hash = row_v2.config_hash();
        assert_ne!(row_v2.hash, row.hash);
        let enc_v2 = row_v2.encode();
        assert_eq!(enc_v2[0], ROW_VERSION_V2);
        assert_eq!(QueueRow::decode(&enc_v2), Ok(row_v2));

        let mut trailing = enc.clone();
        trailing.push(0);
        assert_eq!(
            QueueRow::decode(&trailing),
            Err(QueueRowError::Corrupt("trailing bytes"))
        );
        assert_eq!(
            QueueRow::decode(&enc[..enc.len() - 1]),
            Err(QueueRowError::Truncated)
        );

        let head = QueueHeadRow {
            queue_epoch: row.queue_epoch,
            tail_seq: 100,
            cursor_seq: 40,
            cursor_chunk_start: Some(32),
            tokens_milli: 5_000,
            last_refill_ms: 1_900,
            fire_seq: 77,
            in_flight: 3,
            backlog_bytes: 65_536,
            chunk_count: 2,
        };
        assert_eq!(QueueHeadRow::decode(&head.encode()), Ok(head));

        for storage in [
            ChunkStorage::Inline(Bytes::from_static(b"inline-bytes")),
            ChunkStorage::Segment {
                chunk_gen: 99,
                stored_bytes: 4096,
                sha256: [0xAB; 32],
            },
        ] {
            let chunk = QueueChunkRow {
                count: 10,
                committed_ms: 5000,
                raw_bytes: 8192,
                storage,
            };
            assert_eq!(QueueChunkRow::decode(&chunk.encode()), Ok(chunk));
        }

        let idem = QueueIdempRow {
            start_seq: 10,
            end_seq: 20,
            expires_at_ms: 999_999,
        };
        assert_eq!(QueueIdempRow::decode(&idem.encode()), Ok(idem));
    }

    #[test]
    fn origin_header_and_token_bucket_math_are_exact() {
        let qid = [0x5A; 24];
        let hdr = format_origin_header(&qid, 0x0123_4567_89AB_CDEF);
        assert_eq!(
            parse_origin_header(&hdr),
            Some((qid, 0x0123_4567_89AB_CDEF))
        );
        assert_eq!(parse_origin_header("bad"), None);

        // 10 tokens/sec, burst 20: 500 ms adds 5,000 milli-tokens.
        let (tok, ts) = refill_tokens(0, 1000, 1500, 10, 20);
        assert_eq!((tok, ts), (5_000, 1500));
        // Deficit of 500 milli-tokens at 10/sec = 50 ms.
        assert_eq!(next_refill_due_ms(500, 1000, 1000, 10, 20, 1_000), 1050);
        // Unlimited rate is always due immediately.
        assert_eq!(next_refill_due_ms(0, 1000, 1000, 0, 1, 1_000), 1000);
    }
}
