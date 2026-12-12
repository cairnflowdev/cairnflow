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

/// Current row format version for queue tables (v1); `QueueRow` uses v2 for RFC 0003
/// (`queues/dlq`) and v3 for RFC 0004 (`queues/coalesce`); `QueueHeadRow` uses v2 only when
/// `active_debounce_keys > 0` or `chunk_backlog != tail_seq - cursor_seq`.
const ROW_VERSION: u8 = 1;
const ROW_VERSION_V2: u8 = 2;
const ROW_VERSION_V3: u8 = 3;

/// Entry-0 header naming the queue that spawned an invocation.
pub const HDR_QUEUE: &str = "cairnflow-queue";

/// Entry-0 header naming the inclusive..exclusive sequence span (`"<from>..<to>"`).
pub const HDR_QUEUE_SEQ: &str = "cairnflow-queue-seq";

/// Entry-0 header identifying the scoped queue epoch owning a `Table::QueueInFlight` row:
/// `"<queue_id_hex>@<epoch:016x>"`.
pub const HDR_QUEUE_ORIGIN: &str = "cairnflow-queue-origin";

/// Entry-0 header naming the opt-in physical dead-letter queue for terminal failures (RFC 0003).
pub const HDR_QUEUE_DLQ: &str = "cairnflow-queue-dlq";

/// Entry-0 header carrying the length-prefixed `FailureTarget` callback for terminal failures
/// (`"<service_len>:<service>:<handler_len>:<handler>:<key>"`, RFC 0003).
pub const HDR_QUEUE_ON_FAILURE: &str = "cairnflow-queue-on-failure";

/// Loop-prevention header stamped on every DLQ envelope and `onFailure` invocation (RFC 0003).
/// Any invocation carrying this header never triggers downstream DLQ or `onFailure` routing.
pub const HDR_DLQ_ORIGIN: &str = "cairnflow-dlq-origin";

/// Entry-0 header reporting how many messages coalesced into a debounced fire (RFC 0004).
pub const HDR_QUEUE_COALESCED: &str = "cairnflow-queue-coalesced";

/// Entry-0 header carrying the 32-char lowercase hex coalescing key hash for singleton cleanup
/// (`Table::QueueKeyInFlight`, RFC 0004).
pub const HDR_QUEUE_KEY_HASH: &str = "cairnflow-queue-key-hash";

/// Reserved `OutboundCancel::id_completion` sentinel for `SingletonMode::Cancel` queue
/// replacements (RFC 0004 §4.2). Avoids colliding with wire-client completion IDs (including `0`)
/// and lets `turn/outbox.rs` distinguish queue replacements from parent-child cancellations
/// without changing `OutboundCancel` encoding. (`u32::MAX - 1` and `u32::MAX` are reserved for
/// `OutboxEntry::QueueDlq` and `onFailure` in `engine/queues.rs`.)
pub const SINGLETON_CANCEL_COMPLETION: u32 = u32::MAX - 2;

/// Minimum non-zero debounce window (100 ms, RFC 0004).
pub const MIN_DEBOUNCE_MS: u64 = 100;

/// Maximum debounce window and `debounce_max_wait_ms` (24 hours, RFC 0004).
pub const MAX_DEBOUNCE_MS: u64 = 24 * 60 * 60 * 1_000;

/// Maximum encoded `ChunkItem` size stored inline in `Table::QueueDebounce` (256 KiB, RFC 0004).
pub const MAX_DEBOUNCE_INLINE_BYTES: usize = 256 * 1024;

/// Maximum concurrent pending debounce keys per queue (RFC 0004).
pub const MAX_DEBOUNCE_KEYS_PER_QUEUE: u64 = 10_000;

/// Maximum items accepted in a single HTTP enqueue request to a debounced queue (RFC 0004).
pub const MAX_DEBOUNCE_BATCH_ITEMS: usize = 128;

/// Default / max page size for `GET /queues/{name}/debounce`.
pub const DEFAULT_DEBOUNCE_LIST_LIMIT: usize = 100;
pub const MAX_DEBOUNCE_LIST_LIMIT: usize = 100;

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

/// 16-byte domain-separated hash key for `Table::QueueDebounce`, `Table::QueueDebounceDue`, and
/// `Table::QueueKeyInFlight` (RFC 0004).
pub fn coalesce_key_hash(key: &str) -> [u8; 16] {
    let mut h = Sha256::new();
    h.update(b"cairnflow-queue-coalesce-key/1");
    h.update(key.as_bytes());
    let d = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&d[..16]);
    out
}

/// Formats a 16-byte coalescing key hash as 32 lowercase hex characters.
pub fn format_key_hash(hash: &[u8; 16]) -> String {
    let mut out = String::with_capacity(32);
    for b in hash {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Parses a 32-character lowercase/uppercase hex coalescing key hash.
pub fn parse_key_hash(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    let bytes = s.as_bytes();
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Opt-in per-key singleton execution policy for scoped queues (RFC 0004).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SingletonMode {
    /// Drop a new fire when an invocation for `(queue, key)` is already live.
    Skip = 1,
    /// Admit the replacement and stage `OutboxEntry::Cancel` for the older live invocation.
    Cancel = 2,
}

impl SingletonMode {
    pub fn as_str(self) -> &'static str {
        match self {
            SingletonMode::Skip => "skip",
            SingletonMode::Cancel => "cancel",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "skip" => Some(SingletonMode::Skip),
            "cancel" => Some(SingletonMode::Cancel),
            _ => None,
        }
    }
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

/// Strict RFC 8259 JSON validator (zero external dependencies, recursion depth bounded to 128).
/// Guarantees that any bytes spliced raw under `"input":` produce a strictly valid JSON document.
fn is_valid_json(raw: &[u8]) -> bool {
    if std::str::from_utf8(raw).is_err() {
        return false;
    }
    struct Parser<'a> {
        b: &'a [u8],
        i: usize,
        depth: usize,
    }
    impl<'a> Parser<'a> {
        fn skip_ws(&mut self) {
            while let Some(&c) = self.b.get(self.i) {
                if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
                    self.i += 1;
                } else {
                    break;
                }
            }
        }
        fn parse_value(&mut self) -> bool {
            self.skip_ws();
            let Some(&c) = self.b.get(self.i) else {
                return false;
            };
            match c {
                b'{' => self.parse_object(),
                b'[' => self.parse_array(),
                b'"' => self.parse_string(),
                b't' => self.eat(b"true"),
                b'f' => self.eat(b"false"),
                b'n' => self.eat(b"null"),
                b'-' | b'0'..=b'9' => self.parse_number(),
                _ => false,
            }
        }
        fn eat(&mut self, lit: &[u8]) -> bool {
            if self.b.get(self.i..self.i + lit.len()) == Some(lit) {
                self.i += lit.len();
                true
            } else {
                false
            }
        }
        fn parse_hex4(&mut self) -> Option<u16> {
            let mut val: u16 = 0;
            for _ in 0..4 {
                let &h = self.b.get(self.i)?;
                let digit = match h {
                    b'0'..=b'9' => (h - b'0') as u16,
                    b'a'..=b'f' => (h - b'a' + 10) as u16,
                    b'A'..=b'F' => (h - b'A' + 10) as u16,
                    _ => return None,
                };
                val = (val << 4) | digit;
                self.i += 1;
            }
            Some(val)
        }
        fn parse_string(&mut self) -> bool {
            if self.b.get(self.i) != Some(&b'"') {
                return false;
            }
            self.i += 1;
            while let Some(&c) = self.b.get(self.i) {
                match c {
                    b'"' => {
                        self.i += 1;
                        return true;
                    }
                    b'\\' => {
                        self.i += 1;
                        let Some(&esc) = self.b.get(self.i) else {
                            return false;
                        };
                        match esc {
                            b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.i += 1,
                            b'u' => {
                                self.i += 1;
                                let Some(code) = self.parse_hex4() else {
                                    return false;
                                };
                                // Reject lone UTF-16 surrogates so strict parsers (e.g. serde_json)
                                // always accept the spliced envelope.
                                if (0xDC00..=0xDFFF).contains(&code) {
                                    return false;
                                }
                                if (0xD800..=0xDBFF).contains(&code) {
                                    if self.b.get(self.i..self.i + 2) != Some(b"\\u") {
                                        return false;
                                    }
                                    self.i += 2;
                                    let Some(low) = self.parse_hex4() else {
                                        return false;
                                    };
                                    if !(0xDC00..=0xDFFF).contains(&low) {
                                        return false;
                                    }
                                }
                            }
                            _ => return false,
                        }
                    }
                    0x00..=0x1F => return false,
                    _ => self.i += 1,
                }
            }
            false
        }
        fn parse_number(&mut self) -> bool {
            if self.b.get(self.i) == Some(&b'-') {
                self.i += 1;
            }
            match self.b.get(self.i) {
                Some(&b'0') => self.i += 1,
                Some(b'1'..=b'9') => {
                    self.i += 1;
                    while matches!(self.b.get(self.i), Some(b'0'..=b'9')) {
                        self.i += 1;
                    }
                }
                _ => return false,
            }
            if self.b.get(self.i) == Some(&b'.') {
                self.i += 1;
                if !matches!(self.b.get(self.i), Some(b'0'..=b'9')) {
                    return false;
                }
                while matches!(self.b.get(self.i), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            if matches!(self.b.get(self.i), Some(b'e' | b'E')) {
                self.i += 1;
                if matches!(self.b.get(self.i), Some(b'+' | b'-')) {
                    self.i += 1;
                }
                if !matches!(self.b.get(self.i), Some(b'0'..=b'9')) {
                    return false;
                }
                while matches!(self.b.get(self.i), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            true
        }
        fn parse_array(&mut self) -> bool {
            if self.depth >= 128 {
                return false;
            }
            self.depth += 1;
            self.i += 1;
            self.skip_ws();
            if self.b.get(self.i) == Some(&b']') {
                self.i += 1;
                self.depth -= 1;
                return true;
            }
            loop {
                if !self.parse_value() {
                    return false;
                }
                self.skip_ws();
                match self.b.get(self.i) {
                    Some(&b',') => self.i += 1,
                    Some(&b']') => {
                        self.i += 1;
                        self.depth -= 1;
                        return true;
                    }
                    _ => return false,
                }
            }
        }
        fn parse_object(&mut self) -> bool {
            if self.depth >= 128 {
                return false;
            }
            self.depth += 1;
            self.i += 1;
            self.skip_ws();
            if self.b.get(self.i) == Some(&b'}') {
                self.i += 1;
                self.depth -= 1;
                return true;
            }
            loop {
                self.skip_ws();
                if !self.parse_string() {
                    return false;
                }
                self.skip_ws();
                if self.b.get(self.i) != Some(&b':') {
                    return false;
                }
                self.i += 1;
                if !self.parse_value() {
                    return false;
                }
                self.skip_ws();
                match self.b.get(self.i) {
                    Some(&b',') => self.i += 1,
                    Some(&b'}') => {
                        self.i += 1;
                        self.depth -= 1;
                        return true;
                    }
                    _ => return false,
                }
            }
        }
    }
    let mut p = Parser {
        b: raw,
        i: 0,
        depth: 0,
    };
    if !p.parse_value() {
        return false;
    }
    p.skip_ws();
    p.i == raw.len()
}

/// Truncates a string to at most `max_bytes` on a valid UTF-8 char boundary.
fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Builds the structured JSON envelope delivered to a physical DLQ queue or `onFailure` handler
/// (RFC 0003 §5.1). Never assembles segmented values (`inline_input: None` ⇒ `inputTruncated: true`).
/// Always produces strictly valid JSON bounded by `MAX_DLQ_ENVELOPE_BYTES` (`512 KiB`).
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
    const MAX_ERR_MSG_BYTES: usize = 64 * 1024;
    const TRUNCATED_TAIL: &str = ",\"input\":null,\"inputTruncated\":true}";
    let build_prefix = |msg_limit: usize| {
        let err_msg = truncate_utf8(err_message, msg_limit);
        let mut p = String::with_capacity(256);
        p.push_str("{\"queue\":");
        push_json_str(&mut p, queue);
        p.push_str(",\"scope\":");
        match scope {
            Some(s) => push_json_str(&mut p, s),
            None => p.push_str("null"),
        }
        p.push_str(",\"invocationId\":");
        push_json_str(&mut p, &cairn_store::id_hex(invocation_id));
        p.push_str(",\"target\":{\"service\":");
        push_json_str(&mut p, service);
        p.push_str(",\"handler\":");
        push_json_str(&mut p, handler);
        if !key.is_empty() {
            p.push_str(",\"key\":");
            push_json_str(&mut p, key);
        }
        p.push_str("},\"seq\":");
        push_json_str(&mut p, seq);
        p.push_str(&format!(",\"error\":{{\"code\":{err_code},\"message\":"));
        push_json_str(&mut p, err_msg);
        p.push_str(&format!("}},\"failedAtMs\":{failed_at_ms}"));
        p
    };

    let mut prefix = build_prefix(MAX_ERR_MSG_BYTES);
    // Escaped control characters can expand 6x; shrink error message if prefix alone could exceed budget.
    if prefix.len() + TRUNCATED_TAIL.len() > MAX_DLQ_ENVELOPE_BYTES {
        prefix = build_prefix(4096);
    }
    if prefix.len() + TRUNCATED_TAIL.len() > MAX_DLQ_ENVELOPE_BYTES {
        prefix = build_prefix(0);
    }

    if let Some(raw) = inline_input {
        if raw.len() <= MAX_DLQ_INPUT_BYTES {
            let mut full = prefix.clone();
            if is_valid_json(raw) {
                let trimmed = std::str::from_utf8(raw).expect("validated utf8").trim();
                full.push_str(",\"input\":");
                full.push_str(trimmed);
            } else {
                full.push_str(",\"inputBase64\":");
                push_json_str(&mut full, &encode_b64(raw));
            }
            full.push_str(",\"inputTruncated\":false}");
            if full.len() <= MAX_DLQ_ENVELOPE_BYTES {
                return Bytes::from(full);
            }
        }
    }

    prefix.push_str(TRUNCATED_TAIL);
    Bytes::from(prefix)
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
    /// Opt-in keyed trailing-edge debounce window in ms (`0` = off) — RFC 0004.
    pub debounce_ms: u64,
    /// Optional anti-starvation ceiling in ms (`0` = auto `min(debounce_ms * 4, MAX_DEBOUNCE_MS)`).
    pub debounce_max_wait_ms: u64,
    /// Opt-in keyed singleton execution policy (scoped queues only) — RFC 0004.
    pub singleton_mode: Option<SingletonMode>,
}

impl QueueRow {
    /// Effective maximum wait ceiling for a debounced key (`debounce_ms > 0`).
    pub fn effective_debounce_max_wait_ms(&self) -> u64 {
        if self.debounce_max_wait_ms > 0 {
            self.debounce_max_wait_ms.max(self.debounce_ms)
        } else {
            self.debounce_ms.saturating_mul(4).min(MAX_DEBOUNCE_MS)
        }
    }

    /// True if any RFC 0004 coalescing feature is configured on this queue.
    pub fn uses_coalesce(&self) -> bool {
        self.debounce_ms > 0 || self.debounce_max_wait_ms > 0 || self.singleton_mode.is_some()
    }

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
        if self.uses_coalesce() {
            b.put_slice(b"\x00coalesce/3");
            b.put_u64(self.debounce_ms);
            b.put_u64(self.debounce_max_wait_ms);
            b.put_u8(self.singleton_mode.map_or(0, |m| m as u8));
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
        let ver = if self.uses_coalesce() {
            ROW_VERSION_V3
        } else if self.dead_letter_queue.is_some() || self.on_failure.is_some() {
            ROW_VERSION_V2
        } else {
            ROW_VERSION
        };
        let mut b = BytesMut::with_capacity(208);
        b.put_u8(ver);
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
        if ver >= ROW_VERSION_V2 {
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
        if ver >= ROW_VERSION_V3 {
            b.put_u64(self.debounce_ms);
            b.put_u64(self.debounce_max_wait_ms);
            b.put_u8(self.singleton_mode.map_or(0, |m| m as u8));
        }
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        let ver = get_u8(&mut b)?;
        if ver != ROW_VERSION && ver != ROW_VERSION_V2 && ver != ROW_VERSION_V3 {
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
        let (dead_letter_queue, on_failure) = if ver >= ROW_VERSION_V2 {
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
        let (debounce_ms, debounce_max_wait_ms, singleton_mode) = if ver >= ROW_VERSION_V3 {
            let debounce_ms = get_u64(&mut b)?;
            let debounce_max_wait_ms = get_u64(&mut b)?;
            let singleton_mode = match get_u8(&mut b)? {
                0 => None,
                1 => Some(SingletonMode::Skip),
                2 => Some(SingletonMode::Cancel),
                _ => return Err(QueueRowError::Corrupt("bad singleton_mode tag")),
            };
            (debounce_ms, debounce_max_wait_ms, singleton_mode)
        } else {
            (0, 0, None)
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
            debounce_ms,
            debounce_max_wait_ms,
            singleton_mode,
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
    /// Remaining items in `Table::QueueChunks` (equals `tail_seq - cursor_seq` for v1 queues).
    pub chunk_backlog: u64,
    /// Live pending keys in `Table::QueueDebounce` (RFC 0004).
    pub active_debounce_keys: u64,
}

impl QueueHeadRow {
    /// Total pending work across both regular chunks and pending debounce keys.
    pub fn backlog(&self) -> u64 {
        self.chunk_backlog.saturating_add(self.active_debounce_keys)
    }

    /// True when no chunk items and no pending debounce keys remain.
    pub fn is_empty(&self) -> bool {
        self.chunk_backlog == 0 && self.active_debounce_keys == 0
    }

    pub fn encode(&self) -> Vec<u8> {
        let v2 = self.active_debounce_keys > 0
            || self.chunk_backlog != self.tail_seq.saturating_sub(self.cursor_seq);
        let mut b = BytesMut::with_capacity(if v2 { 96 } else { 80 });
        b.put_u8(if v2 { ROW_VERSION_V2 } else { ROW_VERSION });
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
        if v2 {
            b.put_u64(self.chunk_backlog);
            b.put_u64(self.active_debounce_keys);
        }
        b.to_vec()
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        let ver = get_u8(&mut b)?;
        if ver != ROW_VERSION && ver != ROW_VERSION_V2 {
            return Err(QueueRowError::UnknownVersion(ver));
        }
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
        let (chunk_backlog, active_debounce_keys) = if ver >= ROW_VERSION_V2 {
            (get_u64(&mut b)?, get_u64(&mut b)?)
        } else {
            (tail_seq.saturating_sub(cursor_seq), 0)
        };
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
            chunk_backlog,
            active_debounce_keys,
        })
    }
}

/// Lightweight metadata decoded from `Table::QueueDebounce` without allocating or copying
/// per-item headers or payload bytes (used by `GET /queues/{name}/debounce` listings).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebounceMeta {
    pub key: String,
    pub first_seen_ms: u64,
    pub due_ms: u64,
    pub coalesced_count: u64,
    pub last_seq: u64,
    pub encoded_bytes: u64,
    pub event_ts_ms: Option<u64>,
}

/// Pending debounced message stored in `Table::QueueDebounce` (`0x26`, Bulk, RFC 0004).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebounceRow {
    /// Leader timestamp (Unix ms) when the first message in this burst arrived.
    pub first_seen_ms: u64,
    /// Current scheduled fire deadline (Unix ms), mirrored in `Table::QueueDebounceDue`.
    pub due_ms: u64,
    /// Total messages coalesced into this pending entry (`>= 1`).
    pub coalesced_count: u64,
    /// Monotonic queue sequence assigned to the latest message that entered this key.
    pub last_seq: u64,
    /// Exact `item_encoded_bytes(&item)` counted against `QueueHeadRow::backlog_bytes`.
    pub encoded_bytes: u64,
    /// Optional producer event timestamp (Unix ms) for monotonic out-of-order protection.
    pub event_ts_ms: Option<u64>,
    /// Winning message payload, key, encoding flag, and validated headers.
    pub item: cairn_store::queue_chunk::ChunkItem,
}

impl DebounceRow {
    pub fn encode(&self) -> Result<Vec<u8>, QueueRowError> {
        let mut b = BytesMut::with_capacity(64 + self.encoded_bytes as usize);
        b.put_u8(ROW_VERSION);
        b.put_u64(self.first_seen_ms);
        b.put_u64(self.due_ms);
        b.put_u64(self.coalesced_count);
        b.put_u64(self.last_seq);
        b.put_u64(self.encoded_bytes);
        match self.event_ts_ms {
            Some(ts) => {
                b.put_u8(1);
                b.put_u64(ts);
            }
            None => b.put_u8(0),
        }
        cairn_store::queue_chunk::encode_item(&self.item, &mut b)
            .map_err(|_| QueueRowError::Corrupt("debounce item overflow"))?;
        Ok(b.to_vec())
    }

    pub fn decode(mut b: &[u8]) -> Result<Self, QueueRowError> {
        check_version(&mut b)?;
        let first_seen_ms = get_u64(&mut b)?;
        let due_ms = get_u64(&mut b)?;
        let coalesced_count = get_u64(&mut b)?;
        if coalesced_count == 0 {
            return Err(QueueRowError::Corrupt("zero coalesced_count"));
        }
        let last_seq = get_u64(&mut b)?;
        let encoded_bytes = get_u64(&mut b)?;
        let event_ts_ms = match get_u8(&mut b)? {
            0 => None,
            1 => Some(get_u64(&mut b)?),
            _ => return Err(QueueRowError::Corrupt("bad event_ts_ms flag")),
        };
        let item = cairn_store::queue_chunk::decode_item(&mut b)
            .map_err(|_| QueueRowError::Corrupt("invalid debounce item"))?;
        check_eof(b)?;
        Ok(Self {
            first_seen_ms,
            due_ms,
            coalesced_count,
            last_seq,
            encoded_bytes,
            event_ts_ms,
            item,
        })
    }

    /// Decodes only [`DebounceMeta`] (header fields + `object_key`) without allocating or
    /// copying embedded headers or payload bytes.
    pub fn decode_meta(mut b: &[u8]) -> Result<DebounceMeta, QueueRowError> {
        check_version(&mut b)?;
        let first_seen_ms = get_u64(&mut b)?;
        let due_ms = get_u64(&mut b)?;
        let coalesced_count = get_u64(&mut b)?;
        if coalesced_count == 0 {
            return Err(QueueRowError::Corrupt("zero coalesced_count"));
        }
        let last_seq = get_u64(&mut b)?;
        let encoded_bytes = get_u64(&mut b)?;
        let event_ts_ms = match get_u8(&mut b)? {
            0 => None,
            1 => Some(get_u64(&mut b)?),
            _ => return Err(QueueRowError::Corrupt("bad event_ts_ms flag")),
        };
        // Peek embedded ChunkItem prefix: enqueued_ms(u64) + flags(u8) + key_len(u16) + key.
        if b.remaining() < 8 + 1 + 2 {
            return Err(QueueRowError::Truncated);
        }
        b.advance(8 + 1);
        let key_len = b.get_u16() as usize;
        if b.remaining() < key_len {
            return Err(QueueRowError::Truncated);
        }
        let key = std::str::from_utf8(&b[..key_len])
            .map_err(|_| QueueRowError::Corrupt("invalid debounce key UTF-8"))?
            .to_string();
        Ok(DebounceMeta {
            key,
            first_seen_ms,
            due_ms,
            coalesced_count,
            last_seq,
            encoded_bytes,
            event_ts_ms,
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
            debounce_ms: 0,
            debounce_max_wait_ms: 0,
            singleton_mode: None,
        };
        row.hash = row.config_hash();
        let enc = row.encode();
        assert_eq!(enc[0], ROW_VERSION);
        assert_eq!(QueueRow::decode(&enc), Ok(row.clone()));

        let mut bad_ver = enc.clone();
        bad_ver[0] = 4;
        assert_eq!(
            QueueRow::decode(&bad_ver),
            Err(QueueRowError::UnknownVersion(4))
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
        assert_eq!(QueueRow::decode(&enc_v2), Ok(row_v2.clone()));

        let mut row_v3 = row_v2.clone();
        row_v3.debounce_ms = 5_000;
        row_v3.debounce_max_wait_ms = 20_000;
        row_v3.singleton_mode = Some(SingletonMode::Skip);
        row_v3.hash = row_v3.config_hash();
        assert_ne!(row_v3.hash, row_v2.hash);
        let enc_v3 = row_v3.encode();
        assert_eq!(enc_v3[0], ROW_VERSION_V3);
        assert_eq!(QueueRow::decode(&enc_v3), Ok(row_v3));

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
            chunk_backlog: 60,
            active_debounce_keys: 0,
        };
        let head_v1 = head.encode();
        assert_eq!(head_v1[0], ROW_VERSION);
        assert_eq!(QueueHeadRow::decode(&head_v1), Ok(head.clone()));

        let mut head_deb = head.clone();
        head_deb.active_debounce_keys = 5;
        let head_v2 = head_deb.encode();
        assert_eq!(head_v2[0], ROW_VERSION_V2);
        assert_eq!(QueueHeadRow::decode(&head_v2), Ok(head_deb.clone()));
        assert_eq!(head_deb.backlog(), 65);
        assert!(!head_deb.is_empty());

        let item = cairn_store::queue_chunk::ChunkItem {
            enqueued_ms: 10_000,
            is_json: true,
            object_key: "doc-42".into(),
            headers: vec![("x-req".into(), "abc".into())],
            payload: Bytes::from_static(br#"{"v":2}"#),
        };
        let deb = DebounceRow {
            first_seen_ms: 9_000,
            due_ms: 15_000,
            coalesced_count: 7,
            last_seq: 101,
            encoded_bytes: cairn_store::queue_chunk::item_encoded_bytes(&item),
            event_ts_ms: Some(9_950),
            item,
        };
        let deb_enc = deb.encode().unwrap();
        assert_eq!(DebounceRow::decode(&deb_enc), Ok(deb.clone()));
        assert_eq!(
            DebounceRow::decode_meta(&deb_enc),
            Ok(DebounceMeta {
                key: "doc-42".into(),
                first_seen_ms: 9_000,
                due_ms: 15_000,
                coalesced_count: 7,
                last_seq: 101,
                encoded_bytes: deb.encoded_bytes,
                event_ts_ms: Some(9_950),
            })
        );
        assert_eq!(
            DebounceRow::decode(&deb_enc[..deb_enc.len() - 1]),
            Err(QueueRowError::Corrupt("invalid debounce item"))
        );

        let kh = coalesce_key_hash("doc-42");
        assert_ne!(kh, enqueue_idempotency_hash("doc-42"));
        assert_eq!(parse_key_hash(&format_key_hash(&kh)), Some(kh));
        assert_eq!(parse_key_hash("short"), None);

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

    #[test]
    fn failure_target_codec_and_queue_row_v1_v2_roundtrip() {
        let ft = FailureTarget {
            service: "Alerts:v2".into(),
            handler: "on/Failed".into(),
            key: "k:1".into(),
        };
        let enc = format_failure_target(&ft);
        assert_eq!(parse_failure_target(&enc), Some(ft.clone()));
        assert_eq!(parse_failure_target(""), None);
        assert_eq!(parse_failure_target("bad"), None);
        assert_eq!(parse_failure_target("999:short"), None);

        let base = QueueRow {
            name: "orders".into(),
            tenant: Some("acme".into()),
            scope: Some("prod".into()),
            queue_epoch: 1,
            service: "Orders".into(),
            handler: "run".into(),
            default_key: String::new(),
            limit_key: None,
            rate_per_sec: 10,
            burst: 20,
            rate_unit: RateUnit::Invocations,
            batch_size: 1,
            batch_window_ms: 0,
            max_in_flight: 4,
            max_backlog_bytes: 0,
            paused: false,
            deleting: false,
            last_error: None,
            hash: [0; 16],
            created_ms: 100,
            updated_ms: 100,
            dead_letter_queue: None,
            on_failure: None,
            debounce_ms: 0,
            debounce_max_wait_ms: 0,
            singleton_mode: None,
        };
        let v1_bytes = base.encode();
        assert_eq!(
            v1_bytes[0], 1,
            "unset DLQ/onFailure must keep ROW_VERSION=1"
        );
        assert_eq!(QueueRow::decode(&v1_bytes), Ok(base.clone()));

        let mut v2 = base.clone();
        v2.dead_letter_queue = Some("orders-dlq".into());
        v2.on_failure = Some(ft);
        let v2_bytes = v2.encode();
        assert_eq!(v2_bytes[0], 2, "set DLQ/onFailure must use ROW_VERSION=2");
        assert_eq!(QueueRow::decode(&v2_bytes), Ok(v2.clone()));
        assert_ne!(base.config_hash(), v2.config_hash());
    }

    #[test]
    fn build_dlq_envelope_always_produces_valid_json_within_limit() {
        let inv = [0x11; 24];
        let valid_json_cases: &[&[u8]] = &[
            br#"{"orderId":"ord-42","nested":[1,true,null,-3.5e+2]}"#,
            b"[1, 2, 3]",
            b"\"hello\\n\\u0041\"",
            b"\"\\uD83D\\uDE00\"",
            b"true",
            b"false",
            b"null",
            b"-42.5",
            b"  { \"spaced\" : 0 }  ",
        ];
        for raw in valid_json_cases {
            let env = build_dlq_envelope(
                "orders",
                Some("s1"),
                &inv,
                "Orders",
                "run",
                "k1",
                "0..1",
                422,
                "bad",
                1234,
                Some(raw),
            );
            assert!(env.len() <= MAX_DLQ_ENVELOPE_BYTES);
            let parsed: serde_json::Value = serde_json::from_slice(&env).unwrap_or_else(|e| {
                panic!(
                    "invalid JSON for {:?}: {e}\n{}",
                    raw,
                    String::from_utf8_lossy(&env)
                )
            });
            assert_eq!(parsed["inputTruncated"], false);
            assert!(
                parsed.get("input").is_some(),
                "expected inline input: {parsed}"
            );
            assert!(parsed.get("inputBase64").is_none());
        }

        // Tricky non-JSON / malformed payloads that previously broke JSON splicing:
        let invalid_json_cases: &[&[u8]] = &[
            b"true story",
            b"false alarm",
            b"null pointer",
            b"123abc",
            b"-not-a-number",
            b"01",
            b"{truncated",
            b"{} trailing garbage",
            b"[1, 2,]",
            b"\"unterminated",
            b"\"bad\\escape\"",
            b"\"bad\\u123\"",
            b"\"\\uD800\"",
            b"\"\\uDC00\"",
            b"{\"x\":\"\\uD800foo\"}",
            b"\xFF\xFE\x00binary",
            b"",
        ];
        for raw in invalid_json_cases {
            let env = build_dlq_envelope(
                "orders",
                None,
                &inv,
                "Orders",
                "run",
                "",
                "0..1",
                500,
                "parse failed",
                1234,
                Some(raw),
            );
            assert!(env.len() <= MAX_DLQ_ENVELOPE_BYTES);
            let parsed: serde_json::Value = serde_json::from_slice(&env).unwrap_or_else(|e| {
                panic!(
                    "invalid JSON for {:?}: {e}\n{}",
                    raw,
                    String::from_utf8_lossy(&env)
                )
            });
            assert_eq!(parsed["inputTruncated"], false);
            assert!(
                parsed["inputBase64"].is_string(),
                "expected inputBase64: {parsed}"
            );
            assert!(parsed.get("input").is_none());
        }

        // Oversized input (> 256 KiB) and segmented input (None) must set inputTruncated: true.
        let big_input = vec![b'x'; MAX_DLQ_INPUT_BYTES + 1];
        for inp in [Some(big_input.as_slice()), None] {
            let env = build_dlq_envelope(
                "orders", None, &inv, "Orders", "run", "", "0..1", 500, "boom", 1234, inp,
            );
            assert!(env.len() <= MAX_DLQ_ENVELOPE_BYTES);
            let parsed: serde_json::Value = serde_json::from_slice(&env).unwrap();
            assert_eq!(parsed["inputTruncated"], true);
            assert!(parsed["input"].is_null());
        }

        // Pathological error message (> 512 KiB, multi-byte UTF-8) and 64 KiB of control chars
        // (which expand 6x when JSON-escaped) must stay <= MAX_DLQ_ENVELOPE_BYTES and valid JSON.
        for huge_err in ["\u{1F600}".repeat(150_000), "\x00".repeat(90_000)] {
            let env = build_dlq_envelope(
                "orders",
                None,
                &inv,
                "Orders",
                "run",
                "",
                "0..1",
                500,
                &huge_err,
                1234,
                Some(b"{}"),
            );
            assert!(env.len() <= MAX_DLQ_ENVELOPE_BYTES);
            let parsed: serde_json::Value = serde_json::from_slice(&env).unwrap();
            assert_eq!(parsed["error"]["code"], 500);
        }
    }
}
