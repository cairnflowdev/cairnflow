// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Wire v5 incremental replay cache for `REQUEST_RESPONSE` (docs/protocol-v1.md §9.3).

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use cairnflow_wire::{decode_frames, pb, FrameHeader, MessageType, HEADER_LEN};
use prost::Message as ProstMessage;
use sha2::{Digest as Sha2Digest, Sha256};

const DOMAIN: &[u8] = b"cairn-replay-v1";

pub type ReplayDigest = [u8; 32];

pub const DEFAULT_REPLAY_CACHE_MAX_BYTES: usize = 64 << 20;
pub const DEFAULT_REPLAY_CACHE_TTL: Duration = Duration::from_secs(15 * 60);

/// `h0 = SHA-256("cairn-replay-v1" || u32be(len(id)) || id)`.
pub fn root_digest(invocation_id: &[u8]) -> ReplayDigest {
    let mut h = Sha256::new();
    h.update(DOMAIN);
    h.update((invocation_id.len() as u32).to_be_bytes());
    h.update(invocation_id);
    h.finalize().into()
}

/// `h(i+1) = SHA-256(h(i) || u32be(len(frame)) || frame)` over the whole frame (header + payload).
pub fn step_digest(prev: &ReplayDigest, frame_bytes: &[u8]) -> ReplayDigest {
    let mut h = Sha256::new();
    h.update(prev);
    h.update((frame_bytes.len() as u32).to_be_bytes());
    h.update(frame_bytes);
    h.finalize().into()
}

/// Extends a hash chain `h0..=hk` with additional whole-frame byte slices.
pub fn extend_chain(mut chain: Vec<ReplayDigest>, frames: &[Bytes]) -> Vec<ReplayDigest> {
    for f in frames {
        let next = step_digest(chain.last().expect("chain starts with h0"), f);
        chain.push(next);
    }
    chain
}

#[derive(Clone, Copy, Debug)]
pub struct ReplayCacheLimits {
    pub max_bytes: usize,
    pub ttl: Duration,
}

impl Default for ReplayCacheLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_REPLAY_CACHE_MAX_BYTES,
            ttl: DEFAULT_REPLAY_CACHE_TTL,
        }
    }
}

struct CacheItem {
    frames: Vec<Bytes>,
    chain: Vec<ReplayDigest>,
    bytes: usize,
    used_at: Instant,
    seq: u64,
}

struct CacheInner {
    items: HashMap<Bytes, CacheItem>,
    order: VecDeque<(Bytes, u64)>,
    total: usize,
    next_seq: u64,
}

/// Thread-safe LRU + TTL replay cache keyed by invocation ID.
pub struct ReplayCache {
    max_bytes: usize,
    ttl: Duration,
    inner: Mutex<CacheInner>,
}

impl ReplayCache {
    pub fn new(limits: ReplayCacheLimits) -> Self {
        Self {
            max_bytes: if limits.max_bytes == 0 {
                DEFAULT_REPLAY_CACHE_MAX_BYTES
            } else {
                limits.max_bytes
            },
            ttl: if limits.ttl.is_zero() {
                DEFAULT_REPLAY_CACHE_TTL
            } else {
                limits.ttl
            },
            inner: Mutex::new(CacheInner {
                items: HashMap::new(),
                order: VecDeque::new(),
                total: 0,
                next_seq: 1,
            }),
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        self.inner.lock().unwrap().total
    }

    fn take(
        &self,
        id: &[u8],
        b: usize,
        digest: &[u8],
        now: Instant,
    ) -> Option<(Vec<Bytes>, Vec<ReplayDigest>)> {
        let mut inner = self.inner.lock().unwrap();
        let expired = inner
            .items
            .get(id)
            .is_some_and(|it| now.saturating_duration_since(it.used_at) > self.ttl);
        if expired {
            if let Some(old) = inner.items.remove(id) {
                inner.total -= old.bytes;
            }
            return None;
        }
        let it = inner.items.get_mut(id)?;
        if b == 0 || it.frames.len() < b || digest.len() != 32 || !ct_eq(&it.chain[b], digest) {
            return None;
        }
        it.used_at = now;
        let frames = it.frames[..b].to_vec();
        let chain = it.chain[..=b].to_vec();
        inner.next_seq += 1;
        let seq = inner.next_seq;
        inner.items.get_mut(id).unwrap().seq = seq;
        inner.order.push_back((Bytes::copy_from_slice(id), seq));
        compact_replay_order(&mut inner);
        Some((frames, chain))
    }

    fn held(&self, id: &[u8], n: usize, now: Instant) -> Option<(usize, ReplayDigest)> {
        let mut inner = self.inner.lock().unwrap();
        let expired = inner
            .items
            .get(id)
            .is_some_and(|it| now.saturating_duration_since(it.used_at) > self.ttl);
        if expired {
            if let Some(old) = inner.items.remove(id) {
                inner.total -= old.bytes;
            }
            return None;
        }
        let it = inner.items.get(id)?;
        let k = it.frames.len().min(n);
        if k == 0 {
            return None;
        }
        Some((k, it.chain[k]))
    }

    fn put(&self, id: Bytes, frames: Vec<Bytes>, chain: Vec<ReplayDigest>, now: Instant) -> bool {
        let item_bytes: usize =
            frames.iter().map(Bytes::len).sum::<usize>() + chain.len() * 32 + id.len();
        let mut inner = self.inner.lock().unwrap();
        if let Some(old) = inner.items.remove(&id) {
            inner.total -= old.bytes;
        }
        if item_bytes > self.max_bytes {
            return false;
        }
        inner.next_seq += 1;
        let seq = inner.next_seq;
        inner.total += item_bytes;
        inner.items.insert(
            id.clone(),
            CacheItem {
                frames,
                chain,
                bytes: item_bytes,
                used_at: now,
                seq,
            },
        );
        inner.order.push_back((id, seq));
        while inner.total > self.max_bytes {
            let Some((old_id, old_seq)) = inner.order.pop_front() else {
                break;
            };
            if inner.items.get(&old_id).is_some_and(|it| it.seq == old_seq) {
                if let Some(old) = inner.items.remove(&old_id) {
                    inner.total -= old.bytes;
                }
            }
        }
        compact_replay_order(&mut inner);
        true
    }

    pub fn delete(&self, id: &[u8]) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(old) = inner.items.remove(id) {
            inner.total -= old.bytes;
        }
        compact_replay_order(&mut inner);
    }
}

fn compact_replay_order(inner: &mut CacheInner) {
    let limit = inner.items.len().saturating_mul(2).max(64);
    if inner.order.len() > limit {
        inner
            .order
            .retain(|(id, seq)| inner.items.get(id).is_some_and(|it| it.seq == *seq));
    }
}

/// Result of rejoining an incoming `REQUEST_RESPONSE` body against an optional [`ReplayCache`].
pub struct RejoinedTurn {
    pub body: Bytes,
    pub miss: bool,
    pub held_k: usize,
    pub held_digest: Option<ReplayDigest>,
    keep: Option<KeepEntry>,
}

struct KeepEntry {
    id: Bytes,
    frames: Vec<Bytes>,
    chain: Vec<ReplayDigest>,
}

impl RejoinedTurn {
    /// Formats the `cairn-replay-held` header value (`<k>:<64-hex>`) when available on a miss.
    pub fn held_header(&self) -> Option<String> {
        if !self.miss || self.held_k == 0 {
            return None;
        }
        let d = self.held_digest?;
        let mut hex = String::with_capacity(64);
        for b in d {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        Some(format!("{}:{hex}", self.held_k))
    }
}

/// Rejoins a delta request body using `cache` (or handles `cache == None` cleanly).
pub fn rejoin(cache: Option<&ReplayCache>, body: Bytes) -> RejoinedTurn {
    let raw = match split_raw_frames(&body) {
        Ok(r) if !r.is_empty() => r,
        _ => {
            return RejoinedTurn {
                body,
                miss: false,
                held_k: 0,
                held_digest: None,
                keep: None,
            }
        }
    };
    let Ok(hdr) = FrameHeader::parse(raw[0]) else {
        return RejoinedTurn {
            body,
            miss: false,
            held_k: 0,
            held_digest: None,
            keep: None,
        };
    };
    if hdr.ty != MessageType::START {
        return RejoinedTurn {
            body,
            miss: false,
            held_k: 0,
            held_digest: None,
            keep: None,
        };
    }
    let Ok(start) = pb::StartMessage::decode(&raw[0][HEADER_LEN..]) else {
        return RejoinedTurn {
            body,
            miss: false,
            held_k: 0,
            held_digest: None,
            keep: None,
        };
    };

    let b = start.replay_from as usize;
    let n = start.known_entries as usize;
    let rest = &raw[1..];
    let Some(cache) = cache else {
        return RejoinedTurn {
            body: if b > 0 { Bytes::new() } else { body },
            miss: b > 0,
            held_k: 0,
            held_digest: None,
            keep: None,
        };
    };

    let now = Instant::now();
    if b == 0 {
        if rest.len() < n {
            return RejoinedTurn {
                body,
                miss: false,
                held_k: 0,
                held_digest: None,
                keep: None,
            };
        }
        let entries: Vec<Bytes> = rest[..n]
            .iter()
            .map(|f| Bytes::copy_from_slice(f))
            .collect();
        let mut chain = Vec::with_capacity(n + 1);
        chain.push(root_digest(&start.id));
        let chain = extend_chain(chain, &entries);
        return RejoinedTurn {
            body,
            miss: false,
            held_k: 0,
            held_digest: None,
            keep: Some(KeepEntry {
                id: start.id,
                frames: entries,
                chain,
            }),
        };
    }

    let hit = if b <= n && rest.len() >= n - b {
        cache.take(&start.id, b, &start.prefix_digest, now)
    } else {
        None
    };

    let Some((mut held, held_chain)) = hit else {
        let (held_k, held_digest) = cache
            .held(&start.id, n, now)
            .map(|(k, d)| (k, Some(d)))
            .unwrap_or((0, None));
        return RejoinedTurn {
            body: Bytes::new(),
            miss: true,
            held_k,
            held_digest,
            keep: None,
        };
    };

    let delta: Vec<Bytes> = rest[..n - b]
        .iter()
        .map(|f| Bytes::copy_from_slice(f))
        .collect();
    let held_bytes: usize = held.iter().map(Bytes::len).sum();
    let mut joined = BytesMut::with_capacity(body.len() + held_bytes);
    joined.extend_from_slice(raw[0]);
    for f in &held {
        joined.extend_from_slice(f);
    }
    joined.extend_from_slice(&body[raw[0].len()..]);

    let chain = extend_chain(held_chain, &delta);
    held.extend(delta);

    RejoinedTurn {
        body: joined.freeze(),
        miss: false,
        held_k: 0,
        held_digest: None,
        keep: Some(KeepEntry {
            id: start.id,
            frames: held,
            chain,
        }),
    }
}

/// Updates the cache after a turn finishes, returning the value for `cairn-replay-cache`
/// (`Some(n)` when held, `None` when the header should be omitted).
pub fn keep(cache: Option<&ReplayCache>, turn: RejoinedTurn, response: &[u8]) -> Option<usize> {
    let (Some(cache), Some(k)) = (cache, turn.keep) else {
        return None;
    };
    if response_ends_invocation(response) || k.frames.is_empty() {
        cache.delete(&k.id);
        return None;
    }
    let count = k.frames.len();
    if cache.put(k.id, k.frames, k.chain, Instant::now()) {
        Some(count)
    } else {
        None
    }
}

fn response_ends_invocation(out: &[u8]) -> bool {
    let Ok(frames) = decode_frames(Bytes::copy_from_slice(out)) else {
        return true;
    };
    frames
        .iter()
        .any(|f| matches!(f.ty, MessageType::END | MessageType::ERROR))
}

fn split_raw_frames(body: &[u8]) -> Result<Vec<&[u8]>, ()> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at < body.len() {
        let hdr = FrameHeader::parse(&body[at..]).map_err(|_| ())?;
        let end = at + HEADER_LEN + hdr.length as usize;
        if end > body.len() {
            return Err(());
        }
        out.push(&body[at..end]);
        at = end;
    }
    Ok(out)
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
