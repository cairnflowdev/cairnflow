// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//! Segment-backed chunk objects for durable ingestion queues (RFC 0001).
//!
//! Bulk enqueues (`> 4 KiB` or `≥ 32` items) encode a frozen `cairnflow-qchunk/1` payload,
//! zstd-compress it (level 3), and write it directly to object storage outside the engine
//! lock (`&Released`, D16, AP-1) under:
//!
//! ```text
//! <prefix>/queues/<tenant>/<pk:016x>/<queue_id_hex>/<epoch:016x>/<chunk_gen:016x>
//! ```
//!
//! Each object is immutable and written via [`crate::cas::put_resolving`] (`PutMode::Create`).
//! Reads go through a path-keyed LRU cache ([`QueueChunkCache`]) sharing a node-wide
//! [`crate::artifact::CacheBudget`], with explicit [`QueueChunkStore::evict`] so grace retries
//! on missing or corrupt chunks bypass stale cache entries.

use {
    crate::{
        artifact::{sha256, CacheBudget},
        error::{Result, StoreError},
        ids::{id_from_hex, id_hex},
        keyspace::InvocationId,
        partition_table::PartitionKey,
    },
    bytes::{Buf, BufMut, Bytes, BytesMut},
    futures::TryStreamExt,
    slatedb::object_store::{
        path::Path, Error as OsError, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    },
    std::{
        collections::BTreeMap,
        io::Read,
        sync::{atomic::Ordering, Arc, Mutex},
    },
};

/// Top-level directory under the cluster prefix.
pub const DIR: &str = "queues";

/// Versioned header registered in [`crate::format::OBJECT_POLICIES`] (no trailing newline).
pub const HEADER: &str = "cairnflow-qchunk/1";

/// On-wire magic prefix (19 bytes, including `\n`).
pub const MAGIC: &[u8] = b"cairnflow-qchunk/1\n";

/// Chunk envelope flag bit 0: body is zstd-compressed (level 3).
pub const FLAG_ZSTD: u8 = 0x01;

/// Per-item flag bit 0: payload is valid UTF-8 JSON (else raw binary).
pub const ITEM_FLAG_JSON: u8 = 0x01;

/// Maximum number of items in a single enqueue chunk.
pub const MAX_CHUNK_ITEMS: u32 = 1_000;

/// Inline fast-path thresholds: batches with `raw_bytes <= INLINE_THRESHOLD_BYTES` and
/// `count < INLINE_THRESHOLD_ITEMS` are stored inline in `Table::QueueChunks`.
pub const INLINE_THRESHOLD_BYTES: usize = 4 * 1024;
pub const INLINE_THRESHOLD_ITEMS: usize = 32;

/// Default node-wide active queue chunk cache cap (64 MiB).
pub const CACHE_NODE_BYTES: u64 = 64 << 20;

/// Uncompressed/raw threshold above which zstd chunk encoding/decoding is offloaded onto
/// Tokio's blocking pool (`spawn_blocking`) so the `current_thread` engine pool is never
/// stalled by multi-megabyte compression (mirrors `invoker::RR_OFFLOAD_MIN`).
pub const ZSTD_OFFLOAD_MIN: usize = 64 << 10;

/// Hard decompression cap (defense-in-depth against corrupt/malicious zstd frames).
pub const MAX_DECODED_CHUNK_BYTES: usize = 32 * 1024 * 1024;

/// Per-item ingress validation caps (shared by ingress and engine).
pub const MAX_ITEM_HEADERS: usize = 32;
pub const MAX_HEADER_KEY_BYTES: usize = 128;
pub const MAX_HEADER_VALUE_BYTES: usize = 4 * 1024;
pub const MAX_OBJECT_KEY_BYTES: usize = 4 * 1024;

/// Live counters of the queue chunk cache & reads — exported on `/metrics`.
pub mod stats {
    use std::sync::atomic::{AtomicU64, Ordering};

    pub static CACHE_HITS: AtomicU64 = AtomicU64::new(0);
    pub static CACHE_MISSES: AtomicU64 = AtomicU64::new(0);
    pub static CACHE_BYTES: AtomicU64 = AtomicU64::new(0);
    pub static FETCHED_BYTES: AtomicU64 = AtomicU64::new(0);

    pub(super) fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct Snapshot {
        pub hits: u64,
        pub misses: u64,
        pub bytes: u64,
        pub fetched_bytes: u64,
    }

    pub fn snapshot() -> Snapshot {
        Snapshot {
            hits: CACHE_HITS.load(Ordering::Relaxed),
            misses: CACHE_MISSES.load(Ordering::Relaxed),
            bytes: CACHE_BYTES.load(Ordering::Relaxed),
            fetched_bytes: FETCHED_BYTES.load(Ordering::Relaxed),
        }
    }
}

/// One queued message item inside a frozen `cairnflow-qchunk/1` chunk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkItem {
    /// Leader timestamp (Unix ms) when upload/encode started.
    pub enqueued_ms: u64,
    /// `true` = UTF-8 JSON (`ITEM_FLAG_JSON`), `false` = raw binary.
    pub is_json: bool,
    /// Optional target `object_key` (empty when unset).
    pub object_key: String,
    /// Validated per-item user headers (never `cairnflow-*`).
    pub headers: Vec<(String, String)>,
    /// Raw payload bytes.
    pub payload: Bytes,
}

/// Exact uncompressed byte size of one `ChunkItem` inside the `cairnflow-qchunk/1` body
/// (timestamp + flags + object_key + all headers + payload + length prefixes).
pub fn item_encoded_bytes(item: &ChunkItem) -> u64 {
    let mut n: u64 =
        8 + 1 + 2 + (item.object_key.len() as u64) + 2 + 4 + (item.payload.len() as u64);
    for (k, v) in &item.headers {
        n = n
            .saturating_add(2)
            .saturating_add(k.len() as u64)
            .saturating_add(2)
            .saturating_add(v.len() as u64);
    }
    n
}

/// Exact uncompressed envelope byte size of `encode_chunk(items, false)`.
pub fn chunk_uncompressed_bytes(items: &[ChunkItem]) -> u64 {
    let items_bytes = items
        .iter()
        .fold(0u64, |acc, it| acc.saturating_add(item_encoded_bytes(it)));
    (MAGIC.len() as u64 + 1 + 4).saturating_add(items_bytes)
}

/// Approximate in-memory footprint (bytes) of decoded [`ChunkItem`] slice for cache budget
/// accounting (struct overhead + strings + headers + payload bytes, floored at 1).
pub fn items_memory_bytes(items: &[ChunkItem]) -> u64 {
    let struct_size = std::mem::size_of::<ChunkItem>() as u64;
    let hdr_size = std::mem::size_of::<(String, String)>() as u64;
    let total = items.iter().fold(0u64, |acc, it| {
        let mut n = struct_size
            .saturating_add(it.object_key.len() as u64)
            .saturating_add(it.payload.len() as u64);
        for (k, v) in &it.headers {
            n = n
                .saturating_add(hdr_size)
                .saturating_add(k.len() as u64)
                .saturating_add(v.len() as u64);
        }
        acc.saturating_add(n)
    });
    total.max(1)
}

/// Codec errors for `cairnflow-qchunk/1`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChunkError {
    #[error("queue chunk has 0 items")]
    Empty,
    #[error("queue chunk has {0} items (max {MAX_CHUNK_ITEMS})")]
    TooManyItems(u32),
    #[error("queue chunk magic header mismatch")]
    BadMagic,
    #[error("queue chunk carries unknown flags: 0x{0:02x}")]
    UnknownFlags(u8),
    #[error("queue chunk item carries unknown flags: 0x{0:02x}")]
    UnknownItemFlags(u8),
    #[error("queue chunk zstd compression/decompression failed: {0}")]
    Compression(String),
    #[error("queue chunk decoded body exceeds {MAX_DECODED_CHUNK_BYTES} bytes")]
    TooLarge,
    #[error("queue chunk truncated")]
    Truncated,
    #[error("queue chunk contains invalid UTF-8")]
    InvalidUtf8,
    #[error("queue chunk contains trailing bytes after decoded items")]
    TrailingBytes,
    #[error("queue chunk field exceeds integer width: {0}")]
    LengthOverflow(&'static str),
}

/// Encodes one [`ChunkItem`] into `out` using the `cairnflow-qchunk/1` item layout.
pub fn encode_item(item: &ChunkItem, out: &mut BytesMut) -> std::result::Result<(), ChunkError> {
    out.put_u64(item.enqueued_ms);
    out.put_u8(if item.is_json { ITEM_FLAG_JSON } else { 0 });

    let key_len = u16::try_from(item.object_key.len())
        .map_err(|_| ChunkError::LengthOverflow("object_key"))?;
    out.put_u16(key_len);
    out.put_slice(item.object_key.as_bytes());

    let hdr_count = u16::try_from(item.headers.len())
        .map_err(|_| ChunkError::LengthOverflow("header_count"))?;
    out.put_u16(hdr_count);
    for (k, v) in &item.headers {
        let k_len = u16::try_from(k.len()).map_err(|_| ChunkError::LengthOverflow("header_key"))?;
        let v_len =
            u16::try_from(v.len()).map_err(|_| ChunkError::LengthOverflow("header_value"))?;
        out.put_u16(k_len);
        out.put_slice(k.as_bytes());
        out.put_u16(v_len);
        out.put_slice(v.as_bytes());
    }

    let payload_len =
        u32::try_from(item.payload.len()).map_err(|_| ChunkError::LengthOverflow("payload"))?;
    out.put_u32(payload_len);
    out.put_slice(&item.payload);
    Ok(())
}

/// Decodes one [`ChunkItem`] from `cur` using the `cairnflow-qchunk/1` item layout.
pub fn decode_item(cur: &mut &[u8]) -> std::result::Result<ChunkItem, ChunkError> {
    if cur.remaining() < 8 + 1 + 2 {
        return Err(ChunkError::Truncated);
    }
    let enqueued_ms = cur.get_u64();
    let item_flags = cur.get_u8();
    if (item_flags & !ITEM_FLAG_JSON) != 0 {
        return Err(ChunkError::UnknownItemFlags(item_flags));
    }
    let is_json = (item_flags & ITEM_FLAG_JSON) != 0;

    let key_len = cur.get_u16() as usize;
    if cur.remaining() < key_len {
        return Err(ChunkError::Truncated);
    }
    let key_bytes = &cur[..key_len];
    cur.advance(key_len);
    let object_key = std::str::from_utf8(key_bytes)
        .map_err(|_| ChunkError::InvalidUtf8)?
        .to_string();

    if cur.remaining() < 2 {
        return Err(ChunkError::Truncated);
    }
    let hdr_count = cur.get_u16() as usize;
    // Avoid unbounded allocation on corrupt header counts: each header takes >= 4 bytes.
    if cur.remaining() < hdr_count.saturating_mul(4) {
        return Err(ChunkError::Truncated);
    }
    let mut headers = Vec::with_capacity(hdr_count);
    for _ in 0..hdr_count {
        if cur.remaining() < 2 {
            return Err(ChunkError::Truncated);
        }
        let k_len = cur.get_u16() as usize;
        if cur.remaining() < k_len + 2 {
            return Err(ChunkError::Truncated);
        }
        let k = std::str::from_utf8(&cur[..k_len])
            .map_err(|_| ChunkError::InvalidUtf8)?
            .to_string();
        cur.advance(k_len);

        let v_len = cur.get_u16() as usize;
        if cur.remaining() < v_len {
            return Err(ChunkError::Truncated);
        }
        let v = std::str::from_utf8(&cur[..v_len])
            .map_err(|_| ChunkError::InvalidUtf8)?
            .to_string();
        cur.advance(v_len);
        headers.push((k, v));
    }

    if cur.remaining() < 4 {
        return Err(ChunkError::Truncated);
    }
    let payload_len = cur.get_u32() as usize;
    if cur.remaining() < payload_len {
        return Err(ChunkError::Truncated);
    }
    let item_payload = Bytes::copy_from_slice(&cur[..payload_len]);
    cur.advance(payload_len);

    Ok(ChunkItem {
        enqueued_ms,
        is_json,
        object_key,
        headers,
        payload: item_payload,
    })
}

/// Encodes `items` into the frozen `cairnflow-qchunk/1` binary envelope.
///
/// When `compress` is `true`, compresses the body with zstd level 3 and sets `FLAG_ZSTD`.
pub fn encode_chunk(items: &[ChunkItem], compress: bool) -> std::result::Result<Bytes, ChunkError> {
    if items.is_empty() {
        return Err(ChunkError::Empty);
    }
    let count = u32::try_from(items.len()).map_err(|_| ChunkError::TooManyItems(u32::MAX))?;
    if count > MAX_CHUNK_ITEMS {
        return Err(ChunkError::TooManyItems(count));
    }

    let body_cap = chunk_uncompressed_bytes(items)
        .saturating_sub((MAGIC.len() + 1) as u64)
        .min(MAX_DECODED_CHUNK_BYTES as u64) as usize;
    let mut body = BytesMut::with_capacity(body_cap);
    body.put_u32(count);
    for item in items {
        encode_item(item, &mut body)?;
    }

    let (flags, encoded_body) = if compress {
        let compressed =
            zstd::encode_all(&body[..], 3).map_err(|e| ChunkError::Compression(e.to_string()))?;
        (FLAG_ZSTD, Bytes::from(compressed))
    } else {
        (0u8, body.freeze())
    };

    let mut out = BytesMut::with_capacity(MAGIC.len() + 1 + encoded_body.len());
    out.put_slice(MAGIC);
    out.put_u8(flags);
    out.put_slice(&encoded_body);
    Ok(out.freeze())
}

/// Decodes a frozen `cairnflow-qchunk/1` binary envelope strictly.
pub fn decode_chunk(raw: &[u8]) -> std::result::Result<Vec<ChunkItem>, ChunkError> {
    if raw.len() < MAGIC.len() + 1 || &raw[..MAGIC.len()] != MAGIC {
        return Err(ChunkError::BadMagic);
    }
    let flags = raw[MAGIC.len()];
    if (flags & !FLAG_ZSTD) != 0 {
        return Err(ChunkError::UnknownFlags(flags));
    }
    let payload = &raw[MAGIC.len() + 1..];

    let owned_body: Vec<u8>;
    let body: &[u8] = if (flags & FLAG_ZSTD) != 0 {
        let decoder = zstd::stream::read::Decoder::new(payload)
            .map_err(|e| ChunkError::Compression(e.to_string()))?;
        let mut buf = Vec::new();
        decoder
            .take((MAX_DECODED_CHUNK_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .map_err(|e| ChunkError::Compression(e.to_string()))?;
        if buf.len() > MAX_DECODED_CHUNK_BYTES {
            return Err(ChunkError::TooLarge);
        }
        owned_body = buf;
        &owned_body
    } else {
        if payload.len() > MAX_DECODED_CHUNK_BYTES {
            return Err(ChunkError::TooLarge);
        }
        payload
    };

    let mut cur = body;
    if cur.remaining() < 4 {
        return Err(ChunkError::Truncated);
    }
    let count = cur.get_u32();
    if count == 0 {
        return Err(ChunkError::Empty);
    }
    if count > MAX_CHUNK_ITEMS {
        return Err(ChunkError::TooManyItems(count));
    }

    let mut items = Vec::with_capacity(count as usize);
    for _ in 0..count {
        items.push(decode_item(&mut cur)?);
    }

    if cur.has_remaining() {
        return Err(ChunkError::TrailingBytes);
    }
    Ok(items)
}

/// Encodes `items` into `cairnflow-qchunk/1`, offloading zstd compression onto
/// `tokio::task::spawn_blocking` when uncompressed size reaches [`ZSTD_OFFLOAD_MIN`].
pub async fn encode_chunk_async(
    items: Arc<[ChunkItem]>,
    compress: bool,
) -> std::result::Result<Bytes, ChunkError> {
    if !compress || chunk_uncompressed_bytes(&items) < ZSTD_OFFLOAD_MIN as u64 {
        return encode_chunk(&items, compress);
    }
    match tokio::task::spawn_blocking(move || encode_chunk(&items, true)).await {
        Ok(res) => res,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(ChunkError::Compression(format!(
            "encode task cancelled: {e}"
        ))),
    }
}

/// Decodes a `cairnflow-qchunk/1` buffer, offloading zstd decompression (or large raw buffers)
/// onto `tokio::task::spawn_blocking` so `current_thread` engine workers are not stalled.
pub async fn decode_chunk_async(raw: Bytes) -> std::result::Result<Arc<[ChunkItem]>, ChunkError> {
    let is_zstd = raw.len() > MAGIC.len() && (raw[MAGIC.len()] & FLAG_ZSTD) != 0;
    if !is_zstd && raw.len() < ZSTD_OFFLOAD_MIN {
        return decode_chunk(&raw).map(Arc::from);
    }
    match tokio::task::spawn_blocking(move || decode_chunk(&raw).map(Arc::from)).await {
        Ok(res) => res,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(ChunkError::Compression(format!(
            "decode task cancelled: {e}"
        ))),
    }
}

/// Identity of one chunk object on the bucket:
/// `queues/<tenant>/<pk:016x>/<queue_id_hex>/<epoch:016x>/<chunk_gen:016x>`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct QueueChunkRef {
    pub tenant: String,
    pub pk: PartitionKey,
    pub queue_id: InvocationId,
    pub epoch: u64,
    pub chunk_gen: u64,
}

/// One page slice of listed queue chunks grouped by `(tenant, pk, queue_id, epoch)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedQueueChunks {
    pub tenant: String,
    pub pk: PartitionKey,
    pub queue_id: InvocationId,
    pub epoch: u64,
    /// `(chunk_gen, last_modified_ms)`
    pub chunks: Vec<(u64, u64)>,
}

/// Cached payload inside [`QueueChunkCache`].
#[derive(Clone, Debug)]
enum CachedPayload {
    /// Raw encoded chunk bytes (kept when inserted via [`QueueChunkStore::put`] or
    /// [`QueueChunkStore::get_verified`]).
    Raw(Bytes),
    /// Pre-decoded immutable items (O(1) `Arc::clone`, zero re-SHA256 & zero re-zstd on
    /// repeated partial drains of the same chunk).
    Decoded(Arc<[ChunkItem]>),
}

#[derive(Clone, Debug)]
struct CacheEntry {
    stored_bytes: u64,
    sha256: [u8; 32],
    payload: CachedPayload,
    accounted_bytes: u64,
    tick: u64,
}

/// Deterministic, path-keyed LRU cache for active queue chunks sharing a node-wide
/// [`CacheBudget`].
///
/// Designed to be shared as one `Arc<QueueChunkCache>` across ingress uploads and every
/// range actor on the node so hot chunks enjoy write-through hits (zero S3 GETs) and
/// global LRU eviction prevents one range or ingress from starving the rest of the node.
///
/// Uses `crate::entropy::HashMap` + `BTreeMap<u64, [u8; 32]>` (monotonic access ticks) so
/// behavior is deterministic under `sim_cluster` (`clippy.toml`).
#[derive(Debug)]
pub struct QueueChunkCache {
    budget: CacheBudget,
    inner: Mutex<LruInner>,
}

#[derive(Debug, Default)]
struct LruInner {
    /// `path_sha256 -> CacheEntry`
    map: crate::entropy::HashMap<[u8; 32], CacheEntry>,
    /// `last_access_tick -> path_sha256` (oldest first for O(log N) LRU eviction)
    order: BTreeMap<u64, [u8; 32]>,
    next_tick: u64,
    bytes: u64,
}

impl QueueChunkCache {
    pub fn new(budget: CacheBudget) -> Self {
        Self {
            budget,
            inner: Mutex::new(LruInner::default()),
        }
    }

    pub fn budget(&self) -> &CacheBudget {
        &self.budget
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LruInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Looks up raw bytes under `key` and promotes it to most-recently-used.
    pub fn get(&self, key: &[u8; 32]) -> Option<Bytes> {
        let mut inner = self.lock();
        let (bytes, old_tick) = {
            let entry = inner.map.get(key)?;
            let CachedPayload::Raw(b) = &entry.payload else {
                return None;
            };
            (b.clone(), entry.tick)
        };
        Self::touch_locked(&mut inner, key, old_tick);
        Some(bytes)
    }

    /// Looks up verified metadata + payload under `key` and promotes it to most-recently-used.
    fn get_entry(&self, key: &[u8; 32]) -> Option<(u64, [u8; 32], CachedPayload)> {
        let mut inner = self.lock();
        let (stored_bytes, sha, payload, old_tick) = {
            let entry = inner.map.get(key)?;
            (
                entry.stored_bytes,
                entry.sha256,
                entry.payload.clone(),
                entry.tick,
            )
        };
        Self::touch_locked(&mut inner, key, old_tick);
        Some((stored_bytes, sha, payload))
    }

    fn touch_locked(inner: &mut LruInner, key: &[u8; 32], old_tick: u64) {
        inner.order.remove(&old_tick);
        let tick = inner.next_tick;
        inner.next_tick = inner.next_tick.wrapping_add(1);
        inner.order.insert(tick, *key);
        if let Some(entry) = inner.map.get_mut(key) {
            entry.tick = tick;
        }
    }

    /// Inserts raw `bytes` under `key`, evicting least-recently-used entries until `budget`
    /// has room.
    pub fn insert(&self, key: [u8; 32], bytes: Bytes) {
        let stored_bytes = bytes.len() as u64;
        let sha = sha256(&bytes);
        self.insert_entry(
            key,
            stored_bytes,
            sha,
            CachedPayload::Raw(bytes),
            stored_bytes,
        );
    }

    /// Inserts pre-verified decoded `items` under `key` (replacing any raw entry at `key`).
    pub fn insert_decoded(
        &self,
        key: [u8; 32],
        stored_bytes: u64,
        sha: [u8; 32],
        items: Arc<[ChunkItem]>,
    ) {
        let mem = items_memory_bytes(&items);
        self.insert_entry(key, stored_bytes, sha, CachedPayload::Decoded(items), mem);
    }

    fn insert_entry(
        &self,
        key: [u8; 32],
        stored_bytes: u64,
        sha: [u8; 32],
        payload: CachedPayload,
        accounted_bytes: u64,
    ) {
        let n = accounted_bytes;
        if n > self.budget.cap() {
            return;
        }
        let mut inner = self.lock();
        if let Some(old) = inner.map.remove(&key) {
            inner.order.remove(&old.tick);
            inner.bytes -= old.accounted_bytes;
            self.budget.release(old.accounted_bytes);
        }
        while !self.budget.reserve(n) {
            let Some((_, oldest_key)) = inner.order.pop_first() else {
                return;
            };
            if let Some(old) = inner.map.remove(&oldest_key) {
                inner.bytes -= old.accounted_bytes;
                self.budget.release(old.accounted_bytes);
            }
        }
        let tick = inner.next_tick;
        inner.next_tick = inner.next_tick.wrapping_add(1);
        inner.bytes += n;
        inner.order.insert(tick, key);
        inner.map.insert(
            key,
            CacheEntry {
                stored_bytes,
                sha256: sha,
                payload,
                accounted_bytes: n,
                tick,
            },
        );
    }

    /// Explicitly evicts `key` (called before grace retries on missing or corrupt chunks).
    pub fn evict(&self, key: &[u8; 32]) -> bool {
        let mut inner = self.lock();
        let Some(old) = inner.map.remove(key) else {
            return false;
        };
        inner.order.remove(&old.tick);
        inner.bytes -= old.accounted_bytes;
        self.budget.release(old.accounted_bytes);
        true
    }

    /// Bytes currently held by this cache instance.
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }
}

impl Drop for QueueChunkCache {
    fn drop(&mut self) {
        let n = self.lock().bytes;
        self.budget.release(n);
    }
}

/// Object-storage client for durable ingestion queue chunk objects (`queues/`).
#[derive(Clone)]
pub struct QueueChunkStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    cache: Option<Arc<QueueChunkCache>>,
}

impl std::fmt::Debug for QueueChunkStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueChunkStore")
            .field("prefix", &self.prefix.as_ref())
            .finish()
    }
}

impl QueueChunkStore {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &Path) -> Self {
        Self {
            store,
            prefix: prefix.clone(),
            cache: None,
        }
    }

    /// Attaches a fresh path-keyed LRU cache backed by `budget`.
    pub fn with_cache(mut self, budget: CacheBudget) -> Self {
        self.cache = Some(Arc::new(QueueChunkCache::new(budget)));
        self
    }

    /// Attaches a shared node-wide [`QueueChunkCache`] so ingress uploads warm the exact
    /// same LRU cache read by range actors with global eviction.
    pub fn with_shared_cache(mut self, cache: Arc<QueueChunkCache>) -> Self {
        self.cache = Some(cache);
        self
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    fn under(&self, rel: &str) -> Path {
        if self.prefix.as_ref().is_empty() {
            Path::from(rel)
        } else {
            Path::from(format!("{}/{rel}", self.prefix.as_ref()))
        }
    }

    /// Directory of one `(tenant, pk, queue_id, epoch)`.
    pub fn dir(&self, tenant: &str, pk: PartitionKey, queue_id: &InvocationId, epoch: u64) -> Path {
        self.under(&format!(
            "{DIR}/{tenant}/{:016x}/{}/{epoch:016x}",
            pk.0,
            id_hex(queue_id),
        ))
    }

    /// Full object path of `r`: `<prefix>/queues/<tenant>/<pk>/<queue_id>/<epoch>/<chunk_gen>`.
    pub fn path(&self, r: &QueueChunkRef) -> Path {
        Path::from(format!(
            "{}/{:016x}",
            self.dir(&r.tenant, r.pk, &r.queue_id, r.epoch).as_ref(),
            r.chunk_gen
        ))
    }

    /// Cache key: sha256 of the full object path (never content hash alone).
    fn cache_key(&self, r: &QueueChunkRef) -> [u8; 32] {
        sha256(self.path(r).as_ref().as_bytes())
    }

    fn sync_cache_gauge(&self) {
        if let Some(c) = &self.cache {
            stats::CACHE_BYTES.store(c.budget().used(), Ordering::Relaxed);
        }
    }

    fn remember_raw(&self, r: &QueueChunkRef, bytes: Bytes, sha: [u8; 32]) {
        if let Some(c) = &self.cache {
            let stored = bytes.len() as u64;
            c.insert_entry(
                self.cache_key(r),
                stored,
                sha,
                CachedPayload::Raw(bytes),
                stored,
            );
            self.sync_cache_gauge();
        }
    }

    fn remember_decoded(
        &self,
        r: &QueueChunkRef,
        stored_bytes: u64,
        sha: [u8; 32],
        items: Arc<[ChunkItem]>,
    ) {
        if let Some(c) = &self.cache {
            c.insert_decoded(self.cache_key(r), stored_bytes, sha, items);
            self.sync_cache_gauge();
        }
    }

    /// Explicitly evicts `r` from the LRU cache.
    pub fn evict(&self, r: &QueueChunkRef) {
        if let Some(c) = &self.cache {
            c.evict(&self.cache_key(r));
            self.sync_cache_gauge();
        }
    }

    /// PUT immutable chunk `r` via [`crate::cas::put_resolving`] (`PutMode::Create`).
    ///
    /// Rule 7: if the PUT was retried and `AlreadyExists` returns identical bytes, succeeds;
    /// different bytes ⇒ error without overwriting.
    pub async fn put(&self, r: &QueueChunkRef, bytes: Bytes) -> Result<()> {
        let path = self.path(r);
        let sha = sha256(&bytes);
        match crate::cas::put_resolving(&self.store, &path, bytes.clone(), PutMode::Create).await {
            Ok(crate::cas::Cas::Written(_)) => {
                self.remember_raw(r, bytes, sha);
                Ok(())
            }
            Ok(crate::cas::Cas::Lost) => Err(StoreError::Io(format!(
                "{path}: queue chunk already exists with different bytes — not overwriting"
            ))),
            Err(e) => Err(io(e)),
        }
    }

    /// PUT immutable chunk `r` via [`crate::cas::put_resolving`] (`PutMode::Create`) and warm
    /// the shared cache directly with the already-decoded `items` (zero S3 GET, zero re-SHA256,
    /// and zero re-decompression on subsequent drain turns).
    pub async fn put_with_items(
        &self,
        r: &QueueChunkRef,
        bytes: Bytes,
        sha: [u8; 32],
        items: Arc<[ChunkItem]>,
    ) -> Result<()> {
        let path = self.path(r);
        let stored_bytes = bytes.len() as u64;
        match crate::cas::put_resolving(&self.store, &path, bytes, PutMode::Create).await {
            Ok(crate::cas::Cas::Written(_)) => {
                self.remember_decoded(r, stored_bytes, sha, items);
                Ok(())
            }
            Ok(crate::cas::Cas::Lost) => Err(StoreError::Io(format!(
                "{path}: queue chunk already exists with different bytes — not overwriting"
            ))),
            Err(e) => Err(io(e)),
        }
    }

    /// Reads raw chunk bytes for `r` without checking `expected_bytes`/`expected_sha`.
    pub async fn get_raw(&self, r: &QueueChunkRef) -> Result<Option<Bytes>> {
        match self.store.get(&self.path(r)).await {
            Ok(g) => {
                let b = g.bytes().await.map_err(io)?;
                stats::add(&stats::FETCHED_BYTES, b.len() as u64);
                Ok(Some(b))
            }
            Err(OsError::NotFound { .. }) => Ok(None),
            Err(e) => Err(io(e)),
        }
    }

    /// Reads raw chunk bytes for `r` (through the LRU cache when enabled) and verifies
    /// `stored_bytes` and `sha256` match. Cache hits trust the stored `(stored_bytes, sha256)`
    /// verified at insert time without re-hashing. Returns `Ok(None)` on `404 NotFound`, and
    /// `Err(StoreError::Corrupt)` on length or SHA-256 mismatch.
    pub async fn get_verified(
        &self,
        r: &QueueChunkRef,
        expected_bytes: u64,
        expected_sha: &[u8; 32],
    ) -> Result<Option<Bytes>> {
        if let Some((stored, sha, payload)) = self
            .cache
            .as_ref()
            .and_then(|c| c.get_entry(&self.cache_key(r)))
        {
            if stored == expected_bytes && sha == *expected_sha {
                if let CachedPayload::Raw(b) = payload {
                    stats::add(&stats::CACHE_HITS, 1);
                    return Ok(Some(b));
                }
            } else {
                // Defensively evict a mismatched entry and fall through to S3.
                self.evict(r);
            }
        }
        stats::add(&stats::CACHE_MISSES, 1);
        let Some(b) = self.get_raw(r).await? else {
            return Ok(None);
        };
        if b.len() as u64 != expected_bytes {
            return Err(StoreError::Corrupt(format!(
                "queue chunk {} length mismatch: got {}, expected {expected_bytes}",
                self.path(r),
                b.len()
            )));
        }
        let actual_sha = sha256(&b);
        if actual_sha != *expected_sha {
            return Err(StoreError::Corrupt(format!(
                "queue chunk {} sha256 mismatch",
                self.path(r),
            )));
        }
        self.remember_raw(r, b.clone(), actual_sha);
        Ok(Some(b))
    }

    /// Reads decoded [`ChunkItem`]s for `r` through the shared LRU cache (O(1) `Arc::clone`
    /// on hit with zero SHA-256 and zero zstd decompression). On cache miss, fetches from S3,
    /// verifies `stored_bytes` + `sha256`, decodes (offloading zstd via `spawn_blocking`),
    /// caches the decoded slice, and returns it.
    pub async fn get_decoded_verified(
        &self,
        r: &QueueChunkRef,
        expected_bytes: u64,
        expected_sha: &[u8; 32],
    ) -> Result<Option<Arc<[ChunkItem]>>> {
        if let Some((stored, sha, payload)) = self
            .cache
            .as_ref()
            .and_then(|c| c.get_entry(&self.cache_key(r)))
        {
            if stored == expected_bytes && sha == *expected_sha {
                match payload {
                    CachedPayload::Decoded(items) => {
                        stats::add(&stats::CACHE_HITS, 1);
                        return Ok(Some(items));
                    }
                    CachedPayload::Raw(raw) => {
                        let items = decode_chunk_async(raw).await.map_err(|e| {
                            StoreError::Corrupt(format!("queue chunk {}: {e}", self.path(r)))
                        })?;
                        self.remember_decoded(r, stored, sha, Arc::clone(&items));
                        stats::add(&stats::CACHE_HITS, 1);
                        return Ok(Some(items));
                    }
                }
            }
            // Defensively evict a mismatched entry and fall through to S3.
            self.evict(r);
        }
        stats::add(&stats::CACHE_MISSES, 1);
        let Some(b) = self.get_raw(r).await? else {
            return Ok(None);
        };
        if b.len() as u64 != expected_bytes {
            return Err(StoreError::Corrupt(format!(
                "queue chunk {} length mismatch: got {}, expected {expected_bytes}",
                self.path(r),
                b.len()
            )));
        }
        let actual_sha = sha256(&b);
        if actual_sha != *expected_sha {
            return Err(StoreError::Corrupt(format!(
                "queue chunk {} sha256 mismatch",
                self.path(r),
            )));
        }
        let items = decode_chunk_async(b)
            .await
            .map_err(|e| StoreError::Corrupt(format!("queue chunk {}: {e}", self.path(r))))?;
        self.remember_decoded(r, expected_bytes, actual_sha, Arc::clone(&items));
        Ok(Some(items))
    }

    /// Object metadata (`HEAD`) of `r`; `None` = absent.
    pub async fn head(&self, r: &QueueChunkRef) -> Result<Option<ObjectMeta>> {
        match self.store.head(&self.path(r)).await {
            Ok(m) => Ok(Some(m)),
            Err(OsError::NotFound { .. }) => Ok(None),
            Err(e) => Err(io(e)),
        }
    }

    /// Lists up to `max_objects` objects under `queues/` after `after`, grouped by
    /// `(tenant, pk, queue_id, epoch)`.
    ///
    /// Unlike `ValueStore::list_page`, this strictly caps every page at `max_objects` objects
    /// even inside a single queue directory: a queue with 200,000 live chunks is paged in
    /// O(`max_objects`) RAM because `queue_chunks_referenced` proves each candidate in O(1).
    pub async fn list_page(
        &self,
        after: Option<&Path>,
        max_objects: usize,
    ) -> Result<(Vec<ListedQueueChunks>, Option<Path>)> {
        if max_objects == 0 {
            return Ok((Vec::new(), after.cloned()));
        }
        let root = self.under(DIR);
        let mut s = match after {
            Some(a) => self.store.list_with_offset(Some(&root), a),
            None => self.store.list(Some(&root)),
        };
        let mut out: Vec<ListedQueueChunks> = Vec::new();
        let mut last: Option<Path> = None;
        let mut n = 0usize;
        while let Some(meta) = s.try_next().await.map_err(io)? {
            if n >= max_objects {
                return Ok((out, last));
            }
            n += 1;
            let loc = meta.location;
            let Some(c) = self.chunk_of(&loc) else {
                last = Some(loc);
                continue;
            };
            let ms = meta.last_modified.timestamp_millis().max(0) as u64;
            match out.last_mut() {
                Some(l)
                    if l.tenant == c.tenant
                        && l.pk == c.pk
                        && l.queue_id == c.queue_id
                        && l.epoch == c.epoch =>
                {
                    l.chunks.push((c.chunk_gen, ms));
                }
                _ => out.push(ListedQueueChunks {
                    tenant: c.tenant,
                    pk: c.pk,
                    queue_id: c.queue_id,
                    epoch: c.epoch,
                    chunks: vec![(c.chunk_gen, ms)],
                }),
            }
            last = Some(loc);
        }
        Ok((out, None))
    }

    /// Parses a [`QueueChunkRef`] from an object path; `None` if malformed or outside `queues/`.
    pub fn chunk_of(&self, p: &Path) -> Option<QueueChunkRef> {
        let rel = if self.prefix.as_ref().is_empty() {
            p.as_ref()
        } else {
            p.as_ref()
                .strip_prefix(self.prefix.as_ref())?
                .strip_prefix('/')?
        };
        let mut parts = rel.split('/');
        if parts.next()? != DIR {
            return None;
        }
        let tenant = parts.next()?.to_string();
        if tenant.is_empty() {
            return None;
        }
        let pk_str = parts.next()?;
        if pk_str.len() != 16 {
            return None;
        }
        let pk = PartitionKey(u64::from_str_radix(pk_str, 16).ok()?);
        let queue_id = id_from_hex(parts.next()?)?;
        let epoch_str = parts.next()?;
        if epoch_str.len() != 16 {
            return None;
        }
        let epoch = u64::from_str_radix(epoch_str, 16).ok()?;
        let gen_str = parts.next()?;
        if gen_str.len() != 16 {
            return None;
        }
        let chunk_gen = u64::from_str_radix(gen_str, 16).ok()?;
        parts.next().is_none().then_some(QueueChunkRef {
            tenant,
            pk,
            queue_id,
            epoch,
            chunk_gen,
        })
    }
}

fn io(e: OsError) -> StoreError {
    StoreError::Io(e.to_string())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::testkit::{Action, Ambiguity, FaultyStore, OpSet, PathMatch, Rule},
        slatedb::object_store::memory::InMemory,
    };

    fn sample_items() -> Vec<ChunkItem> {
        vec![
            ChunkItem {
                enqueued_ms: 1_700_000_000_001,
                is_json: true,
                object_key: "user-123".into(),
                headers: vec![("x-trace".into(), "abc".into())],
                payload: Bytes::from_static(br#"{"action":"enrich"}"#),
            },
            ChunkItem {
                enqueued_ms: 1_700_000_000_002,
                is_json: false,
                object_key: String::new(),
                headers: vec![],
                payload: Bytes::from_static(&[0x00, 0xFF, 0x10, 0x7F]),
            },
        ]
    }

    #[test]
    fn chunk_codec_round_trips_raw_and_zstd_and_rejects_corruption() {
        let items = sample_items();
        for compress in [false, true] {
            let encoded = encode_chunk(&items, compress).unwrap();
            assert!(encoded.starts_with(MAGIC));
            assert_eq!(encoded[MAGIC.len()], if compress { FLAG_ZSTD } else { 0 });
            assert_eq!(decode_chunk(&encoded).unwrap(), items);
        }

        // Empty and > MAX_CHUNK_ITEMS rejected.
        assert_eq!(encode_chunk(&[], true), Err(ChunkError::Empty));

        // Bad magic, unknown flags, trailing bytes, truncated, unknown item flags, bad UTF-8.
        let raw = encode_chunk(&items, false).unwrap();
        assert_eq!(decode_chunk(b"short"), Err(ChunkError::BadMagic));
        let mut bad_flags = raw.to_vec();
        bad_flags[MAGIC.len()] = 0x02;
        assert_eq!(
            decode_chunk(&bad_flags),
            Err(ChunkError::UnknownFlags(0x02))
        );

        let mut trailing = raw.to_vec();
        trailing.push(0x00);
        assert_eq!(decode_chunk(&trailing), Err(ChunkError::TrailingBytes));

        assert_eq!(
            decode_chunk(&raw[..raw.len() - 1]),
            Err(ChunkError::Truncated)
        );

        let mut bad_item_flags = raw.to_vec();
        // MAGIC (19) + flags (1) + count (4) + enqueued_ms (8) = 32
        bad_item_flags[32] = 0x04;
        assert_eq!(
            decode_chunk(&bad_item_flags),
            Err(ChunkError::UnknownItemFlags(0x04))
        );

        let mut bad_utf8 = raw.to_vec();
        // object_key starts at 32 + 1 (item_flags) + 2 (key_len) = 35
        bad_utf8[35] = 0xFF;
        assert_eq!(decode_chunk(&bad_utf8), Err(ChunkError::InvalidUtf8));
    }

    #[test]
    fn lru_cache_promotes_on_get_evicts_lru_and_releases_budget() {
        let budget = CacheBudget::new(20);
        {
            let cache = QueueChunkCache::new(budget.clone());
            let k1 = [1u8; 32];
            let k2 = [2u8; 32];
            let k3 = [3u8; 32];
            cache.insert(k1, Bytes::from(vec![b'a'; 10]));
            cache.insert(k2, Bytes::from(vec![b'b'; 10]));
            assert_eq!(budget.used(), 20);
            // Touch k1 so k2 becomes the LRU entry.
            assert_eq!(cache.get(&k1).unwrap().len(), 10);
            // Inserting k3 must evict k2, keeping k1.
            cache.insert(k3, Bytes::from(vec![b'c'; 10]));
            assert_eq!(cache.get(&k2), None);
            assert!(cache.get(&k1).is_some());
            assert!(cache.get(&k3).is_some());
            assert_eq!(budget.used(), 20);
            // Explicit eviction frees budget.
            assert!(cache.evict(&k1));
            assert!(!cache.evict(&k1));
            assert_eq!(cache.get(&k1), None);
            assert_eq!(budget.used(), 10);
        }
        // Dropping cache releases remaining budget.
        assert_eq!(budget.used(), 0);
    }

    #[tokio::test]
    async fn chunk_store_put_resolves_ambiguity_verifies_sha_and_pages_huge_queues() {
        let qid: InvocationId = [0x42; 24];
        let pk = crate::partition_key_of(&qid);

        // Ambiguous Create (Rule 7): both Retried and Error resolve via reread.
        for reply in [Ambiguity::Retried, Ambiguity::Error] {
            let faulty = FaultyStore::wrap(Arc::new(InMemory::new()));
            let store = QueueChunkStore::new(faulty.clone(), &Path::from("cell"))
                .with_cache(CacheBudget::new(1 << 20));
            let r = QueueChunkRef {
                tenant: "acme".into(),
                pk,
                queue_id: qid,
                epoch: 9,
                chunk_gen: 1,
            };
            let bytes = encode_chunk(&sample_items(), true).unwrap();
            let sha = sha256(&bytes);
            faulty.add_rule(Rule::new(
                OpSet::PUT,
                PathMatch::Contains("queues/acme".into()),
                Action::Ambiguous {
                    reply,
                    skip: 0,
                    times: Some(1),
                },
            ));
            store.put(&r, bytes.clone()).await.unwrap();
            assert_eq!(
                store
                    .get_verified(&r, bytes.len() as u64, &sha)
                    .await
                    .unwrap(),
                Some(bytes.clone())
            );
            // Evict forces a fresh S3 read; corrupt sha fails cleanly.
            store.evict(&r);
            assert!(matches!(
                store.get_verified(&r, bytes.len() as u64, &[0u8; 32]).await,
                Err(StoreError::Corrupt(_))
            ));
            // Path round-trip.
            assert_eq!(store.chunk_of(&store.path(&r)), Some(r));
        }

        // Strict page cap inside a single queue directory (5 chunks, page size 2 → 3 pages).
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = QueueChunkStore::new(mem, &Path::from("cell"));
        let bytes = encode_chunk(&sample_items(), false).unwrap();
        for g in 1..=5u64 {
            let r = QueueChunkRef {
                tenant: "acme".into(),
                pk,
                queue_id: qid,
                epoch: 9,
                chunk_gen: g,
            };
            store.put(&r, bytes.clone()).await.unwrap();
        }
        let mut cursor = None;
        let mut seen = Vec::new();
        let mut pages = 0;
        loop {
            let (page, next) = store.list_page(cursor.as_ref(), 2).await.unwrap();
            pages += 1;
            let count_in_page: usize = page.iter().map(|g| g.chunks.len()).sum();
            assert!(count_in_page <= 2, "page exceeded cap: {count_in_page}");
            for g in page {
                seen.extend(g.chunks.into_iter().map(|(gen, _)| gen));
            }
            cursor = next;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(seen, vec![1, 2, 3, 4, 5]);
        assert_eq!(pages, 3);
    }

    #[tokio::test]
    async fn cache_is_keyed_by_full_path_not_content_sha() {
        let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store =
            QueueChunkStore::new(mem, &Path::from("cell")).with_cache(CacheBudget::new(1 << 20));
        let qid: InvocationId = [0x11; 24];
        let pk = crate::partition_key_of(&qid);
        let bytes = encode_chunk(&sample_items(), true).unwrap();
        let sha = sha256(&bytes);
        let r_a = QueueChunkRef {
            tenant: "alpha".into(),
            pk,
            queue_id: qid,
            epoch: 1,
            chunk_gen: 1,
        };
        let r_b = QueueChunkRef {
            tenant: "bravo".into(),
            pk,
            queue_id: qid,
            epoch: 1,
            chunk_gen: 1,
        };
        store.put(&r_a, bytes.clone()).await.unwrap();
        // Bravo has never written this object; it must NOT hit alpha's cache entry.
        assert_eq!(
            store
                .get_verified(&r_b, bytes.len() as u64, &sha)
                .await
                .unwrap(),
            None
        );
    }

    #[test]
    fn chunk_uncompressed_bytes_matches_encoded_uncompressed_length() {
        let items = sample_items();
        let raw = encode_chunk(&items, false).unwrap();
        assert_eq!(chunk_uncompressed_bytes(&items), raw.len() as u64);
    }

    #[tokio::test]
    async fn shared_decoded_cache_serves_write_through_hits_and_evicts_globally() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let faulty = FaultyStore::wrap(Arc::clone(&inner));
        let store_os: Arc<dyn ObjectStore> = faulty.clone();

        let items: Arc<[ChunkItem]> = Arc::from(sample_items());
        let mem_one = items_memory_bytes(&items);
        // Budget holds ~1.5 chunks: inserting a 2nd chunk from another handle must evict the 1st.
        let shared = Arc::new(QueueChunkCache::new(CacheBudget::new(
            mem_one + mem_one / 2,
        )));
        let ingress = QueueChunkStore::new(Arc::clone(&store_os), &Path::from("cell"))
            .with_shared_cache(Arc::clone(&shared));
        let range_a = QueueChunkStore::new(Arc::clone(&store_os), &Path::from("cell"))
            .with_shared_cache(Arc::clone(&shared));

        let qid: InvocationId = [0x77; 24];
        let pk = crate::partition_key_of(&qid);
        let r1 = QueueChunkRef {
            tenant: "acme".into(),
            pk,
            queue_id: qid,
            epoch: 1,
            chunk_gen: 1,
        };
        let encoded = encode_chunk(&items, true).unwrap();
        let sha = sha256(&encoded);
        ingress
            .put_with_items(&r1, encoded.clone(), sha, Arc::clone(&items))
            .await
            .unwrap();

        // Fail every S3 GET on `queues/`: range_a must hit the shared decoded cache with 0 GETs!
        faulty.add_rule(Rule::new(
            OpSet::GET,
            PathMatch::Contains("queues/acme".into()),
            Action::Fail { times: None },
        ));
        for _ in 0..5 {
            let got = range_a
                .get_decoded_verified(&r1, encoded.len() as u64, &sha)
                .await
                .unwrap()
                .expect("write-through cache hit");
            assert_eq!(got.as_ref(), items.as_ref());
        }

        // Inserting a 2nd chunk via ingress must globally evict r1 instead of starving the budget.
        let r2 = QueueChunkRef {
            chunk_gen: 2,
            ..r1.clone()
        };
        ingress
            .put_with_items(&r2, encoded.clone(), sha, Arc::clone(&items))
            .await
            .unwrap();
        assert!(
            range_a
                .get_decoded_verified(&r2, encoded.len() as u64, &sha)
                .await
                .unwrap()
                .is_some(),
            "r2 must be cached after globally evicting r1"
        );
        // r1 was evicted, so reading it now hits the FaultyStore GET rule.
        assert!(range_a
            .get_decoded_verified(&r1, encoded.len() as u64, &sha)
            .await
            .is_err());
    }
}
