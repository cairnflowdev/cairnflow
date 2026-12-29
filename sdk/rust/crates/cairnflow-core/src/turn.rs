// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! SDK-side turn state machine and deterministic Future executor
//! (docs/protocol-v1.md §6 and §8).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use cairnflow_wire::{
    command_diff, decode_frames, decode_message, encode_frames, entry_name_of, pb, Frame, Message,
    MessageType, SuspensionTree, CANCEL_SIGNAL_INDEX, FIRST_AWAKEABLE_INDEX, FLAG_REQUESTED_ACK,
    JOURNAL_MISMATCH, MAX_FRAME_LEN, PROTOCOL_VIOLATION,
};
use futures::FutureExt;
use prost::Message as ProstMessage;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, Notify};

use crate::error::{
    Failure, FailureKind, HandlerError, HandlerResult, SegmentedValueError, TerminalError,
};
use crate::rand::CairnRng;
use crate::values::{
    build_segmented_value, is_segmented, reusable_prefix, AssembledValue, ValuesSession,
    ERR_NOT_ASSEMBLED, WIRE_SEGMENTED,
};

pub const FLOW_CONTROL_VERSION: u32 = 2;
pub const KEEPALIVE_VERSION: u32 = 3;
pub const STREAMS_VERSION: u32 = 4;
/// Reserved durable stream name for structured invocation logs.
pub const LOG_STREAM: &str = "$log";
/// Reserved durable stream name for structured invocation trace spans.
pub const TRACE_STREAM: &str = "$trace";

/// Severity level for durable invocation logs (`$log`).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum LogLevel {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl LogLevel {
    pub fn parse(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "debug" => Self::Debug,
            "warn" | "warning" => Self::Warn,
            "error" => Self::Error,
            _ => Self::Info,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

fn hex_bytes(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

/// Computes the deterministic 16-hex-char span ID matching TS/Python/Go SDKs and `cairn-server/src/otel.rs`.
pub fn span_id_of(invocation_hex: &str, step: u32, k: u32) -> String {
    let digest: [u8; 32] = Sha256::digest(format!("{invocation_hex}:{step}:{k}").as_bytes()).into();
    hex_bytes(&digest[..8])
}
/// Maximum raw artifact payload bytes (`MAX_FRAME_LEN - 1024`, leaving room for framing/protobuf overhead).
pub const ARTIFACT_MAX_BYTES: usize = MAX_FRAME_LEN - 1024;

const STREAM_BATCH_BYTES: usize = 1024;
const STREAM_BATCH_WAIT: Duration = Duration::from_millis(50);
const RUN_EARLY_FLUSH: Duration = Duration::from_millis(20);

const LOG_LEVEL_HEADER: &str = "cairnflow-log-level";
const SCHEDULE_HEADER: &str = "cairnflow-schedule";
const QUEUE_HEADER: &str = "cairnflow-queue";
const QUEUE_SEQ_HEADER: &str = "cairnflow-queue-seq";

/// Clock provider returning Unix milliseconds.
pub type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Remote artifact download callback: `(invocation_id_hex, sha256_hex) -> bytes`.
pub type FetchArtifactFn = Arc<
    dyn Fn(String, String) -> Pin<Box<dyn Future<Output = Result<Bytes, String>> + Send>>
        + Send
        + Sync,
>;

/// Boxed async handler body executed inside a turn.
pub type HandlerFuture = Pin<Box<dyn Future<Output = HandlerResult<Bytes>> + Send>>;
pub type HandlerFn = Arc<dyn Fn(TurnHandle, Bytes) -> HandlerFuture + Send + Sync>;

/// A journal leaf: completion id, numbered signal, or named signal.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Leaf {
    Completion(u32),
    SignalIndex(u32),
    SignalName(String),
}

impl Leaf {
    pub fn to_tree(&self) -> SuspensionTree {
        match self {
            Leaf::Completion(id) => SuspensionTree::first_completion(*id),
            Leaf::SignalIndex(idx) => SuspensionTree::first_signal(*idx),
            Leaf::SignalName(name) => SuspensionTree::first_named_signal(name.clone()),
        }
    }
}

/// Decoded result stored in the journal for a completion or signal.
#[derive(Clone, Debug)]
pub enum JournalResult {
    Void,
    Value(Bytes),
    Failure { code: u32, message: String },
    StateKeys(Vec<String>),
}

#[derive(Clone, Debug)]
struct StoredResult {
    result: JournalResult,
    value_error: Option<SegmentedValueError>,
    segmented: Option<AssembledValue>,
}

/// Schedule trigger metadata parsed from `cairnflow-schedule` input header.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleMark {
    pub name: String,
    pub at_ms: i64,
}

/// Queue trigger metadata parsed from `cairnflow-queue` / `cairnflow-queue-seq` headers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueueMark {
    pub name: String,
    pub start_seq: u64,
    pub end_seq: u64,
}

/// Invocation metadata extracted from `StartMessage` and `InputCommandMessage`.
#[derive(Clone, Debug, Default)]
pub struct InvocationInfo {
    pub id: Bytes,
    pub debug_id: String,
    pub key: String,
    pub attempt: u32,
    pub random_seed: u64,
    pub idempotency_key: Option<String>,
    pub wire_version: u32,
    pub log_level: String,
    pub headers: HashMap<String, String>,
    pub schedule: Option<ScheduleMark>,
    pub queue: Option<QueueMark>,
}

/// Specification of a `Call` or `OneWayCall` command.
#[derive(Clone, Debug, Default)]
pub struct CallSpec {
    pub service: String,
    pub handler: String,
    pub key: String,
    pub input: Bytes,
    pub idempotency_key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    pub spread: bool,
    pub tags: Vec<(String, String)>,
    pub name: String,
}

/// Signal identifier (either numeric index or name).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SignalId {
    Index(u32),
    Name(String),
}

impl SignalId {
    pub fn display_suffix(&self) -> String {
        match self {
            SignalId::Index(i) => i.to_string(),
            SignalId::Name(n) => n.clone(),
        }
    }
}

/// Identity of a stream record within an invocation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct StreamRecordIdent {
    pub step: u32,
    pub attempt: u32,
    pub k: u32,
}

/// Outcome returned by a `ctx.run` closure.
#[derive(Clone, Debug)]
pub enum RunOutcome {
    Value(Bytes),
    Failure(Failure),
    Cancelled,
}

/// Mid-turn live frame writer used by `BIDI_STREAM`.
#[derive(Clone)]
pub struct LiveSink {
    pub tx: mpsc::Sender<Vec<Frame>>,
    pub keepalive: Option<Duration>,
}

/// Configuration for running a turn.
#[derive(Clone)]
pub struct TurnConfig {
    pub wire_version: u32,
    pub now: Option<ClockFn>,
    pub log_level: String,
    pub request_ack: bool,
    pub fetch_artifact: Option<FetchArtifactFn>,
    pub live: Option<LiveSink>,
    pub values: Option<Arc<ValuesSession>>,
}

impl Default for TurnConfig {
    fn default() -> Self {
        Self {
            wire_version: 6,
            now: None,
            log_level: "info".to_string(),
            request_ack: false,
            fetch_artifact: None,
            live: None,
            values: None,
        }
    }
}

/// Ticket returned when a command is issued: either immediately resolved (eager state) or
/// backed by a journal leaf.
#[derive(Clone, Debug)]
pub enum CommandTicket {
    Immediate(JournalResult),
    Leaf(Leaf),
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct WriteStamp {
    writes: usize,
    clears: usize,
}

#[derive(Clone, Debug)]
struct StateRead {
    key: String,
    stamp: WriteStamp,
}

#[derive(Clone, Debug)]
struct OutFrame {
    frame: Frame,
    epoch: usize,
}

#[derive(Clone, Debug)]
struct Proposal {
    id: u32,
    epoch: usize,
    frames: Vec<Frame>,
}

#[derive(Clone, Debug)]
struct FinishedRun {
    id: u32,
    outcome: RunOutcome,
}

#[derive(Clone, Debug)]
struct MismatchAt {
    at: usize,
    expected: String,
    got: String,
}

#[derive(Clone, Debug)]
struct PendingStream {
    name: String,
    durable: bool,
    records: Vec<pb::StreamRecord>,
    close: bool,
}

#[derive(Clone, Debug)]
struct PendingWaiter {
    id: u64,
    tree: SuspensionTree,
    cancellable: bool,
    waker: Option<Waker>,
}

/// Internal error returned by `TurnHandle` when the turn has already decided to stop
/// (journal mismatch, replay-only stop, closure failure, or continued-as-new).
#[derive(Debug, Clone)]
pub struct TurnStopped;

impl std::fmt::Display for TurnStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("turn stopped")
    }
}

impl std::error::Error for TurnStopped {}

struct TurnInner {
    cfg: TurnConfig,
    info: InvocationInfo,
    rng: CairnRng,

    journaled: Vec<Frame>,
    results: HashMap<Leaf, StoredResult>,
    positions: HashMap<Leaf, usize>,
    deliveries: Vec<Vec<Leaf>>,
    next_delivery: usize,
    delivered: HashSet<Leaf>,
    cancel_delivered: bool,

    state: Option<HashMap<String, Bytes>>,
    partial_state: bool,

    known_segmented: HashMap<String, AssembledValue>,
    lazy_reads: HashMap<Leaf, StateRead>,
    writes: HashMap<String, usize>,
    clears: usize,

    cursor: usize,
    next_id: u32,
    next_awakeable: u32,
    next_waiter_id: u64,

    epoch: usize,
    out: Vec<OutFrame>,
    proposals: Vec<Proposal>,
    undrained: HashMap<usize, usize>,
    parked: bool,
    ended: bool,
    w_out: usize,
    w_epoch: usize,
    live_closed: bool,

    own_runs: HashMap<Leaf, usize>,
    pending_runs: HashMap<u32, Frame>,
    cancelled_runs: HashSet<Leaf>,
    run_steps: HashMap<Leaf, u32>,
    closure_puts: HashMap<Leaf, Vec<Frame>>,
    inflight_count: usize,
    pending_io: usize,
    finished_runs: Vec<FinishedRun>,
    cancels: HashMap<Leaf, tokio::sync::watch::Sender<bool>>,

    streams: Vec<PendingStream>,
    stream_bytes: usize,
    stream_frames: Vec<Frame>,
    stream_k: HashMap<(u32, String), u32>,
    stream_wanted: bool,
    span_stack: Vec<String>,

    artifacts_mem: HashMap<String, Bytes>,

    waiters: Vec<PendingWaiter>,

    mismatch: Option<String>,
    mismatch_at: Option<MismatchAt>,
    failed_with: Option<Failure>,
    suspended_on: Option<SuspensionTree>,
    continue_as_new: Option<Bytes>,
    replay_only: bool,
    replay_stop: Option<usize>,
    end_frames: Vec<Frame>,
}

/// Shared handle to the running turn. Cheap to clone; used by contexts and durable futures.
#[derive(Clone)]
pub struct TurnHandle {
    state: Arc<TurnShared>,
}

struct TurnShared {
    inner: Mutex<TurnInner>,
    cancelled: AtomicBool,
    wake_driver: Notify,
    kick_live: Notify,
}

impl TurnHandle {
    /// Creates a new turn from `StartMessage` and the journal/notification frames following it.
    /// Returns `(handle, raw_input_bytes)`.
    pub fn new(start: &pb::StartMessage, entries: &[Frame], cfg: TurnConfig) -> (Self, Bytes) {
        let replay_only = cfg.wire_version >= KEEPALIVE_VERSION && start.replay_only;
        let mut info = InvocationInfo {
            id: start.id.clone(),
            debug_id: start.debug_id.clone(),
            key: start.key.clone(),
            attempt: start.retry_count_since_last_stored_entry,
            random_seed: start.random_seed,
            idempotency_key: start.idempotency_key.clone(),
            wire_version: cfg.wire_version,
            log_level: if cfg.log_level.is_empty() {
                "info".to_string()
            } else {
                cfg.log_level.clone()
            },
            headers: HashMap::new(),
            schedule: None,
            queue: None,
        };

        let (state, partial_state) = if !start.state_map.is_empty() || start.partial_state {
            let mut map = HashMap::with_capacity(start.state_map.len());
            for entry in &start.state_map {
                let k = String::from_utf8_lossy(&entry.key).into_owned();
                map.insert(k, entry.value.clone());
            }
            (Some(map), start.partial_state)
        } else {
            (None, false)
        };

        let mut inner = TurnInner {
            cfg,
            info: InvocationInfo::default(),
            rng: CairnRng::new(start.random_seed),
            journaled: Vec::new(),
            results: HashMap::new(),
            positions: HashMap::new(),
            deliveries: Vec::new(),
            next_delivery: 0,
            delivered: HashSet::new(),
            state,
            partial_state,
            known_segmented: HashMap::new(),
            lazy_reads: HashMap::new(),
            writes: HashMap::new(),
            clears: 0,
            cursor: 0,
            next_id: 1,
            next_awakeable: FIRST_AWAKEABLE_INDEX,
            next_waiter_id: 1,
            epoch: 0,
            out: Vec::new(),
            proposals: Vec::new(),
            undrained: HashMap::new(),
            parked: false,
            ended: false,
            w_out: 0,
            w_epoch: 0,
            live_closed: false,
            own_runs: HashMap::new(),
            pending_runs: HashMap::new(),
            cancelled_runs: HashSet::new(),
            run_steps: HashMap::new(),
            closure_puts: HashMap::new(),
            inflight_count: 0,
            pending_io: 0,
            cancel_delivered: false,
            finished_runs: Vec::new(),
            cancels: HashMap::new(),
            streams: Vec::new(),
            stream_bytes: 0,
            stream_frames: Vec::new(),
            stream_k: HashMap::new(),
            stream_wanted: false,
            span_stack: Vec::new(),
            artifacts_mem: HashMap::new(),
            waiters: Vec::new(),
            mismatch: None,
            mismatch_at: None,
            failed_with: None,
            suspended_on: None,
            continue_as_new: None,
            replay_only,
            replay_stop: None,
            end_frames: Vec::new(),
        };

        let mut input = Bytes::new();
        let mut seen_input = false;
        let mut cancelled = false;
        let mut last_at: Option<usize> = None;

        for (at, frame) in entries.iter().enumerate() {
            if frame.ty == MessageType::INPUT {
                if seen_input {
                    continue;
                }
                seen_input = true;
                if let Ok(in_msg) = pb::InputCommandMessage::decode(frame.payload.clone()) {
                    if let Some(v) = in_msg.value {
                        if is_segmented(&v) {
                            inner.failed_with = Some(Failure::retryable(
                                500,
                                "segmented value: the input carries segment refs; an input is always inline",
                                None,
                            ));
                        } else {
                            input = v.content;
                        }
                    }
                    parse_input_headers(&in_msg.headers, &mut info);
                }
            } else if frame.ty == MessageType::SIGNAL {
                if let Ok(sig) = pb::SignalNotificationMessage::decode(frame.payload.clone()) {
                    let stored = stored_from_signal(&sig, frame, inner.cfg.values.as_deref());
                    if let Some(ref sid) = sig.signal_id {
                        match sid {
                            pb::signal_notification_message::SignalId::Idx(idx) => {
                                last_at =
                                    inner.record_seen(Leaf::SignalIndex(*idx), stored, at, last_at);
                                if *idx == CANCEL_SIGNAL_INDEX {
                                    cancelled = true;
                                }
                            }
                            pb::signal_notification_message::SignalId::Name(name) => {
                                last_at = inner.record_seen(
                                    Leaf::SignalName(name.clone()),
                                    stored,
                                    at,
                                    last_at,
                                );
                            }
                        }
                    }
                }
            } else if frame.ty.is_command() {
                inner.journaled.push(frame.clone());
            } else if frame.ty.is_notification() {
                if let Ok(msg) = decode_message(frame) {
                    if let Some((cid, stored)) =
                        stored_from_notification(&msg, frame, inner.cfg.values.as_deref())
                    {
                        last_at = inner.record_seen(Leaf::Completion(cid), stored, at, last_at);
                    }
                }
            }
        }

        inner.info = info;
        let handle = TurnHandle {
            state: Arc::new(TurnShared {
                inner: Mutex::new(inner),
                cancelled: AtomicBool::new(cancelled),
                wake_driver: Notify::new(),
                kick_live: Notify::new(),
            }),
        };
        (handle, input)
    }

    pub fn info(&self) -> InvocationInfo {
        self.state.inner.lock().unwrap().info.clone()
    }

    pub fn now_ms(&self) -> i64 {
        let inner = self.state.inner.lock().unwrap();
        if let Some(ref f) = inner.cfg.now {
            f()
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0)
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::Acquire)
    }

    /// Delivers a mid-turn `CANCEL` signal arriving over `BIDI_STREAM`.
    pub fn deliver_cancel_mid_turn(&self) {
        self.state.cancelled.store(true, Ordering::Release);
        let cancels: Vec<tokio::sync::watch::Sender<bool>> = {
            let mut inner = self.state.inner.lock().unwrap();
            inner.cancel_delivered = true;
            inner.cancels.values().cloned().collect()
        };
        for tx in cancels {
            let _ = tx.send(true);
        }
        self.state.wake_driver.notify_one();
    }

    pub fn next_random_u64(&self) -> u64 {
        self.state.inner.lock().unwrap().rng.next_u64_raw()
    }

    pub fn next_random_f64(&self) -> f64 {
        self.state.inner.lock().unwrap().rng.next_f64()
    }

    pub fn next_uuid(&self) -> String {
        self.state.inner.lock().unwrap().rng.uuid_v4()
    }

    pub fn alloc_awakeable(&self) -> (u32, String) {
        let mut inner = self.state.inner.lock().unwrap();
        let idx = inner.next_awakeable;
        inner.next_awakeable += 1;
        let id = encode_awakeable_id(&inner.info.id, idx);
        (idx, id)
    }

    pub fn should_stop(&self) -> bool {
        let inner = self.state.inner.lock().unwrap();
        inner.mismatch.is_some()
            || inner.failed_with.is_some()
            || inner.replay_stop.is_some()
            || inner.continue_as_new.is_some()
            || inner.suspended_on.is_some()
    }

    // ── Commands ──────────────────────────────────────────────────────────

    pub fn get_state(&self, key: &str) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let peek = inner.peek_type();
        let eager = match peek {
            Some(t) => t == MessageType::GET_EAGER_STATE,
            None => inner
                .state
                .as_ref()
                .is_some_and(|m| !inner.partial_state || m.contains_key(key)),
        };

        if eager {
            let snapshot = inner.state.as_ref().and_then(|m| m.get(key).cloned());
            let key_bytes = Bytes::copy_from_slice(key.as_bytes());
            let key_str = key.to_string();
            let snapshot_for_build = snapshot.clone();
            let journaled = inner.command(MessageType::GET_EAGER_STATE, None, move || {
                let result = match snapshot_for_build {
                    Some(val) => pb::get_eager_state_command_message::Result::Value(pb::Value {
                        content: val,
                        ..pb::Value::default()
                    }),
                    None => pb::get_eager_state_command_message::Result::Void(pb::Void {}),
                };
                pb::GetEagerStateCommandMessage {
                    key: key_bytes,
                    name: key_str,
                    result: Some(result),
                }
                .encode_to_vec()
            })?;

            let Some(j) = journaled else {
                return Ok(CommandTicket::Immediate(match snapshot {
                    Some(v) => JournalResult::Value(v),
                    None => JournalResult::Void,
                }));
            };

            inner.known_segmented.remove(key);
            let m = pb::GetEagerStateCommandMessage::decode(j.payload.clone()).map_err(|e| {
                HandlerError::retryable(500, format!("decode GetEagerState: {e}"), None)
            })?;
            return match m.result {
                Some(pb::get_eager_state_command_message::Result::Value(v)) => {
                    let (bytes, _) = resolve_value(&v, &j, inner.cfg.values.as_deref())?;
                    Ok(CommandTicket::Immediate(JournalResult::Value(bytes)))
                }
                _ => Ok(CommandTicket::Immediate(JournalResult::Void)),
            };
        }

        let id = inner.alloc_id();
        let key_bytes = Bytes::copy_from_slice(key.as_bytes());
        let key_str = key.to_string();
        inner.command(MessageType::GET_STATE, None, move || {
            pb::GetStateCommandMessage {
                key: key_bytes,
                result_completion_id: id,
                name: key_str,
            }
            .encode_to_vec()
        })?;
        let leaf = Leaf::Completion(id);
        let stamp = inner.stamp(key);
        inner.lazy_reads.insert(
            leaf.clone(),
            StateRead {
                key: key.to_string(),
                stamp,
            },
        );
        Ok(CommandTicket::Leaf(leaf))
    }

    pub fn set_state(&self, key: &str, value: Bytes) -> Result<(), HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let reuse = if inner.cfg.wire_version >= WIRE_SEGMENTED {
            inner
                .known_segmented
                .get(key)
                .map(|known| {
                    let k = reusable_prefix(known, &value);
                    known.refs[..k].to_vec()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let key_bytes = Bytes::copy_from_slice(key.as_bytes());
        let key_str = key.to_string();
        let val_for_build = value.clone();
        let reuse_for_build = reuse.clone();
        let journaled = inner.command(MessageType::SET_STATE, None, move || {
            pb::SetStateCommandMessage {
                key: key_bytes,
                value: Some(build_segmented_value(val_for_build, reuse_for_build)),
                name: key_str,
            }
            .encode_to_vec()
        })?;
        *inner.writes.entry(key.to_string()).or_insert(0) += 1;
        if journaled.is_none() && !reuse.is_empty() {
            inner.known_segmented.insert(
                key.to_string(),
                AssembledValue {
                    bytes: value.clone(),
                    refs: reuse,
                },
            );
        } else {
            inner.known_segmented.remove(key);
        }
        if let Some(ref mut st) = inner.state {
            st.insert(key.to_string(), value);
        }
        Ok(())
    }

    pub fn clear_state(&self, key: &str) -> Result<(), HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let key_bytes = Bytes::copy_from_slice(key.as_bytes());
        let key_str = key.to_string();
        inner.command(MessageType::CLEAR_STATE, None, move || {
            pb::ClearStateCommandMessage {
                key: key_bytes,
                name: key_str,
            }
            .encode_to_vec()
        })?;
        *inner.writes.entry(key.to_string()).or_insert(0) += 1;
        inner.known_segmented.remove(key);
        if let Some(ref mut st) = inner.state {
            st.remove(key);
        }
        Ok(())
    }

    pub fn clear_all_state(&self) -> Result<(), HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        inner.command(MessageType::CLEAR_ALL_STATE, None, || {
            pb::ClearAllStateCommandMessage {
                name: "clearAll".to_string(),
            }
            .encode_to_vec()
        })?;
        inner.clears += 1;
        inner.known_segmented.clear();
        inner.state = Some(HashMap::new());
        inner.partial_state = false;
        Ok(())
    }

    pub fn get_state_keys(&self) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let peek = inner.peek_type();
        let eager = match peek {
            Some(t) => t == MessageType::GET_EAGER_STATE_KEYS,
            None => inner.state.is_some() && !inner.partial_state,
        };
        if eager {
            let mut keys: Vec<String> = inner
                .state
                .as_ref()
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default();
            keys.sort_by(|a, b| cairnflow_wire::cmp_utf16(a, b));
            let keys_for_build = keys.clone();
            let journaled = inner.command(MessageType::GET_EAGER_STATE_KEYS, None, move || {
                pb::GetEagerStateKeysCommandMessage {
                    value: Some(pb::StateKeys {
                        keys: keys_for_build
                            .into_iter()
                            .map(|k| Bytes::from(k.into_bytes()))
                            .collect(),
                    }),
                    name: "getKeys".to_string(),
                }
                .encode_to_vec()
            })?;
            if let Some(j) = journaled {
                let m = pb::GetEagerStateKeysCommandMessage::decode(j.payload.clone()).map_err(
                    |e| {
                        HandlerError::retryable(500, format!("decode GetEagerStateKeys: {e}"), None)
                    },
                )?;
                keys = m
                    .value
                    .map(|sk| {
                        sk.keys
                            .into_iter()
                            .map(|k| String::from_utf8_lossy(&k).into_owned())
                            .collect()
                    })
                    .unwrap_or_default();
            }
            return Ok(CommandTicket::Immediate(JournalResult::StateKeys(keys)));
        }

        let id = inner.alloc_id();
        inner.command(MessageType::GET_STATE_KEYS, None, move || {
            pb::GetStateKeysCommandMessage {
                result_completion_id: id,
                name: "getKeys".to_string(),
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn sleep(
        &self,
        duration: Duration,
        name: Option<&str>,
    ) -> Result<CommandTicket, HandlerError> {
        let now = self.now_ms();
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let dur_ms = duration.as_millis().min(i64::MAX as u128) as i64;
        let wake_up = now.saturating_add(dur_ms).max(0) as u64;
        let cmd_name = name.unwrap_or("sleep").to_string();
        inner.command(MessageType::SLEEP, None, move || {
            pb::SleepCommandMessage {
                wake_up_time: wake_up,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn call(&self, spec: CallSpec) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        if (spec.scope.is_some() || spec.limit_key.is_some())
            && inner.cfg.wire_version < FLOW_CONTROL_VERSION
        {
            return Err(TerminalError::with_code(
                500,
                format!(
                    "ctx.scoped needs wire v{FLOW_CONTROL_VERSION}; the other end speaks v{}",
                    inner.cfg.wire_version
                ),
            )
            .into());
        }
        let id_notif = inner.alloc_id();
        let res_id = inner.alloc_id();
        let name = if spec.name.is_empty() {
            format!("{}/{}", spec.service, spec.handler)
        } else {
            spec.name
        };
        let placement = if spec.spread {
            pb::CallPlacement::Spread as i32
        } else {
            pb::CallPlacement::Default as i32
        };
        let tags: Vec<pb::Header> = spec
            .tags
            .into_iter()
            .map(|(k, v)| pb::Header { key: k, value: v })
            .collect();
        inner.command(MessageType::CALL, None, move || {
            pb::CallCommandMessage {
                service_name: spec.service,
                handler_name: spec.handler,
                parameter: spec.input,
                headers: Vec::new(),
                key: spec.key,
                idempotency_key: spec.idempotency_key,
                invocation_id_notification_idx: id_notif,
                result_completion_id: res_id,
                name,
                placement,
                scope: spec.scope,
                limit_key: spec.limit_key,
                tags,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(res_id)))
    }

    pub fn send(&self, spec: CallSpec, delay: Duration) -> Result<(), HandlerError> {
        let now = self.now_ms();
        let mut inner = self.state.inner.lock().unwrap();
        if (spec.scope.is_some() || spec.limit_key.is_some())
            && inner.cfg.wire_version < FLOW_CONTROL_VERSION
        {
            return Err(TerminalError::with_code(
                500,
                format!(
                    "ctx.scoped needs wire v{FLOW_CONTROL_VERSION}; the other end speaks v{}",
                    inner.cfg.wire_version
                ),
            )
            .into());
        }
        let id_notif = inner.alloc_id();
        let invoke_time = if delay.is_zero() {
            0
        } else {
            let ms = delay.as_nanos().div_ceil(1_000_000).min(i64::MAX as u128) as i64;
            now.saturating_add(ms).max(0) as u64
        };
        let name = if spec.name.is_empty() {
            format!("{}/{}", spec.service, spec.handler)
        } else {
            spec.name
        };
        let placement = if spec.spread {
            pb::CallPlacement::Spread as i32
        } else {
            pb::CallPlacement::Default as i32
        };
        let tags: Vec<pb::Header> = spec
            .tags
            .into_iter()
            .map(|(k, v)| pb::Header { key: k, value: v })
            .collect();
        inner.command(MessageType::ONE_WAY_CALL, None, move || {
            pb::OneWayCallCommandMessage {
                service_name: spec.service,
                handler_name: spec.handler,
                parameter: spec.input,
                invoke_time,
                headers: Vec::new(),
                key: spec.key,
                idempotency_key: spec.idempotency_key,
                invocation_id_notification_idx: id_notif,
                name,
                placement,
                scope: spec.scope,
                limit_key: spec.limit_key,
                tags,
            }
            .encode_to_vec()
        })?;
        Ok(())
    }

    pub fn send_signal(
        &self,
        target_invocation_id: &str,
        signal: SignalId,
        value: Option<Bytes>,
    ) -> Result<(), HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let target = target_invocation_id.to_string();
        let name = format!("signal/{}", signal.display_suffix());
        inner.command(MessageType::SEND_SIGNAL, None, move || {
            let signal_id = Some(match signal {
                SignalId::Index(i) => pb::send_signal_command_message::SignalId::Idx(i),
                SignalId::Name(n) => pb::send_signal_command_message::SignalId::Name(n),
            });
            let result = Some(match value {
                Some(v) => pb::send_signal_command_message::Result::Value(pb::Value {
                    content: v,
                    ..pb::Value::default()
                }),
                None => pb::send_signal_command_message::Result::Void(pb::Void {}),
            });
            pb::SendSignalCommandMessage {
                target_invocation_id: target,
                signal_id,
                result,
                entry_name: name,
            }
            .encode_to_vec()
        })?;
        Ok(())
    }

    pub fn get_promise(&self, name: &str) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let key = name.to_string();
        let cmd_name = format!("promise/{name}");
        inner.command(MessageType::GET_PROMISE, None, move || {
            pb::GetPromiseCommandMessage {
                key,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn peek_promise(&self, name: &str) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let key = name.to_string();
        let cmd_name = format!("promise/{name}");
        inner.command(MessageType::PEEK_PROMISE, None, move || {
            pb::PeekPromiseCommandMessage {
                key,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn complete_promise(
        &self,
        name: &str,
        value: Option<Bytes>,
        failure: Option<(u32, String)>,
    ) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let key = name.to_string();
        let cmd_name = format!("promise/{name}");
        inner.command(MessageType::COMPLETE_PROMISE, None, move || {
            let completion = if let Some((code, message)) = failure {
                Some(
                    pb::complete_promise_command_message::Completion::CompletionFailure(
                        pb::Failure {
                            code,
                            message,
                            metadata: Vec::new(),
                        },
                    ),
                )
            } else {
                Some(
                    pb::complete_promise_command_message::Completion::CompletionValue(pb::Value {
                        content: value.unwrap_or_default(),
                        ..pb::Value::default()
                    }),
                )
            };
            pb::CompletePromiseCommandMessage {
                key,
                completion,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn attach(
        &self,
        invocation_id: &str,
        name: Option<&str>,
    ) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let inv_id = invocation_id.to_string();
        let cmd_name = name.unwrap_or("attach").to_string();
        inner.command(MessageType::ATTACH_INVOCATION, None, move || {
            pb::AttachInvocationCommandMessage {
                invocation_id: inv_id,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn get_invocation_output(
        &self,
        invocation_id: &str,
        name: Option<&str>,
    ) -> Result<CommandTicket, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        let id = inner.alloc_id();
        let inv_id = invocation_id.to_string();
        let cmd_name = name.unwrap_or("getOutput").to_string();
        inner.command(MessageType::GET_INVOCATION_OUTPUT, None, move || {
            pb::GetInvocationOutputCommandMessage {
                invocation_id: inv_id,
                result_completion_id: id,
                name: cmd_name,
            }
            .encode_to_vec()
        })?;
        Ok(CommandTicket::Leaf(Leaf::Completion(id)))
    }

    pub fn continue_as_new(&self, input: Bytes) -> Result<(), HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.cfg.wire_version < KEEPALIVE_VERSION {
            return Err(TerminalError::with_code(
                500,
                format!(
                    "continue_as_new needs wire v{KEEPALIVE_VERSION}; the other end speaks v{}",
                    inner.cfg.wire_version
                ),
            )
            .into());
        }
        inner.continue_as_new = Some(input);
        Err(HandlerError::from(TurnStopped))
    }

    /// Starts a `Run` command. If not yet in the journal, spawns `exec` onto Tokio.
    pub fn run_async<F, Fut>(
        &self,
        name: &str,
        cancellable: bool,
        exec: F,
    ) -> Result<CommandTicket, HandlerError>
    where
        F: FnOnce(RunScope) -> Fut,
        Fut: Future<Output = RunOutcome> + Send + 'static,
    {
        let (id, leaf, should_spawn, cancel_rx, parent_span) = {
            let mut inner = self.state.inner.lock().unwrap();
            let id = inner.alloc_id();
            let step = inner.cursor as u32;
            let run_name = name.to_string();
            inner.command(MessageType::RUN, Some(name), move || {
                pb::RunCommandMessage {
                    result_completion_id: id,
                    name: run_name,
                }
                .encode_to_vec()
            })?;
            let leaf = Leaf::Completion(id);
            if inner.positions.contains_key(&leaf) {
                return Ok(CommandTicket::Leaf(leaf));
            }
            if cancellable && self.is_cancelled() {
                return Err(TerminalError::cancelled().into());
            }
            if inner.replay_only {
                return Ok(CommandTicket::Leaf(leaf));
            }
            let parent_span = inner.span_stack.last().cloned();
            let epoch = inner.epoch;
            inner.own_runs.insert(leaf.clone(), epoch);
            *inner.undrained.entry(epoch).or_insert(0) += 1;
            inner.run_steps.insert(leaf.clone(), step);
            inner.inflight_count += 1;
            let (tx, rx) = tokio::sync::watch::channel(self.is_cancelled());
            if cancellable {
                inner.cancels.insert(leaf.clone(), tx);
            }
            (id, leaf, true, rx, parent_span)
        };

        if should_spawn {
            let initial_stack = parent_span.into_iter().collect::<Vec<_>>();
            let scope = RunScope {
                turn: self.clone(),
                leaf: leaf.clone(),
                cancel_rx,
                span_stack: Arc::new(Mutex::new(initial_stack)),
            };
            let fut = exec(scope);
            let turn_clone = self.clone();
            let leaf_clone = leaf.clone();
            tokio::spawn(async move {
                // Guard guarantees inflight_count is decremented and the driver is woken
                // even if the task is aborted or unwinds unexpectedly.
                struct RunDropGuard {
                    turn: TurnHandle,
                    id: u32,
                    leaf: Leaf,
                    completed: bool,
                }
                impl Drop for RunDropGuard {
                    fn drop(&mut self) {
                        if !self.completed {
                            let mut inner = self.turn.state.inner.lock().unwrap();
                            inner.finished_runs.push(FinishedRun {
                                id: self.id,
                                outcome: RunOutcome::Failure(Failure::retryable(
                                    500,
                                    "ctx.run task aborted unexpectedly",
                                    None,
                                )),
                            });
                            inner.inflight_count = inner.inflight_count.saturating_sub(1);
                            inner.cancels.remove(&self.leaf);
                            drop(inner);
                            self.turn.state.wake_driver.notify_one();
                            self.turn.state.kick_live.notify_one();
                        }
                    }
                }
                let mut guard = RunDropGuard {
                    turn: turn_clone.clone(),
                    id,
                    leaf: leaf_clone.clone(),
                    completed: false,
                };
                let outcome = match AssertUnwindSafe(fut).catch_unwind().await {
                    Ok(o) => o,
                    Err(payload) => RunOutcome::Failure(Failure::retryable(
                        500,
                        format!("ctx.run panicked: {}", panic_payload_message(&*payload)),
                        None,
                    )),
                };
                {
                    let mut inner = turn_clone.state.inner.lock().unwrap();
                    inner.finished_runs.push(FinishedRun { id, outcome });
                    inner.inflight_count = inner.inflight_count.saturating_sub(1);
                    inner.cancels.remove(&leaf_clone);
                }
                guard.completed = true;
                turn_clone.state.wake_driver.notify_one();
                turn_clone.state.kick_live.notify_one();
            });
            self.state.kick_live.notify_one();
        }
        Ok(CommandTicket::Leaf(leaf))
    }

    // ── Streams, Logs, Traces & Artifacts (wire v4) ──────────────────────

    pub fn log_level(&self) -> LogLevel {
        let inner = self.state.inner.lock().unwrap();
        LogLevel::parse(&inner.info.log_level)
    }

    pub fn invocation_id_hex(&self) -> String {
        let inner = self.state.inner.lock().unwrap();
        hex_bytes(&inner.info.id)
    }

    /// Returns `true` when the turn is stopping due to suspension, mismatch, failure, or end.
    pub fn is_stopping(&self) -> bool {
        let inner = self.state.inner.lock().unwrap();
        inner.is_dead() || inner.ended
    }

    pub fn current_span(&self) -> Option<String> {
        let inner = self.state.inner.lock().unwrap();
        inner.span_stack.last().cloned()
    }

    pub fn push_span(&self, span_id: String) {
        let mut inner = self.state.inner.lock().unwrap();
        inner.span_stack.push(span_id);
    }

    pub fn pop_span(&self, span_id: &str) {
        let mut inner = self.state.inner.lock().unwrap();
        if let Some(pos) = inner.span_stack.iter().rposition(|s| s == span_id) {
            inner.span_stack.remove(pos);
        }
    }

    pub fn append_stream(
        &self,
        stream_name: &str,
        durable: bool,
        closure_leaf: Option<&Leaf>,
        build_payload: Option<Box<dyn FnOnce(StreamRecordIdent) -> Bytes>>,
    ) -> Option<StreamRecordIdent> {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.cfg.wire_version < STREAMS_VERSION {
            return None;
        }
        let in_closure = closure_leaf.is_some();
        if !in_closure {
            if inner.is_replaying() {
                build_payload.as_ref()?;
                let step = inner.cursor as u32;
                let ident = inner.next_stream_ident(step, stream_name);
                return Some(ident);
            }
            if inner.is_dead() {
                return None;
            }
        }
        let step = match closure_leaf {
            Some(leaf) => *inner.run_steps.get(leaf).unwrap_or(&(inner.cursor as u32)),
            None => inner.cursor as u32,
        };
        let pos = inner
            .streams
            .iter()
            .position(|s| s.name == stream_name)
            .unwrap_or_else(|| {
                inner.streams.push(PendingStream {
                    name: stream_name.to_string(),
                    durable,
                    records: Vec::new(),
                    close: false,
                });
                inner.streams.len() - 1
            });

        let Some(builder) = build_payload else {
            inner.streams[pos].close = true;
            inner.batch_streams();
            drop(inner);
            self.state.kick_live.notify_one();
            return None;
        };

        let ident = inner.next_stream_ident(step, stream_name);
        let payload = builder(ident);
        let plen = payload.len();
        inner.streams[pos].records.push(pb::StreamRecord {
            step: ident.step,
            attempt: ident.attempt,
            k: ident.k,
            payload,
        });
        inner.stream_bytes += plen;
        if inner.stream_bytes >= STREAM_BATCH_BYTES {
            inner.batch_streams();
        }
        drop(inner);
        self.state.kick_live.notify_one();
        Some(ident)
    }

    pub fn put_artifact(
        &self,
        closure_leaf: Option<&Leaf>,
        sha256: [u8; 32],
        content: Bytes,
        content_type: &str,
    ) -> Result<String, HandlerError> {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.cfg.wire_version < STREAMS_VERSION {
            return Err(TerminalError::with_code(
                500,
                format!(
                    "artifacts need a runtime speaking wire v{STREAMS_VERSION}; the peer speaks v{}",
                    inner.cfg.wire_version
                ),
            )
            .into());
        }
        let content_len = content.len();
        let msg = pb::ArtifactPutMessage {
            sha256: Bytes::copy_from_slice(&sha256),
            content: content.clone(),
            content_type: content_type.to_string(),
        };
        if content_len > ARTIFACT_MAX_BYTES || msg.encoded_len() > MAX_FRAME_LEN {
            return Err(TerminalError::with_code(
                413,
                format!(
                    "artifact of {content_len} bytes exceeds the {ARTIFACT_MAX_BYTES}-byte limit"
                ),
            )
            .into());
        }
        let sha_hex = hex_lower(&sha256);
        inner.artifacts_mem.insert(sha_hex.clone(), content);
        let frame = Frame::from_message(MessageType::ARTIFACT_PUT, 0, &msg);
        match closure_leaf {
            None => {
                if !inner.is_replaying() && !inner.is_dead() {
                    let epoch = inner.epoch;
                    inner.out.push(OutFrame { frame, epoch });
                }
            }
            Some(leaf) => {
                inner
                    .closure_puts
                    .entry(leaf.clone())
                    .or_default()
                    .push(frame);
            }
        }
        Ok(sha_hex)
    }

    pub async fn get_artifact(&self, sha256_hex: &str) -> Result<Bytes, HandlerError> {
        let sha_key = sha256_hex.to_ascii_lowercase();
        let (mem, fetcher, inv_id_hex) = {
            let inner = self.state.inner.lock().unwrap();
            (
                inner.artifacts_mem.get(&sha_key).cloned(),
                inner.cfg.fetch_artifact.clone(),
                hex_lower(&inner.info.id),
            )
        };
        if let Some(bytes) = mem {
            return Ok(bytes);
        }
        let Some(fetcher) = fetcher else {
            return Err(HandlerError::retryable(
                500,
                format!(
                    "artifact {sha256_hex} is not in this process's memory, and reading artifacts from the runtime is not configured"
                ),
                None,
            ));
        };
        struct PendingIoGuard(TurnHandle);
        impl Drop for PendingIoGuard {
            fn drop(&mut self) {
                let mut inner = self.0.state.inner.lock().unwrap();
                inner.pending_io = inner.pending_io.saturating_sub(1);
                drop(inner);
                self.0.state.wake_driver.notify_one();
            }
        }
        {
            self.state.inner.lock().unwrap().pending_io += 1;
        }
        let _io_guard = PendingIoGuard(self.clone());
        let bytes = fetcher(inv_id_hex, sha_key.clone())
            .await
            .map_err(|e| HandlerError::retryable(500, e, None))?;
        let actual_sha = hex_lower(&Sha256::digest(&bytes));
        if actual_sha != sha_key {
            return Err(HandlerError::retryable(
                500,
                format!("artifact {sha256_hex} content does not match its sha256"),
                None,
            ));
        }
        self.state
            .inner
            .lock()
            .unwrap()
            .artifacts_mem
            .insert(sha_key, bytes.clone());
        Ok(bytes)
    }

    // ── Polling / Waiter API for DurableFutures ──────────────────────────

    /// Checks whether `leaf` has been delivered (and returns its result).
    /// Also records segmented state read lineage for `GetState`.
    pub fn poll_leaf(
        &self,
        leaf: &Leaf,
        cancellable: bool,
        waiter_slot: &mut Option<u64>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<JournalResult, HandlerError>> {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.delivered.contains(leaf) {
            if let Some(wid) = waiter_slot.take() {
                inner.remove_waiter(wid);
            }
            return Poll::Ready(inner.read_delivered_leaf(leaf));
        }
        if inner.cancelled_runs.contains(leaf) {
            if let Some(wid) = waiter_slot.take() {
                inner.remove_waiter(wid);
            }
            return Poll::Ready(Err(TerminalError::cancelled().into()));
        }
        // Only cancel a wait once CANCEL has been delivered in journal order (or arrived
        // mid-turn), and only when NOT satisfiable from the journal (already-recorded
        // completions must still replay in journal order, docs/protocol-v1.md §8.7); for an
        // in-flight `ctx.run` of this turn wait until the closure itself returns
        // `RunOutcome::Cancelled`.
        let satisfiable_in_journal = inner.positions.contains_key(leaf);
        let is_own_run = inner.own_runs.contains_key(leaf);
        if cancellable && inner.cancel_delivered && !satisfiable_in_journal && !is_own_run {
            if let Some(wid) = waiter_slot.take() {
                inner.remove_waiter(wid);
            }
            return Poll::Ready(Err(TerminalError::cancelled().into()));
        }
        let tree = leaf.to_tree();
        inner.upsert_waiter(waiter_slot, tree, cancellable, cx.waker().clone());
        Poll::Pending
    }

    /// Polls a multi-leaf combinator (`all` or `race`).
    ///
    /// - For `all == true`: waits until EVERY leaf in `leaves` is delivered (or cancelled),
    ///   then returns all results in input order.
    /// - For `all == false` (`race` / `select`): waits until ANY leaf in `leaves` is delivered
    ///   (or cancelled), then picks the winner with the **lowest journal position**!
    pub fn poll_combinator(
        &self,
        leaves: &[Leaf],
        all: bool,
        cancellable: bool,
        waiter_slot: &mut Option<u64>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Result<(usize, Vec<JournalResult>), HandlerError>> {
        let mut inner = self.state.inner.lock().unwrap();
        if leaves.is_empty() {
            if let Some(wid) = waiter_slot.take() {
                inner.remove_waiter(wid);
            }
            return Poll::Ready(Ok((0, Vec::new())));
        }

        if all {
            if leaves.iter().all(|l| inner.delivered.contains(l)) {
                if let Some(wid) = waiter_slot.take() {
                    inner.remove_waiter(wid);
                }
                let mut out = Vec::with_capacity(leaves.len());
                for l in leaves {
                    match inner.read_delivered_leaf(l) {
                        Ok(r) => out.push(r),
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                return Poll::Ready(Ok((0, out)));
            }
        } else {
            // Race: pick the delivered leaf with the smallest journal position!
            let mut best: Option<(usize, usize)> = None;
            for (idx, l) in leaves.iter().enumerate() {
                if inner.delivered.contains(l) {
                    let pos = *inner.positions.get(l).unwrap_or(&usize::MAX);
                    if best.map_or(true, |(_, bpos)| pos < bpos) {
                        best = Some((idx, pos));
                    }
                }
            }
            if let Some((winner_idx, _)) = best {
                if let Some(wid) = waiter_slot.take() {
                    inner.remove_waiter(wid);
                }
                let res = inner.read_delivered_leaf(&leaves[winner_idx]);
                return Poll::Ready(res.map(|r| (winner_idx, vec![r])));
            }
        }

        let satisfiable_in_journal = if all {
            leaves.iter().all(|l| inner.positions.contains_key(l))
        } else {
            leaves.iter().any(|l| inner.positions.contains_key(l))
        };
        let has_own_run = leaves.iter().any(|l| inner.own_runs.contains_key(l));
        if leaves.iter().any(|l| inner.cancelled_runs.contains(l))
            || (cancellable && inner.cancel_delivered && !satisfiable_in_journal && !has_own_run)
        {
            if let Some(wid) = waiter_slot.take() {
                inner.remove_waiter(wid);
            }
            return Poll::Ready(Err(TerminalError::cancelled().into()));
        }

        let tree = build_combinator_tree(leaves, all);
        inner.upsert_waiter(waiter_slot, tree, cancellable, cx.waker().clone());
        Poll::Pending
    }

    pub fn remove_waiter(&self, waiter_id: u64) {
        self.state.inner.lock().unwrap().remove_waiter(waiter_id);
    }

    pub fn is_leaf_done(&self, leaf: &Leaf) -> bool {
        self.state.inner.lock().unwrap().delivered.contains(leaf)
    }

    pub fn leaf_journal_position(&self, leaf: &Leaf) -> Option<usize> {
        let inner = self.state.inner.lock().unwrap();
        if inner.delivered.contains(leaf) {
            inner.positions.get(leaf).copied()
        } else {
            None
        }
    }

    // ── Execution Driver ─────────────────────────────────────────────────

    /// Runs the handler future deterministically to completion or suspension, returning
    /// the remaining wire frames to send and metadata for `BIDI_STREAM` / `cairntest`.
    pub async fn execute(self, handler: HandlerFn, input: Bytes) -> TurnOutput {
        // Optional live loop for BIDI_STREAM (keepalives + mid-turn stream flush).
        let live_stop = Arc::new(Notify::new());
        let live_task = {
            let live_opt = self.state.inner.lock().unwrap().cfg.live.clone();
            live_opt.map(|live| {
                let turn = self.clone();
                let stop = live_stop.clone();
                tokio::spawn(async move {
                    turn.live_loop(live, stop).await;
                })
            })
        };

        let mut fut = handler(self.clone(), input);
        let woken = Arc::new(AtomicBool::new(true));
        let local_waker = Waker::from(Arc::new(FlagWaker {
            woken: woken.clone(),
            shared: self.state.clone(),
        }));
        let mut outcome: Option<HandlerResult<Bytes>> = None;

        'driver: loop {
            // 1. Poll handler future until quiescent, catching any handler panic.
            while woken.swap(false, Ordering::AcqRel) {
                let mut cx = TaskContext::from_waker(&local_waker);
                let poll_res = catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)));
                match poll_res {
                    Ok(Poll::Ready(res)) => {
                        outcome = Some(res);
                        break 'driver;
                    }
                    Ok(Poll::Pending) => {
                        if self.should_stop() {
                            break 'driver;
                        }
                    }
                    Err(payload) => {
                        outcome = Some(Err(HandlerError::retryable(
                            500,
                            format!("handler panicked: {}", panic_payload_message(&*payload)),
                            None,
                        )));
                        break 'driver;
                    }
                }
            }

            // 2. Drain finished closures.
            self.drain_finished();
            if self.should_stop() {
                break 'driver;
            }

            // 2b. Wait for any in-flight SDK-owned async I/O (e.g. `ctx.artifacts().get()`).
            let has_pending_io = self.state.inner.lock().unwrap().pending_io > 0;
            if has_pending_io {
                let notified = self.state.wake_driver.notified();
                let ready = woken.load(Ordering::Acquire)
                    || self.state.inner.lock().unwrap().pending_io == 0;
                if !ready {
                    notified.await;
                }
                continue;
            }

            // 3. Deliver next journal step if available.
            let delivered_any = {
                let mut inner = self.state.inner.lock().unwrap();
                if inner.next_delivery < inner.deliveries.len() {
                    let batch = inner.deliveries[inner.next_delivery].clone();
                    inner.next_delivery += 1;
                    inner.epoch += 1;
                    let mut delivered_cancel = false;
                    for leaf in batch {
                        if leaf == Leaf::SignalIndex(CANCEL_SIGNAL_INDEX) {
                            inner.cancel_delivered = true;
                            delivered_cancel = true;
                        }
                        inner.delivered.insert(leaf);
                    }
                    let mut wakers = inner.collect_satisfied_wakers();
                    if delivered_cancel {
                        wakers.extend(inner.collect_cancelled_wakers(true));
                    }
                    if !wakers.is_empty() {
                        woken.store(true, Ordering::Release);
                    }
                    drop(inner);
                    for w in wakers {
                        w.wake_by_ref();
                    }
                    true
                } else {
                    false
                }
            };
            if delivered_any {
                continue;
            }

            // 4. All journal deliveries exhausted: wait for inflight `ctx.run` closures.
            let has_inflight = {
                let mut inner = self.state.inner.lock().unwrap();
                inner.parked = true;
                inner.inflight_count > 0 || !inner.finished_runs.is_empty()
            };
            if has_inflight {
                let notified = self.state.wake_driver.notified();
                let already_ready = {
                    let inner = self.state.inner.lock().unwrap();
                    !inner.finished_runs.is_empty()
                        || inner.inflight_count == 0
                        || woken.load(Ordering::Acquire)
                };
                if !already_ready {
                    notified.await;
                }
                {
                    let mut inner = self.state.inner.lock().unwrap();
                    inner.parked = false;
                }
                self.drain_finished();
                if self.should_stop() {
                    break 'driver;
                }
                // Wake any waiter whose `ctx.run` returned `RunOutcome::Cancelled` or any
                // non-run cancellable wait when `CANCEL` arrived mid-turn.
                // Advance `epoch` because `parked = true` closed the prior epoch for `take_frames`.
                let cancel_wakers = {
                    let mut inner = self.state.inner.lock().unwrap();
                    let wakers = inner.collect_cancelled_wakers(inner.cancel_delivered);
                    if !wakers.is_empty() {
                        inner.epoch += 1;
                    }
                    wakers
                };
                if !cancel_wakers.is_empty() {
                    woken.store(true, Ordering::Release);
                    for w in cancel_wakers {
                        w.wake_by_ref();
                    }
                }
                continue;
            }

            // 4b. After all deliveries & closures are settled, check if CANCEL cancels any
            // remaining non-satisfiable cancellable waiter before suspending.
            if self.is_cancelled() {
                let cancel_wakers = {
                    let mut inner = self.state.inner.lock().unwrap();
                    inner.cancel_delivered = true;
                    let wakers = inner.collect_cancelled_wakers(true);
                    if !wakers.is_empty() {
                        inner.parked = false;
                        inner.epoch += 1;
                    }
                    wakers
                };
                if !cancel_wakers.is_empty() {
                    woken.store(true, Ordering::Release);
                    for w in cancel_wakers {
                        w.wake_by_ref();
                    }
                    continue;
                }
            }

            // 5. Quiescent, all journal deliveries delivered, all closures finished: suspend!
            // Strip already-delivered leaves from pending ALL waiters and flatten single-leaf nodes.
            {
                let mut inner = self.state.inner.lock().unwrap();
                let mut trees: Vec<SuspensionTree> = inner
                    .waiters
                    .iter()
                    .filter_map(|w| filter_pending_tree(&w.tree, &inner.delivered))
                    .collect();
                for &cid in inner.pending_runs.keys() {
                    trees.push(SuspensionTree::first_completion(cid));
                }
                if !trees.is_empty() {
                    inner.suspended_on = Some(SuspensionTree::merge(trees));
                }
            }
            break 'driver;
        }

        // Drop the handler future BEFORE finalizing, releasing any waiter registrations cleanly.
        drop(fut);

        // Wait for any still-running `ctx.run` closures (e.g., if handler returned early with an unawaited run).
        loop {
            let need_wait = {
                let inner = self.state.inner.lock().unwrap();
                inner.inflight_count > 0
            };
            if !need_wait {
                break;
            }
            let notified = self.state.wake_driver.notified();
            let done = {
                let inner = self.state.inner.lock().unwrap();
                inner.inflight_count == 0
            };
            if !done {
                notified.await;
            }
        }

        // Stop the live loop before finalizing.
        {
            let mut inner = self.state.inner.lock().unwrap();
            inner.live_closed = true;
        }
        live_stop.notify_one();
        if let Some(handle) = live_task {
            let _ = handle.await;
        }

        self.drain_finished();
        self.finalize(outcome)
    }

    fn drain_finished(&self) {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.finished_runs.is_empty() {
            return;
        }
        let mut done = std::mem::take(&mut inner.finished_runs);
        done.sort_by_key(|f| f.id);
        for f in done {
            let leaf = Leaf::Completion(f.id);
            let epoch = *inner.own_runs.get(&leaf).unwrap_or(&0);
            if let Some(c) = inner.undrained.get_mut(&epoch) {
                *c = c.saturating_sub(1);
            }
            let mut frames = inner.closure_puts.remove(&leaf).unwrap_or_default();
            let flags = if inner.cfg.request_ack {
                FLAG_REQUESTED_ACK
            } else {
                0
            };

            let (propose_msg, completed_msg) = match f.outcome {
                RunOutcome::Cancelled => {
                    inner.cancelled_runs.insert(leaf);
                    (None, None)
                }
                RunOutcome::Failure(fail) if fail.kind != FailureKind::Terminal => {
                    if inner.failed_with.is_none() {
                        inner.failed_with = Some(fail);
                    }
                    (None, None)
                }
                RunOutcome::Failure(fail) => {
                    let fl = pb::Failure {
                        code: fail.code,
                        message: fail.message,
                        metadata: Vec::new(),
                    };
                    (
                        Some(pb::ProposeRunCompletionMessage {
                            result_completion_id: f.id,
                            result: Some(pb::propose_run_completion_message::Result::Failure(
                                fl.clone(),
                            )),
                        }),
                        Some(pb::RunCompletionNotificationMessage {
                            completion_id: f.id,
                            result: Some(pb::run_completion_notification_message::Result::Failure(
                                fl,
                            )),
                        }),
                    )
                }
                RunOutcome::Value(val) => {
                    let seg = inner.segmented_for(val.clone());
                    let mut prop = if is_segmented(&seg) {
                        pb::ProposeRunCompletionMessage {
                            result_completion_id: f.id,
                            result: Some(
                                pb::propose_run_completion_message::Result::SegmentedValue(seg),
                            ),
                        }
                    } else {
                        pb::ProposeRunCompletionMessage {
                            result_completion_id: f.id,
                            result: Some(pb::propose_run_completion_message::Result::Value(
                                val.clone(),
                            )),
                        }
                    };
                    let mut comp = pb::RunCompletionNotificationMessage {
                        completion_id: f.id,
                        result: Some(pb::run_completion_notification_message::Result::Value(
                            pb::Value {
                                content: val.clone(),
                                ..pb::Value::default()
                            },
                        )),
                    };
                    if prop.encoded_len() > MAX_FRAME_LEN {
                        let fl = pb::Failure {
                            code: 413,
                            message: frame_too_large_msg("Run result", val.len()),
                            metadata: Vec::new(),
                        };
                        prop = pb::ProposeRunCompletionMessage {
                            result_completion_id: f.id,
                            result: Some(pb::propose_run_completion_message::Result::Failure(
                                fl.clone(),
                            )),
                        };
                        comp = pb::RunCompletionNotificationMessage {
                            completion_id: f.id,
                            result: Some(pb::run_completion_notification_message::Result::Failure(
                                fl,
                            )),
                        };
                    }
                    (Some(prop), Some(comp))
                }
            };

            if let (Some(prop), Some(comp)) = (propose_msg, completed_msg) {
                frames.push(Frame::from_message(
                    MessageType::PROPOSE_RUN_COMPLETION,
                    flags,
                    &prop,
                ));
                inner.pending_runs.insert(
                    f.id,
                    Frame::from_message(MessageType::RUN_COMPLETION, 0, &comp),
                );
            }
            if !frames.is_empty() {
                inner.proposals.push(Proposal {
                    id: f.id,
                    epoch,
                    frames,
                });
            }
        }
        let wanted = inner.stream_wanted;
        drop(inner);
        if wanted {
            self.state.kick_live.notify_one();
        }
    }

    async fn flush_live(&self, live: &LiveSink) -> bool {
        let head = {
            let mut inner = self.state.inner.lock().unwrap();
            if inner.live_closed {
                return false;
            }
            inner.take_frames(false)
        };
        if !head.is_empty() && live.tx.send(head).await.is_err() {
            return false;
        }
        true
    }

    async fn flush_streams_live(&self, live: &LiveSink) -> bool {
        let batch = {
            let mut inner = self.state.inner.lock().unwrap();
            if inner.live_closed {
                return false;
            }
            if !inner.finished_runs.is_empty() {
                inner.stream_wanted = true;
                drop(inner);
                self.state.wake_driver.notify_one();
                return true;
            }
            inner.stream_wanted = false;
            inner.batch_streams();
            let sframes = std::mem::take(&mut inner.stream_frames);
            if sframes.is_empty() {
                return true;
            }
            let mut batch = inner.take_frames(true);
            batch.extend(sframes);
            batch
        };
        live.tx.send(batch).await.is_ok()
    }

    async fn live_loop(&self, live: LiveSink, stop: Arc<Notify>) {
        let interval = live.keepalive;
        let mut early_deadline: Option<tokio::time::Instant> = None;
        let mut beat_deadline: Option<tokio::time::Instant> = None;
        let mut batch_deadline: Option<tokio::time::Instant> = None;

        loop {
            let next_early = early_deadline;
            let next_beat = beat_deadline;
            let next_batch = batch_deadline;

            tokio::select! {
                _ = stop.notified() => return,
                _ = self.state.kick_live.notified() => {}
                _ = sleep_until_opt(next_early) => {
                    early_deadline = None;
                    if !self.flush_live(&live).await {
                        return;
                    }
                    if let Some(iv) = interval {
                        beat_deadline = Some(tokio::time::Instant::now() + iv);
                    }
                }
                _ = sleep_until_opt(next_beat) => {
                    if let Some(iv) = interval {
                        beat_deadline = Some(tokio::time::Instant::now() + iv);
                    }
                    let alive = !self.state.inner.lock().unwrap().live_closed;
                    if alive
                        && live
                            .tx
                            .send(vec![Frame::new(MessageType::KEEPALIVE, 0, Bytes::new())])
                            .await
                            .is_err()
                    {
                        return;
                    }
                }
                _ = sleep_until_opt(next_batch) => {
                    batch_deadline = None;
                    if !self.flush_streams_live(&live).await {
                        return;
                    }
                }
            }

            let (running, full, pending, wanted) = {
                let inner = self.state.inner.lock().unwrap();
                if inner.live_closed {
                    return;
                }
                (
                    inner.inflight_count > 0,
                    !inner.stream_frames.is_empty(),
                    !inner.streams.is_empty(),
                    inner.stream_wanted,
                )
            };

            match interval {
                Some(iv) if !iv.is_zero() => {
                    if !running {
                        early_deadline = None;
                        beat_deadline = None;
                    } else if early_deadline.is_none() && beat_deadline.is_none() {
                        early_deadline =
                            Some(tokio::time::Instant::now() + RUN_EARLY_FLUSH.min(iv));
                    }
                }
                _ => {}
            }

            if full || wanted {
                batch_deadline = None;
                if !self.flush_streams_live(&live).await {
                    return;
                }
            } else if pending && batch_deadline.is_none() {
                batch_deadline = Some(tokio::time::Instant::now() + STREAM_BATCH_WAIT);
            }
        }
    }

    fn finalize(self, outcome: Option<HandlerResult<Bytes>>) -> TurnOutput {
        let mut inner = self.state.inner.lock().unwrap();
        if inner.suspended_on.is_none() && !inner.pending_runs.is_empty() {
            let trees: Vec<SuspensionTree> = inner
                .pending_runs
                .keys()
                .map(|&cid| SuspensionTree::first_completion(cid))
                .collect();
            inner.suspended_on = Some(SuspensionTree::merge(trees));
        }

        let end_frames = inner.compute_ending(outcome);
        inner.end_frames = end_frames.clone();
        inner.ended = true;
        let mut frames = inner.take_frames(false);
        inner.batch_streams();
        frames.extend(std::mem::take(&mut inner.stream_frames));
        frames.extend(end_frames.iter().cloned());

        let mut commands: Vec<Frame> = inner
            .out
            .iter()
            .filter(|f| f.frame.ty.is_command())
            .map(|f| f.frame.clone())
            .collect();
        for f in &inner.end_frames {
            if f.ty.is_command() {
                commands.push(f.clone());
            }
        }

        let suspension = if inner
            .end_frames
            .last()
            .is_some_and(|f| f.ty == MessageType::SUSPENSION)
        {
            inner.suspended_on.clone()
        } else {
            None
        };

        TurnOutput {
            frames,
            commands,
            suspension,
            proposed: inner.pending_runs.clone(),
        }
    }
}

/// Output produced by executing a single turn.
#[derive(Clone, Debug)]
pub struct TurnOutput {
    /// Frames remaining to write on the wire for this turn.
    pub frames: Vec<Frame>,
    /// All command frames (`0x04xx`) emitted during this turn (for BIDI local journal).
    pub commands: Vec<Frame>,
    /// Suspension tree if the turn ended with `Suspension`.
    pub suspension: Option<SuspensionTree>,
    /// `RunCompletion` frames prepared for each `ProposeRunCompletion` emitted in this turn.
    pub proposed: HashMap<u32, Frame>,
}

/// Scope passed into `ctx.run` closures for side-channel streams, logs, traces, artifacts, and cancellation.
#[derive(Clone)]
pub struct RunScope {
    turn: TurnHandle,
    leaf: Leaf,
    cancel_rx: tokio::sync::watch::Receiver<bool>,
    span_stack: Arc<Mutex<Vec<String>>>,
}

impl RunScope {
    pub fn attempt(&self) -> u32 {
        self.turn.info().attempt
    }

    pub fn now_ms(&self) -> i64 {
        self.turn.now_ms()
    }

    pub fn log_level(&self) -> LogLevel {
        self.turn.log_level()
    }

    pub fn invocation_id_hex(&self) -> String {
        self.turn.invocation_id_hex()
    }

    pub fn is_stopping(&self) -> bool {
        self.turn.is_stopping()
    }

    pub fn current_span(&self) -> Option<String> {
        self.span_stack.lock().unwrap().last().cloned()
    }

    pub fn push_span(&self, span_id: String) {
        self.span_stack.lock().unwrap().push(span_id);
    }

    pub fn pop_span(&self, span_id: &str) {
        let mut stack = self.span_stack.lock().unwrap();
        if let Some(pos) = stack.iter().rposition(|s| s == span_id) {
            stack.remove(pos);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancel_rx.borrow()
    }

    pub async fn cancelled(&mut self) {
        if *self.cancel_rx.borrow() {
            return;
        }
        loop {
            match self.cancel_rx.changed().await {
                Ok(()) => {
                    if *self.cancel_rx.borrow() {
                        return;
                    }
                }
                Err(_) => {
                    // Sender dropped (non-cancellable run): wait forever.
                    if *self.cancel_rx.borrow() {
                        return;
                    }
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    pub fn append_stream(
        &self,
        stream_name: &str,
        durable: bool,
        build_payload: Option<Box<dyn FnOnce(StreamRecordIdent) -> Bytes>>,
    ) -> Option<StreamRecordIdent> {
        self.turn
            .append_stream(stream_name, durable, Some(&self.leaf), build_payload)
    }

    pub fn put_artifact(
        &self,
        sha256: [u8; 32],
        content: Bytes,
        content_type: &str,
    ) -> Result<String, HandlerError> {
        self.turn
            .put_artifact(Some(&self.leaf), sha256, content, content_type)
    }

    pub async fn get_artifact(&self, sha256_hex: &str) -> Result<Bytes, HandlerError> {
        self.turn.get_artifact(sha256_hex).await
    }
}

impl TurnInner {
    fn alloc_id(&mut self) -> u32 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn peek_type(&self) -> Option<MessageType> {
        self.journaled.get(self.cursor).map(|f| f.ty)
    }

    fn is_replaying(&self) -> bool {
        self.replay_only || self.cursor < self.journaled.len()
    }

    fn is_dead(&self) -> bool {
        self.suspended_on.is_some()
            || self.failed_with.is_some()
            || self.mismatch.is_some()
            || self.replay_stop.is_some()
            || self.continue_as_new.is_some()
    }

    fn stamp(&self, key: &str) -> WriteStamp {
        WriteStamp {
            writes: *self.writes.get(key).unwrap_or(&0),
            clears: self.clears,
        }
    }

    fn record_seen(
        &mut self,
        leaf: Leaf,
        stored: StoredResult,
        at: usize,
        last_at: Option<usize>,
    ) -> Option<usize> {
        if self.positions.contains_key(&leaf) {
            return last_at;
        }
        self.positions.insert(leaf.clone(), at);
        self.results.insert(leaf.clone(), stored);
        if last_at == Some(at) {
            if let Some(last) = self.deliveries.last_mut() {
                last.push(leaf);
            }
        } else {
            self.deliveries.push(vec![leaf]);
        }
        Some(at)
    }

    fn command<F>(
        &mut self,
        ty: MessageType,
        check_name: Option<&str>,
        build: F,
    ) -> Result<Option<Frame>, HandlerError>
    where
        F: FnOnce() -> Vec<u8>,
    {
        if self.is_dead() {
            return Err(HandlerError::from(TurnStopped));
        }
        let at = self.cursor;
        self.cursor += 1;
        if at < self.journaled.len() {
            let j = self.journaled[at].clone();
            if j.ty != ty {
                return Err(self.diverged(
                    at,
                    j.ty.upper_name(),
                    ty.upper_name(),
                    format!(
                        "entry {at}: journal has {}, current code produced {}",
                        j.ty.upper_name(),
                        ty.upper_name()
                    ),
                ));
            }
            if let Some(expected_name) = check_name {
                let was = entry_name_of(&j.payload);
                if was != expected_name {
                    let exp = format!("{} {}", ty.upper_name(), json_quote(&was));
                    let got = format!("{} {}", ty.upper_name(), json_quote(expected_name));
                    return Err(self.diverged(
                        at,
                        exp.clone(),
                        got.clone(),
                        format!("entry {at}: journal has {exp}, current code produced {got}"),
                    ));
                }
            }
            let current = build();
            if let Some(field) = command_diff(ty, &j.payload, &current) {
                let exp = format!(
                    "{} {}",
                    ty.upper_name(),
                    json_quote(&entry_name_of(&j.payload))
                );
                let got = format!(
                    "{} {}",
                    ty.upper_name(),
                    json_quote(&entry_name_of(&current))
                );
                return Err(self.diverged(
                    at,
                    exp.clone(),
                    got.clone(),
                    format!(
                        "entry {at}: journal has {exp}, current code produced {got} (field {field} differs)"
                    ),
                ));
            }
            return Ok(Some(j));
        }

        if self.replay_only {
            self.replay_stop = Some(at);
            return Err(HandlerError::from(TurnStopped));
        }

        let payload = build();
        if payload.len() > MAX_FRAME_LEN {
            return Err(TerminalError::with_code(
                413,
                frame_too_large_msg(&ty.to_string(), payload.len()),
            )
            .into());
        }
        let epoch = self.epoch;
        self.out.push(OutFrame {
            frame: Frame::new(ty, 0, payload),
            epoch,
        });
        Ok(None)
    }

    fn diverged(
        &mut self,
        at: usize,
        expected: String,
        got: String,
        message: String,
    ) -> HandlerError {
        self.mismatch_at = Some(MismatchAt { at, expected, got });
        self.mismatch = Some(message);
        HandlerError::from(TurnStopped)
    }

    fn read_delivered_leaf(&mut self, leaf: &Leaf) -> Result<JournalResult, HandlerError> {
        let stored = self.results.get(leaf).cloned().unwrap_or(StoredResult {
            result: JournalResult::Void,
            value_error: None,
            segmented: None,
        });
        if let Some(read) = self.lazy_reads.remove(leaf) {
            if read.stamp == self.stamp(&read.key)
                && stored.value_error.is_none()
                && !matches!(stored.result, JournalResult::Failure { .. })
            {
                if let Some(ref seg) = stored.segmented {
                    self.known_segmented.insert(read.key, seg.clone());
                } else {
                    self.known_segmented.remove(&read.key);
                }
            }
        }
        if let Some(err) = stored.value_error {
            return Err(HandlerError::from(err));
        }
        Ok(stored.result)
    }

    fn segmented_for(&self, bytes: Bytes) -> pb::Value {
        if self.cfg.wire_version < WIRE_SEGMENTED {
            return pb::Value {
                content: bytes,
                ..pb::Value::default()
            };
        }
        let Some(ref session) = self.cfg.values else {
            return pb::Value {
                content: bytes,
                ..pb::Value::default()
            };
        };
        let refs = session.reuse_for(&bytes);
        build_segmented_value(bytes, refs)
    }

    fn upsert_waiter(
        &mut self,
        slot: &mut Option<u64>,
        tree: SuspensionTree,
        cancellable: bool,
        waker: Waker,
    ) {
        if let Some(id) = *slot {
            if let Some(w) = self.waiters.iter_mut().find(|w| w.id == id) {
                w.tree = tree;
                w.cancellable = cancellable;
                w.waker = Some(waker);
                return;
            }
        }
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        *slot = Some(id);
        self.waiters.push(PendingWaiter {
            id,
            tree,
            cancellable,
            waker: Some(waker),
        });
    }

    fn remove_waiter(&mut self, id: u64) {
        if let Some(pos) = self.waiters.iter().position(|w| w.id == id) {
            self.waiters.remove(pos);
        }
    }

    fn collect_satisfied_wakers(&self) -> Vec<Waker> {
        self.waiters
            .iter()
            .filter(|w| {
                w.tree.is_satisfied(
                    |c| self.delivered.contains(&Leaf::Completion(c)),
                    |s| self.delivered.contains(&Leaf::SignalIndex(s)),
                    |n| self.delivered.contains(&Leaf::SignalName(n.to_string())),
                )
            })
            .filter_map(|w| w.waker.clone())
            .collect()
    }

    fn collect_cancelled_wakers(&self, is_cancelled: bool) -> Vec<Waker> {
        self.waiters
            .iter()
            .filter(|w| {
                let has_cancelled_run = w
                    .tree
                    .completions
                    .iter()
                    .any(|&c| self.cancelled_runs.contains(&Leaf::Completion(c)));
                if has_cancelled_run {
                    return true;
                }
                if !is_cancelled || !w.cancellable {
                    return false;
                }
                let satisfiable = w.tree.is_satisfied(
                    |c| self.positions.contains_key(&Leaf::Completion(c)),
                    |s| self.positions.contains_key(&Leaf::SignalIndex(s)),
                    |n| {
                        self.positions
                            .contains_key(&Leaf::SignalName(n.to_string()))
                    },
                );
                let has_own_run = w
                    .tree
                    .completions
                    .iter()
                    .any(|&c| self.own_runs.contains_key(&Leaf::Completion(c)));
                !satisfiable && !has_own_run
            })
            .filter_map(|w| w.waker.clone())
            .collect()
    }

    fn next_stream_ident(&mut self, step: u32, name: &str) -> StreamRecordIdent {
        let key = (step, name.to_string());
        let k = *self.stream_k.get(&key).unwrap_or(&0);
        self.stream_k.insert(key, k + 1);
        StreamRecordIdent {
            step,
            attempt: self.info.attempt,
            k,
        }
    }

    fn batch_streams(&mut self) {
        let pending = std::mem::take(&mut self.streams);
        for s in pending {
            if s.records.is_empty() {
                let frame = Frame::from_message(
                    MessageType::STREAM_APPEND,
                    0,
                    &pb::StreamAppendMessage {
                        name: s.name,
                        durable: s.durable,
                        records: Vec::new(),
                        close: s.close,
                    },
                );
                self.stream_frames.push(frame);
                continue;
            }
            let mut chunk: Vec<pb::StreamRecord> = Vec::new();
            for rec in s.records {
                if !chunk.is_empty() {
                    let probe = pb::StreamAppendMessage {
                        name: s.name.clone(),
                        durable: s.durable,
                        records: chunk.clone(),
                        close: false,
                    };
                    if probe.encoded_len() + rec.encoded_len() + 16 > MAX_FRAME_LEN {
                        self.stream_frames.push(Frame::from_message(
                            MessageType::STREAM_APPEND,
                            0,
                            &probe,
                        ));
                        chunk.clear();
                    }
                }
                let single_msg = pb::StreamAppendMessage {
                    name: s.name.clone(),
                    durable: s.durable,
                    records: vec![rec.clone()],
                    close: false,
                };
                if single_msg.encoded_len() > MAX_FRAME_LEN {
                    tracing::warn!(
                        stream = %s.name,
                        bytes = rec.payload.len(),
                        "dropping stream record exceeding MAX_FRAME_LEN"
                    );
                    continue;
                }
                chunk.push(rec);
            }
            if !chunk.is_empty() || s.close {
                self.stream_frames.push(Frame::from_message(
                    MessageType::STREAM_APPEND,
                    0,
                    &pb::StreamAppendMessage {
                        name: s.name,
                        durable: s.durable,
                        records: chunk,
                        close: s.close,
                    },
                ));
            }
        }
        self.stream_bytes = 0;
    }

    fn take_frames(&mut self, force: bool) -> Vec<Frame> {
        let mut out = Vec::new();
        self.proposals
            .sort_by(|a, b| a.epoch.cmp(&b.epoch).then_with(|| a.id.cmp(&b.id)));
        let mut n = 0;
        while n < self.proposals.len() && self.proposals[n].epoch < self.w_epoch {
            out.extend(self.proposals[n].frames.iter().cloned());
            n += 1;
        }
        self.proposals.drain(..n);

        loop {
            while self.w_out < self.out.len() && self.out[self.w_out].epoch == self.w_epoch {
                out.push(self.out[self.w_out].frame.clone());
                self.w_out += 1;
            }
            let closed = self.w_epoch < self.epoch || self.parked || self.ended;
            let undrained = *self.undrained.get(&self.w_epoch).unwrap_or(&0);
            if !closed || (undrained > 0 && !force) {
                return out;
            }
            let mut n = 0;
            while n < self.proposals.len() && self.proposals[n].epoch == self.w_epoch {
                out.extend(self.proposals[n].frames.iter().cloned());
                n += 1;
            }
            self.proposals.drain(..n);
            if self.w_epoch >= self.epoch {
                return out;
            }
            self.w_epoch += 1;
        }
    }

    fn compute_ending(&mut self, outcome: Option<HandlerResult<Bytes>>) -> Vec<Frame> {
        if let Some(ref f) = self.failed_with {
            if self.mismatch.is_none() && !self.replay_only {
                let behavior = if f.kind == FailureKind::Pause {
                    pb::ErrorBehavior::Pause
                } else {
                    pb::ErrorBehavior::Retry
                };
                return vec![error_frame(
                    f.code,
                    &f.message,
                    behavior,
                    f.retry_after.map(|d| d.as_millis() as u64),
                )];
            }
        }
        if let Some(ref input) = self.continue_as_new {
            if self.mismatch.is_none() && !self.replay_only {
                return vec![Frame::from_message(
                    MessageType::CONTINUE_AS_NEW,
                    0,
                    &pb::ContinueAsNewMessage {
                        input: input.clone(),
                    },
                )];
            }
        }
        if self.replay_only {
            if let Some(ref msg) = self.mismatch {
                let mut report = pb::ReplayReportMessage {
                    mismatch: true,
                    message: msg.clone(),
                    ..pb::ReplayReportMessage::default()
                };
                if let Some(ref m) = self.mismatch_at {
                    report.matched = m.at as u32;
                    report.expected = m.expected.clone();
                    report.got = m.got.clone();
                }
                return vec![Frame::from_message(MessageType::REPLAY_REPORT, 0, &report)];
            }
            if let Some(stop_at) = self.replay_stop {
                return vec![Frame::from_message(
                    MessageType::REPLAY_REPORT,
                    0,
                    &pb::ReplayReportMessage {
                        matched: stop_at as u32,
                        ..pb::ReplayReportMessage::default()
                    },
                )];
            }
            if self.continue_as_new.is_some() {
                return vec![Frame::from_message(
                    MessageType::REPLAY_REPORT,
                    0,
                    &pb::ReplayReportMessage {
                        matched: self.cursor as u32,
                        ..pb::ReplayReportMessage::default()
                    },
                )];
            }
        }
        if let Some(ref msg) = self.mismatch {
            return vec![error_frame(
                JOURNAL_MISMATCH,
                msg,
                pb::ErrorBehavior::Pause,
                None,
            )];
        }
        if let Some(ref tree) = self.suspended_on {
            return vec![Frame::from_message(
                MessageType::SUSPENSION,
                0,
                &tree.to_message(),
            )];
        }

        match outcome {
            Some(Ok(bytes)) => {
                let val = self.segmented_for(bytes.clone());
                let mut msg = pb::OutputCommandMessage {
                    name: "output".to_string(),
                    result: Some(pb::output_command_message::Result::Value(val)),
                };
                if msg.encoded_len() > MAX_FRAME_LEN {
                    msg.result = Some(pb::output_command_message::Result::Failure(pb::Failure {
                        code: 413,
                        message: frame_too_large_msg("handler output", bytes.len()),
                        metadata: Vec::new(),
                    }));
                }
                self.terminate_with_output(msg)
            }
            Some(Err(err)) => {
                let f = err.into_failure();
                match f.kind {
                    FailureKind::Terminal => {
                        let msg = pb::OutputCommandMessage {
                            name: "output".to_string(),
                            result: Some(pb::output_command_message::Result::Failure(
                                pb::Failure {
                                    code: f.code,
                                    message: f.message,
                                    metadata: Vec::new(),
                                },
                            )),
                        };
                        self.terminate_with_output(msg)
                    }
                    FailureKind::Pause => vec![error_frame(
                        f.code,
                        &f.message,
                        pb::ErrorBehavior::Pause,
                        None,
                    )],
                    FailureKind::Retryable => vec![error_frame(
                        f.code,
                        &f.message,
                        pb::ErrorBehavior::Retry,
                        f.retry_after.map(|d| d.as_millis() as u64),
                    )],
                }
            }
            None => vec![error_frame(
                500,
                "cairn: the turn ended without an outcome",
                pb::ErrorBehavior::Retry,
                None,
            )],
        }
    }

    fn terminate_with_output(&mut self, output: pb::OutputCommandMessage) -> Vec<Frame> {
        let at = self.cursor;
        self.cursor += 1;
        if at < self.journaled.len() {
            let j = &self.journaled[at];
            if j.ty != MessageType::OUTPUT {
                let exp = j.ty.upper_name();
                let got = MessageType::OUTPUT.upper_name();
                let msg = format!("entry {at}: journal has {exp}, current code produced {got}");
                self.mismatch = Some(msg.clone());
                self.mismatch_at = Some(MismatchAt {
                    at,
                    expected: exp.clone(),
                    got: got.clone(),
                });
                if self.replay_only {
                    return vec![Frame::from_message(
                        MessageType::REPLAY_REPORT,
                        0,
                        &pb::ReplayReportMessage {
                            matched: at as u32,
                            mismatch: true,
                            expected: exp,
                            got,
                            message: msg,
                        },
                    )];
                }
                return vec![error_frame(
                    JOURNAL_MISMATCH,
                    &msg,
                    pb::ErrorBehavior::Pause,
                    None,
                )];
            }
            return vec![Frame::new(MessageType::END, 0, Bytes::new())];
        }
        if self.replay_only {
            return vec![Frame::from_message(
                MessageType::REPLAY_REPORT,
                0,
                &pb::ReplayReportMessage {
                    matched: at as u32,
                    ..pb::ReplayReportMessage::default()
                },
            )];
        }
        vec![
            Frame::from_message(MessageType::OUTPUT, 0, &output),
            Frame::new(MessageType::END, 0, Bytes::new()),
        ]
    }
}

/// Runs a complete `REQUEST_RESPONSE` turn from raw request bytes to raw response bytes.
pub async fn request_response(handler: HandlerFn, req_body: Bytes, mut cfg: TurnConfig) -> Bytes {
    let frames = match decode_frames(req_body) {
        Ok(f) => f,
        Err(e) => return encode_frames(&protocol_violation(&format!("invalid request body: {e}"))),
    };
    let Some(first) = frames.first() else {
        return encode_frames(&protocol_violation("the first message must be Start"));
    };
    if first.ty != MessageType::START {
        return encode_frames(&protocol_violation("the first message must be Start"));
    }
    let start = match pb::StartMessage::decode(first.payload.clone()) {
        Ok(s) => s,
        Err(e) => return encode_frames(&protocol_violation(&format!("invalid Start: {e}"))),
    };

    // REQUEST_RESPONSE never sets REQUESTED_ACK (docs/protocol-v1.md §4).
    cfg.request_ack = false;

    if let Some(ref values) = cfg.values {
        values.add_urls(&start.segment_urls);
        for f in &frames[1..] {
            if let Err(e) = values.admit_frame(f).await {
                if let Some(ref detail) = e.detail {
                    tracing::warn!(
                        detail = %detail,
                        "cairn: a segment of a large value could not be read; the turn will be retried"
                    );
                }
                return encode_frames(&[value_failure(&e)]);
            }
        }
    }

    let entries = journal_entries(&frames[1..]);
    let (turn, input) = TurnHandle::new(&start, &entries, cfg);
    let out = turn.execute(handler, input).await;
    encode_frames(&out.frames)
}

/// Keeps only journal entries (commands and notifications), filtering out side-channel
/// frames and acks so entry indices never shift.
pub fn journal_entries(frames: &[Frame]) -> Vec<Frame> {
    frames
        .iter()
        .filter(|f| {
            !f.ty.is_side_channel()
                && !matches!(
                    f.ty,
                    MessageType::COMMAND_ACK | MessageType::PROPOSE_RUN_COMPLETION_ACK
                )
        })
        .cloned()
        .collect()
}

pub fn protocol_violation(message: &str) -> Vec<Frame> {
    vec![error_frame(
        PROTOCOL_VIOLATION,
        message,
        pb::ErrorBehavior::Fail,
        None,
    )]
}

pub fn value_failure(err: &SegmentedValueError) -> Frame {
    error_frame(
        500,
        &format!("segmented value: {}", err.message),
        pb::ErrorBehavior::Retry,
        None,
    )
}

pub fn error_frame(
    code: u32,
    message: &str,
    behavior: pb::ErrorBehavior,
    next_retry_delay_ms: Option<u64>,
) -> Frame {
    Frame::from_message(
        MessageType::ERROR,
        0,
        &pb::ErrorMessage {
            code,
            message: message.to_string(),
            next_retry_delay: next_retry_delay_ms.filter(|&d| d > 0),
            behavior: behavior as i32,
            ..pb::ErrorMessage::default()
        },
    )
}

// ── Helpers ──────────────────────────────────────────────────────────────

struct FlagWaker {
    woken: Arc<AtomicBool>,
    shared: Arc<TurnShared>,
}

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.shared.wake_driver.notify_one();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.shared.wake_driver.notify_one();
    }
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Filters already-delivered leaves out of a pending wait tree and flattens single-leaf
/// `ALL` nodes to canonical `FIRST` nodes (matching `sdk/go/internal/turn/wait.go`).
fn filter_pending_tree(tree: &SuspensionTree, delivered: &HashSet<Leaf>) -> Option<SuspensionTree> {
    if !tree.all {
        if tree.is_satisfied(
            |c| delivered.contains(&Leaf::Completion(c)),
            |s| delivered.contains(&Leaf::SignalIndex(s)),
            |n| delivered.contains(&Leaf::SignalName(n.to_string())),
        ) {
            return None;
        }
        return Some(tree.clone());
    }
    let completions: Vec<u32> = tree
        .completions
        .iter()
        .copied()
        .filter(|&c| !delivered.contains(&Leaf::Completion(c)))
        .collect();
    let signals: Vec<u32> = tree
        .signals
        .iter()
        .copied()
        .filter(|&s| !delivered.contains(&Leaf::SignalIndex(s)))
        .collect();
    let names: Vec<String> = tree
        .names
        .iter()
        .filter(|n| !delivered.contains(&Leaf::SignalName((*n).clone())))
        .cloned()
        .collect();
    let nested: Vec<SuspensionTree> = tree
        .nested
        .iter()
        .filter_map(|child| filter_pending_tree(child, delivered))
        .collect();
    let total = completions.len() + signals.len() + names.len() + nested.len();
    if total == 0 {
        return None;
    }
    if total == 1 && nested.len() == 1 {
        return nested.into_iter().next();
    }
    Some(SuspensionTree {
        all: total > 1,
        completions,
        signals,
        names,
        nested,
    })
}

async fn sleep_until_opt(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending::<()>().await,
    }
}

fn build_combinator_tree(leaves: &[Leaf], all: bool) -> SuspensionTree {
    let mut tree = SuspensionTree {
        all,
        ..SuspensionTree::default()
    };
    for l in leaves {
        match l {
            Leaf::Completion(c) => tree.completions.push(*c),
            Leaf::SignalIndex(s) => tree.signals.push(*s),
            Leaf::SignalName(n) => tree.names.push(n.clone()),
        }
    }
    tree
}

fn resolve_value(
    v: &pb::Value,
    frame: &Frame,
    session: Option<&ValuesSession>,
) -> Result<(Bytes, Option<AssembledValue>), SegmentedValueError> {
    if is_segmented(v) {
        if let Some(s) = session {
            if let Some(a) = s.of(frame) {
                return Ok((a.bytes.clone(), Some(a)));
            }
        }
        return Err(SegmentedValueError::new(ERR_NOT_ASSEMBLED));
    }
    Ok((v.content.clone(), None))
}

fn stored_from_value(
    v: &pb::Value,
    frame: &Frame,
    session: Option<&ValuesSession>,
) -> StoredResult {
    match resolve_value(v, frame, session) {
        Ok((bytes, seg)) => StoredResult {
            result: JournalResult::Value(bytes),
            value_error: None,
            segmented: seg,
        },
        Err(err) => StoredResult {
            result: JournalResult::Void,
            value_error: Some(err),
            segmented: None,
        },
    }
}

fn stored_from_failure(f: &pb::Failure) -> StoredResult {
    StoredResult {
        result: JournalResult::Failure {
            code: f.code,
            message: f.message.clone(),
        },
        value_error: None,
        segmented: None,
    }
}

fn stored_void() -> StoredResult {
    StoredResult {
        result: JournalResult::Void,
        value_error: None,
        segmented: None,
    }
}

fn stored_from_signal(
    sig: &pb::SignalNotificationMessage,
    frame: &Frame,
    session: Option<&ValuesSession>,
) -> StoredResult {
    match sig.result {
        Some(pb::signal_notification_message::Result::Value(ref v)) => {
            stored_from_value(v, frame, session)
        }
        Some(pb::signal_notification_message::Result::Failure(ref f)) => stored_from_failure(f),
        _ => stored_void(),
    }
}

fn stored_from_notification(
    msg: &Message,
    frame: &Frame,
    session: Option<&ValuesSession>,
) -> Option<(u32, StoredResult)> {
    Some(match msg {
        Message::GetStateCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::get_state_completion_notification_message::Result::Value(ref v)) => {
                    stored_from_value(v, frame, session)
                }
                _ => stored_void(),
            },
        ),
        Message::GetStateKeysCompletion(m) => {
            let keys = m
                .state_keys
                .as_ref()
                .map(|sk| {
                    sk.keys
                        .iter()
                        .map(|k| String::from_utf8_lossy(k).into_owned())
                        .collect()
                })
                .unwrap_or_default();
            (
                m.completion_id,
                StoredResult {
                    result: JournalResult::StateKeys(keys),
                    value_error: None,
                    segmented: None,
                },
            )
        }
        Message::GetPromiseCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::get_promise_completion_notification_message::Result::Value(ref v)) => {
                    stored_from_value(v, frame, session)
                }
                Some(pb::get_promise_completion_notification_message::Result::Failure(ref f)) => {
                    stored_from_failure(f)
                }
                None => stored_void(),
            },
        ),
        Message::PeekPromiseCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::peek_promise_completion_notification_message::Result::Value(ref v)) => {
                    stored_from_value(v, frame, session)
                }
                Some(pb::peek_promise_completion_notification_message::Result::Failure(ref f)) => {
                    stored_from_failure(f)
                }
                _ => stored_void(),
            },
        ),
        Message::CompletePromiseCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::complete_promise_completion_notification_message::Result::Failure(
                    ref f,
                )) => stored_from_failure(f),
                _ => stored_void(),
            },
        ),
        Message::SleepCompletion(m) => (m.completion_id, stored_void()),
        Message::CallCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::call_completion_notification_message::Result::Value(ref v)) => {
                    stored_from_value(v, frame, session)
                }
                Some(pb::call_completion_notification_message::Result::Failure(ref f)) => {
                    stored_from_failure(f)
                }
                None => stored_void(),
            },
        ),
        Message::CallInvocationIdCompletion(m) => (
            m.completion_id,
            StoredResult {
                result: JournalResult::Value(Bytes::from(m.invocation_id.clone().into_bytes())),
                value_error: None,
                segmented: None,
            },
        ),
        Message::RunCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::run_completion_notification_message::Result::Value(ref v)) => {
                    stored_from_value(v, frame, session)
                }
                Some(pb::run_completion_notification_message::Result::Failure(ref f)) => {
                    stored_from_failure(f)
                }
                None => stored_void(),
            },
        ),
        Message::AttachInvocationCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::attach_invocation_completion_notification_message::Result::Value(
                    ref v,
                )) => stored_from_value(v, frame, session),
                Some(pb::attach_invocation_completion_notification_message::Result::Failure(
                    ref f,
                )) => stored_from_failure(f),
                None => stored_void(),
            },
        ),
        Message::GetInvocationOutputCompletion(m) => (
            m.completion_id,
            match m.result {
                Some(pb::get_invocation_output_completion_notification_message::Result::Value(
                    ref v,
                )) => stored_from_value(v, frame, session),
                Some(
                    pb::get_invocation_output_completion_notification_message::Result::Failure(
                        ref f,
                    ),
                ) => stored_from_failure(f),
                _ => stored_void(),
            },
        ),
        _ => return None,
    })
}

fn parse_input_headers(headers: &[pb::Header], info: &mut InvocationInfo) {
    let mut queue_name = String::new();
    let mut queue_seq = String::new();
    for h in headers {
        info.headers.insert(h.key.clone(), h.value.clone());
        match h.key.as_str() {
            LOG_LEVEL_HEADER => {
                if matches!(h.value.as_str(), "debug" | "info" | "warn" | "error") {
                    info.log_level = h.value.clone();
                }
            }
            SCHEDULE_HEADER => {
                if let Some((name, ts)) = h.value.rsplit_once('@') {
                    if !name.is_empty() {
                        if let Ok(at_ms) = ts.parse::<i64>() {
                            info.schedule = Some(ScheduleMark {
                                name: name.to_string(),
                                at_ms,
                            });
                        }
                    }
                }
            }
            QUEUE_HEADER => queue_name = h.value.clone(),
            QUEUE_SEQ_HEADER => queue_seq = h.value.clone(),
            _ => {}
        }
    }
    if !queue_name.is_empty() && !queue_seq.is_empty() {
        if let Some((a, b)) = queue_seq.split_once("..") {
            if let (Ok(start_seq), Ok(end_seq)) = (a.parse::<u64>(), b.parse::<u64>()) {
                if end_seq >= start_seq {
                    info.queue = Some(QueueMark {
                        name: queue_name,
                        start_seq,
                        end_seq,
                    });
                }
            }
        }
    }
}

/// Encodes an awakeable ID (`prom_1<base64url(invocation_id || u32be(signal_idx))>`).
pub fn encode_awakeable_id(invocation_id: &[u8], signal_idx: u32) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let mut buf = Vec::with_capacity(invocation_id.len() + 4);
    buf.extend_from_slice(invocation_id);
    buf.extend_from_slice(&signal_idx.to_be_bytes());
    format!("prom_1{}", URL_SAFE_NO_PAD.encode(&buf))
}

fn frame_too_large_msg(what: &str, size: usize) -> String {
    format!(
        "{what} of {size} bytes exceeds the {MAX_FRAME_LEN}-byte frame limit; keep large data out of the journal (artifacts)"
    )
}

fn json_quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("{s:?}"))
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}
