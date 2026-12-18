// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! In-process test harness for Cairnflow Rust SDK handlers (equivalent to Go's `cairntest`).
//!
//! Runs handlers over the real [`TurnHandle`] state machine with no server or network,
//! replaying the full journal on every turn so non-determinism (570 `JOURNAL_MISMATCH`) is
//! caught immediately in fast unit tests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cairnflow::codec::{decode_json, encode_json};
use cairnflow::service::{BindableService, ServiceDef};
use cairnflow_core::{
    encode_awakeable_id, request_response, HandlerError, HandlerResult, TerminalError, TurnConfig,
};
use cairnflow_wire::{
    decode_frames, decode_message, encode_frames, pb, Frame, Message, MessageType,
    CANCEL_SIGNAL_INDEX, JOURNAL_MISMATCH,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Outcome of [`TestInvocation::run`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RunStatus {
    Completed,
    Waiting,
    Failed,
    Paused,
    ContinuedAsNew,
}

/// Recorded one-way send (`OneWayCall`) emitted by the handler.
#[derive(Clone, Debug)]
pub struct RecordedSend {
    pub service: String,
    pub key: String,
    pub handler: String,
    pub input: Bytes,
    pub invoke_time_ms: u64,
}

/// A pending external wait that the test can answer with `resolve`, `reject`, or `signal`.
#[derive(Clone, Debug)]
pub enum PendingWait {
    Call {
        completion_id: u32,
        service: String,
        key: String,
        handler: String,
        input: Bytes,
    },
    Timer {
        completion_id: u32,
        wake_up_time_ms: u64,
    },
    Awakeable {
        signal_index: u32,
        awakeable_id: String,
    },
    Signal {
        name: String,
    },
}

type StubFn = Arc<dyn Fn(&str, Bytes) -> HandlerResult<Bytes> + Send + Sync>;

/// In-process test harness for a single invocation.
pub struct TestInvocation {
    service: ServiceDef,
    handler_name: String,
    id: Bytes,
    key: String,
    clock_ms: Arc<Mutex<i64>>,
    random_seed: u64,
    state: BTreeMap<String, Bytes>,
    promises: HashMap<String, Result<Bytes, (u32, String)>>,
    stubs: HashMap<(String, String), StubFn>,
    journal: Vec<Frame>,
    completed_ids: HashSet<u32>,
    pending_calls: HashMap<u32, (String, String, String, Bytes)>,
    pending_timers: HashMap<u32, u64>,
    pending_promises: HashMap<String, Vec<u32>>,
    pending_signals: Vec<String>,
    pending_awakeables: Vec<u32>,
    sends: Vec<RecordedSend>,
    streams: HashMap<String, Vec<Bytes>>,
    turns: usize,
    status: Option<RunStatus>,
    output: Option<Bytes>,
    terminal_error: Option<TerminalError>,
    pause_message: Option<String>,
    continue_input: Option<Bytes>,
}

impl TestInvocation {
    /// Creates a new test invocation for `handler` on `service` with JSON `input`.
    pub fn new<I: Serialize>(
        service: impl BindableService,
        handler: &str,
        input: &I,
    ) -> Self {
        let def = service.into_service_def();
        assert!(
            def.find_handler(handler).is_some(),
            "handler {handler:?} not found on service {:?}",
            def.name
        );
        let input_bytes = encode_json(input).expect("serialize test input");
        let input_frame = Frame::from_message(
            MessageType::INPUT,
            0,
            &pb::InputCommandMessage {
                value: Some(pb::Value {
                    content: input_bytes,
                    ..pb::Value::default()
                }),
                ..pb::InputCommandMessage::default()
            },
        );
        Self {
            service: def,
            handler_name: handler.to_string(),
            id: Bytes::from_static(&[0x11; 24]),
            key: String::new(),
            clock_ms: Arc::new(Mutex::new(1_800_000_000_000)),
            random_seed: 1,
            state: BTreeMap::new(),
            promises: HashMap::new(),
            stubs: HashMap::new(),
            journal: vec![input_frame],
            completed_ids: HashSet::new(),
            pending_calls: HashMap::new(),
            pending_timers: HashMap::new(),
            pending_promises: HashMap::new(),
            pending_signals: Vec::new(),
            pending_awakeables: Vec::new(),
            sends: Vec::new(),
            streams: HashMap::new(),
            turns: 0,
            status: None,
            output: None,
            terminal_error: None,
            pause_message: None,
            continue_input: None,
        }
    }

    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    pub fn clock_ms(self, ms: i64) -> Self {
        *self.clock_ms.lock().unwrap() = ms;
        self
    }

    pub fn seed(mut self, seed: u64) -> Self {
        self.random_seed = seed;
        self
    }

    /// Seeds initial key-value state before the first turn.
    pub fn state<T: Serialize>(mut self, key: impl Into<String>, value: &T) -> Self {
        let bytes = encode_json(value).expect("serialize initial state");
        self.state.insert(key.into(), bytes);
        self
    }

    /// Stubs a callee `(service, handler)` so `ctx.call` resolves automatically.
    pub fn stub<I, O, F>(mut self, service: &str, handler: &str, f: F) -> Self
    where
        I: DeserializeOwned,
        O: Serialize,
        F: Fn(&str, I) -> HandlerResult<O> + Send + Sync + 'static,
    {
        let stub: StubFn = Arc::new(move |key, raw| {
            let input: I = decode_json(&raw)?;
            let out = f(key, input)?;
            encode_json(&out)
        });
        self.stubs
            .insert((service.to_string(), handler.to_string()), stub);
        self
    }

    /// Runs turns until the invocation completes, fails, pauses, continues-as-new, or waits
    /// for external input (unstubbed call, awakeable, or signal).
    pub async fn run(&mut self) -> Result<RunStatus, HandlerError> {
        let handler_def = self
            .service
            .find_handler(&self.handler_name)
            .expect("handler exists")
            .clone();

        for _ in 0..1024 {
            self.turns += 1;
            let start = pb::StartMessage {
                id: self.id.clone(),
                debug_id: "inv_test".to_string(),
                known_entries: self.journal.len() as u32,
                key: self.key.clone(),
                random_seed: self.random_seed,
                ..pb::StartMessage::default()
            };
            let mut req_frames = Vec::with_capacity(1 + self.journal.len());
            req_frames.push(Frame::from_message(MessageType::START, 0, &start));
            req_frames.extend(self.journal.iter().cloned());

            let clock = self.clock_ms.clone();
            let cfg = TurnConfig {
                wire_version: 6,
                now: Some(Arc::new(move || *clock.lock().unwrap())),
                log_level: "debug".to_string(),
                request_ack: false,
                fetch_artifact: None,
                live: None,
                values: None,
            };

            let resp_bytes =
                request_response(handler_def.body.clone(), encode_frames(&req_frames), cfg).await;
            let resp_frames = decode_frames(resp_bytes)
                .map_err(|e| HandlerError::retryable(500, e.to_string(), None))?;

            let mut suspended = false;
            let mut made_progress = false;

            for frame in resp_frames {
                let msg = decode_message(&frame)
                    .map_err(|e| HandlerError::retryable(500, e.to_string(), None))?;
                match msg {
                    Message::StreamAppend(m) => {
                        let entry = self.streams.entry(m.name).or_default();
                        for r in m.records {
                            entry.push(r.payload);
                        }
                    }
                    Message::GetState(m) => {
                        self.journal.push(frame);
                        let result = match self.state.get(&String::from_utf8_lossy(&m.key).into_owned()) {
                            Some(v) => Some(
                                pb::get_state_completion_notification_message::Result::Value(
                                    pb::Value {
                                        content: v.clone(),
                                        ..pb::Value::default()
                                    },
                                ),
                            ),
                            None => Some(
                                pb::get_state_completion_notification_message::Result::Void(
                                    pb::Void {},
                                ),
                            ),
                        };
                        self.push_completion(
                            m.result_completion_id,
                            Frame::from_message(
                                MessageType::GET_STATE_COMPLETION,
                                0,
                                &pb::GetStateCompletionNotificationMessage {
                                    completion_id: m.result_completion_id,
                                    result,
                                },
                            ),
                        );
                        made_progress = true;
                    }
                    Message::SetState(m) => {
                        self.journal.push(frame);
                        let k = String::from_utf8_lossy(&m.key).into_owned();
                        if let Some(v) = m.value {
                            self.state.insert(k, v.content);
                        }
                    }
                    Message::ClearState(m) => {
                        self.journal.push(frame);
                        let k = String::from_utf8_lossy(&m.key).into_owned();
                        self.state.remove(&k);
                    }
                    Message::ClearAllState(_) => {
                        self.journal.push(frame);
                        self.state.clear();
                    }
                    Message::GetStateKeys(m) => {
                        self.journal.push(frame);
                        let mut sorted_keys: Vec<&String> = self.state.keys().collect();
                        sorted_keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
                        let keys: Vec<Bytes> = sorted_keys
                            .into_iter()
                            .map(|k| Bytes::from(k.clone().into_bytes()))
                            .collect();
                        self.push_completion(
                            m.result_completion_id,
                            Frame::from_message(
                                MessageType::GET_STATE_KEYS_COMPLETION,
                                0,
                                &pb::GetStateKeysCompletionNotificationMessage {
                                    completion_id: m.result_completion_id,
                                    state_keys: Some(pb::StateKeys { keys }),
                                },
                            ),
                        );
                        made_progress = true;
                    }
                    Message::Sleep(m) => {
                        self.journal.push(frame);
                        self.pending_timers.insert(m.result_completion_id, m.wake_up_time);
                    }
                    Message::Run(_) => {
                        self.journal.push(frame);
                    }
                    Message::ProposeRunCompletion(m) => {
                        let result = match m.result {
                            Some(pb::propose_run_completion_message::Result::Value(v)) => Some(
                                pb::run_completion_notification_message::Result::Value(pb::Value {
                                    content: v,
                                    ..pb::Value::default()
                                }),
                            ),
                            Some(pb::propose_run_completion_message::Result::SegmentedValue(v)) => {
                                Some(pb::run_completion_notification_message::Result::Value(v))
                            }
                            Some(pb::propose_run_completion_message::Result::Failure(f)) => Some(
                                pb::run_completion_notification_message::Result::Failure(f),
                            ),
                            None => None,
                        };
                        self.push_completion(
                            m.result_completion_id,
                            Frame::from_message(
                                MessageType::RUN_COMPLETION,
                                0,
                                &pb::RunCompletionNotificationMessage {
                                    completion_id: m.result_completion_id,
                                    result,
                                },
                            ),
                        );
                        made_progress = true;
                    }
                    Message::Call(m) => {
                        self.journal.push(frame);
                        let stub_key = (m.service_name.clone(), m.handler_name.clone());
                        if let Some(stub) = self.stubs.get(&stub_key).cloned() {
                            let result = match stub(&m.key, m.parameter) {
                                Ok(bytes) => Some(
                                    pb::call_completion_notification_message::Result::Value(
                                        pb::Value {
                                            content: bytes,
                                            ..pb::Value::default()
                                        },
                                    ),
                                ),
                                Err(e) => Some(
                                    pb::call_completion_notification_message::Result::Failure(
                                        pb::Failure {
                                            code: e.code(),
                                            message: e.message().to_string(),
                                            metadata: Vec::new(),
                                        },
                                    ),
                                ),
                            };
                            self.push_completion(
                                m.result_completion_id,
                                Frame::from_message(
                                    MessageType::CALL_COMPLETION,
                                    0,
                                    &pb::CallCompletionNotificationMessage {
                                        completion_id: m.result_completion_id,
                                        result,
                                    },
                                ),
                            );
                            made_progress = true;
                        } else {
                            self.pending_calls.insert(
                                m.result_completion_id,
                                (m.service_name, m.key, m.handler_name, m.parameter),
                            );
                        }
                    }
                    Message::OneWayCall(m) => {
                        self.journal.push(frame);
                        self.sends.push(RecordedSend {
                            service: m.service_name,
                            key: m.key,
                            handler: m.handler_name,
                            input: m.parameter,
                            invoke_time_ms: m.invoke_time,
                        });
                    }
                    Message::CompletePromise(m) => {
                        self.journal.push(frame);
                        let already = self.promises.contains_key(&m.key);
                        let completion_result = if already {
                            Some(
                                pb::complete_promise_completion_notification_message::Result::Failure(
                                    pb::Failure {
                                        code: 409,
                                        message: format!("promise {:?} is already completed", m.key),
                                        metadata: Vec::new(),
                                    },
                                ),
                            )
                        } else {
                            match m.completion {
                                Some(
                                    pb::complete_promise_command_message::Completion::CompletionValue(
                                        v,
                                    ),
                                ) => {
                                    self.promises.insert(m.key, Ok(v.content));
                                }
                                Some(
                                    pb::complete_promise_command_message::Completion::CompletionFailure(
                                        f,
                                    ),
                                ) => {
                                    self.promises.insert(m.key, Err((f.code, f.message)));
                                }
                                None => {}
                            }
                            Some(
                                pb::complete_promise_completion_notification_message::Result::Void(
                                    pb::Void {},
                                ),
                            )
                        };
                        self.push_completion(
                            m.result_completion_id,
                            Frame::from_message(
                                MessageType::COMPLETE_PROMISE_COMPLETION,
                                0,
                                &pb::CompletePromiseCompletionNotificationMessage {
                                    completion_id: m.result_completion_id,
                                    result: completion_result,
                                },
                            ),
                        );
                        made_progress = true;
                    }
                    Message::GetPromise(m) => {
                        self.journal.push(frame);
                        if let Some(outcome) = self.promises.get(&m.key).cloned() {
                            let result = match outcome {
                                Ok(v) => Some(
                                    pb::get_promise_completion_notification_message::Result::Value(
                                        pb::Value {
                                            content: v,
                                            ..pb::Value::default()
                                        },
                                    ),
                                ),
                                Err((code, message)) => Some(
                                    pb::get_promise_completion_notification_message::Result::Failure(
                                        pb::Failure {
                                            code,
                                            message,
                                            metadata: Vec::new(),
                                        },
                                    ),
                                ),
                            };
                            self.push_completion(
                                m.result_completion_id,
                                Frame::from_message(
                                    MessageType::GET_PROMISE_COMPLETION,
                                    0,
                                    &pb::GetPromiseCompletionNotificationMessage {
                                        completion_id: m.result_completion_id,
                                        result,
                                    },
                                ),
                            );
                            made_progress = true;
                        } else {
                            self.pending_promises
                                .entry(m.key)
                                .or_default()
                                .push(m.result_completion_id);
                        }
                    }
                    Message::PeekPromise(m) => {
                        self.journal.push(frame);
                        let result = match self.promises.get(&m.key).cloned() {
                            Some(Ok(v)) => Some(
                                pb::peek_promise_completion_notification_message::Result::Value(
                                    pb::Value {
                                        content: v,
                                        ..pb::Value::default()
                                    },
                                ),
                            ),
                            Some(Err((code, message))) => Some(
                                pb::peek_promise_completion_notification_message::Result::Failure(
                                    pb::Failure {
                                        code,
                                        message,
                                        metadata: Vec::new(),
                                    },
                                ),
                            ),
                            None => Some(
                                pb::peek_promise_completion_notification_message::Result::Void(
                                    pb::Void {},
                                ),
                            ),
                        };
                        self.push_completion(
                            m.result_completion_id,
                            Frame::from_message(
                                MessageType::PEEK_PROMISE_COMPLETION,
                                0,
                                &pb::PeekPromiseCompletionNotificationMessage {
                                    completion_id: m.result_completion_id,
                                    result,
                                },
                            ),
                        );
                        made_progress = true;
                    }
                    Message::Output(m) => {
                        self.journal.push(frame);
                        match m.result {
                            Some(pb::output_command_message::Result::Value(v)) => {
                                self.output = Some(v.content);
                                self.status = Some(RunStatus::Completed);
                            }
                            Some(pb::output_command_message::Result::Failure(f)) => {
                                self.terminal_error =
                                    Some(TerminalError::with_code(f.code, f.message));
                                self.status = Some(RunStatus::Failed);
                            }
                            None => {
                                self.output = Some(Bytes::new());
                                self.status = Some(RunStatus::Completed);
                            }
                        }
                    }
                    Message::End(_) => {
                        let st = self.status.unwrap_or(RunStatus::Completed);
                        return Ok(st);
                    }
                    Message::ContinueAsNew(m) => {
                        self.continue_input = Some(m.input);
                        self.status = Some(RunStatus::ContinuedAsNew);
                        return Ok(RunStatus::ContinuedAsNew);
                    }
                    Message::Error(e) => {
                        if e.code == JOURNAL_MISMATCH {
                            return Err(HandlerError::terminal(JOURNAL_MISMATCH, e.message));
                        }
                        if e.behavior == pb::ErrorBehavior::Pause as i32 {
                            self.pause_message = Some(e.message);
                            self.status = Some(RunStatus::Paused);
                            return Ok(RunStatus::Paused);
                        }
                        return Err(HandlerError::retryable(e.code, e.message, None));
                    }
                    Message::SendSignal(_)
                    | Message::AttachInvocation(_)
                    | Message::GetInvocationOutput(_)
                    | Message::GetEagerState(_)
                    | Message::GetEagerStateKeys(_) => {
                        self.journal.push(frame);
                    }
                    Message::ArtifactPut(_) => {}
                    Message::Suspension(s) => {
                        suspended = true;
                        self.pending_signals.clear();
                        self.pending_awakeables.clear();
                        collect_suspension_signals(
                            &s,
                            &mut self.pending_signals,
                            &mut self.pending_awakeables,
                        );
                    }
                    _ => {}
                }
            }

            if !suspended {
                return Ok(self.status.unwrap_or(RunStatus::Completed));
            }
            if made_progress {
                continue;
            }

            // If only timers are pending, auto-fire the earliest timer (like `cairntest`).
            if self.pending_calls.is_empty()
                && self.pending_signals.is_empty()
                && self.pending_awakeables.is_empty()
                && !self.pending_timers.is_empty()
            {
                let (&cid, &wake) = self
                    .pending_timers
                    .iter()
                    .min_by_key(|&(&id, &t)| (t, id))
                    .unwrap();
                {
                    let mut now = self.clock_ms.lock().unwrap();
                    if (wake as i64) > *now {
                        *now = wake as i64;
                    }
                }
                self.pending_timers.remove(&cid);
                self.push_completion(
                    cid,
                    Frame::from_message(
                        MessageType::SLEEP_COMPLETION,
                        0,
                        &pb::SleepCompletionNotificationMessage {
                            completion_id: cid,
                            void: Some(pb::Void {}),
                        },
                    ),
                );
                continue;
            }

            self.status = Some(RunStatus::Waiting);
            return Ok(RunStatus::Waiting);
        }

        Err(HandlerError::retryable(
            500,
            "cairnflow-test: exceeded 1024 turns without settling",
            None,
        ))
    }

    /// Advances the simulated clock by `d`, firing any due timers.
    pub fn advance(&mut self, d: Duration) {
        let now = {
            let mut clk = self.clock_ms.lock().unwrap();
            *clk += d.as_millis() as i64;
            *clk as u64
        };
        let due: Vec<u32> = self
            .pending_timers
            .iter()
            .filter(|(_, &wake)| wake <= now)
            .map(|(&id, _)| id)
            .collect();
        for cid in due {
            self.pending_timers.remove(&cid);
            self.push_completion(
                cid,
                Frame::from_message(
                    MessageType::SLEEP_COMPLETION,
                    0,
                    &pb::SleepCompletionNotificationMessage {
                        completion_id: cid,
                        void: Some(pb::Void {}),
                    },
                ),
            );
        }
    }

    /// Delivers a named signal to the invocation.
    pub fn signal<T: Serialize>(&mut self, name: &str, value: &T) {
        let bytes = encode_json(value).expect("serialize signal");
        self.journal.push(Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Name(
                    name.to_string(),
                )),
                result: Some(pb::signal_notification_message::Result::Value(pb::Value {
                    content: bytes,
                    ..pb::Value::default()
                })),
            },
        ));
    }

    /// Resolves an awakeable by its signal index.
    pub fn resolve_awakeable<T: Serialize>(&mut self, signal_index: u32, value: &T) {
        let bytes = encode_json(value).expect("serialize awakeable");
        self.journal.push(Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Idx(
                    signal_index,
                )),
                result: Some(pb::signal_notification_message::Result::Value(pb::Value {
                    content: bytes,
                    ..pb::Value::default()
                })),
            },
        ));
    }

    /// Rejects an awakeable by its signal index with a terminal failure.
    pub fn reject_awakeable(&mut self, signal_index: u32, code: u32, message: impl Into<String>) {
        self.journal.push(Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Idx(
                    signal_index,
                )),
                result: Some(pb::signal_notification_message::Result::Failure(
                    pb::Failure {
                        code,
                        message: message.into(),
                        metadata: Vec::new(),
                    },
                )),
            },
        ));
    }

    /// Resolves a durable promise externally (for handlers waiting on `ctx.promise(name).get()`).
    pub fn resolve_promise<T: Serialize>(&mut self, name: &str, value: &T) {
        let bytes = encode_json(value).expect("serialize promise");
        self.promises
            .insert(name.to_string(), Ok(bytes.clone()));
        let waiters: Vec<u32> = self
            .pending_promises
            .remove(name)
            .unwrap_or_default();
        for cid in waiters {
            self.push_completion(
                cid,
                Frame::from_message(
                    MessageType::GET_PROMISE_COMPLETION,
                    0,
                    &pb::GetPromiseCompletionNotificationMessage {
                        completion_id: cid,
                        result: Some(
                            pb::get_promise_completion_notification_message::Result::Value(
                                pb::Value {
                                    content: bytes.clone(),
                                    ..pb::Value::default()
                                },
                            ),
                        ),
                    },
                ),
            );
        }
    }

    /// Rejects a durable promise externally with a terminal failure.
    pub fn reject_promise(&mut self, name: &str, code: u32, message: impl Into<String>) {
        let msg = message.into();
        self.promises
            .insert(name.to_string(), Err((code, msg.clone())));
        let waiters: Vec<u32> = self
            .pending_promises
            .remove(name)
            .unwrap_or_default();
        for cid in waiters {
            self.push_completion(
                cid,
                Frame::from_message(
                    MessageType::GET_PROMISE_COMPLETION,
                    0,
                    &pb::GetPromiseCompletionNotificationMessage {
                        completion_id: cid,
                        result: Some(
                            pb::get_promise_completion_notification_message::Result::Failure(
                                pb::Failure {
                                    code,
                                    message: msg.clone(),
                                    metadata: Vec::new(),
                                },
                            ),
                        ),
                    },
                ),
            );
        }
    }

    /// Delivers a cooperative CANCEL signal to the invocation.
    pub fn cancel(&mut self) {
        self.journal.push(Frame::from_message(
            MessageType::SIGNAL,
            0,
            &pb::SignalNotificationMessage {
                signal_id: Some(pb::signal_notification_message::SignalId::Idx(
                    CANCEL_SIGNAL_INDEX,
                )),
                result: Some(pb::signal_notification_message::Result::Void(pb::Void {})),
            },
        ));
    }

    /// Resolves a pending unstubbed `Call` by its `completion_id`.
    pub fn resolve_call<T: Serialize>(&mut self, completion_id: u32, value: &T) {
        self.pending_calls.remove(&completion_id);
        let bytes = encode_json(value).expect("serialize call result");
        self.push_completion(
            completion_id,
            Frame::from_message(
                MessageType::CALL_COMPLETION,
                0,
                &pb::CallCompletionNotificationMessage {
                    completion_id,
                    result: Some(pb::call_completion_notification_message::Result::Value(
                        pb::Value {
                            content: bytes,
                            ..pb::Value::default()
                        },
                    )),
                },
            ),
        );
    }

    /// Rejects a pending unstubbed `Call` with a terminal failure.
    pub fn reject_call(&mut self, completion_id: u32, code: u32, message: impl Into<String>) {
        self.pending_calls.remove(&completion_id);
        self.push_completion(
            completion_id,
            Frame::from_message(
                MessageType::CALL_COMPLETION,
                0,
                &pb::CallCompletionNotificationMessage {
                    completion_id,
                    result: Some(pb::call_completion_notification_message::Result::Failure(
                        pb::Failure {
                            code,
                            message: message.into(),
                            metadata: Vec::new(),
                        },
                    )),
                },
            ),
        );
    }

    pub fn pending(&self) -> Vec<PendingWait> {
        let mut out = Vec::new();
        for (&cid, (svc, key, h, input)) in &self.pending_calls {
            out.push(PendingWait::Call {
                completion_id: cid,
                service: svc.clone(),
                key: key.clone(),
                handler: h.clone(),
                input: input.clone(),
            });
        }
        for (&cid, &wake) in &self.pending_timers {
            out.push(PendingWait::Timer {
                completion_id: cid,
                wake_up_time_ms: wake,
            });
        }
        for &idx in &self.pending_awakeables {
            out.push(PendingWait::Awakeable {
                signal_index: idx,
                awakeable_id: encode_awakeable_id(&self.id, idx),
            });
        }
        for name in &self.pending_signals {
            out.push(PendingWait::Signal { name: name.clone() });
        }
        out
    }

    /// Decodes the handler's completed JSON output (or returns its [`TerminalError`]).
    pub fn output<O: DeserializeOwned>(&self) -> HandlerResult<O> {
        if let Some(ref te) = self.terminal_error {
            return Err(te.clone().into());
        }
        let bytes = self.output.as_deref().unwrap_or(b"null");
        decode_json(bytes)
    }

    pub fn get_state<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.state
            .get(key)
            .and_then(|b| decode_json::<T>(b).ok())
    }

    pub fn state_keys(&self) -> Vec<String> {
        self.state.keys().cloned().collect()
    }

    pub fn sends(&self) -> &[RecordedSend] {
        &self.sends
    }

    pub fn stream(&self, name: &str) -> &[Bytes] {
        self.streams.get(name).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn turns(&self) -> usize {
        self.turns
    }

    pub fn journal(&self) -> &[Frame] {
        &self.journal
    }

    fn push_completion(&mut self, cid: u32, frame: Frame) {
        if self.completed_ids.insert(cid) {
            self.journal.push(frame);
        }
    }
}

fn collect_suspension_signals(
    msg: &pb::SuspensionMessage,
    named: &mut Vec<String>,
    indexed: &mut Vec<u32>,
) {
    for n in &msg.waiting_named_signals {
        if !named.contains(n) {
            named.push(n.clone());
        }
    }
    for &idx in &msg.waiting_signals {
        if !indexed.contains(&idx) {
            indexed.push(idx);
        }
    }
    for child in &msg.nested_futures {
        collect_suspension_signals(child, named, indexed);
    }
}
