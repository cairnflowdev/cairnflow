// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! `BIDI_STREAM` multi-turn session driver (docs/protocol-v1.md §4, "Turns on one stream").

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use cairnflow_wire::{
    decode_message, pb, Frame, FrameError, Message, MessageType, SuspensionTree,
    CANCEL_SIGNAL_INDEX,
};
use prost::Message as ProstMessage;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::turn::{
    protocol_violation, value_failure, HandlerFn, LiveSink, TurnConfig, TurnHandle,
    KEEPALIVE_VERSION,
};
use crate::values::ValuesSession;

/// Error returned when a stream fails request-identity verification before writing any frame.
#[derive(Debug, Error)]
#[error("the stream does not match its request identity")]
pub struct BidiRejected;

pub type CheckStartFn = Box<dyn FnOnce(&pb::StartMessage) -> bool + Send>;
pub type CheckOpeningFn = Box<dyn FnOnce(&[u8]) -> bool + Send>;

pub struct BidiConfig {
    pub turn: TurnConfig,
    pub check_start: Option<CheckStartFn>,
    pub check_opening: Option<CheckOpeningFn>,
    pub max_opening: usize,
}

impl Default for BidiConfig {
    fn default() -> Self {
        Self {
            turn: TurnConfig::default(),
            check_start: None,
            check_opening: None,
            max_opening: 64 << 20,
        }
    }
}

const STALL_WARNING_TIMEOUT: Duration = Duration::from_secs(60);

/// Runs one `BIDI_STREAM` session over decoded incoming frames (`in_rx`) and outgoing frame
/// batches (`out_tx`).
///
/// The transport layer feeds `in_rx` from the HTTP/2 request body using `FrameSplitter` and
/// flushes each batch from `out_tx` onto the HTTP/2 response stream.
pub async fn serve_bidi(
    handler: HandlerFn,
    mut in_rx: mpsc::Receiver<Result<Frame, FrameError>>,
    out_tx: mpsc::Sender<Vec<Frame>>,
    mut cfg: BidiConfig,
) -> Result<(), BidiRejected> {
    let first = match in_rx.recv().await {
        Some(Ok(f)) => f,
        Some(Err(e)) => {
            if cfg.check_start.is_some() || cfg.check_opening.is_some() {
                return Err(BidiRejected);
            }
            let _ = out_tx.send(protocol_violation(&e.to_string())).await;
            return Ok(());
        }
        None => return Ok(()),
    };
    if first.ty != MessageType::START {
        if cfg.check_start.is_some() {
            return Err(BidiRejected);
        }
        let _ = out_tx
            .send(protocol_violation("the first message must be Start"))
            .await;
        return Ok(());
    }
    let start = match pb::StartMessage::decode(first.payload.clone()) {
        Ok(s) => s,
        Err(e) => {
            if cfg.check_start.is_some() {
                return Err(BidiRejected);
            }
            let _ = out_tx
                .send(protocol_violation(&format!("invalid Start: {e}")))
                .await;
            return Ok(());
        }
    };
    if let Some(check) = cfg.check_start.take() {
        if !check(&start) {
            return Err(BidiRejected);
        }
    }

    let mut opening = BytesMut::new();
    let checking_opening = cfg.check_opening.is_some();
    if checking_opening {
        first.encode_into(&mut opening);
    }

    let mut held: Vec<Frame> = Vec::new();
    let mut left = start.known_entries;
    while left > 0 {
        let f = match in_rx.recv().await {
            Some(Ok(f)) => f,
            Some(Err(e)) => {
                if checking_opening {
                    return Err(BidiRejected);
                }
                let _ = out_tx.send(protocol_violation(&e.to_string())).await;
                return Ok(());
            }
            None => {
                return if checking_opening {
                    Err(BidiRejected)
                } else {
                    Ok(())
                };
            }
        };
        if checking_opening {
            f.encode_into(&mut opening);
            if opening.len() > cfg.max_opening {
                return Err(BidiRejected);
            }
        }
        if !f.ty.is_side_channel() {
            left -= 1;
        }
        held.push(f);
    }

    if let Some(check) = cfg.check_opening.take() {
        if !check(&opening) {
            return Err(BidiRejected);
        }
    }

    // Drain any frames already buffered in the channel without blocking.
    while let Ok(item) = in_rx.try_recv() {
        match item {
            Ok(f) => held.push(f),
            Err(e) => {
                let _ = out_tx.send(protocol_violation(&e.to_string())).await;
                return Ok(());
            }
        }
    }

    let mut journal = LocalJournal::new(cfg.turn.values.clone());
    if let Some(ref values) = journal.values {
        values.add_urls(&start.segment_urls);
    }
    for f in held {
        if !journal.take(f, &out_tx).await {
            return Ok(());
        }
    }

    let mut tc = cfg.turn;
    tc.request_ack = true;
    let keepalive = if tc.wire_version >= KEEPALIVE_VERSION {
        start
            .keepalive_interval_ms
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis)
    } else {
        None
    };
    tc.live = Some(LiveSink {
        tx: out_tx.clone(),
        keepalive,
    });

    loop {
        let (turn, input) = TurnHandle::new(&start, &journal.entries, tc.clone());
        let turn_for_cancel = turn.clone();

        // While the turn runs, keep reading incoming frames so a mid-turn CANCEL signal
        // reaches running cancellable `ctx.run` closures immediately.
        let mut buffered_during_turn: Vec<Frame> = Vec::new();
        let mut stream_closed = false;
        let mut stream_err: Option<FrameError> = None;

        let mut exec_fut = Box::pin(turn.execute(handler.clone(), input));
        let turn_out = loop {
            tokio::select! {
                biased;
                out = &mut exec_fut => break out,
                maybe_f = in_rx.recv(), if !stream_closed => {
                    match maybe_f {
                        Some(Ok(f)) => {
                            if is_cancel_signal(&f) {
                                turn_for_cancel.deliver_cancel_mid_turn();
                            }
                            buffered_during_turn.push(f);
                        }
                        Some(Err(e)) => {
                            stream_err = Some(e);
                            stream_closed = true;
                        }
                        None => {
                            stream_closed = true;
                        }
                    }
                }
            }
        };

        if !turn_out.frames.is_empty() && out_tx.send(turn_out.frames).await.is_err() {
            return Ok(());
        }
        for cmd in turn_out.commands {
            journal.admit(cmd);
        }

        let Some(tree) = turn_out.suspension else {
            return Ok(());
        };

        // Process any frames that arrived while the turn was running.
        for f in buffered_during_turn {
            if !journal
                .take_with_proposed(f, &turn_out.proposed, &out_tx)
                .await
            {
                return Ok(());
            }
        }
        if let Some(e) = stream_err {
            let _ = out_tx.send(protocol_violation(&e.to_string())).await;
            return Ok(());
        }
        if journal.satisfies(&tree) && journal.all_proposed_durable(&turn_out.proposed) {
            continue;
        }
        if stream_closed {
            return Ok(());
        }

        // Wait frame-by-frame until the suspension tree is satisfied and every proposal
        // emitted by the turn has been acked.
        let mut warned_stall = false;
        loop {
            let next_frame = if warned_stall {
                in_rx.recv().await
            } else {
                match tokio::time::timeout(STALL_WARNING_TIMEOUT, in_rx.recv()).await {
                    Ok(v) => v,
                    Err(_) => {
                        warned_stall = true;
                        tracing::warn!(
                            code = "CAIRNFLOW_SUSPENSION_STALL",
                            "cairn: a suspension has waited over a minute on an open stream; the runtime may consider it satisfied while the SDK does not"
                        );
                        continue;
                    }
                }
            };
            let f = match next_frame {
                Some(Ok(f)) => f,
                Some(Err(e)) => {
                    let _ = out_tx.send(protocol_violation(&e.to_string())).await;
                    return Ok(());
                }
                None => return Ok(()),
            };
            if !journal
                .take_with_proposed(f, &turn_out.proposed, &out_tx)
                .await
            {
                return Ok(());
            }
            if journal.satisfies(&tree) && journal.all_proposed_durable(&turn_out.proposed) {
                break;
            }
        }
    }
}

struct LocalJournal {
    entries: Vec<Frame>,
    done: HashSet<u32>,
    signals: HashSet<u32>,
    names: HashSet<String>,
    values: Option<Arc<ValuesSession>>,
}

impl LocalJournal {
    fn new(values: Option<Arc<ValuesSession>>) -> Self {
        Self {
            entries: Vec::new(),
            done: HashSet::new(),
            signals: HashSet::new(),
            names: HashSet::new(),
            values,
        }
    }

    async fn take(&mut self, frame: Frame, out_tx: &mpsc::Sender<Vec<Frame>>) -> bool {
        if let Some(ref values) = self.values {
            if let Err(e) = values.admit_frame(&frame).await {
                if let Some(ref detail) = e.detail {
                    tracing::warn!(
                        detail = %detail,
                        "cairn: a segment of a large value could not be read; the turn will be retried"
                    );
                }
                let _ = out_tx.send(vec![value_failure(&e)]).await;
                return false;
            }
        }
        self.admit(frame);
        true
    }

    async fn take_with_proposed(
        &mut self,
        frame: Frame,
        proposed: &HashMap<u32, Frame>,
        out_tx: &mpsc::Sender<Vec<Frame>>,
    ) -> bool {
        if frame.ty == MessageType::PROPOSE_RUN_COMPLETION_ACK {
            if let Ok(ack) = pb::ProposeRunCompletionAckMessage::decode(frame.payload.clone()) {
                if let Some(rc) = proposed.get(&ack.completion_id) {
                    self.admit(rc.clone());
                }
            }
        }
        self.take(frame, out_tx).await
    }

    fn admit(&mut self, frame: Frame) {
        if frame.ty.is_command() {
            self.entries.push(frame);
        } else if frame.ty == MessageType::SIGNAL {
            if let Ok(s) = pb::SignalNotificationMessage::decode(frame.payload.clone()) {
                if let Some(sid) = s.signal_id {
                    match sid {
                        pb::signal_notification_message::SignalId::Idx(i) => {
                            self.signals.insert(i);
                        }
                        pb::signal_notification_message::SignalId::Name(n) => {
                            self.names.insert(n);
                        }
                    }
                }
            }
            self.entries.push(frame);
        } else if frame.ty.is_notification() {
            if let Ok(msg) = decode_message(&frame) {
                if let Some(cid) = notification_completion_id(&msg) {
                    self.done.insert(cid);
                }
            }
            self.entries.push(frame);
        } else if frame.ty.is_custom() {
            tracing::debug!(ty = %frame.ty, "ignoring unknown custom message");
        }
    }

    fn satisfies(&self, tree: &SuspensionTree) -> bool {
        tree.is_satisfied(
            |c| self.done.contains(&c),
            |s| self.signals.contains(&s),
            |n| self.names.contains(n),
        )
    }

    fn all_proposed_durable(&self, proposed: &HashMap<u32, Frame>) -> bool {
        proposed.keys().all(|id| self.done.contains(id))
    }
}

fn is_cancel_signal(frame: &Frame) -> bool {
    if frame.ty != MessageType::SIGNAL {
        return false;
    }
    pb::SignalNotificationMessage::decode(frame.payload.clone())
        .ok()
        .is_some_and(|s| {
            matches!(
                s.signal_id,
                Some(pb::signal_notification_message::SignalId::Idx(
                    CANCEL_SIGNAL_INDEX
                ))
            )
        })
}

fn notification_completion_id(msg: &Message) -> Option<u32> {
    Some(match msg {
        Message::GetStateCompletion(m) => m.completion_id,
        Message::GetStateKeysCompletion(m) => m.completion_id,
        Message::GetPromiseCompletion(m) => m.completion_id,
        Message::PeekPromiseCompletion(m) => m.completion_id,
        Message::CompletePromiseCompletion(m) => m.completion_id,
        Message::SleepCompletion(m) => m.completion_id,
        Message::CallCompletion(m) => m.completion_id,
        Message::CallInvocationIdCompletion(m) => m.completion_id,
        Message::RunCompletion(m) => m.completion_id,
        Message::AttachInvocationCompletion(m) => m.completion_id,
        Message::GetInvocationOutputCompletion(m) => m.completion_id,
        _ => return None,
    })
}
