// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Cairnflow Service Protocol v1 wire framing, canonical proto3 messages,
//! replay command diffing, and suspension trees.

mod diff;
mod frame;
mod tree;
mod types;

pub mod pb {
    include!(concat!(
        env!("OUT_DIR"),
        "/dev.cairnflow.service.protocol.rs"
    ));
}

pub use diff::{command_diff, entry_name_of};
pub use frame::{
    decode_frames, encode_frame, encode_frames, encode_message, Frame, FrameError, FrameHeader,
    FrameSplitter, FLAG_REQUESTED_ACK, HEADER_LEN, MAX_FRAME_LEN,
};
pub use tree::{cmp_utf16, SuspensionTree};
pub use types::{
    MessageType, CANCEL_SIGNAL_INDEX, FIRST_AWAKEABLE_INDEX, JOURNAL_MISMATCH, PROTOCOL_VIOLATION,
};

use bytes::Bytes;

/// A decoded protocol message.
#[derive(Clone, Debug, PartialEq)]
pub enum Message {
    // Control
    Start(pb::StartMessage),
    Suspension(pb::SuspensionMessage),
    Error(pb::ErrorMessage),
    End(pb::EndMessage),
    CommandAck(pb::CommandAckMessage),
    ProposeRunCompletion(pb::ProposeRunCompletionMessage),
    ProposeRunCompletionAck(pb::ProposeRunCompletionAckMessage),
    Keepalive(pb::KeepaliveMessage),
    ReplayReport(pb::ReplayReportMessage),
    ContinueAsNew(pb::ContinueAsNewMessage),
    StreamAppend(pb::StreamAppendMessage),
    ArtifactPut(pb::ArtifactPutMessage),
    SegmentUrls(pb::SegmentUrlsMessage),

    // Command
    Input(pb::InputCommandMessage),
    Output(pb::OutputCommandMessage),
    GetState(pb::GetStateCommandMessage),
    SetState(pb::SetStateCommandMessage),
    ClearState(pb::ClearStateCommandMessage),
    ClearAllState(pb::ClearAllStateCommandMessage),
    GetStateKeys(pb::GetStateKeysCommandMessage),
    GetEagerState(pb::GetEagerStateCommandMessage),
    GetEagerStateKeys(pb::GetEagerStateKeysCommandMessage),
    GetPromise(pb::GetPromiseCommandMessage),
    PeekPromise(pb::PeekPromiseCommandMessage),
    CompletePromise(pb::CompletePromiseCommandMessage),
    Sleep(pb::SleepCommandMessage),
    Call(pb::CallCommandMessage),
    OneWayCall(pb::OneWayCallCommandMessage),
    SendSignal(pb::SendSignalCommandMessage),
    Run(pb::RunCommandMessage),
    AttachInvocation(pb::AttachInvocationCommandMessage),
    GetInvocationOutput(pb::GetInvocationOutputCommandMessage),

    // Notification
    GetStateCompletion(pb::GetStateCompletionNotificationMessage),
    GetStateKeysCompletion(pb::GetStateKeysCompletionNotificationMessage),
    GetPromiseCompletion(pb::GetPromiseCompletionNotificationMessage),
    PeekPromiseCompletion(pb::PeekPromiseCompletionNotificationMessage),
    CompletePromiseCompletion(pb::CompletePromiseCompletionNotificationMessage),
    SleepCompletion(pb::SleepCompletionNotificationMessage),
    CallCompletion(pb::CallCompletionNotificationMessage),
    CallInvocationIdCompletion(pb::CallInvocationIdCompletionNotificationMessage),
    RunCompletion(pb::RunCompletionNotificationMessage),
    AttachInvocationCompletion(pb::AttachInvocationCompletionNotificationMessage),
    GetInvocationOutputCompletion(pb::GetInvocationOutputCompletionNotificationMessage),
    Signal(pb::SignalNotificationMessage),

    // Custom 0xFC00+
    Custom { ty: MessageType, payload: Bytes },
}

/// Decodes a [`Frame`] into a typed [`Message`].
pub fn decode_message(frame: &Frame) -> Result<Message, FrameError> {
    if frame.ty.is_custom() {
        return Ok(Message::Custom {
            ty: frame.ty,
            payload: frame.payload.clone(),
        });
    }
    Ok(match frame.ty {
        MessageType::START => Message::Start(frame.decode_payload()?),
        MessageType::SUSPENSION => Message::Suspension(frame.decode_payload()?),
        MessageType::ERROR => Message::Error(frame.decode_payload()?),
        MessageType::END => Message::End(frame.decode_payload()?),
        MessageType::COMMAND_ACK => Message::CommandAck(frame.decode_payload()?),
        MessageType::PROPOSE_RUN_COMPLETION => {
            Message::ProposeRunCompletion(frame.decode_payload()?)
        }
        MessageType::PROPOSE_RUN_COMPLETION_ACK => {
            Message::ProposeRunCompletionAck(frame.decode_payload()?)
        }
        MessageType::KEEPALIVE => Message::Keepalive(frame.decode_payload()?),
        MessageType::REPLAY_REPORT => Message::ReplayReport(frame.decode_payload()?),
        MessageType::CONTINUE_AS_NEW => Message::ContinueAsNew(frame.decode_payload()?),
        MessageType::STREAM_APPEND => Message::StreamAppend(frame.decode_payload()?),
        MessageType::ARTIFACT_PUT => Message::ArtifactPut(frame.decode_payload()?),
        MessageType::SEGMENT_URLS => Message::SegmentUrls(frame.decode_payload()?),
        MessageType::INPUT => Message::Input(frame.decode_payload()?),
        MessageType::OUTPUT => Message::Output(frame.decode_payload()?),
        MessageType::GET_STATE => Message::GetState(frame.decode_payload()?),
        MessageType::SET_STATE => Message::SetState(frame.decode_payload()?),
        MessageType::CLEAR_STATE => Message::ClearState(frame.decode_payload()?),
        MessageType::CLEAR_ALL_STATE => Message::ClearAllState(frame.decode_payload()?),
        MessageType::GET_STATE_KEYS => Message::GetStateKeys(frame.decode_payload()?),
        MessageType::GET_EAGER_STATE => Message::GetEagerState(frame.decode_payload()?),
        MessageType::GET_EAGER_STATE_KEYS => Message::GetEagerStateKeys(frame.decode_payload()?),
        MessageType::GET_PROMISE => Message::GetPromise(frame.decode_payload()?),
        MessageType::PEEK_PROMISE => Message::PeekPromise(frame.decode_payload()?),
        MessageType::COMPLETE_PROMISE => Message::CompletePromise(frame.decode_payload()?),
        MessageType::SLEEP => Message::Sleep(frame.decode_payload()?),
        MessageType::CALL => Message::Call(frame.decode_payload()?),
        MessageType::ONE_WAY_CALL => Message::OneWayCall(frame.decode_payload()?),
        MessageType::SEND_SIGNAL => Message::SendSignal(frame.decode_payload()?),
        MessageType::RUN => Message::Run(frame.decode_payload()?),
        MessageType::ATTACH_INVOCATION => Message::AttachInvocation(frame.decode_payload()?),
        MessageType::GET_INVOCATION_OUTPUT => Message::GetInvocationOutput(frame.decode_payload()?),
        MessageType::GET_STATE_COMPLETION => Message::GetStateCompletion(frame.decode_payload()?),
        MessageType::GET_STATE_KEYS_COMPLETION => {
            Message::GetStateKeysCompletion(frame.decode_payload()?)
        }
        MessageType::GET_PROMISE_COMPLETION => {
            Message::GetPromiseCompletion(frame.decode_payload()?)
        }
        MessageType::PEEK_PROMISE_COMPLETION => {
            Message::PeekPromiseCompletion(frame.decode_payload()?)
        }
        MessageType::COMPLETE_PROMISE_COMPLETION => {
            Message::CompletePromiseCompletion(frame.decode_payload()?)
        }
        MessageType::SLEEP_COMPLETION => Message::SleepCompletion(frame.decode_payload()?),
        MessageType::CALL_COMPLETION => Message::CallCompletion(frame.decode_payload()?),
        MessageType::CALL_INVOCATION_ID_COMPLETION => {
            Message::CallInvocationIdCompletion(frame.decode_payload()?)
        }
        MessageType::RUN_COMPLETION => Message::RunCompletion(frame.decode_payload()?),
        MessageType::ATTACH_INVOCATION_COMPLETION => {
            Message::AttachInvocationCompletion(frame.decode_payload()?)
        }
        MessageType::GET_INVOCATION_OUTPUT_COMPLETION => {
            Message::GetInvocationOutputCompletion(frame.decode_payload()?)
        }
        MessageType::SIGNAL => Message::Signal(frame.decode_payload()?),
        other => {
            return Err(FrameError::Decode {
                ty: other,
                reason: format!("unknown message type {other}"),
            })
        }
    })
}
