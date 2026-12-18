// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::fmt;

/// Protocol-defined error code: the replaying code does not match the journal.
pub const JOURNAL_MISMATCH: u32 = 570;

/// Protocol-defined error code: malformed frame or invalid message for state.
pub const PROTOCOL_VIOLATION: u32 = 571;

/// Cancellation signal index (docs/protocol-v1.md §7).
pub const CANCEL_SIGNAL_INDEX: u32 = 1;

/// First signal index allocated to awakeables.
pub const FIRST_AWAKEABLE_INDEX: u32 = 17;

/// 16-bit frame message type code (docs/protocol-v1.md §5).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct MessageType(pub u16);

impl MessageType {
    // Control messages: 0x0000 - 0x000F
    pub const START: Self = Self(0x0000);
    pub const SUSPENSION: Self = Self(0x0001);
    pub const ERROR: Self = Self(0x0002);
    pub const END: Self = Self(0x0003);
    pub const COMMAND_ACK: Self = Self(0x0004);
    pub const PROPOSE_RUN_COMPLETION: Self = Self(0x0005);
    pub const PROPOSE_RUN_COMPLETION_ACK: Self = Self(0x0007);
    pub const KEEPALIVE: Self = Self(0x0008);
    pub const REPLAY_REPORT: Self = Self(0x0009);
    pub const CONTINUE_AS_NEW: Self = Self(0x000A);
    pub const STREAM_APPEND: Self = Self(0x000B);
    pub const ARTIFACT_PUT: Self = Self(0x000C);
    pub const SEGMENT_URLS: Self = Self(0x000D);

    // Commands: 0x0400 - 0x7FFF
    pub const INPUT: Self = Self(0x0400);
    pub const OUTPUT: Self = Self(0x0401);
    pub const GET_STATE: Self = Self(0x0402);
    pub const SET_STATE: Self = Self(0x0403);
    pub const CLEAR_STATE: Self = Self(0x0404);
    pub const CLEAR_ALL_STATE: Self = Self(0x0405);
    pub const GET_STATE_KEYS: Self = Self(0x0406);
    pub const GET_EAGER_STATE: Self = Self(0x0407);
    pub const GET_EAGER_STATE_KEYS: Self = Self(0x0408);
    pub const GET_PROMISE: Self = Self(0x0409);
    pub const PEEK_PROMISE: Self = Self(0x040A);
    pub const COMPLETE_PROMISE: Self = Self(0x040B);
    pub const SLEEP: Self = Self(0x040C);
    pub const CALL: Self = Self(0x040D);
    pub const ONE_WAY_CALL: Self = Self(0x040E);
    pub const SEND_SIGNAL: Self = Self(0x0410);
    pub const RUN: Self = Self(0x0411);
    pub const ATTACH_INVOCATION: Self = Self(0x0412);
    pub const GET_INVOCATION_OUTPUT: Self = Self(0x0413);

    // Notifications: 0x8000 - 0xFBFF
    pub const GET_STATE_COMPLETION: Self = Self(0x8002);
    pub const GET_STATE_KEYS_COMPLETION: Self = Self(0x8006);
    pub const GET_PROMISE_COMPLETION: Self = Self(0x8009);
    pub const PEEK_PROMISE_COMPLETION: Self = Self(0x800A);
    pub const COMPLETE_PROMISE_COMPLETION: Self = Self(0x800B);
    pub const SLEEP_COMPLETION: Self = Self(0x800C);
    pub const CALL_COMPLETION: Self = Self(0x800D);
    pub const CALL_INVOCATION_ID_COMPLETION: Self = Self(0x800E);
    pub const RUN_COMPLETION: Self = Self(0x8011);
    pub const ATTACH_INVOCATION_COMPLETION: Self = Self(0x8012);
    pub const GET_INVOCATION_OUTPUT_COMPLETION: Self = Self(0x8013);
    pub const SIGNAL: Self = Self(0xFBFF);

    /// First code of the custom extension range `0xFC00..=0xFFFF`.
    pub const CUSTOM_BASE: Self = Self(0xFC00);

    #[inline]
    pub const fn raw(self) -> u16 {
        self.0
    }

    pub const fn name(self) -> Option<&'static str> {
        Some(match self {
            Self::START => "Start",
            Self::SUSPENSION => "Suspension",
            Self::ERROR => "Error",
            Self::END => "End",
            Self::COMMAND_ACK => "CommandAck",
            Self::PROPOSE_RUN_COMPLETION => "ProposeRunCompletion",
            Self::PROPOSE_RUN_COMPLETION_ACK => "ProposeRunCompletionAck",
            Self::KEEPALIVE => "Keepalive",
            Self::REPLAY_REPORT => "ReplayReport",
            Self::CONTINUE_AS_NEW => "ContinueAsNew",
            Self::STREAM_APPEND => "StreamAppend",
            Self::ARTIFACT_PUT => "ArtifactPut",
            Self::SEGMENT_URLS => "SegmentUrls",
            Self::INPUT => "Input",
            Self::OUTPUT => "Output",
            Self::GET_STATE => "GetState",
            Self::SET_STATE => "SetState",
            Self::CLEAR_STATE => "ClearState",
            Self::CLEAR_ALL_STATE => "ClearAllState",
            Self::GET_STATE_KEYS => "GetStateKeys",
            Self::GET_EAGER_STATE => "GetEagerState",
            Self::GET_EAGER_STATE_KEYS => "GetEagerStateKeys",
            Self::GET_PROMISE => "GetPromise",
            Self::PEEK_PROMISE => "PeekPromise",
            Self::COMPLETE_PROMISE => "CompletePromise",
            Self::SLEEP => "Sleep",
            Self::CALL => "Call",
            Self::ONE_WAY_CALL => "OneWayCall",
            Self::SEND_SIGNAL => "SendSignal",
            Self::RUN => "Run",
            Self::ATTACH_INVOCATION => "AttachInvocation",
            Self::GET_INVOCATION_OUTPUT => "GetInvocationOutput",
            Self::GET_STATE_COMPLETION => "GetStateCompletion",
            Self::GET_STATE_KEYS_COMPLETION => "GetStateKeysCompletion",
            Self::GET_PROMISE_COMPLETION => "GetPromiseCompletion",
            Self::PEEK_PROMISE_COMPLETION => "PeekPromiseCompletion",
            Self::COMPLETE_PROMISE_COMPLETION => "CompletePromiseCompletion",
            Self::SLEEP_COMPLETION => "SleepCompletion",
            Self::CALL_COMPLETION => "CallCompletion",
            Self::CALL_INVOCATION_ID_COMPLETION => "CallInvocationIdCompletion",
            Self::RUN_COMPLETION => "RunCompletion",
            Self::ATTACH_INVOCATION_COMPLETION => "AttachInvocationCompletion",
            Self::GET_INVOCATION_OUTPUT_COMPLETION => "GetInvocationOutputCompletion",
            Self::SIGNAL => "Signal",
            _ => return None,
        })
    }

    /// Constant-style uppercase name (`"GET_STATE"`, `"ONE_WAY_CALL"`), used in
    /// journal mismatch reports; falls back to `"0xNNNN"`.
    pub fn upper_name(self) -> String {
        let Some(name) = self.name() else {
            return format!("0x{:04X}", self.0);
        };
        let mut out = String::with_capacity(name.len() + 4);
        for (i, ch) in name.chars().enumerate() {
            if i > 0 && ch.is_uppercase() {
                out.push('_');
            }
            for u in ch.to_uppercase() {
                out.push(u);
            }
        }
        out
    }

    #[inline]
    pub const fn is_known(self) -> bool {
        self.name().is_some()
    }

    #[inline]
    pub const fn is_control(self) -> bool {
        self.0 < 0x0400
    }

    #[inline]
    pub const fn is_command(self) -> bool {
        self.0 >= 0x0400 && self.0 < 0x8000
    }

    #[inline]
    pub const fn is_notification(self) -> bool {
        self.0 >= 0x8000 && self.0 < Self::CUSTOM_BASE.0
    }

    #[inline]
    pub const fn is_custom(self) -> bool {
        self.0 >= Self::CUSTOM_BASE.0
    }

    #[inline]
    pub const fn is_side_channel(self) -> bool {
        matches!(
            self,
            Self::KEEPALIVE | Self::STREAM_APPEND | Self::ARTIFACT_PUT | Self::SEGMENT_URLS
        ) || self.is_custom()
    }

    #[inline]
    pub const fn may_request_ack(self) -> bool {
        matches!(self, Self::PROPOSE_RUN_COMPLETION) || (self.is_command() && self.is_known())
    }

    #[inline]
    pub const fn completion_type(self) -> Self {
        Self((self.0 & 0x00FF) | 0x8000)
    }
}

impl fmt::Display for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name() {
            Some(n) => f.write_str(n),
            None => write!(f, "0x{:04X}", self.0),
        }
    }
}

impl fmt::Debug for MessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MessageType({self}, 0x{:04X})", self.0)
    }
}
