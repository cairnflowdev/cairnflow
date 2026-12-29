// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Core turn execution engine, deterministic RNG, request identity verification,
//! wire v5 replay cache, wire v6 segmented values, and `BIDI_STREAM` driver.

pub mod bidi;
pub mod error;
pub mod identity;
pub mod rand;
pub mod replay;
pub mod turn;
pub mod values;

pub use error::{
    Failure, FailureKind, HandlerError, HandlerResult, PauseError, RetryableError,
    SegmentedValueError, TerminalError, CANCELLED_CODE,
};
pub use rand::CairnRng;
pub use turn::{
    encode_awakeable_id, error_frame, journal_entries, protocol_violation, request_response,
    span_id_of, value_failure, CallSpec, ClockFn, CommandTicket, FetchArtifactFn, HandlerFn,
    HandlerFuture, InvocationInfo, JournalResult, Leaf, LiveSink, LogLevel, QueueMark, RunOutcome,
    RunScope, ScheduleMark, SignalId, StreamRecordIdent, TurnConfig, TurnHandle, TurnOutput,
    TurnStopped, ARTIFACT_MAX_BYTES, FLOW_CONTROL_VERSION, KEEPALIVE_VERSION, LOG_STREAM,
    STREAMS_VERSION, TRACE_STREAM,
};
