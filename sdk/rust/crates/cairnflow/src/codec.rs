// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Default JSON payload encoding/decoding compatible with Cairnflow's TS, Python, and Go SDKs,
//! plus [`RawBytes`] for zero-copy raw byte pass-through.

use bytes::Bytes;
use cairnflow_core::{HandlerError, HandlerResult, TerminalError};
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Wrapper for passing raw bytes through without JSON encoding or decoding.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RawBytes(pub Bytes);

impl From<Bytes> for RawBytes {
    fn from(b: Bytes) -> Self {
        Self(b)
    }
}

impl From<Vec<u8>> for RawBytes {
    fn from(v: Vec<u8>) -> Self {
        Self(Bytes::from(v))
    }
}

impl From<&'static [u8]> for RawBytes {
    fn from(s: &'static [u8]) -> Self {
        Self(Bytes::from_static(s))
    }
}

impl AsRef<[u8]> for RawBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Encodes a serializable value as compact JSON bytes.
pub fn encode_json<T: Serialize>(value: &T) -> HandlerResult<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|e| TerminalError::with_code(400, format!("failed to serialize JSON: {e}")).into())
}

/// Decodes JSON bytes into `T`.
///
/// Empty bytes are treated as `null` (so `()` and `Option<T>` decode cleanly).
/// Malformed JSON fails with a terminal 400 error.
pub fn decode_json<T: DeserializeOwned>(bytes: &[u8]) -> HandlerResult<T> {
    let slice = if bytes.is_empty() { b"null" } else { bytes };
    serde_json::from_slice(slice)
        .map_err(|e| TerminalError::with_code(400, format!("invalid JSON payload: {e}")).into())
}

/// Decodes handler input JSON bytes into `T`. Invalid input is a terminal 400 error.
pub fn decode_input<T: DeserializeOwned>(bytes: &[u8]) -> HandlerResult<T> {
    decode_json(bytes).map_err(|e| {
        HandlerError::terminal(400, format!("invalid handler input: {}", e.message()))
    })
}
