// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::time::Duration;

/// HTTP-like status code used for cancellation points (409 Conflict).
pub const CANCELLED_CODE: u32 = 409;

/// Non-retryable error returned by a handler or `ctx.run` closure.
///
/// The invocation fails permanently with `code` and `message` without retrying.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalError {
    code: u32,
    message: String,
}

impl TerminalError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            code: 500,
            message: message.into(),
        }
    }

    pub fn with_code(code: u32, message: impl Into<String>) -> Self {
        Self {
            code: if code == 0 { 500 } else { code },
            message: message.into(),
        }
    }

    pub fn cancelled() -> Self {
        Self::with_code(CANCELLED_CODE, "invocation was cancelled (CANCEL signal)")
    }

    #[inline]
    pub const fn code(&self) -> u32 {
        self.code
    }

    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for TerminalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "terminal error ({}): {}", self.code, self.message)
    }
}

impl std::error::Error for TerminalError {}

/// Error requesting the runtime to pause the invocation, preserving its journal until
/// resumed via `POST /invocations/{id}/resume` (`cairn resume <id>`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PauseError {
    code: u32,
    message: String,
}

impl PauseError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            code: 500,
            message: message.into(),
        }
    }

    pub fn with_code(code: u32, message: impl Into<String>) -> Self {
        Self {
            code: if code == 0 { 500 } else { code },
            message: message.into(),
        }
    }

    #[inline]
    pub const fn code(&self) -> u32 {
        self.code
    }

    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for PauseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pause error ({}): {}", self.code, self.message)
    }
}

impl std::error::Error for PauseError {}

/// Explicitly retryable error with an optional status code and `retry_after` override.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetryableError {
    code: u32,
    message: String,
    retry_after: Option<Duration>,
}

impl RetryableError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            code: 500,
            message: message.into(),
            retry_after: None,
        }
    }

    pub fn with_code(code: u32, message: impl Into<String>) -> Self {
        Self {
            code: if code == 0 { 500 } else { code },
            message: message.into(),
            retry_after: None,
        }
    }

    pub fn retry_after(mut self, delay: Duration) -> Self {
        self.retry_after = Some(delay);
        self
    }

    #[inline]
    pub const fn code(&self) -> u32 {
        self.code
    }

    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[inline]
    pub const fn retry_after_delay(&self) -> Option<Duration> {
        self.retry_after
    }
}

impl fmt::Display for RetryableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "retryable error ({}): {}", self.code, self.message)
    }
}

impl std::error::Error for RetryableError {}

/// Transient error raised when a wire-v6 segmented value cannot be assembled or verified.
///
/// Neither `message` nor `detail` ever carries a segment read URL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentedValueError {
    pub message: String,
    pub detail: Option<String>,
}

impl SegmentedValueError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            detail: None,
        }
    }

    pub fn fetch_failed(detail: impl Into<String>) -> Self {
        Self {
            message: "a segment could not be read (fetch)".to_string(),
            detail: Some(detail.into()),
        }
    }
}

impl fmt::Display for SegmentedValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SegmentedValueError {}

/// Classification of a handler or `ctx.run` failure.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum FailureKind {
    Terminal,
    Pause,
    Retryable,
}

/// Normalized failure carried inside the turn engine.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Failure {
    pub kind: FailureKind,
    pub code: u32,
    pub message: String,
    pub retry_after: Option<Duration>,
}

impl Failure {
    pub fn terminal(code: u32, message: impl Into<String>) -> Self {
        Self {
            kind: FailureKind::Terminal,
            code: if code == 0 { 500 } else { code },
            message: message.into(),
            retry_after: None,
        }
    }

    pub fn pause(code: u32, message: impl Into<String>) -> Self {
        Self {
            kind: FailureKind::Pause,
            code: if code == 0 { 500 } else { code },
            message: message.into(),
            retry_after: None,
        }
    }

    pub fn retryable(
        code: u32,
        message: impl Into<String>,
        retry_after: Option<Duration>,
    ) -> Self {
        Self {
            kind: FailureKind::Retryable,
            code: if code == 0 { 500 } else { code },
            message: message.into(),
            retry_after,
        }
    }
}

/// Error returned by handlers and `ctx.run` closures.
///
/// Any standard error (`std::error::Error + Send + Sync + 'static`, `anyhow::Error`, etc.)
/// converts into a retryable `HandlerError` via `?`. [`TerminalError`], [`PauseError`],
/// [`RetryableError`], and [`SegmentedValueError`] preserve their semantics even when wrapped.
#[derive(Debug)]
pub struct HandlerError {
    failure: Failure,
}

impl HandlerError {
    pub fn terminal(code: u32, message: impl Into<String>) -> Self {
        Self {
            failure: Failure::terminal(code, message),
        }
    }

    pub fn pause(message: impl Into<String>) -> Self {
        Self {
            failure: Failure::pause(500, message),
        }
    }

    pub fn retryable(code: u32, message: impl Into<String>, retry_after: Option<Duration>) -> Self {
        Self {
            failure: Failure::retryable(code, message, retry_after),
        }
    }

    pub fn from_failure(failure: Failure) -> Self {
        Self { failure }
    }

    pub fn into_failure(self) -> Failure {
        self.failure
    }

    pub fn failure(&self) -> &Failure {
        &self.failure
    }

    pub fn is_terminal(&self) -> bool {
        self.failure.kind == FailureKind::Terminal
    }

    pub fn is_pause(&self) -> bool {
        self.failure.kind == FailureKind::Pause
    }

    pub fn as_terminal(&self) -> Option<TerminalError> {
        if self.failure.kind == FailureKind::Terminal {
            Some(TerminalError::with_code(
                self.failure.code,
                self.failure.message.clone(),
            ))
        } else {
            None
        }
    }

    pub fn code(&self) -> u32 {
        self.failure.code
    }

    pub fn message(&self) -> &str {
        &self.failure.message
    }
}

impl fmt::Display for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.failure.message)
    }
}

fn classify_error_chain(err: &(dyn std::error::Error + 'static)) -> Failure {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(t) = e.downcast_ref::<TerminalError>() {
            return Failure::terminal(t.code(), t.message());
        }
        if let Some(p) = e.downcast_ref::<PauseError>() {
            return Failure::pause(p.code(), p.message());
        }
        if let Some(r) = e.downcast_ref::<RetryableError>() {
            return Failure::retryable(r.code(), r.message(), r.retry_after_delay());
        }
        if let Some(sv) = e.downcast_ref::<SegmentedValueError>() {
            return Failure::retryable(500, format!("segmented value: {}", sv.message), None);
        }
        cur = e.source();
    }
    Failure::retryable(500, err.to_string(), None)
}

impl<E> From<E> for HandlerError
where
    E: Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
{
    fn from(err: E) -> Self {
        let boxed: Box<dyn std::error::Error + Send + Sync + 'static> = err.into();
        let failure = classify_error_chain(boxed.as_ref());
        Self { failure }
    }
}

/// Standard return type for Cairnflow handlers and `ctx.run` closures.
pub type HandlerResult<T> = Result<T, HandlerError>;
