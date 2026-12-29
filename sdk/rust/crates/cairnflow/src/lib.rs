// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Rust SDK for Cairnflow durable execution.
//!
//! Speaks Cairnflow Service Protocol v1 (wire versions 1–6) over `REQUEST_RESPONSE`
//! (HTTP/1.1) and `BIDI_STREAM` (HTTP/2 h2c), plus AWS Lambda.

pub mod codec;
pub mod context;
pub mod future;
pub mod manifest;
pub mod service;

#[cfg(feature = "server")]
pub mod endpoint;

#[cfg(feature = "server")]
pub mod lambda;

#[cfg(feature = "pull")]
pub mod pull;

#[cfg(feature = "client")]
pub mod client;

#[doc(hidden)]
pub use bytes;
#[doc(hidden)]
pub use cairnflow_core as core;
#[doc(hidden)]
pub use cairnflow_wire as wire;

pub use cairnflow_core::{
    CairnRng, Failure, FailureKind, HandlerError, HandlerResult, InvocationInfo, LogLevel,
    PauseError, QueueMark, RetryableError, ScheduleMark, SegmentedValueError, SignalId,
    StreamRecordIdent, TerminalError, CANCELLED_CODE,
};
pub use codec::RawBytes;
pub use context::{
    ArtifactRef, ArtifactsHandle, Awakeable, CallOptions, Context, ContextCalls, ContextInfo,
    ContextPromises, ContextReadState, ContextSideEffects, ContextSignals, ContextStreams,
    ContextTimers, ContextWriteState, DurablePromise, FromObjectContext, FromServiceContext,
    LogHandle, ObjectContext, RunContext, ScopedContext, SharedObjectContext,
    SharedWorkflowContext, SpanGuard, StreamHandle, TraceHandle, WorkflowContext,
};
pub use future::{
    all2, race2, race3, wait_all, wait_first, CairnFuture, DurableFuture, Either, Either3,
};
pub use manifest::{
    manifest_json, ManifestOptions, DISCOVERY_V1, INVOCATION_V1, MAX_PROTOCOL_VERSION,
    MIN_PROTOCOL_VERSION,
};
pub use service::{
    BindableService, HandlerDef, HandlerKind, HandlerOptions, ObjectBuilder, OnMaxAttempts,
    RetryPolicy, ServiceBuilder, ServiceDef, ServiceKind, WorkflowBuilder,
};

#[cfg(feature = "server")]
pub use endpoint::{ConfigError, Endpoint, EndpointBody, EndpointBuilder, HttpServer};
#[cfg(feature = "server")]
pub use lambda::{LambdaAdapter, LambdaHttpEvent, LambdaHttpResponse};
#[cfg(feature = "pull")]
pub use pull::{PullError, PullWorker, WorkerOptions, PULL_SUBPROTOCOL};

#[cfg(feature = "client")]
pub use client::{
    Client, ClientBuilder, ClientError, EnqueueAck, EnqueueOptions, InvocationHandle,
    InvocationStatusView, InvokeOptions, LastFailure, QueueAdvanceAck, QueueDefinition,
    QueueDeleteAck, QueueHandle, QueueList, QueueMessage, QueueTarget, QueueView, QueuesClient,
    ScheduleDefinition, ScheduleLast, ScheduleList, ScheduleTarget, ScheduleView, SchedulesClient,
};

#[cfg(feature = "macros")]
pub use cairnflow_macros::{object, service, workflow};

/// Commonly imported types, traits, and macros.
pub mod prelude {
    pub use crate::codec::RawBytes;
    pub use crate::context::{
        ArtifactRef, Awakeable, CallOptions, Context, ContextCalls, ContextInfo, ContextPromises,
        ContextReadState, ContextSideEffects, ContextSignals, ContextStreams, ContextTimers,
        ContextWriteState, DurablePromise, FromObjectContext, FromServiceContext, LogHandle,
        ObjectContext, RunContext, ScopedContext, SharedObjectContext, SharedWorkflowContext,
        SpanGuard, StreamHandle, TraceHandle, WorkflowContext,
    };
    #[cfg(feature = "server")]
    pub use crate::endpoint::{Endpoint, HttpServer};
    pub use crate::future::{
        all2, race2, race3, wait_all, wait_first, CairnFuture, DurableFuture, Either, Either3,
    };
    #[cfg(feature = "pull")]
    pub use crate::pull::{PullWorker, WorkerOptions};
    pub use crate::select;
    pub use crate::service::{
        BindableService, HandlerOptions, ObjectBuilder, OnMaxAttempts, RetryPolicy, ServiceBuilder,
        WorkflowBuilder,
    };
    #[cfg(feature = "macros")]
    pub use crate::{object, service, workflow};
    pub use crate::{
        HandlerError, HandlerResult, LogLevel, PauseError, RetryableError, SegmentedValueError,
        TerminalError,
    };
}
