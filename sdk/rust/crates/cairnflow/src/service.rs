// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Service, Virtual Object, and Workflow definitions (both builder API and macro trait).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cairnflow_core::{HandlerFn, HandlerResult, TurnHandle};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::codec::{decode_input, encode_json};
use crate::context::{
    Context, ObjectContext, SharedObjectContext, SharedWorkflowContext, WorkflowContext,
};

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ServiceKind {
    Service,
    VirtualObject,
    Workflow,
}

impl ServiceKind {
    pub const fn as_manifest_str(self) -> &'static str {
        match self {
            ServiceKind::Service => "SERVICE",
            ServiceKind::VirtualObject => "VIRTUAL_OBJECT",
            ServiceKind::Workflow => "WORKFLOW",
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum HandlerKind {
    Default,
    Exclusive,
    Shared,
    Workflow,
}

impl HandlerKind {
    pub const fn as_manifest_str(self) -> Option<&'static str> {
        match self {
            HandlerKind::Default => None,
            HandlerKind::Exclusive => Some("EXCLUSIVE"),
            HandlerKind::Shared => Some("SHARED"),
            HandlerKind::Workflow => Some("WORKFLOW"),
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum OnMaxAttempts {
    Pause,
    Kill,
}

impl OnMaxAttempts {
    pub const fn as_manifest_str(self) -> &'static str {
        match self {
            OnMaxAttempts::Pause => "PAUSE",
            OnMaxAttempts::Kill => "KILL",
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct RetryPolicy {
    pub initial_interval: Option<Duration>,
    pub max_interval: Option<Duration>,
    pub exponentiation_factor: Option<f64>,
    pub max_attempts: Option<u32>,
    pub on_max_attempts: Option<OnMaxAttempts>,
}

#[derive(Clone, Debug, Default)]
pub struct HandlerOptions {
    pub retry_policy: Option<RetryPolicy>,
    pub inactivity_timeout: Option<Duration>,
    pub journal_retention: Option<Duration>,
    pub log_level: Option<String>,
    pub runtime_trace: bool,
    pub log_flush: Option<Duration>,
}

impl HandlerOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }

    pub fn inactivity_timeout(mut self, d: Duration) -> Self {
        self.inactivity_timeout = Some(d);
        self
    }

    pub fn journal_retention(mut self, d: Duration) -> Self {
        self.journal_retention = Some(d);
        self
    }

    pub fn log_level(mut self, level: impl Into<String>) -> Self {
        self.log_level = Some(level.into());
        self
    }

    pub fn runtime_trace(mut self, enabled: bool) -> Self {
        self.runtime_trace = enabled;
        self
    }

    pub fn log_flush(mut self, d: Duration) -> Self {
        self.log_flush = Some(d);
        self
    }
}

#[derive(Clone)]
pub struct HandlerDef {
    pub name: String,
    pub kind: HandlerKind,
    pub options: HandlerOptions,
    pub body: HandlerFn,
}

#[derive(Clone)]
pub struct ServiceDef {
    pub name: String,
    pub kind: ServiceKind,
    pub options: HandlerOptions,
    pub handlers: Vec<HandlerDef>,
}

impl ServiceDef {
    pub fn find_handler(&self, name: &str) -> Option<&HandlerDef> {
        self.handlers.iter().find(|h| h.name == name)
    }

    pub fn effective_log_level(&self, h: &HandlerDef) -> String {
        h.options
            .log_level
            .clone()
            .or_else(|| self.options.log_level.clone())
            .unwrap_or_else(|| "info".to_string())
    }
}

/// Trait implemented by any service, virtual object, or workflow that can be bound to an
/// [`crate::Endpoint`].
///
/// Implemented automatically by [`ServiceDef`], [`ServiceBuilder`], [`ObjectBuilder`],
/// [`WorkflowBuilder`], and by the `#[service]`, `#[object]`, and `#[workflow]` proc-macros.
pub trait BindableService {
    fn into_service_def(self) -> ServiceDef;
}

impl BindableService for ServiceDef {
    fn into_service_def(self) -> ServiceDef {
        self
    }
}

// ── Builder API (macro-free) ─────────────────────────────────────────────

pub struct ServiceBuilder {
    def: ServiceDef,
}

impl ServiceBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            def: ServiceDef {
                name: name.into(),
                kind: ServiceKind::Service,
                options: HandlerOptions::default(),
                handlers: Vec::new(),
            },
        }
    }

    pub fn options(mut self, opts: HandlerOptions) -> Self {
        self.def.options = opts;
        self
    }

    pub fn handler<I, O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(Context<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.handler_with(name, HandlerOptions::default(), f)
    }

    pub fn handler_with<I, O, F, Fut>(
        mut self,
        name: impl Into<String>,
        options: HandlerOptions,
        f: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(Context<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        let f = Arc::new(f);
        let body: HandlerFn = Arc::new(move |turn: TurnHandle, input| {
            let f = f.clone();
            Box::pin(async move {
                let decoded: I = decode_input(&input)?;
                let ctx = Context::from_turn(turn);
                let out = f(ctx, decoded).await?;
                encode_json(&out)
            })
        });
        self.def.handlers.push(HandlerDef {
            name: name.into(),
            kind: HandlerKind::Default,
            options,
            body,
        });
        self
    }

    pub fn handler_no_input<O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        O: Serialize + Send + 'static,
        F: Fn(Context<'static>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.handler_with(
            name,
            HandlerOptions::default(),
            move |ctx, _: serde_json::Value| f(ctx),
        )
    }

    pub fn build(self) -> ServiceDef {
        self.def
    }
}

impl BindableService for ServiceBuilder {
    fn into_service_def(self) -> ServiceDef {
        self.build()
    }
}

pub struct ObjectBuilder {
    def: ServiceDef,
}

impl ObjectBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            def: ServiceDef {
                name: name.into(),
                kind: ServiceKind::VirtualObject,
                options: HandlerOptions::default(),
                handlers: Vec::new(),
            },
        }
    }

    pub fn options(mut self, opts: HandlerOptions) -> Self {
        self.def.options = opts;
        self
    }

    pub fn exclusive<I, O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(ObjectContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.exclusive_with(name, HandlerOptions::default(), f)
    }

    pub fn exclusive_with<I, O, F, Fut>(
        mut self,
        name: impl Into<String>,
        options: HandlerOptions,
        f: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(ObjectContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        let f = Arc::new(f);
        let body: HandlerFn = Arc::new(move |turn: TurnHandle, input| {
            let f = f.clone();
            Box::pin(async move {
                let decoded: I = decode_input(&input)?;
                let ctx = ObjectContext::from_turn(turn);
                let out = f(ctx, decoded).await?;
                encode_json(&out)
            })
        });
        self.def.handlers.push(HandlerDef {
            name: name.into(),
            kind: HandlerKind::Exclusive,
            options,
            body,
        });
        self
    }

    pub fn shared<I, O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(SharedObjectContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.shared_with(name, HandlerOptions::default(), f)
    }

    pub fn shared_with<I, O, F, Fut>(
        mut self,
        name: impl Into<String>,
        options: HandlerOptions,
        f: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(SharedObjectContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        let f = Arc::new(f);
        let body: HandlerFn = Arc::new(move |turn: TurnHandle, input| {
            let f = f.clone();
            Box::pin(async move {
                let decoded: I = decode_input(&input)?;
                let ctx = SharedObjectContext::from_turn(turn);
                let out = f(ctx, decoded).await?;
                encode_json(&out)
            })
        });
        self.def.handlers.push(HandlerDef {
            name: name.into(),
            kind: HandlerKind::Shared,
            options,
            body,
        });
        self
    }

    pub fn exclusive_no_input<O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        O: Serialize + Send + 'static,
        F: Fn(ObjectContext<'static>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.exclusive_with(
            name,
            HandlerOptions::default(),
            move |ctx, _: serde_json::Value| f(ctx),
        )
    }

    pub fn shared_no_input<O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        O: Serialize + Send + 'static,
        F: Fn(SharedObjectContext<'static>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.shared_with(
            name,
            HandlerOptions::default(),
            move |ctx, _: serde_json::Value| f(ctx),
        )
    }

    pub fn build(self) -> ServiceDef {
        self.def
    }
}

impl BindableService for ObjectBuilder {
    fn into_service_def(self) -> ServiceDef {
        self.build()
    }
}

pub struct WorkflowBuilder {
    def: ServiceDef,
}

impl WorkflowBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            def: ServiceDef {
                name: name.into(),
                kind: ServiceKind::Workflow,
                options: HandlerOptions::default(),
                handlers: Vec::new(),
            },
        }
    }

    pub fn options(mut self, opts: HandlerOptions) -> Self {
        self.def.options = opts;
        self
    }

    pub fn main<I, O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(WorkflowContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.main_with(name, HandlerOptions::default(), f)
    }

    pub fn main_with<I, O, F, Fut>(
        mut self,
        name: impl Into<String>,
        options: HandlerOptions,
        f: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(WorkflowContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        let f = Arc::new(f);
        let body: HandlerFn = Arc::new(move |turn: TurnHandle, input| {
            let f = f.clone();
            Box::pin(async move {
                let decoded: I = decode_input(&input)?;
                let ctx = WorkflowContext::from_turn(turn);
                let out = f(ctx, decoded).await?;
                encode_json(&out)
            })
        });
        self.def.handlers.push(HandlerDef {
            name: name.into(),
            kind: HandlerKind::Workflow,
            options,
            body,
        });
        self
    }

    pub fn shared<I, O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(SharedWorkflowContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.shared_with(name, HandlerOptions::default(), f)
    }

    pub fn shared_with<I, O, F, Fut>(
        mut self,
        name: impl Into<String>,
        options: HandlerOptions,
        f: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(SharedWorkflowContext<'static>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        let f = Arc::new(f);
        let body: HandlerFn = Arc::new(move |turn: TurnHandle, input| {
            let f = f.clone();
            Box::pin(async move {
                let decoded: I = decode_input(&input)?;
                let ctx = SharedWorkflowContext::from_turn(turn);
                let out = f(ctx, decoded).await?;
                encode_json(&out)
            })
        });
        self.def.handlers.push(HandlerDef {
            name: name.into(),
            kind: HandlerKind::Shared,
            options,
            body,
        });
        self
    }

    pub fn main_no_input<O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        O: Serialize + Send + 'static,
        F: Fn(WorkflowContext<'static>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.main_with(
            name,
            HandlerOptions::default(),
            move |ctx, _: serde_json::Value| f(ctx),
        )
    }

    pub fn shared_no_input<O, F, Fut>(self, name: impl Into<String>, f: F) -> Self
    where
        O: Serialize + Send + 'static,
        F: Fn(SharedWorkflowContext<'static>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult<O>> + Send + 'static,
    {
        self.shared_with(
            name,
            HandlerOptions::default(),
            move |ctx, _: serde_json::Value| f(ctx),
        )
    }

    pub fn build(self) -> ServiceDef {
        self.def
    }
}

impl BindableService for WorkflowBuilder {
    fn into_service_def(self) -> ServiceDef {
        self.build()
    }
}
