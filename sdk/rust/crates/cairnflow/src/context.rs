// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Typed invocation contexts and compile-time capability traits (modeled after Restate's
//! Rust SDK capability separation and extended for Cairnflow's v1–v6 features).

use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::time::Duration;

use bytes::Bytes;
use cairnflow_core::{
    CairnRng, CallSpec, CommandTicket, HandlerResult, InvocationInfo, JournalResult, Leaf,
    QueueMark, RunOutcome, RunScope, ScheduleMark, SignalId, StreamRecordIdent, TerminalError,
    TurnHandle,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::codec::{decode_json, encode_json};
use crate::future::CairnFuture;

// ── Sealed internal trait ────────────────────────────────────────────────

mod private {
    pub trait Sealed {
        fn turn(&self) -> &cairnflow_core::TurnHandle;
    }
}

// ── Context types ────────────────────────────────────────────────────────

/// Execution context for a stateless `SERVICE` handler.
///
/// Does not implement [`ContextReadState`], [`ContextWriteState`], or [`ContextPromises`]:
/// calling state or promise APIs on a plain service is a compile-time error.
///
/// ```compile_fail
/// use cairnflow::prelude::*;
/// async fn bad(ctx: Context<'_>) -> HandlerResult<()> {
///     let _ = ctx.get::<i64>("count")?.await?;
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct Context<'ctx> {
    turn: TurnHandle,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Exclusive execution context for a keyed `VIRTUAL_OBJECT` handler.
///
/// Exclusive handlers for a given key run sequentially and can both read and write state.
#[derive(Clone)]
pub struct ObjectContext<'ctx> {
    turn: TurnHandle,
    key: String,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Shared execution context for a keyed `VIRTUAL_OBJECT` handler.
///
/// Runs concurrently with exclusive handlers and can read state, but does **not** implement
/// [`ContextWriteState`].
///
/// ```compile_fail
/// use cairnflow::prelude::*;
/// async fn bad(ctx: SharedObjectContext<'_>) -> HandlerResult<()> {
///     ctx.set("count", &1i64)?;
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct SharedObjectContext<'ctx> {
    turn: TurnHandle,
    key: String,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Execution context for the main (`run`) handler of a `WORKFLOW`.
#[derive(Clone)]
pub struct WorkflowContext<'ctx> {
    turn: TurnHandle,
    key: String,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Execution context for shared handlers of a `WORKFLOW` (query state, resolve promises, signal).
#[derive(Clone)]
pub struct SharedWorkflowContext<'ctx> {
    turn: TurnHandle,
    key: String,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Scoped view over a context whose calls all carry `scope` and `limit_key` (wire v2).
#[derive(Clone)]
pub struct ScopedContext<'ctx> {
    turn: TurnHandle,
    scope: String,
    limit_key: String,
    _lifetime: PhantomData<&'ctx ()>,
}

/// Context passed into `ctx.run(...)` closures.
///
/// Intentionally does **not** implement any durable context trait so calling durable steps
/// inside a side-effect closure is a compile-time error.
///
/// ```compile_fail
/// use std::time::Duration;
/// use cairnflow::prelude::*;
/// async fn bad(rc: RunContext) -> HandlerResult<()> {
///     rc.sleep(Duration::from_secs(1)).await?;
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct RunContext {
    scope: RunScope,
}

impl<'ctx> Context<'ctx> {
    #[doc(hidden)]
    pub fn from_turn(turn: TurnHandle) -> Self {
        Self {
            turn,
            _lifetime: PhantomData,
        }
    }
}

impl<'ctx> ObjectContext<'ctx> {
    #[doc(hidden)]
    pub fn from_turn(turn: TurnHandle) -> Self {
        let key = turn.info().key;
        Self {
            turn,
            key,
            _lifetime: PhantomData,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl<'ctx> SharedObjectContext<'ctx> {
    #[doc(hidden)]
    pub fn from_turn(turn: TurnHandle) -> Self {
        let key = turn.info().key;
        Self {
            turn,
            key,
            _lifetime: PhantomData,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl<'ctx> WorkflowContext<'ctx> {
    #[doc(hidden)]
    pub fn from_turn(turn: TurnHandle) -> Self {
        let key = turn.info().key;
        Self {
            turn,
            key,
            _lifetime: PhantomData,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl<'ctx> SharedWorkflowContext<'ctx> {
    #[doc(hidden)]
    pub fn from_turn(turn: TurnHandle) -> Self {
        let key = turn.info().key;
        Self {
            turn,
            key,
            _lifetime: PhantomData,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl private::Sealed for Context<'_> {
    fn turn(&self) -> &TurnHandle {
        &self.turn
    }
}
impl private::Sealed for ObjectContext<'_> {
    fn turn(&self) -> &TurnHandle {
        &self.turn
    }
}
impl private::Sealed for SharedObjectContext<'_> {
    fn turn(&self) -> &TurnHandle {
        &self.turn
    }
}
impl private::Sealed for WorkflowContext<'_> {
    fn turn(&self) -> &TurnHandle {
        &self.turn
    }
}
impl private::Sealed for SharedWorkflowContext<'_> {
    fn turn(&self) -> &TurnHandle {
        &self.turn
    }
}

// ── Capability traits ────────────────────────────────────────────────────

/// Invocation metadata and deterministic PRNG available on every handler context.
pub trait ContextInfo: private::Sealed {
    fn info(&self) -> InvocationInfo {
        self.turn().info()
    }

    fn invocation_id(&self) -> Bytes {
        self.turn().info().id
    }

    fn debug_id(&self) -> String {
        self.turn().info().debug_id
    }

    fn attempt(&self) -> u32 {
        self.turn().info().attempt
    }

    fn idempotency_key(&self) -> Option<String> {
        self.turn().info().idempotency_key
    }

    fn headers(&self) -> HashMap<String, String> {
        self.turn().info().headers
    }

    fn schedule(&self) -> Option<ScheduleMark> {
        self.turn().info().schedule
    }

    fn queue(&self) -> Option<QueueMark> {
        self.turn().info().queue
    }

    fn wire_version(&self) -> u32 {
        self.turn().info().wire_version
    }

    /// Deterministic uniform float in `[0.0, 1.0)` matching TS/Python/Go `ctx.random()`.
    fn random(&self) -> f64 {
        self.turn().next_random_f64()
    }

    /// Deterministic `u64` from the invocation's `xorshift64*` PRNG.
    fn random_u64(&self) -> u64 {
        self.turn().next_random_u64()
    }

    /// Deterministic RFC 4122 v4 UUID string.
    fn uuid(&self) -> String {
        self.turn().next_uuid()
    }

    /// Creates a deterministic [`CairnRng`] seeded from the next invocation PRNG value.
    fn rand(&self) -> CairnRng {
        CairnRng::new(self.turn().next_random_u64())
    }
}

/// Read-only access to keyed state (Objects & Workflows).
pub trait ContextReadState: private::Sealed {
    /// Reads state key `key` as JSON, returning `Ok(None)` when absent.
    fn get<T: DeserializeOwned>(&self, key: &str) -> HandlerResult<CairnFuture<Option<T>>> {
        let ticket = self.turn().get_state(key)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            false,
            decode_optional_json::<T>,
        ))
    }

    /// Reads raw bytes stored under `key`, returning `Ok(None)` when absent.
    fn get_raw(&self, key: &str) -> HandlerResult<CairnFuture<Option<Bytes>>> {
        let ticket = self.turn().get_state(key)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            false,
            decode_optional_raw,
        ))
    }

    /// Lists all state keys of this object/workflow.
    fn state_keys(&self) -> HandlerResult<CairnFuture<Vec<String>>> {
        let ticket = self.turn().get_state_keys()?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            false,
            decode_state_keys,
        ))
    }
}

/// Write access to keyed state (Exclusive Object & Workflow Main handlers only).
pub trait ContextWriteState: ContextReadState {
    fn set<T: Serialize>(&self, key: &str, value: &T) -> HandlerResult<()> {
        let bytes = encode_json(value)?;
        self.turn().set_state(key, bytes)
    }

    fn set_raw(&self, key: &str, value: impl Into<Bytes>) -> HandlerResult<()> {
        self.turn().set_state(key, value.into())
    }

    fn clear(&self, key: &str) -> HandlerResult<()> {
        self.turn().clear_state(key)
    }

    fn clear_all(&self) -> HandlerResult<()> {
        self.turn().clear_all_state()
    }
}

/// Durable timers.
pub trait ContextTimers: private::Sealed {
    /// Schedules a durable timer and returns its future.
    fn after(&self, duration: Duration) -> HandlerResult<CairnFuture<()>> {
        let ticket = self.turn().sleep(duration, None)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            true,
            decode_void,
        ))
    }

    /// Schedules a named durable timer and returns its future.
    fn after_named(&self, duration: Duration, name: &str) -> HandlerResult<CairnFuture<()>> {
        let ticket = self.turn().sleep(duration, Some(name))?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            true,
            decode_void,
        ))
    }

    /// Sleeps durably for `duration`.
    fn sleep(&self, duration: Duration) -> impl Future<Output = HandlerResult<()>> {
        async move {
            let fut = self.after(duration)?;
            fut.await
        }
    }
}

/// Durable side-effect execution (`ctx.run`).
pub trait ContextSideEffects: private::Sealed {
    /// Starts a named durable side effect without waiting yet; await the returned future for the result.
    fn run_async<T, F, Fut>(&self, name: &str, f: F) -> HandlerResult<CairnFuture<T>>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(RunContext) -> Fut,
        Fut: Future<Output = HandlerResult<T>> + Send + 'static,
    {
        self.run_inner(name, false, f)
    }

    /// Starts a named cancellable durable side effect without waiting yet.
    fn run_cancellable_async<T, F, Fut>(&self, name: &str, f: F) -> HandlerResult<CairnFuture<T>>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(RunContext) -> Fut,
        Fut: Future<Output = HandlerResult<T>> + Send + 'static,
    {
        self.run_inner(name, true, f)
    }

    /// Runs a named durable side effect and awaits its durable result.
    fn run<T, F, Fut>(&self, name: &str, f: F) -> impl Future<Output = HandlerResult<T>>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(RunContext) -> Fut,
        Fut: Future<Output = HandlerResult<T>> + Send + 'static,
    {
        async move {
            let fut = self.run_async(name, f)?;
            fut.await
        }
    }

    /// Runs a named cancellable durable side effect and awaits its durable result.
    fn run_cancellable<T, F, Fut>(&self, name: &str, f: F) -> impl Future<Output = HandlerResult<T>>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(RunContext) -> Fut,
        Fut: Future<Output = HandlerResult<T>> + Send + 'static,
    {
        async move {
            let fut = self.run_cancellable_async(name, f)?;
            fut.await
        }
    }

    #[doc(hidden)]
    fn run_inner<T, F, Fut>(
        &self,
        name: &str,
        cancellable: bool,
        f: F,
    ) -> HandlerResult<CairnFuture<T>>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(RunContext) -> Fut,
        Fut: Future<Output = HandlerResult<T>> + Send + 'static,
    {
        let ticket = self.turn().run_async(name, cancellable, |scope| {
            let rc = RunContext {
                scope: scope.clone(),
            };
            let fut = f(rc);
            async move {
                match fut.await {
                    Ok(val) => match encode_json(&val) {
                        Ok(bytes) => RunOutcome::Value(bytes),
                        Err(e) => RunOutcome::Failure(e.into_failure()),
                    },
                    Err(e) => {
                        if cancellable && scope.is_cancelled() {
                            RunOutcome::Cancelled
                        } else {
                            RunOutcome::Failure(e.into_failure())
                        }
                    }
                }
            }
        })?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            cancellable,
            decode_required_json::<T>,
        ))
    }
}

/// Options for durable inter-service calls and one-way sends.
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    pub idempotency_key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    pub spread: bool,
    pub tags: Vec<(String, String)>,
    pub name: Option<String>,
}

impl CallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }

    pub fn limit_key(mut self, limit_key: impl Into<String>) -> Self {
        self.limit_key = Some(limit_key.into());
        self
    }

    pub fn spread(mut self) -> Self {
        self.spread = true;
        self
    }

    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.push((key.into(), value.into()));
        self
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

/// Durable inter-service calls, one-way sends, attach/get-output, and continue-as-new.
pub trait ContextCalls: private::Sealed {
    /// Creates a typed in-handler client for a stateless `#[service]`.
    ///
    /// Passing a keyed `#[object]` or `#[workflow]` client here is a compile-time error:
    ///
    /// ```compile_fail
    /// use cairnflow::prelude::*;
    /// struct Counter;
    /// #[cairnflow::object]
    /// impl Counter {
    ///     #[handler]
    ///     async fn inc(&self, _ctx: ObjectContext<'_>, n: i64) -> HandlerResult<i64> {
    ///         Ok(n)
    ///     }
    /// }
    /// fn bad(ctx: Context<'_>) {
    ///     let _ = ctx.service_client::<CounterClient>();
    /// }
    /// ```
    fn service_client<C: FromServiceContext>(&self) -> C {
        C::from_service_turn(self.turn().clone())
    }

    /// Creates a typed in-handler client for a keyed `#[object]` or `#[workflow]`.
    fn object_client<C: FromObjectContext>(&self, key: impl Into<String>) -> C {
        C::from_object_turn(self.turn().clone(), key.into())
    }

    fn call<I: Serialize, O: DeserializeOwned>(
        &self,
        service: &str,
        handler: &str,
        input: &I,
    ) -> HandlerResult<CairnFuture<O>> {
        self.call_with(service, "", handler, input, CallOptions::default())
    }

    fn call_object<I: Serialize, O: DeserializeOwned>(
        &self,
        service: &str,
        key: &str,
        handler: &str,
        input: &I,
    ) -> HandlerResult<CairnFuture<O>> {
        self.call_with(service, key, handler, input, CallOptions::default())
    }

    fn call_with<I: Serialize, O: DeserializeOwned>(
        &self,
        service: &str,
        key: &str,
        handler: &str,
        input: &I,
        opts: CallOptions,
    ) -> HandlerResult<CairnFuture<O>> {
        let bytes = encode_json(input)?;
        let spec = CallSpec {
            service: service.to_string(),
            handler: handler.to_string(),
            key: key.to_string(),
            input: bytes,
            idempotency_key: opts.idempotency_key,
            scope: opts.scope,
            limit_key: opts.limit_key,
            spread: opts.spread,
            tags: opts.tags,
            name: opts.name.unwrap_or_default(),
        };
        let ticket = self.turn().call(spec)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            true,
            decode_required_json::<O>,
        ))
    }

    fn send<I: Serialize>(
        &self,
        service: &str,
        key: &str,
        handler: &str,
        input: &I,
        delay: Duration,
        opts: CallOptions,
    ) -> HandlerResult<()> {
        let bytes = encode_json(input)?;
        let spec = CallSpec {
            service: service.to_string(),
            handler: handler.to_string(),
            key: key.to_string(),
            input: bytes,
            idempotency_key: opts.idempotency_key,
            scope: opts.scope,
            limit_key: opts.limit_key,
            spread: opts.spread,
            tags: opts.tags,
            name: opts.name.unwrap_or_default(),
        };
        self.turn().send(spec, delay)
    }

    /// Returns a scoped view whose calls all carry `scope` and `limit_key` (wire v2).
    fn scoped<'a>(
        &'a self,
        scope: impl Into<String>,
        limit_key: impl Into<String>,
    ) -> ScopedContext<'a> {
        ScopedContext {
            turn: self.turn().clone(),
            scope: scope.into(),
            limit_key: limit_key.into(),
            _lifetime: PhantomData,
        }
    }

    fn attach<O: DeserializeOwned>(&self, invocation_id: &str) -> HandlerResult<CairnFuture<O>> {
        let ticket = self.turn().attach(invocation_id, None)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            true,
            decode_required_json::<O>,
        ))
    }

    fn get_output<O: DeserializeOwned>(
        &self,
        invocation_id: &str,
    ) -> HandlerResult<CairnFuture<Option<O>>> {
        let ticket = self.turn().get_invocation_output(invocation_id, None)?;
        Ok(CairnFuture::new(
            self.turn().clone(),
            ticket,
            false,
            decode_optional_json::<O>,
        ))
    }

    /// Ends the current invocation and starts a fresh one for the same target with `input` (wire v3).
    fn continue_as_new<I: Serialize>(&self, input: &I) -> HandlerResult<()> {
        let bytes = encode_json(input)?;
        self.turn().continue_as_new(bytes)
    }
}

impl<'ctx> ScopedContext<'ctx> {
    pub fn call<I: Serialize, O: DeserializeOwned>(
        &self,
        service: &str,
        handler: &str,
        input: &I,
    ) -> HandlerResult<CairnFuture<O>> {
        self.call_object(service, "", handler, input)
    }

    pub fn call_object<I: Serialize, O: DeserializeOwned>(
        &self,
        service: &str,
        key: &str,
        handler: &str,
        input: &I,
    ) -> HandlerResult<CairnFuture<O>> {
        let bytes = encode_json(input)?;
        let spec = CallSpec {
            service: service.to_string(),
            handler: handler.to_string(),
            key: key.to_string(),
            input: bytes,
            scope: Some(self.scope.clone()),
            limit_key: if self.limit_key.is_empty() {
                None
            } else {
                Some(self.limit_key.clone())
            },
            ..CallSpec::default()
        };
        let ticket = self.turn.call(spec)?;
        Ok(CairnFuture::new(
            self.turn.clone(),
            ticket,
            true,
            decode_required_json::<O>,
        ))
    }

    pub fn send<I: Serialize>(
        &self,
        service: &str,
        key: &str,
        handler: &str,
        input: &I,
        delay: Duration,
    ) -> HandlerResult<()> {
        let bytes = encode_json(input)?;
        let spec = CallSpec {
            service: service.to_string(),
            handler: handler.to_string(),
            key: key.to_string(),
            input: bytes,
            scope: Some(self.scope.clone()),
            limit_key: if self.limit_key.is_empty() {
                None
            } else {
                Some(self.limit_key.clone())
            },
            ..CallSpec::default()
        };
        self.turn.send(spec, delay)
    }
}

/// Trait implemented by generated in-handler clients for stateless `#[service]`s.
pub trait FromServiceContext: Sized {
    fn from_service_turn(turn: TurnHandle) -> Self;
}

/// Trait implemented by generated in-handler clients for keyed `#[object]`s and `#[workflow]`s.
pub trait FromObjectContext: Sized {
    fn from_object_turn(turn: TurnHandle, key: String) -> Self;
}

/// Signals and awakeables.
pub trait ContextSignals: private::Sealed {
    fn signal<T: DeserializeOwned>(&self, name: &str) -> CairnFuture<T> {
        CairnFuture::new(
            self.turn().clone(),
            CommandTicket::Leaf(Leaf::SignalName(name.to_string())),
            true,
            decode_required_json::<T>,
        )
    }

    fn signal_by_index<T: DeserializeOwned>(&self, idx: u32) -> CairnFuture<T> {
        CairnFuture::new(
            self.turn().clone(),
            CommandTicket::Leaf(Leaf::SignalIndex(idx)),
            true,
            decode_required_json::<T>,
        )
    }

    fn send_signal<T: Serialize>(
        &self,
        target_invocation_id: &str,
        name: &str,
        value: &T,
    ) -> HandlerResult<()> {
        let bytes = encode_json(value)?;
        self.turn().send_signal(
            target_invocation_id,
            SignalId::Name(name.to_string()),
            Some(bytes),
        )
    }

    fn send_signal_by_index<T: Serialize>(
        &self,
        target_invocation_id: &str,
        idx: u32,
        value: &T,
    ) -> HandlerResult<()> {
        let bytes = encode_json(value)?;
        self.turn()
            .send_signal(target_invocation_id, SignalId::Index(idx), Some(bytes))
    }

    /// Creates a new awakeable (allocates the next signal index starting at 17).
    fn awakeable<T: DeserializeOwned>(&self) -> Awakeable<T> {
        let (idx, id) = self.turn().alloc_awakeable();
        let fut = CairnFuture::new(
            self.turn().clone(),
            CommandTicket::Leaf(Leaf::SignalIndex(idx)),
            true,
            decode_required_json::<T>,
        );
        Awakeable { id, future: fut }
    }
}

/// External promise created by [`ContextSignals::awakeable`].
pub struct Awakeable<T> {
    id: String,
    future: CairnFuture<T>,
}

impl<T> Awakeable<T> {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn future(self) -> CairnFuture<T> {
        self.future
    }

    pub fn into_parts(self) -> (String, CairnFuture<T>) {
        (self.id, self.future)
    }
}

/// Durable promises (Objects & Workflows).
pub trait ContextPromises: private::Sealed {
    fn promise<T: Serialize + DeserializeOwned>(&self, name: &str) -> DurablePromise<T> {
        DurablePromise {
            turn: self.turn().clone(),
            name: name.to_string(),
            _ty: PhantomData,
        }
    }
}

/// Handle to a durable promise scoped to an Object or Workflow instance.
pub struct DurablePromise<T> {
    turn: TurnHandle,
    name: String,
    _ty: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned> DurablePromise<T> {
    pub fn get_future(&self) -> HandlerResult<CairnFuture<T>> {
        let ticket = self.turn.get_promise(&self.name)?;
        Ok(CairnFuture::new(
            self.turn.clone(),
            ticket,
            true,
            decode_required_json::<T>,
        ))
    }

    pub async fn get(&self) -> HandlerResult<T> {
        self.get_future()?.await
    }

    pub async fn peek(&self) -> HandlerResult<Option<T>> {
        let ticket = self.turn.peek_promise(&self.name)?;
        CairnFuture::new(self.turn.clone(), ticket, false, decode_optional_json::<T>).await
    }

    pub async fn resolve(&self, value: &T) -> HandlerResult<()> {
        let bytes = encode_json(value)?;
        let ticket = self.turn.complete_promise(&self.name, Some(bytes), None)?;
        CairnFuture::new(self.turn.clone(), ticket, false, decode_void).await
    }

    pub async fn reject(&self, code: u32, message: impl Into<String>) -> HandlerResult<()> {
        let ticket = self
            .turn
            .complete_promise(&self.name, None, Some((code, message.into())))?;
        CairnFuture::new(self.turn.clone(), ticket, false, decode_void).await
    }
}

#[derive(Clone)]
enum HandleTarget {
    Turn(TurnHandle),
    Run(RunScope),
}

/// Wire v4 side-channel streams, durable logs, spans, and artifacts.
pub trait ContextStreams: private::Sealed {
    fn stream(&self, name: impl Into<String>) -> StreamHandle {
        StreamHandle {
            target: HandleTarget::Turn(self.turn().clone()),
            name: name.into(),
            durable: false,
        }
    }

    fn durable_stream(&self, name: impl Into<String>) -> StreamHandle {
        StreamHandle {
            target: HandleTarget::Turn(self.turn().clone()),
            name: name.into(),
            durable: true,
        }
    }

    fn artifacts(&self) -> ArtifactsHandle {
        ArtifactsHandle {
            target: HandleTarget::Turn(self.turn().clone()),
        }
    }
}

/// Side-channel stream handle (ephemeral or durable).
#[derive(Clone)]
pub struct StreamHandle {
    target: HandleTarget,
    name: String,
    durable: bool,
}

impl StreamHandle {
    pub fn append<T: Serialize>(&self, record: &T) -> HandlerResult<Option<StreamRecordIdent>> {
        let bytes = encode_json(record)?;
        Ok(self.append_raw(bytes))
    }

    pub fn append_raw(&self, payload: impl Into<Bytes>) -> Option<StreamRecordIdent> {
        let payload = payload.into();
        let builder: Box<dyn FnOnce(StreamRecordIdent) -> Bytes> = Box::new(move |_| payload);
        match &self.target {
            HandleTarget::Run(scope) => {
                scope.append_stream(&self.name, self.durable, Some(builder))
            }
            HandleTarget::Turn(turn) => {
                turn.append_stream(&self.name, self.durable, None, Some(builder))
            }
        }
    }

    pub fn close(&self) {
        match &self.target {
            HandleTarget::Run(scope) => {
                scope.append_stream(&self.name, self.durable, None);
            }
            HandleTarget::Turn(turn) => {
                turn.append_stream(&self.name, self.durable, None, None);
            }
        }
    }
}

/// Reference to a stored artifact (safe to return from `ctx.run` and store in the journal).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub sha256: String,
    #[serde(alias = "bytes")]
    pub size: usize,
    #[serde(rename = "contentType", alias = "content_type")]
    pub content_type: String,
}

/// Handle for putting and retrieving artifacts (wire v4).
#[derive(Clone)]
pub struct ArtifactsHandle {
    target: HandleTarget,
}

impl ArtifactsHandle {
    pub fn put(
        &self,
        content: impl Into<Bytes>,
        content_type: impl Into<String>,
    ) -> HandlerResult<ArtifactRef> {
        let content = content.into();
        let content_type = content_type.into();
        let size = content.len();
        let sha: [u8; 32] = Sha256::digest(&content).into();
        let sha_hex = match &self.target {
            HandleTarget::Run(scope) => scope.put_artifact(sha, content, &content_type)?,
            HandleTarget::Turn(turn) => turn.put_artifact(None, sha, content, &content_type)?,
        };
        Ok(ArtifactRef {
            sha256: sha_hex,
            size,
            content_type,
        })
    }

    pub async fn get(&self, sha256: &str) -> HandlerResult<Bytes> {
        match &self.target {
            HandleTarget::Run(scope) => scope.get_artifact(sha256).await,
            HandleTarget::Turn(turn) => turn.get_artifact(sha256).await,
        }
    }
}

impl RunContext {
    pub fn attempt(&self) -> u32 {
        self.scope.attempt()
    }

    pub fn is_cancelled(&self) -> bool {
        self.scope.is_cancelled()
    }

    pub async fn cancelled(&mut self) {
        self.scope.cancelled().await;
    }

    pub fn stream(&self, name: impl Into<String>) -> StreamHandle {
        StreamHandle {
            target: HandleTarget::Run(self.scope.clone()),
            name: name.into(),
            durable: false,
        }
    }

    pub fn durable_stream(&self, name: impl Into<String>) -> StreamHandle {
        StreamHandle {
            target: HandleTarget::Run(self.scope.clone()),
            name: name.into(),
            durable: true,
        }
    }

    pub fn artifacts(&self) -> ArtifactsHandle {
        ArtifactsHandle {
            target: HandleTarget::Run(self.scope.clone()),
        }
    }
}

// ── Trait Implementations per Context Kind ───────────────────────────────

// 1. Plain Service Context: NO state, NO promises
impl ContextInfo for Context<'_> {}
impl ContextTimers for Context<'_> {}
impl ContextSideEffects for Context<'_> {}
impl ContextCalls for Context<'_> {}
impl ContextSignals for Context<'_> {}
impl ContextStreams for Context<'_> {}

// 2. Virtual Object Exclusive Context: FULL capabilities
impl ContextInfo for ObjectContext<'_> {}
impl ContextReadState for ObjectContext<'_> {}
impl ContextWriteState for ObjectContext<'_> {}
impl ContextTimers for ObjectContext<'_> {}
impl ContextSideEffects for ObjectContext<'_> {}
impl ContextCalls for ObjectContext<'_> {}
impl ContextSignals for ObjectContext<'_> {}
impl ContextPromises for ObjectContext<'_> {}
impl ContextStreams for ObjectContext<'_> {}

// 3. Virtual Object Shared Context: NO write state
impl ContextInfo for SharedObjectContext<'_> {}
impl ContextReadState for SharedObjectContext<'_> {}
impl ContextTimers for SharedObjectContext<'_> {}
impl ContextSideEffects for SharedObjectContext<'_> {}
impl ContextCalls for SharedObjectContext<'_> {}
impl ContextSignals for SharedObjectContext<'_> {}
impl ContextPromises for SharedObjectContext<'_> {}
impl ContextStreams for SharedObjectContext<'_> {}

// 4. Workflow Main Context: FULL capabilities
impl ContextInfo for WorkflowContext<'_> {}
impl ContextReadState for WorkflowContext<'_> {}
impl ContextWriteState for WorkflowContext<'_> {}
impl ContextTimers for WorkflowContext<'_> {}
impl ContextSideEffects for WorkflowContext<'_> {}
impl ContextCalls for WorkflowContext<'_> {}
impl ContextSignals for WorkflowContext<'_> {}
impl ContextPromises for WorkflowContext<'_> {}
impl ContextStreams for WorkflowContext<'_> {}

// 5. Workflow Shared Context: NO write state
impl ContextInfo for SharedWorkflowContext<'_> {}
impl ContextReadState for SharedWorkflowContext<'_> {}
impl ContextTimers for SharedWorkflowContext<'_> {}
impl ContextSideEffects for SharedWorkflowContext<'_> {}
impl ContextCalls for SharedWorkflowContext<'_> {}
impl ContextSignals for SharedWorkflowContext<'_> {}
impl ContextPromises for SharedWorkflowContext<'_> {}
impl ContextStreams for SharedWorkflowContext<'_> {}

// ── Journal result decoders ──────────────────────────────────────────────

fn decode_void(res: JournalResult) -> HandlerResult<()> {
    match res {
        JournalResult::Failure { code, message } => {
            Err(TerminalError::with_code(code, message).into())
        }
        _ => Ok(()),
    }
}

fn decode_optional_raw(res: JournalResult) -> HandlerResult<Option<Bytes>> {
    match res {
        JournalResult::Void => Ok(None),
        JournalResult::Value(b) => Ok(Some(b)),
        JournalResult::Failure { code, message } => {
            Err(TerminalError::with_code(code, message).into())
        }
        JournalResult::StateKeys(_) => Ok(None),
    }
}

fn decode_optional_json<T: DeserializeOwned>(res: JournalResult) -> HandlerResult<Option<T>> {
    match res {
        JournalResult::Void => Ok(None),
        JournalResult::Value(b) => decode_json::<T>(&b).map(Some),
        JournalResult::Failure { code, message } => {
            Err(TerminalError::with_code(code, message).into())
        }
        JournalResult::StateKeys(_) => Ok(None),
    }
}

fn decode_required_json<T: DeserializeOwned>(res: JournalResult) -> HandlerResult<T> {
    match res {
        JournalResult::Value(b) => decode_json::<T>(&b),
        JournalResult::Void => decode_json::<T>(b"null"),
        JournalResult::Failure { code, message } => {
            Err(TerminalError::with_code(code, message).into())
        }
        JournalResult::StateKeys(keys) => {
            let bytes = encode_json(&keys)?;
            decode_json::<T>(&bytes)
        }
    }
}

fn decode_state_keys(res: JournalResult) -> HandlerResult<Vec<String>> {
    match res {
        JournalResult::StateKeys(keys) => Ok(keys),
        JournalResult::Void => Ok(Vec::new()),
        JournalResult::Failure { code, message } => {
            Err(TerminalError::with_code(code, message).into())
        }
        JournalResult::Value(b) => decode_json::<Vec<String>>(&b),
    }
}
