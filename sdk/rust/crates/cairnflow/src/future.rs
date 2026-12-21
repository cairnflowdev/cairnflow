// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Durable futures and replay-safe combinators (`all`, `race`, `select!`, `wait_first`, `wait_all`).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use cairnflow_core::{
    CommandTicket, HandlerError, HandlerResult, JournalResult, Leaf, TerminalError, TurnHandle,
};

/// A future backed by a durable journal entry (completion or signal).
///
/// Unlike arbitrary futures, a `DurableFuture` exposes its journal [`Leaf`] so combinators
/// like [`all`], [`race`], and [`crate::select!`] can suspend on a single canonical
/// `SuspensionTree` and resolve races in deterministic journal order.
pub trait DurableFuture: Future {
    /// Journal leaf waited on, or `None` if already resolved eagerly (e.g. eager state).
    fn leaf(&self) -> Option<&Leaf>;

    /// Handle to the turn owning this future.
    fn turn(&self) -> &TurnHandle;

    /// Whether this wait is a cancellation point (409 on CANCEL signal).
    fn cancellable(&self) -> bool {
        true
    }

    /// Returns true if the result is already delivered in the current turn.
    fn is_done(&self) -> bool {
        match self.leaf() {
            None => true,
            Some(l) => self.turn().is_leaf_done(l),
        }
    }

    /// Decodes a delivered [`JournalResult`] into this future's output type.
    fn decode_result(&self, res: JournalResult) -> Self::Output;
}

impl<T> DurableFuture for CairnFuture<T> {
    fn leaf(&self) -> Option<&Leaf> {
        self.leaf_cache.as_ref()
    }

    fn turn(&self) -> &TurnHandle {
        &self.turn
    }

    fn cancellable(&self) -> bool {
        self.cancellable
    }

    fn decode_result(&self, res: JournalResult) -> Self::Output {
        (self.decode)(res)
    }
}

/// Concrete durable future returned by Cairnflow context operations (`sleep`, `call`,
/// `run_async`, `signal`, `awakeable`, `promise`, `attach`, etc.).
pub struct CairnFuture<T> {
    turn: TurnHandle,
    ticket: Option<CommandTicket>,
    leaf_cache: Option<Leaf>,
    cancellable: bool,
    waiter_id: Option<u64>,
    decode: fn(JournalResult) -> HandlerResult<T>,
}

impl<T> Unpin for CairnFuture<T> {}

impl<T> CairnFuture<T> {
    #[doc(hidden)]
    pub fn new(
        turn: TurnHandle,
        ticket: CommandTicket,
        cancellable: bool,
        decode: fn(JournalResult) -> HandlerResult<T>,
    ) -> Self {
        let leaf_cache = match &ticket {
            CommandTicket::Leaf(l) => Some(l.clone()),
            CommandTicket::Immediate(_) => None,
        };
        Self {
            turn,
            ticket: Some(ticket),
            leaf_cache,
            cancellable,
            waiter_id: None,
            decode,
        }
    }

    /// Returns true if the future's result is already available in this turn.
    pub fn is_done(&self) -> bool {
        match &self.leaf_cache {
            None => true,
            Some(l) => self.turn.is_leaf_done(l),
        }
    }

    /// Returns the journal leaf backing this future (if not immediately resolved).
    pub fn leaf(&self) -> Option<&Leaf> {
        self.leaf_cache.as_ref()
    }

    pub fn turn(&self) -> &TurnHandle {
        &self.turn
    }

    pub fn cancellable(&self) -> bool {
        self.cancellable
    }

    pub fn decode_raw(&self, res: JournalResult) -> HandlerResult<T> {
        (self.decode)(res)
    }
}

impl<T> Drop for CairnFuture<T> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            self.turn.remove_waiter(id);
        }
    }
}

impl<T> Future for CairnFuture<T> {
    type Output = HandlerResult<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        match this.ticket.as_ref() {
            Some(CommandTicket::Immediate(_)) => {
                let Some(CommandTicket::Immediate(res)) = this.ticket.take() else {
                    unreachable!();
                };
                Poll::Ready((this.decode)(res))
            }
            Some(CommandTicket::Leaf(leaf)) => {
                let leaf = leaf.clone();
                let cancellable = this.cancellable;
                let mut wid = this.waiter_id;
                let poll = this.turn.poll_leaf(&leaf, cancellable, &mut wid, cx);
                this.waiter_id = wid;
                match poll {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Ok(res)) => Poll::Ready((this.decode)(res)),
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                }
            }
            None => Poll::Ready(Err(TerminalError::with_code(
                500,
                "future polled after completion",
            )
            .into())),
        }
    }
}

/// Helper used internally when creating a future could fail synchronously (e.g. wire error).
pub enum FailedOrFuture<T> {
    Future(CairnFuture<T>),
    Failed(Option<HandlerError>, TurnHandle),
}

impl<T> Unpin for FailedOrFuture<T> {}

impl<T> FailedOrFuture<T> {
    pub fn leaf(&self) -> Option<&Leaf> {
        match self {
            FailedOrFuture::Future(f) => f.leaf(),
            FailedOrFuture::Failed(_, _) => None,
        }
    }

    pub fn turn(&self) -> &TurnHandle {
        match self {
            FailedOrFuture::Future(f) => f.turn(),
            FailedOrFuture::Failed(_, t) => t,
        }
    }

    pub fn is_done(&self) -> bool {
        match self {
            FailedOrFuture::Future(f) => f.is_done(),
            FailedOrFuture::Failed(_, _) => true,
        }
    }
}

impl<T> Future for FailedOrFuture<T> {
    type Output = HandlerResult<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        match self.as_mut().get_mut() {
            FailedOrFuture::Future(f) => Pin::new(f).poll(cx),
            FailedOrFuture::Failed(err, _) => Poll::Ready(Err(err
                .take()
                .unwrap_or_else(|| HandlerError::terminal(500, "future polled after error")))),
        }
    }
}

/// Outcome of racing two durable futures of different types.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Either<A, B> {
    Left(A),
    Right(B),
}

/// Waits for two durable futures to complete, suspending on a single `ALL_COMPLETED` tree.
pub struct All2<A, B> {
    a: CairnFuture<A>,
    b: CairnFuture<B>,
    waiter_id: Option<u64>,
}

impl<A, B> Unpin for All2<A, B> {}

impl<A, B> Drop for All2<A, B> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            self.a.turn().remove_waiter(id);
        }
    }
}

impl<A, B> Future for All2<A, B> {
    type Output = HandlerResult<(A, B)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let mut leaves = Vec::with_capacity(2);
        let a_leaf = this.a.leaf().cloned();
        let b_leaf = this.b.leaf().cloned();
        if let Some(ref l) = a_leaf {
            leaves.push(l.clone());
        }
        if let Some(ref l) = b_leaf {
            leaves.push(l.clone());
        }
        if !leaves.is_empty() {
            let cancellable = this.a.cancellable() || this.b.cancellable();
            let mut wid = this.waiter_id;
            let poll = this
                .a
                .turn()
                .poll_combinator(&leaves, true, cancellable, &mut wid, cx);
            this.waiter_id = wid;
            match poll {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok((_, mut results))) => {
                    let mut iter = results.drain(..);
                    let ra = if a_leaf.is_some() {
                        this.a.decode_raw(iter.next().unwrap())?
                    } else {
                        match Pin::new(&mut this.a).poll(cx) {
                            Poll::Ready(r) => r?,
                            Poll::Pending => unreachable!(),
                        }
                    };
                    let rb = if b_leaf.is_some() {
                        this.b.decode_raw(iter.next().unwrap())?
                    } else {
                        match Pin::new(&mut this.b).poll(cx) {
                            Poll::Ready(r) => r?,
                            Poll::Pending => unreachable!(),
                        }
                    };
                    return Poll::Ready(Ok((ra, rb)));
                }
            }
        }
        let ra = match Pin::new(&mut this.a).poll(cx) {
            Poll::Ready(r) => r?,
            Poll::Pending => unreachable!(),
        };
        let rb = match Pin::new(&mut this.b).poll(cx) {
            Poll::Ready(r) => r?,
            Poll::Pending => unreachable!(),
        };
        Poll::Ready(Ok((ra, rb)))
    }
}

/// Waits for two durable futures on a single `ALL_COMPLETED` suspension tree.
pub fn all2<A, B>(a: CairnFuture<A>, b: CairnFuture<B>) -> All2<A, B> {
    All2 {
        a,
        b,
        waiter_id: None,
    }
}

/// Races two durable futures on a single `FIRST_COMPLETED` suspension tree, choosing the
/// winner in deterministic journal order.
pub struct Race2<A, B> {
    a: CairnFuture<A>,
    b: CairnFuture<B>,
    waiter_id: Option<u64>,
}

impl<A, B> Unpin for Race2<A, B> {}

impl<A, B> Drop for Race2<A, B> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            self.a.turn().remove_waiter(id);
        }
    }
}

impl<A, B> Future for Race2<A, B> {
    type Output = HandlerResult<Either<A, B>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.a.leaf().is_none() {
            return match Pin::new(&mut this.a).poll(cx) {
                Poll::Ready(r) => Poll::Ready(r.map(Either::Left)),
                Poll::Pending => unreachable!(),
            };
        }
        if this.b.leaf().is_none() {
            return match Pin::new(&mut this.b).poll(cx) {
                Poll::Ready(r) => Poll::Ready(r.map(Either::Right)),
                Poll::Pending => unreachable!(),
            };
        }
        let leaves = vec![
            this.a.leaf().unwrap().clone(),
            this.b.leaf().unwrap().clone(),
        ];
        let cancellable = this.a.cancellable() || this.b.cancellable();
        let mut wid = this.waiter_id;
        let poll = this
            .a
            .turn()
            .poll_combinator(&leaves, false, cancellable, &mut wid, cx);
        this.waiter_id = wid;
        match poll {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok((winner, mut res))) => {
                let r = res.pop().unwrap();
                if winner == 0 {
                    Poll::Ready(this.a.decode_raw(r).map(Either::Left))
                } else {
                    Poll::Ready(this.b.decode_raw(r).map(Either::Right))
                }
            }
        }
    }
}

/// Races two durable futures on a single `FIRST_COMPLETED` suspension tree.
pub fn race2<A, B>(a: CairnFuture<A>, b: CairnFuture<B>) -> Race2<A, B> {
    Race2 {
        a,
        b,
        waiter_id: None,
    }
}

/// Waits for all homogeneous durable futures on a single `ALL_COMPLETED` suspension tree.
pub struct WaitAll<T> {
    futs: Vec<CairnFuture<T>>,
    waiter_id: Option<u64>,
}

impl<T> Unpin for WaitAll<T> {}

impl<T> Drop for WaitAll<T> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            if let Some(first) = self.futs.first() {
                first.turn().remove_waiter(id);
            }
        }
    }
}

impl<T> Future for WaitAll<T> {
    type Output = HandlerResult<Vec<T>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.futs.is_empty() {
            return Poll::Ready(Ok(Vec::new()));
        }
        let leaves: Vec<Leaf> = this.futs.iter().filter_map(|f| f.leaf().cloned()).collect();
        let cancellable = this.futs.iter().any(|f| f.cancellable());
        if !leaves.is_empty() {
            let mut wid = this.waiter_id;
            let poll =
                this.futs[0]
                    .turn()
                    .poll_combinator(&leaves, true, cancellable, &mut wid, cx);
            this.waiter_id = wid;
            match poll {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok((_, results))) => {
                    let mut res_iter = results.into_iter();
                    let mut out = Vec::with_capacity(this.futs.len());
                    for f in &mut this.futs {
                        if f.leaf().is_some() {
                            out.push(f.decode_raw(res_iter.next().unwrap())?);
                        } else {
                            match Pin::new(f).poll(cx) {
                                Poll::Ready(r) => out.push(r?),
                                Poll::Pending => unreachable!(),
                            }
                        }
                    }
                    return Poll::Ready(Ok(out));
                }
            }
        }
        let mut out = Vec::with_capacity(this.futs.len());
        for f in &mut this.futs {
            match Pin::new(f).poll(cx) {
                Poll::Ready(r) => out.push(r?),
                Poll::Pending => unreachable!(),
            }
        }
        Poll::Ready(Ok(out))
    }
}

/// Waits for all durable futures in `futs` on a single `ALL_COMPLETED` suspension tree.
pub fn wait_all<T>(futs: Vec<CairnFuture<T>>) -> WaitAll<T> {
    WaitAll {
        futs,
        waiter_id: None,
    }
}

/// Races homogeneous durable futures on a single `FIRST_COMPLETED` suspension tree,
/// returning `(winner_index, result)` in deterministic journal order.
pub struct WaitFirst<T> {
    futs: Vec<CairnFuture<T>>,
    waiter_id: Option<u64>,
}

impl<T> Unpin for WaitFirst<T> {}

impl<T> Drop for WaitFirst<T> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            if let Some(first) = self.futs.first() {
                first.turn().remove_waiter(id);
            }
        }
    }
}

impl<T> Future for WaitFirst<T> {
    type Output = HandlerResult<(usize, T)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.futs.is_empty() {
            return Poll::Ready(Err(TerminalError::with_code(
                400,
                "wait_first requires at least one future",
            )
            .into()));
        }
        for (i, f) in this.futs.iter_mut().enumerate() {
            if f.leaf().is_none() {
                return match Pin::new(f).poll(cx) {
                    Poll::Ready(r) => Poll::Ready(r.map(|v| (i, v))),
                    Poll::Pending => unreachable!(),
                };
            }
        }
        let leaves: Vec<Leaf> = this
            .futs
            .iter()
            .map(|f| f.leaf().unwrap().clone())
            .collect();
        let cancellable = this.futs.iter().any(|f| f.cancellable());
        let mut wid = this.waiter_id;
        let poll = this.futs[0]
            .turn()
            .poll_combinator(&leaves, false, cancellable, &mut wid, cx);
        this.waiter_id = wid;
        match poll {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok((winner, mut res))) => {
                let r = res.pop().unwrap();
                Poll::Ready(this.futs[winner].decode_raw(r).map(|v| (winner, v)))
            }
        }
    }
}

/// Races durable futures on a single `FIRST_COMPLETED` suspension tree, returning `(index, value)`.
pub fn wait_first<T>(futs: Vec<CairnFuture<T>>) -> WaitFirst<T> {
    WaitFirst {
        futs,
        waiter_id: None,
    }
}

/// Internal helper for the `select!` macro: waits on `leaves` with `FIRST_COMPLETED` and
/// returns the winning index (or error on cancellation).
#[doc(hidden)]
pub struct SelectIndex {
    turn: TurnHandle,
    leaves: Vec<Leaf>,
    cancellable: bool,
    waiter_id: Option<u64>,
}

impl Unpin for SelectIndex {}

impl Drop for SelectIndex {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_id.take() {
            self.turn.remove_waiter(id);
        }
    }
}

impl SelectIndex {
    pub fn new(turn: TurnHandle, leaves: Vec<Leaf>, cancellable: bool) -> Self {
        Self {
            turn,
            leaves,
            cancellable,
            waiter_id: None,
        }
    }
}

impl Future for SelectIndex {
    type Output = HandlerResult<(usize, JournalResult)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let mut wid = this.waiter_id;
        let poll = this
            .turn
            .poll_combinator(&this.leaves, false, this.cancellable, &mut wid, cx);
        this.waiter_id = wid;
        match poll {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok((winner, mut res))) => Poll::Ready(Ok((winner, res.pop().unwrap()))),
        }
    }
}

/// Replay-safe `select!` macro for racing two or three [`CairnFuture`] values in
/// deterministic journal order, returning `HandlerResult<R>`.
/// For a dynamic number of futures, use [`wait_first`].
///
/// Inspired by `restate_sdk::select!`, adapted to Cairnflow's `FIRST_COMPLETED` suspension tree.
///
/// ```no_run
/// use std::time::Duration;
/// use cairnflow::prelude::*;
///
/// async fn decide(ctx: Context<'_>) -> HandlerResult<String> {
///     let decision = cairnflow::select! {
///         v = ctx.signal::<String>("approve") => v,
///         _ = ctx.after(Duration::from_secs(60))? => "timeout".to_string(),
///     }?;
///     Ok(decision)
/// }
/// ```
#[macro_export]
macro_rules! select {
    ($p1:pat = $f1:expr => $b1:expr, $p2:pat = $f2:expr => $b2:expr $(,)?) => {{
        match $crate::future::race2($f1, $f2).await {
            Ok($crate::future::Either::Left($p1)) => Ok($b1),
            Ok($crate::future::Either::Right($p2)) => Ok($b2),
            Err(e) => Err(e),
        }
    }};
    ($p1:pat = $f1:expr => $b1:expr, $p2:pat = $f2:expr => $b2:expr, $p3:pat = $f3:expr => $b3:expr $(,)?) => {{
        match $crate::future::race3($f1, $f2, $f3).await {
            Ok($crate::future::Either3::First($p1)) => Ok($b1),
            Ok($crate::future::Either3::Second($p2)) => Ok($b2),
            Ok($crate::future::Either3::Third($p3)) => Ok($b3),
            Err(e) => Err(e),
        }
    }};
}

/// Races three [`CairnFuture`] values on a single `FIRST_COMPLETED` suspension tree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Either3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
}

pub async fn race3<A, B, C>(
    a: CairnFuture<A>,
    b: CairnFuture<B>,
    c: CairnFuture<C>,
) -> HandlerResult<Either3<A, B, C>> {
    if a.leaf().is_none() {
        return a.await.map(Either3::First);
    }
    if b.leaf().is_none() {
        return b.await.map(Either3::Second);
    }
    if c.leaf().is_none() {
        return c.await.map(Either3::Third);
    }
    let leaves = vec![
        a.leaf().unwrap().clone(),
        b.leaf().unwrap().clone(),
        c.leaf().unwrap().clone(),
    ];
    let cancellable = a.cancellable() || b.cancellable() || c.cancellable();
    let (winner, raw) = SelectIndex::new(a.turn().clone(), leaves, cancellable).await?;
    match winner {
        0 => a.decode_raw(raw).map(Either3::First),
        1 => b.decode_raw(raw).map(Either3::Second),
        _ => c.decode_raw(raw).map(Either3::Third),
    }
}
