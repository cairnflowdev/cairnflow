// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cairnflow::prelude::*;
use cairnflow_test::{RunStatus, TestInvocation};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Order {
    amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Receipt {
    receipt: String,
    total: i64,
}

struct OrderService {
    charges: Arc<AtomicUsize>,
}

#[cairnflow::object(name = "OrderService")]
impl OrderService {
    #[handler]
    async fn submit(&self, ctx: ObjectContext<'_>, order: Order) -> HandlerResult<Receipt> {
        if order.amount <= 0 {
            return Err(TerminalError::with_code(400, "amount must be positive").into());
        }
        let total = ctx.get::<i64>("total")?.await?.unwrap_or(0);
        ctx.sleep(Duration::from_secs(1)).await?;

        let charges = self.charges.clone();
        let amount = order.amount;
        let receipt: String = ctx
            .run("charge", move |rc| async move {
                charges.fetch_add(1, Ordering::SeqCst);
                rc.stream("events")
                    .append(&serde_json::json!({"charged": amount}))?;
                Ok(format!("receipt-{amount}"))
            })
            .await?;

        let next_total = total + order.amount;
        ctx.set("total", &next_total)?;
        Ok(Receipt {
            receipt,
            total: next_total,
        })
    }

    #[shared]
    async fn total(&self, ctx: SharedObjectContext<'_>) -> HandlerResult<i64> {
        Ok(ctx.get::<i64>("total")?.await?.unwrap_or(0))
    }
}

struct ApprovalService;

#[cairnflow::service]
impl ApprovalService {
    #[handler]
    async fn wait_for_decision(&self, ctx: Context<'_>, _: ()) -> HandlerResult<String> {
        let decision = cairnflow::select! {
            sig = ctx.signal::<String>("approve") => sig,
            _ = ctx.after(Duration::from_secs(30))? => "timeout".to_string(),
        }?;
        Ok(decision)
    }

    #[handler]
    async fn call_order(&self, ctx: Context<'_>, amount: i64) -> HandlerResult<Receipt> {
        ctx.object_client::<OrderServiceClient>("o-1")
            .submit(&Order { amount })?
            .await
    }
}

#[tokio::test]
async fn macro_object_runs_side_effect_once_across_replays() {
    let charges = Arc::new(AtomicUsize::new(0));
    let svc = OrderService {
        charges: charges.clone(),
    };
    let mut inv = TestInvocation::new(svc, "submit", &Order { amount: 100 })
        .key("order-42")
        .state("total", &50i64);

    let status = inv.run().await.expect("run");
    assert_eq!(status, RunStatus::Completed);
    assert_eq!(
        charges.load(Ordering::SeqCst),
        1,
        "charge closure must execute exactly once"
    );

    let receipt: Receipt = inv.output().expect("output");
    assert_eq!(
        receipt,
        Receipt {
            receipt: "receipt-100".to_string(),
            total: 150,
        }
    );
    assert_eq!(inv.get_state::<i64>("total"), Some(150));
    assert_eq!(inv.stream("events").len(), 1);
    assert!(inv.turns() >= 3);
}

#[tokio::test]
async fn terminal_error_fails_without_retry() {
    let svc = OrderService {
        charges: Arc::new(AtomicUsize::new(0)),
    };
    let mut inv = TestInvocation::new(svc, "submit", &Order { amount: -5 }).key("o-bad");
    let status = inv.run().await.expect("run");
    assert_eq!(status, RunStatus::Failed);
    let err = inv.output::<Receipt>().unwrap_err();
    assert!(err.is_terminal());
    assert_eq!(err.code(), 400);
}

#[tokio::test]
async fn select_macro_races_signal_and_timer() {
    let mut inv = TestInvocation::new(ApprovalService, "wait_for_decision", &());
    assert_eq!(inv.run().await.unwrap(), RunStatus::Waiting);
    inv.signal("approve", &"yes".to_string());
    assert_eq!(inv.run().await.unwrap(), RunStatus::Completed);
    assert_eq!(inv.output::<String>().unwrap(), "yes");

    // Timeout branch
    let mut inv2 = TestInvocation::new(ApprovalService, "wait_for_decision", &());
    assert_eq!(inv2.run().await.unwrap(), RunStatus::Waiting);
    inv2.advance(Duration::from_secs(31));
    assert_eq!(inv2.run().await.unwrap(), RunStatus::Completed);
    assert_eq!(inv2.output::<String>().unwrap(), "timeout");
}

#[tokio::test]
async fn generated_typed_client_stubs_cleanly() {
    let mut inv = TestInvocation::new(ApprovalService, "call_order", &250i64).stub(
        "OrderService",
        "submit",
        |key, order: Order| {
            assert_eq!(key, "o-1");
            Ok(Receipt {
                receipt: format!("stub-{}", order.amount),
                total: order.amount,
            })
        },
    );
    assert_eq!(inv.run().await.unwrap(), RunStatus::Completed);
    let r: Receipt = inv.output().unwrap();
    assert_eq!(r.receipt, "stub-250");
    assert_eq!(r.total, 250);
}

struct CombinedWorkflow;

#[cairnflow::workflow]
impl CombinedWorkflow {
    #[main]
    async fn run(&self, ctx: WorkflowContext<'_>, target: String) -> HandlerResult<String> {
        ctx.send_signal(&target, "ping", &"hello".to_string())?;
        let p = ctx.promise::<String>("done");
        p.resolve(&"first".to_string()).await?;
        let dup_err = p.resolve(&"second".to_string()).await.unwrap_err();
        assert_eq!(dup_err.code(), 409);

        let (sig, ()) = cairnflow::all2(
            ctx.signal::<String>("go"),
            ctx.after(Duration::from_secs(10))?,
        )
        .await?;
        Ok(sig)
    }
}

#[tokio::test]
async fn harness_handles_nested_suspension_send_signal_and_duplicate_promise() {
    let mut inv =
        TestInvocation::new(CombinedWorkflow, "run", &"other-inv".to_string()).key("wf-1");
    // Must stop at Waiting because `all2(signal, timer)` waits for an external signal inside a nested tree.
    assert_eq!(inv.run().await.unwrap(), RunStatus::Waiting);
    inv.signal("go", &"done!".to_string());
    inv.advance(Duration::from_secs(11));
    assert_eq!(inv.run().await.unwrap(), RunStatus::Completed);
    assert_eq!(inv.output::<String>().unwrap(), "done!");
}
