// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Example Cairnflow Rust SDK service (`OrderService`).
//!
//! Run:
//! ```sh
//! cargo run -p orderservice
//! cairn register http://127.0.0.1:9080
//! cairn invoke OrderService submit --key order-42 --input '{"amount": 100}'
//! ```

use std::net::SocketAddr;
use std::time::Duration;

use cairnflow::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Order {
    amount: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Receipt {
    receipt: String,
    total: i64,
}

struct OrderService;

#[cairnflow::object]
impl OrderService {
    #[handler]
    async fn submit(&self, ctx: ObjectContext<'_>, order: Order) -> HandlerResult<Receipt> {
        if order.amount <= 0 {
            return Err(TerminalError::with_code(400, "amount must be positive").into());
        }
        let total = ctx.get::<i64>("total")?.await?.unwrap_or(0);
        ctx.sleep(Duration::from_secs(1)).await?;

        let amount = order.amount;
        let receipt: String = ctx
            .run("charge", move |_| async move {
                tracing::info!(amount, "charging payment provider");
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = Endpoint::builder()
        .bind(OrderService)
        .bidi(true)
        .build()?;

    let addr: SocketAddr = "127.0.0.1:9080".parse()?;
    eprintln!("OrderService listening on http://{addr}");
    HttpServer::new(endpoint).listen_and_serve(addr).await?;
    Ok(())
}
