# cairnflow (Rust SDK)

The Rust SDK for Cairnflow (Apache-2.0 workspace at `sdk/rust/`). It implements
[`docs/protocol-v1.md`](../../docs/protocol-v1.md) across wire versions 1 to 6 and passes all 45
language-neutral traces in [`conformance/`](../../conformance) byte-for-byte over HTTP/1.1
(`REQUEST_RESPONSE`), HTTP/2 h2c (`BIDI_STREAM`), AWS Lambda, and outbound Pull Mode
(`cairnflow.pull.v1` HTTP/2-over-WebSocket).

## Crates

- `cairnflow`: user-facing SDK (`Context`, `ObjectContext`, `SharedObjectContext`,
  `WorkflowContext`, `SharedWorkflowContext`, `RunContext`, `DurableFuture`, `select!`, `all2`,
  `race2`, `Endpoint`, `HttpServer` for HTTP/1.1 + h2c, `tower::Service`, `LambdaAdapter`, and
  the HTTP ingress `Client`).
- `cairnflow-macros`: procedural macros (`#[cairnflow::service]`, `#[cairnflow::object]`,
  `#[cairnflow::workflow]`, `#[handler]`, `#[shared]`, `#[main]`) generating service bindings
  and typed in-handler clients.
- `cairnflow-core`: deterministic turn execution engine, `xorshift64*` PRNG, Ed25519 request
  identity verification, wire v5 replay cache, wire v6 segmented values, and `BIDI_STREAM`
  session driver.
- `cairnflow-wire`: 8-byte wire framing, canonical proto3 messages (`prost`), replay command
  diffing, and suspension trees.
- `cairnflow-test`: in-process handler test harness running over the real turn state machine
  with full replay verification on every turn.

## Quick start

```rust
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
            .run("charge", move |_| async move { Ok(format!("receipt-{amount}")) })
            .await?;

        let next_total = total + order.amount;
        ctx.set("total", &next_total)?;
        Ok(Receipt { receipt, total: next_total })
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
    HttpServer::new(endpoint)
        .listen_and_serve("127.0.0.1:9080".parse::<SocketAddr>()?)
        .await?;
    Ok(())
}
```

### Pull mode (outbound worker)

Run workers behind NAT or firewalls without exposing an inbound port (`pull` feature, enabled by default):

```rust
let worker = endpoint.connect(
    "https://cairnflow.example.com",
    WorkerOptions::new("orders-pool")
        .api_key(std::env::var("CAIRNFLOW_API_KEY")?)
        .max_concurrency(256),
);
worker.run().await?; // auto-reconnects; drains cleanly on SIGINT/SIGTERM
```

## Testing

```sh
cd sdk/rust
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

- `crates/cairnflow-wire/tests/wire.rs`: proto drift check, 100% of `conformance/suspension-vectors.json`, and proptests.
- `crates/cairnflow/tests/conformance.rs`: all 45 golden traces (110 runs across HTTP/1.1, h2c, older wire versions, and Lambda).
- `crates/cairnflow/tests/e2e.rs`: real `cairnflow` runtime E2E in both `REQUEST_RESPONSE` and `BIDI_STREAM` with Ed25519 request identity (`GET /identity`). Set `CAIRNFLOW_E2E_REQUIRE=1` to fail if `target/debug/cairnflow` is absent.
- `crates/cairnflow-test/tests/harness.rs`: fast in-process handler tests.
