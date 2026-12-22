# Declarative Listeners (`#[listen]`)

Inspired by Spring Boot's `@KafkaListener`, `#[listen(...)]` lets you declare message consumers as plain `async fn` handlers and host them on `PgStreamApp`.

## Minimal & Full Syntax

The topic can be passed as the first positional string literal or as a named `topic = "..."` option:

```rust
use pgstream_client::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct OrderCreated {
    order_id: u64,
}

// Minimal: group defaults to the function name ("on_order"), auto_create = true,
// offset_reset = "earliest", max_retries = 3, retry_backoff_ms = 250, concurrency = 1.
#[listen("orders")]
async fn on_order(Json(order): Json<OrderCreated>) {
    println!("Received order {}", order.order_id);
}

// Full options:
#[listen(
    "orders",
    group = "billing-service",
    auto_create = true,
    retention_ms = 604_800_000, // 7 days
    offset_reset = "earliest",
    max_batch_size = 50,
    wait_timeout_ms = 5000,
    max_retries = 5,
    retry_backoff_ms = 200,
    dlq = "orders.dlq",
    concurrency = 4
)]
async fn handle_order(
    Json(order): Json<OrderCreated>,
    ctx: MessageContext,
) -> ListenerResult {
    println!("order={} offset={} attempt={}", order.order_id, ctx.offset, ctx.attempt);
    Ok(())
}
```

You can also define a zero-parameter listener when you only need a signal:

```rust
use pgstream_client::prelude::*;

#[listen("ticks")]
async fn on_tick() {
    println!("tick!");
}
```

## All `#[listen(...)]` Options

| Option | Type | Default | Constraints / Notes |
| --- | --- | --- | --- |
| `"topic"` / `topic = "..."` | String literal | *(required)* | Must be non-empty |
| `group = "..."` | String literal | Function identifier | Consumer group ID; must be non-empty |
| `auto_create = true\|false` | Bool literal | `true` | Auto-creates topic before fetching offsets/metadata |
| `retention_ms = ...` | `i64` literal | `None` | Optional retention for auto-created topic; must be `> 0` |
| `offset_reset = "earliest"\|"latest"` | String literal | `"earliest"` | Compile-time error on any other value |
| `max_batch_size = ...` | `u32` literal | `100` | Must be `> 0` |
| `wait_timeout_ms = ...` | `u32` literal | `5000` | Server-side long-poll duration in ms |
| `max_retries = ...` | `u32` literal | `3` | Retry count after initial attempt (`0..=max_retries`) |
| `retry_backoff_ms = ...` | `u64` literal | `250` | Base delay for `base * 2^attempt` exponential backoff |
| `dlq = "..."` | String literal | `None` | Dead-letter queue topic; must be non-empty |
| `concurrency = ...` | `usize` literal | `1` | Max parallel in-flight handlers per batch; must be `> 0` |

Compile-time errors are emitted cleanly by `pgstream-macros` for non-`async` functions, `self` receivers, generic parameters or `where` clauses, `impl Trait` parameters, duplicate/unknown keys, invalid `offset_reset`, or `0` values for `concurrency`/`max_batch_size`/`retention_ms`.

## Hosting Listeners with `PgStreamApp`

`PgStreamApp` runs all registered listeners concurrently on Tokio tasks sharing one multiplexed connection and typed state container:

```rust
use std::sync::Arc;
use pgstream_client::prelude::*;
use tokio::sync::watch;

async fn run_app() -> Result<(), ClientError> {
    // Connect directly (or use PgStreamApp::connect_with_config / PgStreamApp::from_client)
    let app = PgStreamApp::connect("127.0.0.1:9092")
        .await?
        .with_state(Arc::new("shared-config".to_string()))
        .listener(on_order)
        .listener(handle_order);

    // Option 1: Run until Ctrl-C (SIGINT)
    app.run_until_ctrl_c().await

    // Option 2: Drive shutdown programmatically with a watch channel:
    // let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // app.run(shutdown_rx).await
}
```

## Manual Registration (`ListenerRegistration`)

If you need dynamic topics or runtime-computed configuration (for example from environment variables), register a `ListenerRegistration` directly without the macro:

```rust
use std::sync::Arc;
use pgstream_client::listener::{FromRecord, HandlerContext, ListenerRegistration, ListenerSpec};
use pgstream_client::prelude::*;

fn dynamic_listener(topic: String, group: String) -> ListenerRegistration {
    let spec = ListenerSpec::new(topic, group)
        .with_dlq_topic("dynamic.dlq")
        .with_max_retries(3)
        .with_concurrency(2);

    ListenerRegistration::new(
        spec,
        Arc::new(|ctx: HandlerContext| async move {
            let Text(body) = Text::from_record(&ctx)?;
            println!("offset={} body={body}", ctx.context().offset);
            Ok(())
        }),
    )
}
```

## Direct Unit Testing via `::call(...)`

`#[listen(...)]` expands `async fn handle_order(...)` into a unit struct `struct handle_order;` with an associated method `handle_order::call(...)` having the **exact original signature**. That means you can unit-test your handler logic directly without starting a broker:

```rust
use std::collections::BTreeMap;
use pgstream_client::prelude::*;

#[tokio::test]
async fn test_handle_order_directly() {
    let ctx = MessageContext {
        topic: "orders".to_string(),
        group_id: "billing-service".to_string(),
        offset: 0,
        timestamp_ms: 1_700_000_000_000,
        key: None,
        headers: BTreeMap::new(),
        attempt: 0,
    };

    handle_order::call(Json(OrderCreated { order_id: 7 }), ctx)
        .await
        .expect("handler should succeed");
}
```
