# Quick Start

Get a broker running and process your first event stream in under 2 minutes.

## 1. Start PostgreSQL + `pgstream-server`

### Option A: Docker Compose (1 Command)

From the repository root:

```bash
docker compose up -d
```

This starts:
- `postgres:16-alpine` on `localhost:5432` with healthchecks
- `pgstream-server` on `localhost:9092` (waits for PostgreSQL to be healthy and automatically runs embedded schema migrations)

### Option B: Run Locally with Cargo

If you already have PostgreSQL 14+ running:

```bash
export DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres"
cargo run -p pgstream-server -- --listen 127.0.0.1:9092
```

## 2. Add `pgstream-client` to Your Rust Project

Requires **Rust 1.88+** (Edition 2024).

```toml
[dependencies]
pgstream-client = "0.1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

## 3. Write Your First Producer + `#[listen]` App

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pgstream_client::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderCreated {
    order_id: u64,
    amount_cents: u64,
}

#[derive(Clone, Default)]
struct Metrics {
    processed: Arc<AtomicUsize>,
}

#[listen(
    "orders",
    group = "billing-service",
    dlq = "orders.dlq",
    max_retries = 3,
    retry_backoff_ms = 250
)]
async fn handle_order(
    Json(order): Json<OrderCreated>,
    State(metrics): State<Metrics>,
    ctx: MessageContext,
) -> ListenerResult {
    println!(
        "Handled order {} (offset={}, attempt={})",
        order.order_id, ctx.offset, ctx.attempt
    );
    metrics.processed.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = PgStreamClient::connect("127.0.0.1:9092").await?;
    let metrics = Metrics::default();

    // Start the listener app — automatically creates the "orders" topic if missing!
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let app = PgStreamApp::from_client(client.clone())
        .with_state(metrics.clone())
        .listener(handle_order);
    let app_task = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Publish 3 JSON events directly on PgStreamClient
    for order_id in 1..=3 {
        client
            .send_json_with_key(
                "orders",
                format!("order-{order_id}"),
                &OrderCreated {
                    order_id,
                    amount_cents: order_id * 1_500,
                },
            )
            .await?;
    }

    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = shutdown_tx.send(true);
    app_task.await??;

    println!("Processed {} orders", metrics.processed.load(Ordering::SeqCst));
    Ok(())
}
```

## 4. Run the Built-In Examples

```bash
# Spring Boot-style #[listen] + PgStreamApp pipeline
cargo run -p pgstream-client --example spring_style

# Low-level Producer + pull-based Consumer
cargo run -p pgstream-client --example pubsub
```
