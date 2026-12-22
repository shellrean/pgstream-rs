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

#[derive(Debug, Clone, Serialize, Deserialize)]
struct InvoiceIssued {
    order_id: u64,
    invoice_number: String,
}

#[derive(Clone, Default)]
struct Metrics {
    orders_processed: Arc<AtomicUsize>,
    invoices_sent: Arc<AtomicUsize>,
}

/// Spring Boot `@KafkaListener`-style consumer:
/// - Automatically creates the `"orders"` topic if it does not exist yet
/// - Deserializes JSON payloads via `Json<OrderCreated>`
/// - Injects shared state via `State<Metrics>`
/// - Publishes downstream events via `Producer`
/// - Retries up to 3 times with exponential backoff and routes permanent failures to `"orders.dlq"`
#[listen(
    "orders",
    group = "billing-service",
    dlq = "orders.dlq",
    max_retries = 3,
    retry_backoff_ms = 100
)]
async fn handle_order(
    Json(order): Json<OrderCreated>,
    State(metrics): State<Metrics>,
    producer: Producer,
    ctx: MessageContext,
) -> ListenerResult {
    println!(
        "[billing] topic={} offset={} attempt={} order_id={} amount={}",
        ctx.topic, ctx.offset, ctx.attempt, order.order_id, order.amount_cents
    );
    metrics.orders_processed.fetch_add(1, Ordering::SeqCst);

    producer
        .send_json_with_key(
            "invoices",
            format!("inv-{}", order.order_id),
            &InvoiceIssued {
                order_id: order.order_id,
                invoice_number: format!("INV-{:05}", order.order_id),
            },
        )
        .await?;

    Ok(())
}

/// Downstream listener demonstrating minimal syntax (`group` defaults to `"on_invoice"` and
/// `()` return type needs no `Result` boilerplate).
#[listen("invoices")]
async fn on_invoice(Json(invoice): Json<InvoiceIssued>, State(metrics): State<Metrics>) {
    println!(
        "[notifications] emailing invoice {} for order {}",
        invoice.invoice_number, invoice.order_id
    );
    metrics.invoices_sent.fetch_add(1, Ordering::SeqCst);
}

/// Demonstrates the Spring Boot-style `#[listen(...)]` + `PgStreamApp` API.
///
/// 1. Start the broker:
///    `DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres cargo run -p pgstream-server`
/// 2. Run this example:
///    `cargo run -p pgstream-client --example spring_style`
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::var("PGSTREAM_ADDR").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let client = PgStreamClient::connect(&addr).await?;
    let metrics = Metrics::default();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(metrics.clone())
        .listener(handle_order)
        .listener(on_invoice);

    let app_task = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Publish 3 orders directly on PgStreamClient (topics auto-created automatically!)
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

    // Wait briefly for the pipeline to process, then trigger graceful shutdown.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _ = shutdown_tx.send(true);
    app_task.await??;

    println!(
        "Done! orders_processed={}, invoices_sent={}",
        metrics.orders_processed.load(Ordering::SeqCst),
        metrics.invoices_sent.load(Ordering::SeqCst)
    );
    Ok(())
}
