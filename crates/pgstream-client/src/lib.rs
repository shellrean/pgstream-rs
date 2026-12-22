//! **Build your own Kafka on PostgreSQL — with Spring Boot ergonomics in Rust.**
//!
//! `pgstream-client` is the async Rust client library for [`pgstream`](https://github.com/shellrean/pgstream-rs),
//! a lightweight stateless TCP message broker backed by PostgreSQL (`SELECT ... FOR UPDATE`
//! gap-free monotonic offsets + `LISTEN`/`NOTIFY` long-polling).
//!
//! Import [`prelude`] for one-line access to [`PgStreamApp`], the [`listen`] macro,
//! extractors ([`Json`], [`Text`], [`RawBytes`], [`State`], [`MessageContext`]), and
//! [`PgStreamClient`] / [`Producer`] / [`Consumer`].
//!
//! # Spring Boot-Style Declarative Listeners (`#[listen]` + [`PgStreamApp`])
//!
//! Annotate any `async fn` with [`#[listen(...)]`](listen) to subscribe to a topic with
//! automatic topic creation, typed payload extraction, dependency-injected [`State`],
//! exponential retry backoff, optional Dead-Letter Queue (DLQ) routing, and graceful shutdown:
//!
//! ```rust,no_run
//! use std::sync::Arc;
//! use pgstream_client::prelude::*;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, Clone, Serialize, Deserialize)]
//! struct OrderCreated {
//!     order_id: u64,
//!     amount_cents: u64,
//! }
//!
//! #[derive(Clone)]
//! struct BillingDb;
//!
//! #[listen(
//!     "orders",
//!     group = "billing-service",
//!     dlq = "orders.dlq",
//!     max_retries = 3,
//!     retry_backoff_ms = 250,
//!     concurrency = 4
//! )]
//! async fn handle_order(
//!     Json(order): Json<OrderCreated>,
//!     State(_db): State<Arc<BillingDb>>,
//!     producer: Producer,
//!     ctx: MessageContext,
//! ) -> ListenerResult {
//!     println!(
//!         "Processing order {} (topic={}, offset={}, attempt={})",
//!         order.order_id, ctx.topic, ctx.offset, ctx.attempt
//!     );
//!     // Chain downstream events directly via the injected Producer (auto-creates "invoices")
//!     producer
//!         .send_json_with_key("invoices", format!("inv-{}", order.order_id), &order)
//!         .await?;
//!     Ok(())
//! }
//!
//! #[listen("invoices")]
//! async fn on_invoice(Json(order): Json<OrderCreated>) {
//!     println!("Issued invoice for order {}", order.order_id);
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     PgStreamApp::connect("127.0.0.1:9092")
//!         .await?
//!         .with_state(Arc::new(BillingDb))
//!         .listener(handle_order)
//!         .listener(on_invoice)
//!         .run_until_ctrl_c()
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! # One-Line Publishing
//!
//! [`PgStreamClient`] and [`Producer`] both expose ergonomic publish helpers that automatically
//! create missing topics by default (`ClientConfig::auto_create_topics = true`):
//!
//! ```rust,no_run
//! use pgstream_client::prelude::*;
//! use serde::Serialize;
//!
//! #[derive(Serialize)]
//! struct Order {
//!     order_id: u64,
//!     total_cents: u64,
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = PgStreamClient::connect("127.0.0.1:9092").await?;
//!     let order = Order { order_id: 42, total_cents: 1_999 };
//!
//!     // JSON, keyed JSON, UTF-8 text, raw bytes, or atomic multi-message batches
//!     client.send_json("orders", &order).await?;
//!     client.send_json_with_key("orders", "order-42", &order).await?;
//!     client.send_text("audit", "order 42 placed").await?;
//!     client.send_raw("binary", b"\x01\x02\x03".as_slice()).await?;
//!     client
//!         .publish_batch(
//!             "orders",
//!             vec![
//!                 PublishMessage::new(r#"{"order_id":43}"#).with_key("order-43"),
//!                 PublishMessage::new(r#"{"order_id":44}"#)
//!                     .with_key("order-44")
//!                     .with_header("source", "checkout-api"),
//!             ],
//!         )
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! # Low-Level Pull [`Consumer`] & Replay (`seek`)
//!
//! For custom polling loops, manual batching, or historical log replay, use [`Consumer`] with
//! [`ConsumerConfig`] and [`OffsetTarget`]:
//!
//! ```rust,no_run
//! use std::time::Duration;
//! use pgstream_client::prelude::*;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = PgStreamClient::connect("127.0.0.1:9092").await?;
//!
//!     // Auto-creates "orders" if it does not exist yet (ConsumerConfig::auto_create_topic = true)
//!     let mut consumer = client
//!         .consumer(
//!             ConsumerConfig::new("analytics", "orders")
//!                 .with_offset_reset(OffsetReset::Earliest)
//!                 .with_max_batch_size(100)
//!                 .with_wait_timeout(Duration::from_secs(5)),
//!         )
//!         .await?;
//!
//!     let records = consumer.poll().await?;
//!     for record in &records {
//!         println!("offset={} bytes={}", record.offset, record.payload.len());
//!     }
//!     consumer.commit().await?;
//!
//!     // Replay from the start of the log (or OffsetTarget::Explicit(n) / OffsetTarget::Latest)
//!     consumer.seek(OffsetTarget::Earliest).await?;
//!     Ok(())
//! }
//! ```
//!
//! # Extractors
//!
//! Every parameter of a [`#[listen(...)]`](listen) function implements [`FromRecord`]:
//!
//! | Extractor | Description |
//! | --- | --- |
//! | [`Json<T>`](Json) | Deserializes the record payload as JSON (`T: serde::de::DeserializeOwned`) |
//! | [`Text`] | Decodes the record payload as UTF-8 `String` |
//! | [`RawBytes`] | Extracts the raw zero-copy `bytes::Bytes` payload |
//! | [`Record`] | Full protocol record (`offset`, `timestamp_ms`, `key`, `payload`, `headers`) |
//! | [`MessageContext`] | Delivery metadata (`topic`, `group_id`, `offset`, `timestamp_ms`, `key`, `headers`, `attempt`) |
//! | [`State<T>`](State) | Shared application state registered via [`PgStreamApp::with_state`] (`T: Clone + Send + Sync + 'static`) |
//! | [`Producer`] | Lightweight producer sharing the app's multiplexed connection |
//! | [`PgStreamClient`] | Underlying client for admin, custom publishing, or fetch calls |
//!
//! Return types implement [`IntoHandlerResult`]: either `()` or `Result<(), E>` where `E: Display`
//! (such as [`ListenerResult`]).
//!
//! # Reliability Guarantees
//!
//! - **Auto-Reconnect**: Configured via [`ClientConfig`] (`auto_reconnect = true` by default) with
//!   serialized exponential backoff, local frame pre-encoding, and clean background task abort on drop.
//! - **At-Least-Once Commits**: [`PgStreamApp`] commits `offset + 1` only after a handler succeeds
//!   (or after DLQ delivery succeeds). When `concurrency > 1`, commits advance strictly along the
//!   highest contiguous completed watermark.
//! - **Retries & DLQ**: Handler errors retry `0..=max_retries` with capped exponential backoff.
//!   If `dlq` is configured, permanent failures auto-create the DLQ topic and forward the original
//!   payload, key, and headers plus `x-pgstream-source-topic`, `x-pgstream-source-group`,
//!   `x-pgstream-source-offset`, and `x-pgstream-error`. Without a DLQ, failed offsets are never
//!   silently committed.
//! - **Graceful Shutdown**: [`PgStreamApp::run`] and [`PgStreamApp::run_until_ctrl_c`] cancel idle
//!   long-polls immediately, drain all in-flight handlers to completion, and commit completed offsets.

pub mod app;
pub mod client;
pub mod config;
pub mod connection;
pub mod consumer;
pub mod error;
pub mod listener;
pub mod prelude;
pub mod producer;

pub use app::PgStreamApp;
pub use client::{FetchBatch, PgStreamClient, PublishAck};
pub use config::{ClientConfig, ConsumerConfig, OffsetReset};
pub use consumer::Consumer;
pub use error::ClientError;
pub use listener::{
    AppState, BoxHandlerFuture, FromRecord, HandlerContext, HandlerError, HandlerFn,
    IntoHandlerResult, IntoListener, Json, ListenerRegistration, ListenerResult, ListenerSpec,
    MessageContext, RawBytes, State, Text,
};
pub use pgstream_macros::listen;
pub use pgstream_protocol::{OffsetTarget, PublishMessage, Record, ServerErrorCode, TopicInfo};
pub use producer::Producer;

#[cfg(test)]
extern crate self as pgstream_client;

#[cfg(test)]
mod in_memory_tests;
