# pgstream

[![CI](https://github.com/shellrean/pgstream-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/shellrean/pgstream-rs/actions/workflows/ci.yml)
[![mdBook Guide](https://img.shields.io/badge/guide-mdBook-blue)](https://shellrean.github.io/pgstream-rs/)
[![docs.rs](https://docs.rs/pgstream-client/badge.svg)](https://docs.rs/pgstream-client)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

**Build your own Kafka on top of PostgreSQL — with a single lightweight Rust broker, a fast binary TCP protocol, and Spring Boot-style `#[listen(...)]` ergonomics.**

> Most teams don't need to operate a Kafka cluster. If you already run PostgreSQL, `pgstream` gives you Kafka-style append-only logs, 0-based per-topic offsets, consumer groups, replay/seek, retention policies, near-instant long-polling via `LISTEN/NOTIFY`, and declarative `@KafkaListener`-style Rust handlers — with zero ZooKeeper, zero KRaft, and zero extra infrastructure.

## Workspace Crates

| Crate | Purpose |
| --- | --- |
| [`pgstream-protocol`](crates/pgstream-protocol) | Compact custom binary wire protocol over TCP (12-byte header, correlation IDs, zero-copy `Bytes` payloads, bounded frame decoding) |
| [`pgstream-server`](crates/pgstream-server) | Standalone broker binary (`pgstream-server`) + embeddable Rust server library backed by PostgreSQL (`sqlx` + `LISTEN/NOTIFY`) and `MemoryStorage` |
| [`pgstream-macros`](crates/pgstream-macros) | Procedural macro crate providing Spring Boot-inspired `#[listen(...)]` attributes with compile-time validation |
| [`pgstream-client`](crates/pgstream-client) | Async Rust client library (`PgStreamApp`, `#[listen]`, `PgStreamClient`, `Producer`, `Consumer`) with multiplexed auto-reconnecting TCP connections |

## Features

- **Spring Boot-Style `#[listen(...)]` + `PgStreamApp`**: Annotate any `async fn` with `#[listen("orders", group = "billing", dlq = "orders.dlq")]` and extract `Json<T>`, `Text`, `RawBytes`, `Record`, `MessageContext`, `State<T>`, `Producer`, or `PgStreamClient` automatically — plus direct `fn_name::call(...)` for unit testing.
- **Auto-Create Topics on Publish & Consume**: Both publishing (`send_json`, `send_text`, `send_raw`) and consuming (`Consumer`, `#[listen]`) auto-create missing topics by default (`auto_create = true`), so consumers started before producers never fail with `TopicNotFound`.
- **Rock-Solid Delivery & Recovery**:
  - **Auto-Reconnect**: Transparent TCP reconnection with configurable exponential backoff (`ClientConfig::auto_reconnect` enabled by default) and clean task teardown on drop.
  - **Safe At-Least-Once Offsets**: Commits `offset + 1` only after handlers succeed (and strictly contiguous watermarks when `concurrency > 1`).
  - **Retries & Dead-Letter Queues (DLQ)**: Exponential retry backoff (`max_retries`, `retry_backoff_ms`) and optional automatic DLQ routing with original payload/key/headers plus `x-pgstream-source-topic`, `x-pgstream-source-group`, `x-pgstream-source-offset`, and `x-pgstream-error` diagnostic headers.
  - **Graceful Shutdown**: Stops accepting new work on `Ctrl-C` or `watch::Receiver<bool>`, finishes in-flight handlers, and commits completed offsets before exiting.
- **Append-Only Logs & Gap-Free Offsets**: Per-topic row locking (`SELECT ... FOR UPDATE`) assigns strictly commit-ordered 0-based offsets in PostgreSQL, eliminating the classic `BIGSERIAL` skipped-message MVCC race.
- **Instant Wakeup Without Polling DB**: Long-polling `Fetch` requests subscribe to an in-process hub fed by PostgreSQL `LISTEN`/`NOTIFY` across all broker instances.
- **Zero-Dependency Testing**: Ships with `MemoryStorage` implementing the exact same `Storage` trait for fast local integration tests.

## Quick Start

### 1. Start PostgreSQL & `pgstream-server`

**Option A — Prebuilt Docker Image (GHCR, no Rust toolchain required):**

```bash
docker run --rm -p 9092:9092 \
  -e DATABASE_URL="postgres://postgres:postgres@host.docker.internal:5432/postgres" \
  ghcr.io/shellrean/pgstream-server:latest
```

**Option B — Install CLI from crates.io:**

```bash
cargo install pgstream-server
DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres" \
  pgstream-server --listen 127.0.0.1:9092
```

**Option C — Docker Compose (from this repo, starts Postgres + broker in 1 command):**

```bash
docker compose up -d
```

Prebuilt Linux/macOS binaries are also attached to every [GitHub Release](https://github.com/shellrean/pgstream-rs/releases).

By default, `pgstream-server` runs embedded SQL migrations automatically on startup (`--auto-migrate=true`) and starts listening on PostgreSQL channel `pgstream_events`.

### 2. Spring Boot-Style Consumers & One-Line Publishing

```rust
use std::sync::Arc;
use pgstream_client::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderCreated {
    order_id: u64,
    amount_cents: u64,
}

#[derive(Clone)]
struct BillingDb; // any Clone + Send + Sync + 'static state

#[listen(
    "orders",
    group = "billing-service",
    dlq = "orders.dlq",
    max_retries = 3,
    retry_backoff_ms = 250,
    concurrency = 4
)]
async fn handle_order(
    Json(order): Json<OrderCreated>,
    State(_db): State<Arc<BillingDb>>,
    producer: Producer,
    ctx: MessageContext,
) -> ListenerResult {
    println!(
        "Processing order {} (offset={}, attempt={})",
        order.order_id, ctx.offset, ctx.attempt
    );
    // Downstream event publishing (auto-creates "invoices" topic too!)
    producer
        .send_json_with_key("invoices", format!("inv-{}", order.order_id), &order)
        .await?;
    Ok(())
}

#[listen("invoices")] // group defaults to "on_invoice", `()` return type needs no Result
async fn on_invoice(Json(order): Json<OrderCreated>) {
    println!("Issued invoice for order {}", order.order_id);
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = PgStreamClient::connect("127.0.0.1:9092").await?;

    // Ergonomic publishing directly on PgStreamClient or Producer (auto-creates topics)
    client
        .send_json_with_key(
            "orders",
            "order-101",
            &OrderCreated { order_id: 101, amount_cents: 4_900 },
        )
        .await?;
    client.send_text("audit", "order-101 submitted").await?;
    client.send_raw("binary-events", b"\x01\x02\x03".as_slice()).await?;

    // Run all listeners with shared DI state until Ctrl-C (drains in-flight handlers cleanly)
    PgStreamApp::from_client(client)
        .with_state(Arc::new(BillingDb))
        .listener(handle_order)
        .listener(on_invoice)
        .run_until_ctrl_c()
        .await?;

    Ok(())
}
```

#### `#[listen(...)]` Options Reference

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `"topic"` / `topic = "..."` | `&str` | *(required)* | Topic to subscribe to |
| `group = "..."` | `&str` | function name | Consumer group ID |
| `auto_create = true\|false` | `bool` | `true` | Auto-create topic if missing |
| `retention_ms = ...` | `i64` (`> 0`) | `None` | Optional retention for auto-created topic |
| `offset_reset = "earliest"\|"latest"` | `&str` | `"earliest"` | Initial offset when group has no committed offset |
| `max_batch_size = ...` | `u32` (`> 0`) | `100` | Max records fetched per long-poll |
| `wait_timeout_ms = ...` | `u32` | `5000` | Server-side long-poll duration in ms |
| `max_retries = ...` | `u32` | `3` | Retry attempts on handler error before DLQ/hold |
| `retry_backoff_ms = ...` | `u64` | `250` | Initial exponential retry backoff (`base * 2^attempt`) |
| `dlq = "..."` | `&str` | `None` | Dead-letter queue topic (auto-created with diagnostic headers) |
| `concurrency = ...` | `usize` (`> 0`) | `1` | Parallel in-flight handlers per batch (contiguous offset commits) |

### 3. Low-Level `Producer` / `Consumer` API

You can also use pull-based `Consumer` directly for manual polling, batching, and `seek()` replay:

```rust
use std::time::Duration;
use pgstream_client::prelude::*;

let client = PgStreamClient::connect("127.0.0.1:9092").await?;
let mut consumer = client
    .consumer(
        ConsumerConfig::new("analytics", "orders")
            .with_offset_reset(OffsetReset::Earliest)
            .with_wait_timeout(Duration::from_secs(5)),
    )
    .await?;

let records = consumer.poll().await?;
consumer.commit().await?;
consumer.seek(OffsetTarget::Earliest).await?; // replay from beginning
```

### Examples

Run either example against a running `pgstream-server`:

```bash
# Spring Boot-style #[listen] + PgStreamApp pipeline
cargo run -p pgstream-client --example spring_style

# Low-level Producer + pull-based Consumer
cargo run -p pgstream-client --example pubsub
```

## Benchmarks

Measured with `--release` (`rustc 1.100.1`) on Apple M5 against local **PostgreSQL 18.3** (256-byte payloads, default durability, real TCP):

| Scenario | Throughput (msg/s) | p50 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: |
| Single publish (1 topic, 1 producer) | 1,941.1 | 0.48 | 1.04 |
| Concurrent publish (1 topic, 8 producers) | 2,657.2 | 2.34 | 9.44 |
| Concurrent publish (4 topics, 8 producers) | 6,467.1 | 1.02 | 2.61 |
| Batched publish (`batch=100`) | 60,160.0 | 1.56 | 3.16 |
| Batched publish (`batch=500`) | 80,380.6 | 5.66 | 8.11 |
| E2E Publish -> Long-Poll Wakeup (`LISTEN/NOTIFY`) | 482.4 | 1.81 | 7.49 |
| Consumer catch-up read (10k msgs, `batch=500`) | 288,932.1 | 1.60 | 2.35 |

Broker/wire overhead alone (`--memory` baseline) is **0.07 ms p50** single publish, **0.14 ms p50** E2E wakeup, and **4.96M msg/s** batched. See [BENCHMARKS.md](BENCHMARKS.md) for the full tables, takeaways, caveats, and exact commands to reproduce.

## Documentation

- **mdBook User Guide**: [https://shellrean.github.io/pgstream-rs/](https://shellrean.github.io/pgstream-rs/) (or preview locally with `mdbook serve book`)
- **API Reference (`docs.rs`)**:
  - [`pgstream-client`](https://docs.rs/pgstream-client)
  - [`pgstream-macros`](https://docs.rs/pgstream-macros)
  - [`pgstream-server`](https://docs.rs/pgstream-server)
  - [`pgstream-protocol`](https://docs.rs/pgstream-protocol)
- **Local Rustdoc**: `cargo doc --workspace --no-deps --open`
- **Architecture Deep Dive**: [ARCHITECTURE.md](ARCHITECTURE.md)

## Server CLI & Environment Variables

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--database-url` | `DATABASE_URL` | *(required)* | PostgreSQL connection URL |
| `--listen` | `PGSTREAM_LISTEN` | `0.0.0.0:9092` | TCP bind address |
| `--db-max-connections` | `PGSTREAM_DB_MAX_CONNECTIONS` | `20` | Max PostgreSQL pool size |
| `--auto-migrate` | `PGSTREAM_AUTO_MIGRATE` | `true` | Automatically run embedded migrations |
| `--max-wait-timeout-ms` | `PGSTREAM_MAX_WAIT_MS` | `30000` | Maximum server-side long-poll duration |
| `--retention-interval-secs` | `PGSTREAM_RETENTION_INTERVAL_SECS` | `30` | Retention cleanup sweep interval |

## Running Tests

```bash
# All workspace unit, macro, protocol, server, and end-to-end tests (no Postgres required)
cargo test --workspace

# Full PostgreSQL integration test (including cross-broker LISTEN/NOTIFY)
DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres" \
  cargo test -p pgstream-server --test postgres_integration -- --nocapture
```

## Security & Network Scope (v0.1.0)

In `v0.1.0`, the `pgstream` binary TCP transport does **not** include built-in TLS termination or client authentication tokens. It is designed to run over trusted network boundaries — `localhost`, internal Docker/Kubernetes pod networks, or private VPC subnets.

If clients and `pgstream-server` communicate across untrusted or public networks, wrap the TCP connection in an encrypted tunnel or service mesh (for example WireGuard, Tailscale, `stunnel`, or Envoy/mTLS sidecars), and bind `--listen 127.0.0.1:9092` or your private interface rather than exposing port `9092` publicly.

## Requirements & MSRV

- **Rust**: `1.88+` (Rust Edition 2024 + `let`-chains)
- **PostgreSQL**: `14+` (tested in CI against PostgreSQL 16; not required for `MemoryStorage` unit/integration tests)

## Publishing to crates.io

Because the workspace crates depend on each other, publish in dependency order:

```bash
cargo publish -p pgstream-protocol
cargo publish -p pgstream-macros
cargo publish -p pgstream-server
cargo publish -p pgstream-client
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [CHANGELOG.md](CHANGELOG.md).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
