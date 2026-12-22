# Server & Deployment

`pgstream-server` is a stateless TCP broker binary backed by PostgreSQL. You can run it via Docker, as a standalone binary, or embedded directly inside an existing Rust Tokio application.

## CLI Flags & Environment Variables

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--database-url` | `DATABASE_URL` | *(required)* | PostgreSQL connection URL |
| `--listen` | `PGSTREAM_LISTEN` | `0.0.0.0:9092` | TCP bind address |
| `--db-max-connections` | `PGSTREAM_DB_MAX_CONNECTIONS` | `20` | Max PostgreSQL connection pool size |
| `--auto-migrate` | `PGSTREAM_AUTO_MIGRATE` | `true` | Run embedded SQL migrations (`migrations/0001_init.sql`) on startup |
| `--max-wait-timeout-ms` | `PGSTREAM_MAX_WAIT_MS` | `30000` | Upper cap for client long-poll `Fetch.wait_timeout_ms` |
| `--retention-interval-secs` | `PGSTREAM_RETENTION_INTERVAL_SECS` | `30` | Interval between background retention cleanup sweeps |

Logging level is controlled via `RUST_LOG` (default `info`, e.g. `RUST_LOG=pgstream_server=debug`).

On `SIGINT` (Ctrl-C) or `SIGTERM`, `pgstream-server` stops accepting new TCP connections, wakes active long-polling `Fetch` requests cleanly, drains in-flight requests on existing connections, and exits cleanly.

## Docker, Cargo & Prebuilt Binaries

**Prebuilt multi-arch Docker image (GHCR — `linux/amd64`, `linux/arm64`):**

```bash
docker run --rm -p 9092:9092 \
  -e DATABASE_URL="postgres://postgres:postgres@host.docker.internal:5432/postgres" \
  ghcr.io/shellrean/pgstream-server:latest
```

**Install CLI from crates.io:**

```bash
cargo install pgstream-server
DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres" \
  pgstream-server --listen 0.0.0.0:9092
```

**Prebuilt binaries:** Download `.tar.gz` archives + `.sha256` checksums for Linux (`x86_64`, `aarch64`) and macOS (`arm64`, `x86_64`) from [GitHub Releases](https://github.com/shellrean/pgstream-rs/releases).

**Build locally with Docker Compose:**

```bash
docker compose up -d
```

## Embedding `PgStreamServer` in Rust

You can also embed `PgStreamServer` directly in your own Rust service or test harness:

```rust
use std::time::Duration;
use pgstream_server::{PgStreamServer, PostgresStorage, ServerConfig};
use tokio::sync::watch;

async fn run_embedded_broker(database_url: &str) -> Result<(), pgstream_server::ServerError> {
    let storage = PostgresStorage::connect(database_url, 20).await?;
    let config = ServerConfig {
        listen_addr: "127.0.0.1:9092".to_string(),
        retention_interval: Duration::from_secs(30),
        ..ServerConfig::default()
    };

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    PgStreamServer::serve_postgres(storage, config, true, shutdown_rx).await
}
```

For fast integration tests without PostgreSQL, swap in `MemoryStorage`:

```rust
use pgstream_server::{MemoryStorage, PgStreamServer, ServerConfig};

async fn spawn_test_broker() -> pgstream_server::RunningServer {
    let config = ServerConfig {
        listen_addr: "127.0.0.1:0".to_string(),
        ..ServerConfig::default()
    };
    PgStreamServer::new(MemoryStorage::new(), config)
        .spawn()
        .await
        .expect("failed to spawn test broker")
}
```

## Horizontal Scaling via `LISTEN`/`NOTIFY`

Because `pgstream-server` stores **no local disk state**, you can run multiple replicas behind a TCP load balancer pointing at the same PostgreSQL database:

1. Replica A commits a `Publish` (or `DeleteTopic`) transaction, emitting transactional `pg_notify('pgstream_events', topic_name)`.
2. Every replica's background `PgListener` receives the notification and fans it out to local long-polling `Fetch` waiters via `TopicNotifier`.
3. If a replica's `PgListener` connection drops, it reconnects with capped exponential backoff (`200ms` -> `30s`) and calls `notify_all()` so no waiting consumer stalls.

## PostgreSQL Tuning & Retention

- **Retention bounds**: Per-topic `retention_ms` accepts values in `1..=3_153_600_000_000` (up to 100 years) or `None` (retain indefinitely). Expired rows are deleted periodically using the `(topic, created_at)` index.
- **Autovacuum**: For high-churn topics with short retention, ensure PostgreSQL `autovacuum` runs promptly on `pgstream_messages` (e.g. lowering `autovacuum_vacuum_scale_factor` on `pgstream_messages`).
- **Connection pool**: Remember each `pgstream-server` replica uses up to `--db-max-connections` pooled connections plus 1 dedicated connection for `LISTEN pgstream_events`.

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

For high-throughput cloud PostgreSQL deployments (RDS, Aurora, Cloud SQL) where broker-to-DB RTT dominates single-message calls, prefer `publish_batch` and separate independent streams into distinct topics. See [`BENCHMARKS.md`](https://github.com/shellrean/pgstream-rs/blob/main/BENCHMARKS.md) for full PostgreSQL vs `MemoryStorage` baseline tables, caveats, and reproduction commands.

## Security & Network Scope (v0.1.0)

In `v0.1.0`, the `pgstream` binary TCP transport does **not** include built-in TLS termination or client authentication tokens.

- Run `pgstream-server` inside trusted network boundaries (`localhost`, Docker networks, Kubernetes pod networks, or private VPC subnets).
- Bind `--listen 127.0.0.1:9092` or your private interface; do not expose port `9092` to the public internet.
- If traffic must cross untrusted networks, tunnel connections over WireGuard, Tailscale, `stunnel`, or an mTLS service mesh sidecar.
