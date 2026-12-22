# Introduction

**`pgstream`** is a lightweight, stateless Kafka-inspired TCP message broker backed by PostgreSQL — paired with a Spring Boot-style async Rust client runtime (`#[listen(...)]` + `PgStreamApp`).

Most engineering teams already run, back up, monitor, and understand PostgreSQL. Adding and operating a separate Kafka/KRaft cluster for tens to a few thousand messages per second adds heavy operational overhead that rarely pays for itself. `pgstream` gives you Kafka's clean mental model — append-only topics, 0-based gap-free offsets, independent consumer groups, replay/seek, retention policies, retries, and dead-letter queues — using PostgreSQL as your single source of truth.

## Why "Just Use Postgres"?

- **Zero extra stateful infrastructure**: Your messages, topics, and consumer group offsets live in standard PostgreSQL tables (`pgstream_topics`, `pgstream_messages`, `pgstream_consumer_offsets`), backed up alongside the rest of your data.
- **SQL inspectability**: Debugging stuck events or auditing payloads is a single `SELECT * FROM pgstream_messages WHERE topic = 'orders' ORDER BY msg_offset DESC LIMIT 20;`.
- **No `BIGSERIAL` skipped-message race**: A naive Postgres queue table using `BIGSERIAL` can silently drop records under concurrent MVCC commits. `pgstream` locks the topic row (`SELECT next_offset ... FOR UPDATE`) inside each publish transaction so offsets are strictly 0-based, contiguous, and commit-ordered.
- **Sub-millisecond wakeup without DB polling**: Long-polling `Fetch` requests wait on an in-process `TopicNotifier` fed by PostgreSQL `LISTEN`/`NOTIFY`, working transparently across multiple horizontally scaled `pgstream-server` instances.
- **Spring Boot ergonomics in Rust**: Write `#[listen("orders", group = "billing", dlq = "orders.dlq")]` with Axum-style extractors (`Json<T>`, `State<T>`, `MessageContext`, `Producer`) and let `PgStreamApp` handle auto-topic creation, retries, DLQ headers, auto-reconnect, and graceful shutdown.

## Workspace Architecture

`pgstream` is split into 4 focused crates:

| Crate | Role |
| --- | --- |
| `pgstream-protocol` | Compact 12-byte big-endian binary TCP protocol v1, wire types, checked bounded framing |
| `pgstream-server` | Stateless broker binary (`pgstream-server`) + embeddable Rust server (`PgStreamServer`, `PostgresStorage`, `MemoryStorage`) |
| `pgstream-macros` | `#[listen(...)]` proc-macro attribute with compile-time validation |
| `pgstream-client` | Async multiplexed client (`PgStreamApp`, `#[listen]`, `PgStreamClient`, `Producer`, `Consumer`, `prelude`) |

## When to Choose `pgstream` vs Kafka

### Choose `pgstream` when:

- Your workload is tens to a few thousand messages/sec (95%+ of SaaS, e-commerce, billing, webhook, and microservice event pipelines).
- You already run PostgreSQL and want fewer moving parts in production.
- You want Kafka semantics (topics, consumer groups, replay, retention, DLQ) without operating ZooKeeper, KRaft, or JVM brokers.
- You want zero-dependency local/CI testing via `MemoryStorage`.

### Choose Kafka / Redpanda when:

- You require sustained >100k–1M messages/sec per cluster or multi-terabyte streaming retention.
- You need multi-partition horizontal consumer-group rebalancing across dozens of parallel consumers per topic (v1 of `pgstream` models one ordered log per topic, with per-batch handler concurrency via `concurrency = N`).
