# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-22

Initial public release of `pgstream` — a Kafka-inspired message broker on PostgreSQL with a binary TCP protocol and Spring Boot-style Rust client DX.

### Added

- **`pgstream-protocol`**:
  - Compact 12-byte big-endian binary TCP wire protocol v1 (`Ping`, `CreateTopic`, `DeleteTopic`, `ListTopics`, `TopicMetadata`, `Publish`, `Fetch`, `CommitOffset`, `GetOffset`, `ResetOffset`, `Error`).
  - Checked length encodings (`u32::try_from`), request/response opcode direction validation, minimum-element-width count bounds, and capped incremental frame reads (64 KiB initial buffer) to prevent spoofed-header OOM DoS.
  - Strict topic/group identifier validation and `MAX_RETENTION_MS` (100-year) retention bounds.
- **`pgstream-server`**:
  - Standalone stateless TCP broker binary (`pgstream-server`) and embeddable Rust server library (`PgStreamServer`).
  - `PostgresStorage` backend with embedded SQL migrations (`migrations/0001_init.sql`), gap-free per-topic monotonic offsets via `SELECT ... FOR UPDATE`, chunked `UNNEST` batch inserts (1,000 rows/chunk), race-safe topic auto-creation, background retention cleanup, and cross-broker `LISTEN`/`NOTIFY` long-polling wakeup (including `DeleteTopic` wakeup and exponential `PgListener` reconnect backoff).
  - `MemoryStorage` backend with identical offset, consumer-group, and retention semantics for zero-dependency local testing.
  - Connection-level and request-level graceful shutdown draining (`SIGINT` and `SIGTERM`).
- **`pgstream-macros`**:
  - Spring Boot `@KafkaListener`-inspired `#[listen(...)]` proc-macro attribute supporting positional (`#[listen("orders", ...)]`) and named (`#[listen(topic = "orders", ...)]`) syntax, compile-time option validation, hygienic fully-qualified expansion, `#[cfg]` propagation, and direct `fn_name::call(...)` unit testing.
- **`pgstream-client`**:
  - Multiplexed `PgStreamClient` with transparent auto-reconnect (serialized exponential backoff), local frame pre-encoding, non-zero correlation IDs (`0` error frame handling), RAII cancellation guards, and leak-free task abort on drop.
  - Ergonomic one-line publishing (`send_json`, `send_json_with_key`, `send_text`, `send_raw`) on both `PgStreamClient` and `Producer`, with auto-create topics enabled by default.
  - Pull-based `Consumer` with `auto_create_topic` (default `true`), optional `topic_retention`, long-polling, manual/auto commit, and `seek()` replay.
  - Declarative `PgStreamApp` runtime with typed dependency injection (`State<T>`), extractors (`Json<T>`, `Text`, `RawBytes`, `Record`, `MessageContext`, `Producer`, `PgStreamClient`), overflow-safe exponential retries, automatic DLQ publishing with diagnostic headers (`x-pgstream-source-topic`, `x-pgstream-source-group`, `x-pgstream-source-offset`, `x-pgstream-error`), contiguous offset commits for `concurrency > 1`, transient poll/commit recovery, and graceful in-flight shutdown draining.
  - One-import `pgstream_client::prelude::*` and runnable `spring_style` and `pubsub` examples.
