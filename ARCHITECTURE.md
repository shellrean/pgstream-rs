# pgstream Architecture

`pgstream` is a thin, stateless TCP message broker backed by PostgreSQL, paired with a Spring Boot-style async Rust client runtime. Its goal is to give teams the ergonomics and mental model of Kafka (topics, append-only logs, monotonic offsets, consumer groups, replay, retention, declarative listeners, retries, and DLQs) while keeping PostgreSQL as the single source of truth for durability and operations.

```text
+-----------------------+     Binary TCP      +------------------+     SQL + LISTEN/NOTIFY     +----------------+
| Producer / Client     | ------------------> |                  | --------------------------> |                |
+-----------------------+   (multiplexed +    | pgstream-server  |                             |   PostgreSQL   |
| PgStreamApp           |    auto-reconnect)  |  (stateless TCP  | <-------------------------- |  (Source of    |
|  #[listen(...)]       | <-----------------> |     broker)      |   NOTIFY pgstream_events    |     Truth)     |
|  retries / DLQ / DI   |   Long-poll Fetch   |                  |                             |                |
+-----------------------+                     +------------------+                             +----------------+
```

Because the broker holds **no durable state on disk**, you can scale horizontally by running multiple `pgstream-server` instances pointing at the same PostgreSQL database — PostgreSQL `LISTEN/NOTIFY` automatically wakes long-polling consumers across every broker instance.

### 4-Crate Workspace Layout

- **`crates/pgstream-protocol`**: Wire protocol v1 types (`Request`, `Response`, `Record`, `PublishMessage`, `TopicInfo`, `ServerErrorCode`), checked binary codec with bounded incremental reads, identifier validation, and `MAX_RETENTION_MS` bounds.
- **`crates/pgstream-server`**: Stateless TCP broker (`PgStreamServer`), `Storage` trait with `PostgresStorage` (production) and `MemoryStorage` (testing), `TopicNotifier` fan-out hub, background retention sweeper, and connection-draining shutdown.
- **`crates/pgstream-macros`**: Procedural attribute macro `#[listen(...)]` expanding annotated `async fn` handlers into unit structs implementing `IntoListener` with compile-time validation and hygienic fully-qualified paths.
- **`crates/pgstream-client`**: Multiplexed auto-reconnecting `PgStreamClient`, ergonomic `Producer` & `Consumer`, type-safe extractors (`Json<T>`, `Text`, `RawBytes`, `Record`, `MessageContext`, `State<T>`, `Producer`, `PgStreamClient`), `PgStreamApp` runner, and `prelude`.

---

## 1. PostgreSQL Schema & Offset Correctness

### Tables (`migrations/0001_init.sql`)

1. **`pgstream_topics`**:
   - `name TEXT PRIMARY KEY`
   - `next_offset BIGINT NOT NULL DEFAULT 0` (high watermark)
   - `retention_ms BIGINT` (`NULL` = keep indefinitely; bounded to `1..=MAX_RETENTION_MS` = 100 years to prevent `INTERVAL` overflow)
   - `created_at TIMESTAMPTZ`
2. **`pgstream_messages`**:
   - `topic TEXT REFERENCES pgstream_topics(name) ON DELETE CASCADE`
   - `msg_offset BIGINT`
   - `msg_key BYTEA`
   - `payload BYTEA NOT NULL`
   - `headers JSONB NOT NULL DEFAULT '{}'`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `PRIMARY KEY (topic, msg_offset)` — B-tree clustered lookup for sequential offset scans (`WHERE topic = $1 AND msg_offset >= $2 ORDER BY msg_offset ASC LIMIT $3`).
   - Secondary index `(topic, created_at)` for fast retention cleanup.
3. **`pgstream_consumer_offsets`**:
   - `group_id TEXT`, `topic TEXT` (`PRIMARY KEY (group_id, topic)`)
   - `next_offset BIGINT` — exact Kafka convention: the **next** offset the group should read (`last_processed_offset + 1`).

### Why `SELECT next_offset ... FOR UPDATE` Instead of `BIGSERIAL`?

A naive PostgreSQL log table using `BIGSERIAL` has a classic MVCC race condition:
1. Transaction A acquires `id = 10` (commits 20ms later).
2. Transaction B acquires `id = 11` (commits immediately).
3. A consumer reads `WHERE id >= 10`, sees `11`, and advances its cursor to `12`.
4. Transaction A commits `id = 10` — **the consumer silently skipped message 10 forever**.

`pgstream` solves this cleanly by locking the single row for that topic inside the publish transaction:
1. `SELECT next_offset FROM pgstream_topics WHERE name = $1 FOR UPDATE` (auto-creating the topic with race-safe `INSERT ... ON CONFLICT DO NOTHING` when `auto_create_topic = true`)
2. Assign contiguous offsets `base..base + batch_len` and advance `next_offset`
3. Bulk-insert the batch via chunked `UNNEST($2::BIGINT[], $3::BYTEA[], $4::BYTEA[], $5::JSONB[])` (1,000 rows/chunk inside one transaction)
4. Emit `SELECT pg_notify('pgstream_events', $1)` (transactional in PostgreSQL — delivered only after `COMMIT`)
5. `COMMIT`

Benefits:
- Offsets are **0-based per topic**, **gap-free**, and **strictly commit-ordered**.
- Different topics lock different rows and execute in full parallel.
- Batch publishes amortize the row lock across an entire batch in one round-trip.

---

## 2. Race-Free Long-Polling & Server Hardening

To deliver sub-millisecond wakeup latency without polling PostgreSQL in a tight loop:

1. Each `pgstream-server` runs one background `PgListener` executing `LISTEN pgstream_events`, reconnecting with capped exponential backoff (`200ms` -> `30s`) if the Postgres listener connection drops.
2. When a client sends `Fetch(topic, offset, max_messages, wait_timeout_ms)`:
   - The server **subscribes** to `TopicNotifier` for `topic` **before** running the initial `SELECT` query.
   - If records are returned (or `wait_timeout_ms == 0`), it responds immediately.
   - Otherwise, it awaits either a wakeup signal from `TopicNotifier`, shutdown, or the remaining `wait_timeout_ms` deadline, then re-queries PostgreSQL.
3. Because subscription happens *before* the first query, a commit occurring between the empty query and the `await` can never be missed.
4. `DeleteTopic` emits `notifier.notify(&topic)` (and transactional `pg_notify` in PostgreSQL) so long-polling waiters on a deleted topic wake up immediately instead of waiting for `wait_timeout_ms`.
5. On `PgListener` reconnection, the broker calls `notifier.notify_all()` so waiting consumers re-check PostgreSQL immediately.
6. **Graceful Connection Draining**: Each connection tracks in-flight request tasks in a `JoinSet` bounded by `max_in_flight_per_conn` and drains all active requests and pending responses before closing the writer; `PgStreamServer` tracks all connection tasks so `RunningServer::shutdown()` waits for clean teardown.

---

## 3. Custom Binary Wire Protocol (v1)

All multi-byte integers are encoded in **big-endian (network byte order)**.

### Frame Envelope (12-byte Fixed Header)

```text
 0      1      2        3        4   5   6   7     8   9   10  11
+------+------+--------+--------+-----------------+-----------------+
| 'P'  | 'G'  | Ver=1  | OpCode | Correlation ID  |   Body Length   |
+------+------+--------+--------+-----------------+-----------------+
|                        Body (Body Length bytes)                   |
+-------------------------------------------------------------------+
```

- **Magic**: `0x50 0x47` (`"PG"`)
- **Version**: `0x01`
- **OpCode**: `0x01..0x7F` for requests, `0x80..0xFF` for responses (direction validated before reading the body)
- **Correlation ID**: Non-zero `u32` client-assigned request identifier (`0` wraps to `1` on the client; `0` is reserved for unassociated server protocol error frames)
- **Body Length**: `u32` capped at `max_frame_size` (default 16 MiB). Readers allocate incrementally (capped initial capacity of 64 KiB + `take(body_len)`) and validate minimum element widths before allocating `Vec`s, preventing spoofed-header OOM DoS.

### Primitive Body Encodings

| Type | Wire Encoding |
| --- | --- |
| `bool` | `u8` (`0` = false, `1` = true) |
| `u8/u16/u32/u64/i64` | Fixed-width big-endian bytes |
| `Bytes` / `String` | `u32` byte length + raw/UTF-8 bytes |
| `Option<T>` | `u8` tag (`0` = None, `1` = Some) + optional `T` |
| `Vec<T>` | `u32` count + `count` encoded elements |
| `Headers` | `u16` pair count + `(String, String)` pairs |

### OpCodes

| Request OpCode | Name | Response OpCode | Name |
| --- | --- | --- | --- |
| `0x01` | `Ping` | `0x81` | `Pong` |
| `0x02` | `CreateTopic` | `0x82` | `TopicCreated` |
| `0x03` | `DeleteTopic` | `0x83` | `TopicDeleted` |
| `0x04` | `ListTopics` | `0x84` | `TopicList` |
| `0x05` | `TopicMetadata` | `0x85` | `TopicMetadata` |
| `0x06` | `Publish` | `0x86` | `Published` |
| `0x07` | `Fetch` | `0x87` | `Fetched` |
| `0x08` | `CommitOffset` | `0x88` | `OffsetCommitted` |
| `0x09` | `GetOffset` | `0x89` | `OffsetFetched` |
| `0x0A` | `ResetOffset` | `0x88` | `OffsetCommitted` |
| — | *(any error)* | `0x80` | `Error` |

---

## 4. Client Resilience & Spring Boot-Style Runtime (`pgstream-client` + `pgstream-macros`)

### Hardened Connection Layer (`connection.rs`)

- **Local Pre-Encoding**: Frames are encoded via `encode_request_frame` before touching the shared socket, so `ProtocolError::FrameTooLarge` fails locally without disrupting unrelated in-flight requests on the same `PgStreamClient`.
- **Auto-Reconnect with Backoff**: When the underlying TCP socket drops, currently in-flight requests fail deterministically with `ClientError::ConnectionClosed` (avoiding silent duplicate publishes), and subsequent requests transparently re-establish the connection under a serialized `tokio::sync::Mutex` (preventing reconnect stampedes) with exponential backoff (`reconnect_initial_backoff` -> `reconnect_max_backoff`, optional `max_reconnect_attempts`).
- **Cancellation & Drop Safety**: Each in-flight request holds an RAII `PendingGuard` that cleans up its correlation ID if cancelled via `tokio::select!`. Each `ActiveTransport` owns its reader/writer `JoinHandle`s and aborts both immediately when dropped, ensuring zero leaked background tasks.

### Declarative Listeners (`#[listen]` + `PgStreamApp`)

1. **Macro Expansion (`pgstream-macros`)**: `#[listen("orders", ...)]` transforms an `async fn` into a unit struct of the same name and visibility with `Self::call(...)` (for direct unit tests) and `impl IntoListener`. Each parameter type implements `FromRecord` (`Json<T>`, `Text`, `RawBytes`, `Record`, `MessageContext`, `State<T>`, `Producer`, `PgStreamClient`), and return types implement `IntoHandlerResult` (`()` and `Result<(), E: Display>`).
2. **Topic Auto-Creation**: Both `Consumer::new` (default `auto_create_topic = true`) and `PgStreamApp` call `create_topic_if_not_exists` before checking offsets/metadata, eliminating startup ordering bugs between producers and consumers.
3. **Retries & DLQ Routing**:
   - Handler failures retry `0..=max_retries` with overflow-safe capped exponential backoff (`retry_backoff_ms * 2^attempt`). Deserialization failures skip pointless retries and route straight to permanent failure; missing DI `State<T>` fails fast with a clear diagnostic error.
   - When `dlq = "..."` is configured, permanent failures auto-create the DLQ topic (even if `ClientConfig::auto_create_topics` is `false`), preserve the original payload, key, and headers, attach `x-pgstream-source-topic`, `x-pgstream-source-group`, `x-pgstream-source-offset`, and `x-pgstream-error`, and commit the source offset *only after* DLQ publication succeeds.
   - Without a DLQ, failed offsets are **never** silently committed — the consumer rewinds its cursor and backs off cleanly.
4. **Concurrency & Contiguous Commits**: When `concurrency > 1`, records within a fetched batch run concurrently behind a `Semaphore`, while offset commits advance strictly along the highest contiguous completed prefix (`offset + 1` once all earlier records in the batch have succeeded or been DLQ'd).
5. **Graceful Shutdown & Transient Recovery**: Long-poll `Fetch` and retry sleeps race against `shutdown_rx`; once a handler starts executing, shutdown drains all in-flight tasks and commits completed offsets before exiting. Transient poll and commit errors recover automatically via backoff + client auto-reconnect without crashing `PgStreamApp`.

---

## 5. When to Use `pgstream` vs Kafka

**Choose `pgstream` when:**
- Throughput is in the range of tens to a few thousand messages/sec (95%+ of web/SaaS workloads).
- You already run and back up PostgreSQL and want one fewer stateful distributed system to operate.
- You want Kafka's clean mental model (topics, offsets, consumer groups, replay, retention) with SQL inspectability (`SELECT * FROM pgstream_messages`) and Spring Boot-style Rust listeners.

**Choose Kafka / Redpanda when:**
- You need sustained >100k–1M messages/sec per cluster or multi-terabyte streaming retention.
- You need multi-partition horizontal consumer-group rebalancing across dozens of parallel workers per topic (v1 of `pgstream` models one ordered log per topic).
