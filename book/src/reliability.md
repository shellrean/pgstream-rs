# Reliability, Retries & DLQ

`pgstream-client` is engineered for **at-least-once delivery** with minimal footguns across network blips, handler errors, concurrent workers, and restarts.

## 1. Safe At-Least-Once Offset Commits

Inside `PgStreamApp`, consumers run with `auto_commit = false`:

- **Sequential (`concurrency = 1`)**: `offset + 1` is committed **only after** the handler returns `Ok(())` (or after DLQ delivery succeeds). If the process crashes mid-handler, the uncommitted message is redelivered cleanly on restart.
- **Concurrent (`concurrency > 1`)**: Records in a fetched batch execute concurrently behind a `Semaphore(concurrency)`, while commits advance strictly along the **highest contiguous completed prefix**. For example, if offsets `0`, `1`, `2` run in parallel and `1` and `2` finish before `0`, `PgStreamApp` does **not** commit offset `3` until `0` also finishes.
- **Transient Commit Recovery**: If `CommitOffset` fails transiently (e.g., brief broker restart), `PgStreamApp` retries the commit, drains all in-flight concurrent tasks without aborting them, rewinds the local consumer cursor to the exact first uncommitted offset, and backs off instead of crashing the app.

## 2. Retries & Exponential Backoff

When a handler returns `Err(...)`:

- The handler is invoked for `attempt` in `0..=max_retries` (with `ctx.attempt` exposed via `MessageContext`).
- Between failed attempts, `PgStreamApp` sleeps for:

  ```text
  delay = min(retry_backoff_ms * 2^attempt, 60_000 ms)
  ```

  using overflow-safe arithmetic (`checked_shl` + `saturating_mul`).
- Retry sleeps race against the shutdown signal so graceful shutdown never hangs waiting on long backoffs (and exits without committing the failed offset).
- **Non-retryable errors**:
  - `HandlerError::Deserialization` (malformed JSON / invalid UTF-8) skips pointless retries because the payload bytes never change and routes straight to permanent failure / DLQ.
  - `HandlerError::MissingState` fails fast with `ClientError::InvalidArgument` so misconfigured DI state is caught immediately.

## 3. Dead-Letter Queues (DLQ) & Diagnostic Headers

Configure `dlq = "orders.dlq"` on `#[listen(...)]` (or `ListenerSpec::with_dlq_topic`):

```rust
use pgstream_client::prelude::*;

#[listen(
    "orders",
    group = "billing",
    dlq = "orders.dlq",
    max_retries = 3,
    retry_backoff_ms = 250
)]
async fn handle_order(Text(payload): Text) -> Result<(), String> {
    if payload.contains("poison") {
        return Err("invalid order payload".to_string());
    }
    Ok(())
}
```

When a record fails permanently:

1. `PgStreamApp` ensures the DLQ topic exists (`create_topic_if_not_exists`, even if `ClientConfig::auto_create_topics` is `false`).
2. It publishes the **original payload**, **original key**, and **all original headers**, plus 4 diagnostic headers:

| Header | Value |
| --- | --- |
| `x-pgstream-source-topic` | Original topic name (e.g. `"orders"`) |
| `x-pgstream-source-group` | Consumer group ID (e.g. `"billing"`) |
| `x-pgstream-source-offset` | Original 0-based offset as string (e.g. `"42"`) |
| `x-pgstream-error` | Final error message string |

3. **Only after** the DLQ publish succeeds does `PgStreamApp` commit `record.offset + 1`. If publishing to the DLQ itself fails transiently, the source offset is held and retried.

### Behavior When No DLQ Is Configured

If `dlq` is `None`, permanently failed messages are **never silently committed**. `PgStreamApp` logs the error, rewinds the local consumer cursor to the failed offset, and backs off before retrying (honoring shutdown cleanly) so no message is silently dropped.

## 4. Auto-Reconnect & Transport Safety

`PgStreamClient` auto-reconnects by default (`ClientConfig::auto_reconnect = true`):

```rust
use std::time::Duration;
use pgstream_client::{ClientConfig, PgStreamClient};

async fn resilient_client() -> Result<PgStreamClient, pgstream_client::ClientError> {
    PgStreamClient::connect_with_config(
        ClientConfig::new("127.0.0.1:9092")
            .with_auto_reconnect(true)
            .with_reconnect_initial_backoff(Duration::from_millis(100))
            .with_reconnect_max_backoff(Duration::from_secs(5))
            .with_max_reconnect_attempts(Some(10)), // or None for unlimited
    )
    .await
}
```

Key transport invariants:
- **No silent duplicate publishes**: Requests that were *already in-flight* when a TCP socket drops fail cleanly with `ClientError::ConnectionClosed`, allowing callers/listeners to retry deliberately; subsequent requests transparently reconnect.
- **No reconnect stampedes**: Concurrent reconnect attempts serialize behind a single `tokio::sync::Mutex` with double-checking.
- **Oversized frames never break shared sockets**: Frames are pre-encoded locally before touching the transport, so `ProtocolError::FrameTooLarge` fails only the oversized call while sibling requests keep flowing.
- **Zero task leaks**: Dropping the last `PgStreamClient` handle aborts its background reader and writer tasks immediately.

## 5. Graceful Shutdown

Calling `app.run_until_ctrl_c().await` or sending `true` on `shutdown_tx` passed to `app.run(shutdown_rx).await`:

1. Immediately interrupts idle long-polling `Fetch` requests and retry backoff sleeps.
2. Does **not** start any new records from the current batch.
3. Waits for all already-running in-flight handlers to finish and commits their completed offsets before returning `Ok(())`.
