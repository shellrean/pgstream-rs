# Consumer Groups & Replay

For custom polling loops, batch-level transactions, or historical replay, use the pull-based `Consumer` directly.

## Independent Consumer Groups

Each `(group_id, topic)` pair stores its own `next_offset` in PostgreSQL (`pgstream_consumer_offsets`), following the exact Kafka convention where `next_offset` is the **next** offset to read (`last_processed_offset + 1`).

Multiple consumer groups (e.g., `billing-service`, `analytics`, `search-indexer`) read the same topic at completely independent speeds without interfering with one another.

## Initializing a `Consumer`

```rust
use std::time::Duration;
use pgstream_client::prelude::*;

async fn consume_orders(client: &PgStreamClient) -> Result<(), ClientError> {
    let mut consumer = client
        .consumer(
            ConsumerConfig::new("analytics", "orders")
                .with_offset_reset(OffsetReset::Earliest) // or OffsetReset::Latest
                .with_max_batch_size(100)
                .with_wait_timeout(Duration::from_secs(5))
                .with_auto_commit(false)
                // Default is `true`: auto-creates "orders" if no producer has run yet
                .with_auto_create_topic(true)
                .with_topic_retention(Some(Duration::from_secs(7 * 86_400))),
        )
        .await?;

    loop {
        let records = consumer.poll().await?;
        if records.is_empty() {
            continue;
        }

        for record in &records {
            println!(
                "offset={} timestamp_ms={} payload={}",
                record.offset,
                record.timestamp_ms,
                String::from_utf8_lossy(&record.payload),
            );
        }

        // Persist next_offset after processing the batch
        consumer.commit().await?;
    }
}
```

### `OffsetReset` Behavior

When a consumer group connects to a topic for the **first time** (no row in `pgstream_consumer_offsets`):

- `OffsetReset::Earliest` (default): Starts at `topic.earliest_offset` (0, or higher if old records were expired by retention).
- `OffsetReset::Latest`: Starts at `topic.next_offset` (high watermark), reading only newly published records.

On subsequent restarts, the group always resumes from its persisted `next_offset`.

## Manual vs Explicit vs Auto Commits

- **Manual batch commit (`auto_commit = false`)**: Call `consumer.commit().await?` after processing `records`.
- **Per-record commit**: Call `consumer.commit_offset(record.offset + 1).await?` to commit an explicit offset and sync the local cursor.
- **Rewinding local cursor**: Use `consumer.set_offset(offset)` to reposition the local read cursor without persisting a commit (for example, to retry a failed record).
- **Auto commit (`auto_commit = true`)**: `consumer.poll()` commits `last.offset + 1` to PostgreSQL before returning (at-most-once if your process crashes while handling the returned batch).

## Replaying History with `seek()`

Because topics are append-only logs retained until `retention_ms`, any consumer group can rewind or fast-forward at any time using `consumer.seek(target)` (or `client.reset_offset(group_id, topic, target)`):

```rust
use pgstream_client::prelude::*;

async fn replay_examples(consumer: &mut Consumer) -> Result<(), ClientError> {
    // 1. Replay everything still retained in the topic
    let start = consumer.seek(OffsetTarget::Earliest).await?;
    println!("Rewound to earliest offset {start}");

    // 2. Replay from a specific historical offset
    consumer.seek(OffsetTarget::Explicit(42)).await?;

    // 3. Skip backlog and jump to the live tip
    let tip = consumer.seek(OffsetTarget::Latest).await?;
    println!("Skipped ahead to high watermark {tip}");

    Ok(())
}
```
