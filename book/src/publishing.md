# Publishing Messages

Both `PgStreamClient` and `Producer` share the exact same multiplexed TCP connection and expose identical ergonomic publish helpers. Cloning either type is cheap (`Arc`-backed).

## One-Line Publish Helpers

```rust
use pgstream_client::prelude::*;
use serde::Serialize;

#[derive(Serialize)]
struct OrderCreated {
    order_id: u64,
    total_cents: u64,
}

async fn publish_examples(client: &PgStreamClient) -> Result<(), ClientError> {
    let order = OrderCreated {
        order_id: 101,
        total_cents: 4_900,
    };

    // 1. JSON payload (sets header `content-type: application/json`)
    let ack = client.send_json("orders", &order).await?;
    println!("Published at offset {}", ack.base_offset);

    // 2. JSON payload with a routing/correlation key
    //    `key` accepts &str, String, &String, &[u8], Vec<u8>, or Bytes!
    client
        .send_json_with_key("orders", format!("order-{}", order.order_id), &order)
        .await?;

    // 3. UTF-8 text payload (sets header `content-type: text/plain; charset=utf-8`)
    client.send_text("audit-log", "order 101 created").await?;

    // 4. Raw binary payload
    client
        .send_raw("binary-events", b"\x00\x01\x02\xff".as_slice())
        .await?;

    Ok(())
}
```

All of the same methods are available on `Producer` (`let producer = client.producer();`), plus `producer.send(topic, payload)` and `producer.send_with_key(topic, key, payload)`.

## Custom Keys & Headers with `PublishMessage`

When you want custom headers alongside keys and payloads, build a `PublishMessage`:

```rust
use pgstream_client::prelude::*;

async fn publish_with_headers(client: &PgStreamClient) -> Result<(), ClientError> {
    let msg = PublishMessage::new(r#"{"event":"refund"}"#)
        .with_key("customer-42")
        .with_header("content-type", "application/json")
        .with_header("x-trace-id", "tr-987654")
        .with_header("source", "billing-api");

    let ack = client.publish("payments", msg).await?;
    assert_eq!(ack.count, 1);
    Ok(())
}
```

## Atomic Multi-Message Batches

`publish_batch` inserts all messages inside a **single PostgreSQL transaction** using chunked `UNNEST` (1,000 rows per chunk) and assigns contiguous offsets `base_offset .. base_offset + count`:

```rust
use pgstream_client::prelude::*;

async fn publish_batch_example(client: &PgStreamClient) -> Result<(), ClientError> {
    let batch = vec![
        PublishMessage::new("item-0").with_key("k0"),
        PublishMessage::new("item-1").with_key("k1"),
        PublishMessage::new("item-2").with_key("k2"),
    ];

    let ack = client.publish_batch("inventory", batch).await?;
    println!("Committed {} messages starting at offset {}", ack.count, ack.base_offset);
    Ok(())
}
```

Passing an empty `Vec` returns `Err(ClientError::InvalidArgument(...))`.

## Auto-Create Topics on Publish

By default, `ClientConfig::auto_create_topics` is `true`: publishing to a topic that does not exist yet creates it automatically inside the broker's publish transaction (with indefinite retention).

To enforce strict pre-created topics (so publishing to an unknown topic returns `ServerErrorCode::TopicNotFound`), disable auto-creation:

```rust
use std::time::Duration;
use pgstream_client::{ClientConfig, PgStreamClient};

async fn strict_client() -> Result<PgStreamClient, pgstream_client::ClientError> {
    let client = PgStreamClient::connect_with_config(
        ClientConfig::new("127.0.0.1:9092").with_auto_create_topics(false),
    )
    .await?;

    // Explicitly create topics with a 7-day retention policy
    client
        .create_topic_if_not_exists("orders", Some(Duration::from_secs(7 * 86_400)))
        .await?;

    Ok(client)
}
```

### Topic Naming Rules

Topic names and consumer group IDs are validated by `pgstream_protocol::validate_identifier`:
- Length: `1..=255` bytes
- Allowed characters: ASCII alphanumeric (`A-Z`, `a-z`, `0-9`), `-`, `_`, and `.`
