use std::time::Duration;

use pgstream_client::{ConsumerConfig, OffsetReset, PgStreamClient, PublishMessage};

/// Demonstrates publishing and consuming with a Consumer Group against a running `pgstream-server`.
///
/// 1. Start the broker:
///    `DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres cargo run -p pgstream-server`
/// 2. Run this example:
///    `cargo run -p pgstream-client --example pubsub`
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = std::env::var("PGSTREAM_ADDR").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let client = PgStreamClient::connect(&addr).await?;

    let version = client.ping().await?;
    println!("Connected to pgstream-server v{version} at {addr}");

    // Ensure topic exists with 7-day retention
    client
        .create_topic_if_not_exists("orders", Some(Duration::from_secs(7 * 24 * 3600)))
        .await?;

    // Spawn a consumer group using long-polling
    let consumer_client = client.clone();
    let consumer_task = tokio::spawn(async move {
        let mut consumer = consumer_client
            .consumer(
                ConsumerConfig::new("billing-service", "orders")
                    .with_offset_reset(OffsetReset::Earliest)
                    .with_max_batch_size(50)
                    .with_wait_timeout(Duration::from_secs(3)),
            )
            .await?;

        let mut received = 0usize;
        while received < 3 {
            let records = consumer.poll().await?;
            for record in &records {
                println!(
                    "[consumer] offset={} key={:?} payload={}",
                    record.offset,
                    record.key.as_deref().map(|b| String::from_utf8_lossy(b)),
                    String::from_utf8_lossy(&record.payload),
                );
                received += 1;
            }
            if !records.is_empty() {
                consumer.commit().await?;
            }
        }
        Ok::<_, pgstream_client::ClientError>(())
    });

    // Publish 3 messages from the producer
    let producer = client.producer();
    for i in 1..=3 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let ack = producer
            .publish(
                "orders",
                PublishMessage::new(format!(r#"{{"order_id":{i},"status":"paid"}}"#))
                    .with_key(format!("order-{i}"))
                    .with_header("source", "checkout-api"),
            )
            .await?;
        println!(
            "[producer] published order-{i} at offset {}",
            ack.base_offset
        );
    }

    consumer_task.await??;
    println!("Done!");
    Ok(())
}
