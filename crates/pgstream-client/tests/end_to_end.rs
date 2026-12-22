use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use pgstream_client::prelude::*;
use pgstream_client::{ClientConfig, ServerErrorCode};
use pgstream_server::{MemoryStorage, PgStreamServer, RunningServer, ServerConfig, Storage};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Notify, watch};

async fn start_test_server(retention_interval: Duration) -> RunningServer {
    let config = ServerConfig {
        listen_addr: "127.0.0.1:0".to_string(),
        retention_interval,
        ..ServerConfig::default()
    };
    PgStreamServer::new(MemoryStorage::new(), config)
        .spawn()
        .await
        .expect("failed to start test server")
}

async fn start_test_server_on(addr: &str, storage: MemoryStorage) -> RunningServer {
    let config = ServerConfig {
        listen_addr: addr.to_string(),
        retention_interval: Duration::from_secs(60),
        ..ServerConfig::default()
    };
    PgStreamServer::new(storage, config)
        .spawn()
        .await
        .expect("failed to start test server on explicit address")
}

async fn wait_until<F>(timeout: Duration, mut predicate: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("condition was not met within {timeout:?}");
}

#[tokio::test]
async fn topic_admin_and_publish_fetch_lifecycle() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    // Ping
    let version = client.ping().await.unwrap();
    assert!(!version.is_empty());

    // Create topic
    let created = client
        .create_topic("orders", Some(Duration::from_secs(3600)))
        .await
        .unwrap();
    assert_eq!(created.name, "orders");
    assert_eq!(created.earliest_offset, 0);
    assert_eq!(created.next_offset, 0);
    assert_eq!(created.retention_ms, Some(3_600_000));

    // Duplicate create fails with TopicAlreadyExists
    let dup = client.create_topic("orders", None).await.unwrap_err();
    assert!(matches!(
        dup,
        ClientError::Server {
            code: ServerErrorCode::TopicAlreadyExists,
            ..
        }
    ));

    // create_topic_if_not_exists is idempotent
    let existing = client
        .create_topic_if_not_exists("orders", None)
        .await
        .unwrap();
    assert_eq!(existing.name, "orders");

    // Publish single + batch
    let producer = client.producer();
    let ack1 = producer
        .publish(
            "orders",
            PublishMessage::new("order-0")
                .with_key("cust-1")
                .with_header("region", "ap-southeast-1"),
        )
        .await
        .unwrap();
    assert_eq!(ack1.base_offset, 0);
    assert_eq!(ack1.count, 1);

    let ack2 = producer
        .publish_batch(
            "orders",
            vec![
                PublishMessage::new("order-1").with_key("cust-2"),
                PublishMessage::new("order-2").with_key("cust-3"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(ack2.base_offset, 1);
    assert_eq!(ack2.count, 2);

    // Metadata reflects high watermark
    let meta = client.topic_metadata("orders").await.unwrap();
    assert_eq!(meta.earliest_offset, 0);
    assert_eq!(meta.next_offset, 3);

    // Fetch all 3 records in strict order
    let batch = client.fetch("orders", 0, 10, Duration::ZERO).await.unwrap();
    assert_eq!(batch.high_watermark, 3);
    assert_eq!(batch.records.len(), 3);
    assert_eq!(batch.records[0].offset, 0);
    assert_eq!(batch.records[0].payload.as_ref(), b"order-0");
    assert_eq!(batch.records[0].key.as_deref(), Some(b"cust-1".as_slice()));
    assert_eq!(
        batch.records[0].headers.get("region").map(String::as_str),
        Some("ap-southeast-1")
    );
    assert_eq!(batch.records[2].offset, 2);
    assert_eq!(batch.records[2].payload.as_ref(), b"order-2");

    // List & Delete
    let topics = client.list_topics().await.unwrap();
    assert_eq!(topics.len(), 1);
    assert!(client.delete_topic("orders").await.unwrap());
    assert!(!client.delete_topic("orders").await.unwrap());

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn independent_consumer_groups_resume_and_replay() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();
    client.create_topic("events", None).await.unwrap();

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Event {
        id: u32,
        kind: String,
    }

    let producer = client.producer();
    for i in 0..5 {
        producer
            .send_json(
                "events",
                &Event {
                    id: i,
                    kind: "created".to_string(),
                },
            )
            .await
            .unwrap();
    }

    // Group A reads 2 records, commits manually, then restarts and resumes at offset 2
    {
        let mut group_a = client
            .consumer(
                ConsumerConfig::new("analytics", "events")
                    .with_offset_reset(OffsetReset::Earliest)
                    .with_max_batch_size(2)
                    .with_wait_timeout(Duration::from_millis(100)),
            )
            .await
            .unwrap();

        let first_batch = group_a.poll().await.unwrap();
        assert_eq!(first_batch.len(), 2);
        assert_eq!(first_batch[0].offset, 0);
        assert_eq!(first_batch[1].offset, 1);
        group_a.commit().await.unwrap();
    }

    // New consumer instance in Group A resumes right at offset 2
    let mut group_a_restarted = client
        .consumer(
            ConsumerConfig::new("analytics", "events")
                .with_max_batch_size(10)
                .with_wait_timeout(Duration::from_millis(100))
                .with_auto_commit(true),
        )
        .await
        .unwrap();
    assert_eq!(group_a_restarted.current_offset(), 2);
    let remaining = group_a_restarted.poll().await.unwrap();
    assert_eq!(remaining.len(), 3);
    assert_eq!(remaining[0].offset, 2);
    assert_eq!(remaining[2].offset, 4);
    assert_eq!(
        client.get_offset("analytics", "events").await.unwrap(),
        Some(5)
    );

    // Group B with Latest sees nothing historical, only new records
    let mut group_b = client
        .consumer(
            ConsumerConfig::new("realtime", "events")
                .with_offset_reset(OffsetReset::Latest)
                .with_wait_timeout(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert_eq!(group_b.current_offset(), 5);
    assert!(group_b.poll().await.unwrap().is_empty());

    // Group A replays from offset 1 using seek()
    group_a_restarted
        .seek(OffsetTarget::Explicit(1))
        .await
        .unwrap();
    let replayed = group_a_restarted.poll().await.unwrap();
    assert_eq!(replayed.len(), 4);
    assert_eq!(replayed[0].offset, 1);
    let decoded: Event = serde_json::from_slice(&replayed[0].payload).unwrap();
    assert_eq!(
        decoded,
        Event {
            id: 1,
            kind: "created".to_string()
        }
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn long_polling_wakes_immediately_and_multiplexes_on_single_connection() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();
    client.create_topic("jobs", None).await.unwrap();

    // Consumer shares the SAME client/TCP connection to prove multiplexing works:
    // while `poll()` is waiting in long-poll on the server, `producer.send()`
    // goes over the exact same socket and wakes the consumer immediately!
    let mut consumer = client
        .consumer(
            ConsumerConfig::new("workers", "jobs")
                .with_offset_reset(OffsetReset::Earliest)
                .with_wait_timeout(Duration::from_secs(5)),
        )
        .await
        .unwrap();

    let producer = client.producer();
    let start = Instant::now();

    let poll_task = tokio::spawn(async move { consumer.poll().await.unwrap() });

    // Give the long-poll request a moment to reach the server and start waiting
    tokio::time::sleep(Duration::from_millis(80)).await;
    producer.send("jobs", "wake-up-payload").await.unwrap();

    let records = poll_task.await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].payload.as_ref(), b"wake-up-payload");
    assert!(
        elapsed < Duration::from_secs(1),
        "long-poll should wake immediately upon publish, took {elapsed:?}"
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn retention_cleanup_removes_expired_messages() {
    let server = start_test_server(Duration::from_millis(50)).await;
    let client = PgStreamClient::connect_with_config(
        ClientConfig::new(server.addr().to_string()).with_auto_create_topics(false),
    )
    .await
    .unwrap();

    // Create topic with short 100ms retention
    client
        .create_topic("ephemeral", Some(Duration::from_millis(100)))
        .await
        .unwrap();
    client
        .producer()
        .send("ephemeral", "temp-msg")
        .await
        .unwrap();

    assert_eq!(
        client
            .fetch("ephemeral", 0, 10, Duration::ZERO)
            .await
            .unwrap()
            .records
            .len(),
        1
    );

    tokio::time::sleep(Duration::from_millis(250)).await;

    let after = client
        .fetch("ephemeral", 0, 10, Duration::ZERO)
        .await
        .unwrap();
    assert!(after.records.is_empty());
    assert_eq!(after.high_watermark, 1);

    let meta = client.topic_metadata("ephemeral").await.unwrap();
    assert_eq!(meta.earliest_offset, 1);
    assert_eq!(meta.next_offset, 1);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ergonomic_publish_helpers_and_consumer_auto_create_topic() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    // Consumer started BEFORE any producer publishes MUST auto-create the topic cleanly!
    let mut consumer = client
        .consumer(
            ConsumerConfig::new("early-group", "auto-created-topic")
                .with_wait_timeout(Duration::from_millis(100))
                .with_topic_retention(Some(Duration::from_secs(3600))),
        )
        .await
        .unwrap();

    let meta = client.topic_metadata("auto-created-topic").await.unwrap();
    assert_eq!(meta.retention_ms, Some(3_600_000));

    // When auto_create_topic is explicitly disabled, Consumer::new returns TopicNotFound.
    let err = client
        .consumer(
            ConsumerConfig::new("strict-group", "missing-topic").with_auto_create_topic(false),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ServerErrorCode::TopicNotFound,
            ..
        }
    ));

    // Publish directly via ergonomic helpers on PgStreamClient & Producer
    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Item {
        sku: String,
    }

    let key = String::from("sku-1");
    client
        .send_json_with_key(
            "auto-created-topic",
            &key,
            &Item {
                sku: "A1".to_string(),
            },
        )
        .await
        .unwrap();
    client
        .send_json(
            "auto-created-topic",
            &Item {
                sku: "A2".to_string(),
            },
        )
        .await
        .unwrap();
    client
        .send_text("auto-created-topic", "hello text")
        .await
        .unwrap();
    client
        .send_raw("auto-created-topic", b"\x01\x02\x03".as_slice())
        .await
        .unwrap();

    let producer = client.producer();
    producer
        .send_json_with_key(
            "auto-created-topic",
            "sku-3",
            &Item {
                sku: "A3".to_string(),
            },
        )
        .await
        .unwrap();
    producer
        .send_text("auto-created-topic", "producer text")
        .await
        .unwrap();
    producer
        .send_raw("auto-created-topic", vec![9u8, 8, 7])
        .await
        .unwrap();

    let records = consumer.poll().await.unwrap();
    assert_eq!(records.len(), 7);
    assert_eq!(records[0].key.as_deref(), Some(b"sku-1".as_slice()));
    assert_eq!(
        records[0].headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    assert_eq!(
        records[2].headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(records[2].payload.as_ref(), b"hello text");
    assert_eq!(records[3].payload.as_ref(), b"\x01\x02\x03");
    assert_eq!(records[4].key.as_deref(), Some(b"sku-3".as_slice()));
    assert_eq!(records[5].payload.as_ref(), b"producer text");
    assert_eq!(records[6].payload.as_ref(), &[9u8, 8, 7]);

    server.shutdown().await.unwrap();
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct OrderEvent {
    order_id: u64,
    item: String,
}

type RecordedOrder = (OrderEvent, Option<String>, u64);

#[derive(Clone, Default)]
struct OrderStore {
    orders: Arc<Mutex<Vec<RecordedOrder>>>,
}

#[derive(Clone, Default)]
struct TextStore {
    texts: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone, Default)]
struct CounterState {
    count: Arc<AtomicUsize>,
}

#[listen("orders", group = "order-processor", wait_timeout_ms = 100)]
async fn process_order(
    Json(order): Json<OrderEvent>,
    State(store): State<OrderStore>,
    ctx: MessageContext,
    producer: Producer,
) -> ListenerResult {
    let key = ctx.key_str().transpose()?.map(str::to_string);
    store
        .orders
        .lock()
        .await
        .push((order.clone(), key, ctx.offset));
    producer
        .send_text("order-audit", format!("processed:{}", order.order_id))
        .await?;
    Ok(())
}

#[listen("order-audit", wait_timeout_ms = 100)]
async fn audit_listener(Text(line): Text, State(texts): State<TextStore>) {
    texts.texts.lock().await.push(line);
}

#[listen("pings", wait_timeout_ms = 100)]
async fn on_ping() {
    // Verifies 0-parameter listener + unit return type compiles and runs.
}

#[tokio::test]
async fn spring_style_listen_macro_extractors_chaining_and_auto_create() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    // Direct call to generated `::call(...)` works for unit testing!
    let direct_store = OrderStore::default();
    let direct_ctx = MessageContext {
        topic: "orders".to_string(),
        group_id: "order-processor".to_string(),
        offset: 0,
        timestamp_ms: 0,
        key: Some(bytes::Bytes::from_static(b"k0")),
        headers: Default::default(),
        attempt: 0,
    };
    process_order::call(
        Json(OrderEvent {
            order_id: 99,
            item: "test".to_string(),
        }),
        State(direct_store.clone()),
        direct_ctx,
        client.producer(),
    )
    .await
    .unwrap();
    assert_eq!(direct_store.orders.lock().await.len(), 1);
    // Clean up audit topic before running full app test
    client.delete_topic("order-audit").await.unwrap();

    let order_store = OrderStore::default();
    let text_store = TextStore::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Start PgStreamApp BEFORE any producer has created `"orders"`, `"order-audit"`, or `"pings"`.
    let app = PgStreamApp::from_client(client.clone())
        .with_state(order_store.clone())
        .with_state(text_store.clone())
        .listener(process_order)
        .listener(audit_listener)
        .listener(on_ping);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Wait until auto-created topics exist BEFORE any producer publishes (proves listeners auto-create topics)
    let topic_deadline = Instant::now() + Duration::from_secs(3);
    while client.topic_metadata("orders").await.is_err()
        || client.topic_metadata("order-audit").await.is_err()
        || client.topic_metadata("pings").await.is_err()
    {
        assert!(
            Instant::now() < topic_deadline,
            "listeners did not auto-create topics"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Publish orders and a ping
    client
        .send_json_with_key(
            "orders",
            "ord-1",
            &OrderEvent {
                order_id: 1,
                item: "keyboard".to_string(),
            },
        )
        .await
        .unwrap();
    client
        .send_json_with_key(
            "orders",
            "ord-2",
            &OrderEvent {
                order_id: 2,
                item: "mouse".to_string(),
            },
        )
        .await
        .unwrap();
    client.send_raw("pings", b"ping".as_slice()).await.unwrap();

    // Wait until downstream audit listener has processed both chained events
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if text_store.texts.lock().await.len() == 2
            && client.get_offset("on_ping", "pings").await.unwrap() == Some(1)
        {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for listeners");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    let orders = order_store.orders.lock().await;
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].0.order_id, 1);
    assert_eq!(orders[0].1.as_deref(), Some("ord-1"));
    assert_eq!(orders[0].2, 0);
    assert_eq!(orders[1].0.order_id, 2);
    assert_eq!(orders[1].1.as_deref(), Some("ord-2"));
    assert_eq!(orders[1].2, 1);

    let texts = text_store.texts.lock().await;
    assert_eq!(*texts, vec!["processed:1", "processed:2"]);

    // Verify offsets committed cleanly for all consumer groups
    assert_eq!(
        client
            .get_offset("order-processor", "orders")
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        client
            .get_offset("audit_listener", "order-audit")
            .await
            .unwrap(),
        Some(2)
    );

    server.shutdown().await.unwrap();
}

#[derive(Clone, Default)]
struct RetryTracker {
    attempts_by_id: Arc<Mutex<Vec<(u64, u32)>>>,
}

#[listen(
    "payments",
    group = "payments-worker",
    dlq = "payments.dlq",
    max_retries = 2,
    retry_backoff_ms = 20,
    wait_timeout_ms = 100
)]
async fn flaky_payment_handler(
    Json(order): Json<OrderEvent>,
    State(tracker): State<RetryTracker>,
    ctx: MessageContext,
) -> Result<(), String> {
    tracker
        .attempts_by_id
        .lock()
        .await
        .push((order.order_id, ctx.attempt));

    match order.order_id {
        // Fails twice (attempt 0, 1) and succeeds on attempt 2!
        1 if ctx.attempt < 2 => Err(format!(
            "transient gateway timeout on attempt {}",
            ctx.attempt
        )),
        // Always fails -> should route to payments.dlq!
        2 => Err("card permanently declined".to_string()),
        _ => Ok(()),
    }
}

#[tokio::test]
async fn retry_backoff_and_dlq_with_diagnostic_headers() {
    let server = start_test_server(Duration::from_secs(60)).await;
    // Deliberately disable client `auto_create_topics` on publish to prove DLQ auto-creation still works!
    let app_client = PgStreamClient::connect_with_config(
        ClientConfig::new(server.addr().to_string()).with_auto_create_topics(false),
    )
    .await
    .unwrap();
    let admin_client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    let tracker = RetryTracker::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(app_client)
        .with_state(tracker.clone())
        .listener(flaky_payment_handler);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Wait for listener to auto-create `"payments"`
    let deadline = Instant::now() + Duration::from_secs(3);
    while admin_client.topic_metadata("payments").await.is_err() {
        assert!(
            Instant::now() < deadline,
            "payments topic was not auto-created"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Message 0: fails twice, succeeds on 3rd attempt (attempt=2)
    admin_client
        .send_json_with_key(
            "payments",
            "pay-1",
            &OrderEvent {
                order_id: 1,
                item: "transient".to_string(),
            },
        )
        .await
        .unwrap();

    // Message 1: always fails -> routed to payments.dlq with original key, headers, payload + diagnostics
    admin_client
        .publish(
            "payments",
            PublishMessage::new(
                serde_json::to_vec(&OrderEvent {
                    order_id: 2,
                    item: "permanent".to_string(),
                })
                .unwrap(),
            )
            .with_key("pay-2")
            .with_header("trace-id", "trace-xyz"),
        )
        .await
        .unwrap();

    // Message 2: malformed JSON -> deserialization error routed straight to DLQ
    admin_client
        .publish(
            "payments",
            PublishMessage::new("not valid json").with_key("pay-bad"),
        )
        .await
        .unwrap();

    // Message 3: healthy message after failures -> confirms consumer didn't stall
    admin_client
        .send_json_with_key(
            "payments",
            "pay-3",
            &OrderEvent {
                order_id: 3,
                item: "healthy".to_string(),
            },
        )
        .await
        .unwrap();

    // Wait until all 4 messages are committed
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if admin_client
            .get_offset("payments-worker", "payments")
            .await
            .unwrap()
            == Some(4)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for payments commits"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    // Verify retry attempt progression: order 1 tried (0,1,2), order 2 tried (0,1,2), order 3 tried (0)
    let attempts = tracker.attempts_by_id.lock().await.clone();
    assert_eq!(
        attempts,
        vec![(1, 0), (1, 1), (1, 2), (2, 0), (2, 1), (2, 2), (3, 0)]
    );

    // Verify DLQ received exactly 2 messages (order 2 + malformed JSON) with diagnostic headers
    let dlq_batch = admin_client
        .fetch("payments.dlq", 0, 10, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(dlq_batch.records.len(), 2);

    let dlq0 = &dlq_batch.records[0];
    assert_eq!(dlq0.key.as_deref(), Some(b"pay-2".as_slice()));
    assert_eq!(
        dlq0.headers.get("trace-id").map(String::as_str),
        Some("trace-xyz")
    );
    assert_eq!(
        dlq0.headers
            .get("x-pgstream-source-topic")
            .map(String::as_str),
        Some("payments")
    );
    assert_eq!(
        dlq0.headers
            .get("x-pgstream-source-group")
            .map(String::as_str),
        Some("payments-worker")
    );
    assert_eq!(
        dlq0.headers
            .get("x-pgstream-source-offset")
            .map(String::as_str),
        Some("1")
    );
    assert!(
        dlq0.headers
            .get("x-pgstream-error")
            .unwrap()
            .contains("card permanently declined")
    );

    let dlq1 = &dlq_batch.records[1];
    assert_eq!(dlq1.key.as_deref(), Some(b"pay-bad".as_slice()));
    assert_eq!(dlq1.payload.as_ref(), b"not valid json");
    assert_eq!(
        dlq1.headers
            .get("x-pgstream-source-offset")
            .map(String::as_str),
        Some("2")
    );
    assert!(
        dlq1.headers
            .get("x-pgstream-error")
            .unwrap()
            .contains("deserialize")
    );

    server.shutdown().await.unwrap();
}

#[listen(
    "no-dlq-topic",
    group = "strict-worker",
    max_retries = 1,
    retry_backoff_ms = 20,
    wait_timeout_ms = 100
)]
async fn always_fails_no_dlq(
    _raw: RawBytes,
    State(counter): State<CounterState>,
) -> Result<(), &'static str> {
    counter.count.fetch_add(1, Ordering::SeqCst);
    Err("downstream db offline")
}

#[tokio::test]
async fn permanent_failure_without_dlq_never_commits_offset() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    let counter = CounterState::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(counter.clone())
        .listener(always_fails_no_dlq);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client
        .send_raw("no-dlq-topic", b"poison".as_slice())
        .await
        .unwrap();

    wait_until(Duration::from_secs(3), || {
        counter.count.load(Ordering::SeqCst) >= 2
    })
    .await;

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    // Offset MUST remain uncommitted (None) because the record failed and no DLQ was configured.
    assert_eq!(
        client
            .get_offset("strict-worker", "no-dlq-topic")
            .await
            .unwrap(),
        None
    );

    server.shutdown().await.unwrap();
}

#[derive(Clone)]
struct ShutdownSync {
    started: Arc<Notify>,
    finished: Arc<AtomicUsize>,
}

#[listen("slow-jobs", group = "slow-worker", wait_timeout_ms = 100)]
async fn slow_job_handler(_record: Record, State(sync): State<ShutdownSync>) {
    sync.started.notify_one();
    tokio::time::sleep(Duration::from_millis(180)).await;
    sync.finished.fetch_add(1, Ordering::SeqCst);
}

#[tokio::test]
async fn graceful_shutdown_finishes_in_flight_handler_and_commits_offset() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    let sync = ShutdownSync {
        started: Arc::new(Notify::new()),
        finished: Arc::new(AtomicUsize::new(0)),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(sync.clone())
        .listener(slow_job_handler);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Publish 2 jobs so we also verify that shutdown stops BEFORE starting job #2 while finishing job #1!
    client.send_text("slow-jobs", "job-1").await.unwrap();
    client.send_text("slow-jobs", "job-2").await.unwrap();

    // Wait until job #1 is actively mid-flight, then trigger shutdown immediately!
    tokio::time::timeout(Duration::from_secs(3), sync.started.notified())
        .await
        .expect("handler did not start in time");
    let _ = shutdown_tx.send(true);

    app_handle.await.unwrap().unwrap();

    // Job #1 MUST have finished completely AND committed offset 1; job #2 was not started.
    assert_eq!(sync.finished.load(Ordering::SeqCst), 1);
    assert_eq!(
        client.get_offset("slow-worker", "slow-jobs").await.unwrap(),
        Some(1)
    );

    server.shutdown().await.unwrap();
}

#[derive(Clone, Default)]
struct ConcurrentOrderState {
    completed: Arc<Mutex<Vec<u64>>>,
}

#[listen(
    "parallel-jobs",
    group = "parallel-worker",
    concurrency = 4,
    max_batch_size = 10,
    wait_timeout_ms = 100
)]
async fn parallel_handler(ctx: MessageContext, State(state): State<ConcurrentOrderState>) {
    // Make offset 0 finish SLOWER than offsets 1 and 2 to exercise contiguous commit tracking!
    if ctx.offset == 0 {
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    state.completed.lock().await.push(ctx.offset);
}

#[tokio::test]
async fn concurrent_listener_commits_contiguous_offsets_safely() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    let state = ConcurrentOrderState::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(state.clone())
        .listener(parallel_handler);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client
        .publish_batch(
            "parallel-jobs",
            vec![
                PublishMessage::new("m0"),
                PublishMessage::new("m1"),
                PublishMessage::new("m2"),
            ],
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if client
            .get_offset("parallel-worker", "parallel-jobs")
            .await
            .unwrap()
            == Some(3)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for parallel commits"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    let mut completed = state.completed.lock().await.clone();
    completed.sort_unstable();
    assert_eq!(completed, vec![0, 1, 2]);

    server.shutdown().await.unwrap();
}

#[listen("reconnect-events", group = "reconnect-group", wait_timeout_ms = 100)]
async fn reconnect_listener(Text(msg): Text, State(texts): State<TextStore>) {
    texts.texts.lock().await.push(msg);
}

#[tokio::test]
async fn auto_reconnect_recovers_client_and_listener_after_server_restart() {
    let server1 = start_test_server(Duration::from_secs(60)).await;
    let addr = server1.addr().to_string();

    let client = PgStreamClient::connect_with_config(
        ClientConfig::new(&addr)
            .with_auto_reconnect(true)
            .with_reconnect_initial_backoff(Duration::from_millis(25))
            .with_reconnect_max_backoff(Duration::from_millis(100))
            .with_max_reconnect_attempts(Some(20)),
    )
    .await
    .unwrap();

    let texts = TextStore::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(texts.clone())
        .listener(reconnect_listener);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    // Deliver first message before server restart
    client
        .send_text("reconnect-events", "before-restart")
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while texts.texts.lock().await.is_empty() {
        assert!(
            Instant::now() < deadline,
            "did not receive before-restart message"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Shut down server #1 completely (simulating broker crash/restart)
    server1.shutdown().await.unwrap();

    // Give the socket EOF a moment to propagate and simulate brief downtime
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Start server #2 on the EXACT SAME port with the topic pre-created
    // (as PostgreSQL persists topics across broker restarts) and offset 0/1 ready!
    let storage2 = MemoryStorage::new();
    storage2
        .create_topic("reconnect-events", None, true)
        .await
        .unwrap();
    // Advance storage2 offset to match the 1 message already consumed before restart
    storage2
        .publish(
            "reconnect-events",
            false,
            &[PublishMessage::new("already-seen")],
        )
        .await
        .unwrap();
    storage2
        .commit_offset("reconnect-group", "reconnect-events", 1)
        .await
        .unwrap();

    let server2 = start_test_server_on(&addr, storage2).await;

    // Client automatically reconnects transparently on next request!
    let pong = client.ping().await.unwrap();
    assert!(!pong.is_empty());

    // Publish second message on the SAME PgStreamClient handle after restart
    client
        .send_text("reconnect-events", "after-restart")
        .await
        .unwrap();

    // Listener MUST automatically recover and consume the new message!
    let deadline = Instant::now() + Duration::from_secs(5);
    while texts.texts.lock().await.len() < 2 {
        assert!(
            Instant::now() < deadline,
            "listener did not recover after server restart"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    assert_eq!(
        *texts.texts.lock().await,
        vec!["before-restart", "after-restart"]
    );

    server2.shutdown().await.unwrap();
}

#[derive(Clone)]
struct UnregisteredDb;

#[listen("missing-state-topic", wait_timeout_ms = 100)]
async fn needs_missing_state(_db: State<UnregisteredDb>) {}

#[tokio::test]
async fn missing_state_fails_fast_with_clear_error() {
    let server = start_test_server(Duration::from_secs(60)).await;
    let client = PgStreamClient::connect(server.addr().to_string())
        .await
        .unwrap();

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let app = PgStreamApp::from_client(client.clone()).listener(needs_missing_state);
    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client
        .send_text("missing-state-topic", "trigger")
        .await
        .unwrap();

    let err = tokio::time::timeout(Duration::from_secs(3), app_handle)
        .await
        .expect("app did not fail fast")
        .unwrap()
        .unwrap_err();

    assert!(
        matches!(err, ClientError::InvalidArgument(ref msg) if msg.contains("UnregisteredDb")),
        "expected InvalidArgument mentioning UnregisteredDb, got: {err:?}"
    );

    server.shutdown().await.unwrap();
}
