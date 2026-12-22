use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use pgstream_protocol::{OffsetTarget, PublishMessage};
use pgstream_server::{PgStreamServer, PostgresStorage, ServerConfig, ServerError, Storage};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Real PostgreSQL integration test exercising every SQL path in [`PostgresStorage`]:
/// 1. Migrations + schema creation
/// 2. `create_topic` (`if_not_exists = false` duplicate error, `if_not_exists = true` idempotency
///    and concurrent creation race), `list_topics`, `topic_metadata`
/// 3. Concurrent topic publishing with strict gap-free monotonic offsets (`FOR UPDATE`)
/// 4. `publish` + `fetch` with mixed `Some`/`None` keys, binary payloads, rich JSONB headers,
///    `auto_create_topic = true`, and large batches (`> 1000` rows exercising chunked `UNNEST`)
/// 5. Consumer group offsets (`get_offset`, `commit_offset`, `reset_offset`, FK error mapping)
/// 6. Retention `cleanup_expired()` advancing `earliest_offset` while keeping `next_offset` intact
/// 7. Cross-broker `LISTEN/NOTIFY` wakeup on both `publish` and `delete_topic`, plus cascading
///    deletion of messages and consumer offsets
///
/// Run with:
/// `DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres cargo test -p pgstream-server --test postgres_integration -- --nocapture`
#[tokio::test]
async fn postgres_storage_and_cross_broker_notify() {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("skipping postgres_integration test: DATABASE_URL not set");
        return;
    };

    let storage = PostgresStorage::connect(&database_url, 16)
        .await
        .expect("failed to connect to PostgreSQL");
    storage.migrate().await.expect("migrations failed");

    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic = format!("pgtest_{run_id}");
    let race_topic = format!("pgtest_race_{run_id}");
    let rich_topic = format!("pgtest_rich_{run_id}");
    let ret_topic = format!("pgtest_ret_{run_id}");

    // 1. create_topic (if_not_exists false/true, duplicate error, concurrent race), list_topics, topic_metadata
    let created = storage
        .create_topic(&topic, None, false)
        .await
        .expect("create_topic failed");
    assert_eq!(created.name, topic);
    assert_eq!(created.earliest_offset, 0);
    assert_eq!(created.next_offset, 0);
    assert_eq!(created.retention_ms, None);
    assert!(created.created_at_ms > 0);

    let dup_err = storage
        .create_topic(&topic, None, false)
        .await
        .expect_err("duplicate create_topic(if_not_exists=false) must fail");
    assert!(matches!(dup_err, ServerError::TopicAlreadyExists(_)));

    let idempotent = storage
        .create_topic(&topic, Some(60_000), true)
        .await
        .expect("create_topic(if_not_exists=true) should be idempotent");
    assert_eq!(idempotent.name, topic);
    assert_eq!(idempotent.retention_ms, None);

    // Concurrent create_topic(if_not_exists = true) race
    let mut race_handles = Vec::new();
    for _ in 0..8 {
        let st = storage.clone();
        let rt = race_topic.clone();
        race_handles.push(tokio::spawn(async move {
            st.create_topic(&rt, Some(60_000), true).await.unwrap()
        }));
    }
    for h in race_handles {
        let info = h.await.unwrap();
        assert_eq!(info.name, race_topic);
        assert_eq!(info.retention_ms, Some(60_000));
        assert_eq!(info.earliest_offset, 0);
        assert_eq!(info.next_offset, 0);
    }

    let topics = storage.list_topics().await.unwrap();
    assert!(topics.iter().any(|t| t.name == topic));
    assert!(topics.iter().any(|t| t.name == race_topic));

    let race_meta = storage.topic_metadata(&race_topic).await.unwrap();
    assert_eq!(race_meta.retention_ms, Some(60_000));
    assert_eq!(race_meta.earliest_offset, 0);
    assert_eq!(race_meta.next_offset, 0);

    let missing_err = storage
        .topic_metadata(&format!("pgtest_missing_{run_id}"))
        .await
        .unwrap_err();
    assert!(matches!(missing_err, ServerError::TopicNotFound(_)));

    // 2. Concurrent publishers produce strictly gap-free offsets 0..40
    let mut handles = Vec::new();
    for worker in 0..8u32 {
        let st = storage.clone();
        let t = topic.clone();
        handles.push(tokio::spawn(async move {
            let msgs: Vec<PublishMessage> = (0..5)
                .map(|i| PublishMessage::new(format!("w{worker}-m{i}")))
                .collect();
            st.publish(&t, false, &msgs).await.unwrap()
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let fetched = storage.fetch(&topic, 0, 100).await.unwrap();
    assert_eq!(fetched.high_watermark, 40);
    assert_eq!(fetched.records.len(), 40);
    for (idx, rec) in fetched.records.iter().enumerate() {
        assert_eq!(rec.offset, idx as u64);
        assert!(rec.timestamp_ms > 0);
    }

    // 3. Rich publish + fetch: auto_create_topic, mixed keys, binary payloads, headers, >1000 chunked UNNEST
    let mut rich_headers = BTreeMap::new();
    rich_headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    rich_headers.insert("trace-id".to_string(), "trace-λ-42".to_string());
    rich_headers.insert("empty-val".to_string(), String::new());

    let binary_payload = Bytes::from_static(&[0x00, 0x01, 0x7F, 0x80, 0xFE, 0xFF]);
    let binary_key = Bytes::from_static(&[0xDE, 0xAD, 0xBE, 0xEF]);

    let mut large_batch = Vec::with_capacity(1_250);
    large_batch.push(
        PublishMessage::new(binary_payload.clone())
            .with_key(binary_key.clone())
            .with_headers(rich_headers.clone()),
    );
    large_batch.push(PublishMessage::new(Bytes::from_static(b"no-key-msg")));
    for i in 2..1_250u32 {
        let mut msg = PublishMessage::new(format!("bulk-{i}"));
        if i & 1 == 0 {
            msg = msg
                .with_key(format!("k-{i}"))
                .with_header("idx", i.to_string());
        }
        large_batch.push(msg);
    }

    let bulk_pub = storage
        .publish(&rich_topic, true, &large_batch)
        .await
        .expect("chunked UNNEST publish failed");
    assert_eq!(bulk_pub.base_offset, 0);
    assert_eq!(bulk_pub.count, 1_250);

    let rich_meta = storage.topic_metadata(&rich_topic).await.unwrap();
    assert_eq!(rich_meta.earliest_offset, 0);
    assert_eq!(rich_meta.next_offset, 1_250);

    // Fetch first chunk and verify binary payload, mixed keys, headers, and high_watermark
    let page1 = storage.fetch(&rich_topic, 0, 500).await.unwrap();
    assert_eq!(page1.high_watermark, 1_250);
    assert_eq!(page1.records.len(), 500);
    assert_eq!(page1.records[0].offset, 0);
    assert_eq!(page1.records[0].key.as_ref(), Some(&binary_key));
    assert_eq!(page1.records[0].payload, binary_payload);
    assert_eq!(page1.records[0].headers, rich_headers);
    assert!(page1.records[0].timestamp_ms > 0);

    assert_eq!(page1.records[1].offset, 1);
    assert_eq!(page1.records[1].key, None);
    assert_eq!(page1.records[1].payload, Bytes::from_static(b"no-key-msg"));
    assert!(page1.records[1].headers.is_empty());

    // Fetch across the 1000-row UNNEST chunk boundary to verify continuity
    let boundary = storage.fetch(&rich_topic, 995, 20).await.unwrap();
    assert_eq!(boundary.high_watermark, 1_250);
    assert_eq!(boundary.records.len(), 20);
    for (idx, rec) in boundary.records.iter().enumerate() {
        let expected_offset = 995 + idx as u64;
        assert_eq!(rec.offset, expected_offset);
        assert_eq!(rec.payload, Bytes::from(format!("bulk-{expected_offset}")));
        if expected_offset & 1 == 0 {
            assert_eq!(
                rec.key.as_deref(),
                Some(format!("k-{expected_offset}").as_bytes())
            );
            assert_eq!(
                rec.headers.get("idx").map(String::as_str),
                Some(expected_offset.to_string().as_str())
            );
        } else {
            assert_eq!(rec.key, None);
            assert!(rec.headers.is_empty());
        }
    }

    // Verify tail of the chunked batch
    let tail = storage.fetch(&rich_topic, 1_248, 10).await.unwrap();
    assert_eq!(tail.records.len(), 2);
    assert_eq!(tail.records[0].offset, 1_248);
    assert_eq!(tail.records[1].offset, 1_249);

    // 4. Consumer group commit / get / reset (Earliest, Latest, Explicit)
    assert_eq!(storage.get_offset("grp1", &topic).await.unwrap(), None);
    storage.commit_offset("grp1", &topic, 15).await.unwrap();
    assert_eq!(storage.get_offset("grp1", &topic).await.unwrap(), Some(15));
    assert_eq!(
        storage
            .reset_offset("grp1", &topic, OffsetTarget::Earliest)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        storage
            .reset_offset("grp1", &topic, OffsetTarget::Explicit(22))
            .await
            .unwrap(),
        22
    );
    assert_eq!(
        storage
            .reset_offset("grp1", &topic, OffsetTarget::Latest)
            .await
            .unwrap(),
        40
    );
    assert_eq!(storage.get_offset("grp1", &topic).await.unwrap(), Some(40));

    let missing_commit = storage
        .commit_offset("grp1", &format!("pgtest_missing_{run_id}"), 1)
        .await
        .unwrap_err();
    assert!(matches!(missing_commit, ServerError::TopicNotFound(_)));

    // 5. Retention cleanup_expired(): advances earliest_offset while keeping next_offset intact
    storage
        .create_topic(&ret_topic, Some(150), false)
        .await
        .expect("create retention topic failed");
    storage
        .publish(
            &ret_topic,
            false,
            &[
                PublishMessage::new("old-0"),
                PublishMessage::new("old-1"),
                PublishMessage::new("old-2"),
            ],
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;

    // Publish 1 fresh message before running cleanup so offsets 0..3 expire while offset 3 survives
    storage
        .publish(&ret_topic, false, &[PublishMessage::new("fresh-3")])
        .await
        .unwrap();

    let deleted_first = storage.cleanup_expired().await.unwrap();
    assert!(
        deleted_first >= 3,
        "expected at least 3 expired records deleted, got {deleted_first}"
    );

    let after_partial = storage.topic_metadata(&ret_topic).await.unwrap();
    assert_eq!(after_partial.earliest_offset, 3);
    assert_eq!(after_partial.next_offset, 4);

    let surviving = storage.fetch(&ret_topic, 0, 10).await.unwrap();
    assert_eq!(surviving.high_watermark, 4);
    assert_eq!(surviving.records.len(), 1);
    assert_eq!(surviving.records[0].offset, 3);
    assert_eq!(surviving.records[0].payload, Bytes::from_static(b"fresh-3"));

    // Expire the remaining message and confirm earliest_offset catches up to next_offset
    tokio::time::sleep(Duration::from_millis(250)).await;
    let deleted_second = storage.cleanup_expired().await.unwrap();
    assert!(
        deleted_second >= 1,
        "expected remaining expired record to be deleted, got {deleted_second}"
    );
    let after_full = storage.topic_metadata(&ret_topic).await.unwrap();
    assert_eq!(after_full.earliest_offset, 4);
    assert_eq!(after_full.next_offset, 4);

    // 6. Cross-node LISTEN/NOTIFY on publish AND delete_topic + cascading cleanup
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_b = PgStreamServer::new(storage.clone(), ServerConfig::default());
    let notifier_b = server_b.notifier();
    // Subscribe before spawning PgListener so we observe the readiness notify_all()
    // emitted immediately after `LISTEN pgstream_events` succeeds.
    let mut rx_b = notifier_b.subscribe(&topic);
    let pg_listener_b = storage.spawn_listener(notifier_b.clone(), shutdown_rx.clone());
    let server_b_task = tokio::spawn(async move {
        let _ = server_b.serve_with_listener(listener_b, shutdown_rx).await;
    });

    tokio::time::timeout(Duration::from_secs(5), rx_b.recv())
        .await
        .expect("timed out waiting for PgListener to register LISTEN")
        .expect("notifier channel closed");
    while rx_b.try_recv().is_ok() {}

    let pub_start = Instant::now();

    // Publish directly via storage (simulating broker node A)
    storage
        .publish(&topic, false, &[PublishMessage::new("cross-node-event")])
        .await
        .unwrap();

    // Broker B's notifier MUST receive the Postgres NOTIFY almost immediately
    tokio::time::timeout(Duration::from_secs(2), rx_b.recv())
        .await
        .expect("timed out waiting for PostgreSQL LISTEN/NOTIFY on publish")
        .expect("notifier channel closed");

    assert!(
        pub_start.elapsed() < Duration::from_secs(1),
        "PostgreSQL LISTEN/NOTIFY publish wakeup took too long: {:?}",
        pub_start.elapsed()
    );

    // Drain any buffered notifications before testing delete_topic's transactional pg_notify
    while rx_b.try_recv().is_ok() {}
    let del_start = Instant::now();
    assert!(storage.delete_topic(&topic).await.unwrap());

    tokio::time::timeout(Duration::from_secs(2), rx_b.recv())
        .await
        .expect("timed out waiting for PostgreSQL LISTEN/NOTIFY on delete_topic")
        .expect("notifier channel closed");

    assert!(
        del_start.elapsed() < Duration::from_secs(1),
        "PostgreSQL LISTEN/NOTIFY delete_topic wakeup took too long: {:?}",
        del_start.elapsed()
    );

    // Deleting again returns false and cascaded messages + consumer offsets are gone
    assert!(!storage.delete_topic(&topic).await.unwrap());
    assert!(matches!(
        storage.topic_metadata(&topic).await,
        Err(ServerError::TopicNotFound(_))
    ));
    assert!(matches!(
        storage.fetch(&topic, 0, 10).await,
        Err(ServerError::TopicNotFound(_))
    ));
    assert!(matches!(
        storage.get_offset("grp1", &topic).await,
        Err(ServerError::TopicNotFound(_))
    ));

    // Verify zero orphaned rows remain in pgstream_messages or pgstream_consumer_offsets
    let remaining_msgs: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pgstream_messages WHERE topic = $1")
            .bind(&topic)
            .fetch_one(storage.pool())
            .await
            .unwrap();
    let remaining_offsets: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pgstream_consumer_offsets WHERE topic = $1")
            .bind(&topic)
            .fetch_one(storage.pool())
            .await
            .unwrap();
    assert_eq!(remaining_msgs, 0);
    assert_eq!(remaining_offsets, 0);

    // Cleanup remaining test topics
    assert!(storage.delete_topic(&race_topic).await.unwrap());
    assert!(storage.delete_topic(&rich_topic).await.unwrap());
    assert!(storage.delete_topic(&ret_topic).await.unwrap());

    let _ = shutdown_tx.send(true);
    let _ = pg_listener_b.await;
    let _ = server_b_task.await;
}
