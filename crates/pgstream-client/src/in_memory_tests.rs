//! Comprehensive in-memory end-to-end tests running over `tokio::io::duplex` + `MemoryStorage`
//! so every `PgStreamClient`, `Consumer`, `Producer`, `PgStreamApp`, `#[listen(...)]`,
//! auto-reconnect, retry/DLQ, concurrency, and graceful-shutdown code path executes
//! deterministically inside sandboxed `cargo test --lib` environments without TCP sockets.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use pgstream_protocol::{
    DEFAULT_MAX_FRAME_SIZE, ProtocolError, Request, Response, ResponseFrame, ServerErrorCode,
    read_request_frame, write_response_frame,
};
use pgstream_server::{MemoryStorage, ServerError, Storage, TopicNotifier};
use serde::{Deserialize, Serialize};
use tokio::io::duplex;
use tokio::sync::{Mutex, Notify, watch};

use crate::ClientConfig;
use crate::connection::{BoxedReader, BoxedWriter, ConnectorFn};
use crate::prelude::*;

struct InMemoryBroker {
    storage: Arc<MemoryStorage>,
    notifier: Arc<TopicNotifier>,
    online: Arc<AtomicBool>,
    connections_accepted: Arc<AtomicUsize>,
    fail_commits_remaining: Arc<AtomicUsize>,
    disconnect_tx: watch::Sender<u64>,
}

impl InMemoryBroker {
    fn new() -> Self {
        let (disconnect_tx, _) = watch::channel(0u64);
        Self {
            storage: Arc::new(MemoryStorage::new()),
            notifier: Arc::new(TopicNotifier::new()),
            online: Arc::new(AtomicBool::new(true)),
            connections_accepted: Arc::new(AtomicUsize::new(0)),
            fail_commits_remaining: Arc::new(AtomicUsize::new(0)),
            disconnect_tx,
        }
    }

    fn take_offline(&self) {
        self.online.store(false, Ordering::SeqCst);
        let next = self.disconnect_tx.borrow().wrapping_add(1);
        let _ = self.disconnect_tx.send(next);
    }

    fn connector(&self) -> ConnectorFn {
        let storage = Arc::clone(&self.storage);
        let notifier = Arc::clone(&self.notifier);
        let online = Arc::clone(&self.online);
        let accepted = Arc::clone(&self.connections_accepted);
        let fail_commits = Arc::clone(&self.fail_commits_remaining);
        let disconnect_tx = self.disconnect_tx.clone();

        Arc::new(move || {
            let storage = Arc::clone(&storage);
            let notifier = Arc::clone(&notifier);
            let online = Arc::clone(&online);
            let accepted = Arc::clone(&accepted);
            let fail_commits = Arc::clone(&fail_commits);
            let mut disconnect_rx = disconnect_tx.subscribe();

            Box::pin(async move {
                if !online.load(Ordering::SeqCst) {
                    return Err(ClientError::Connect(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "in-memory broker offline",
                    )));
                }

                accepted.fetch_add(1, Ordering::SeqCst);
                let (client_io, server_io) = duplex(64 * 1024);
                let (client_r, client_w) = tokio::io::split(client_io);
                let (mut server_r, server_w) = tokio::io::split(server_io);
                let server_w = Arc::new(tokio::sync::Mutex::new(server_w));

                tokio::spawn(async move {
                    loop {
                        let frame = tokio::select! {
                            biased;
                            _ = disconnect_rx.changed() => break,
                            res = read_request_frame(&mut server_r, DEFAULT_MAX_FRAME_SIZE) => match res {
                                Ok(frame) => frame,
                                Err(_) => break,
                            }
                        };

                        let storage = Arc::clone(&storage);
                        let notifier = Arc::clone(&notifier);
                        let fail_commits = Arc::clone(&fail_commits);
                        let server_w = Arc::clone(&server_w);
                        let mut task_disc = disconnect_rx.clone();

                        tokio::spawn(async move {
                            let response = tokio::select! {
                                biased;
                                _ = task_disc.changed() => return,
                                resp = dispatch_request(&storage, &notifier, &fail_commits, frame.request) => resp,
                            };

                            let resp_frame = ResponseFrame {
                                correlation_id: frame.correlation_id,
                                response,
                            };
                            let mut w = server_w.lock().await;
                            let _ =
                                write_response_frame(&mut *w, &resp_frame, DEFAULT_MAX_FRAME_SIZE)
                                    .await;
                        });
                    }
                });

                Ok((
                    Box::new(client_r) as BoxedReader,
                    Box::new(client_w) as BoxedWriter,
                ))
            })
        })
    }

    async fn connect_client(&self, config: ClientConfig) -> PgStreamClient {
        PgStreamClient::connect_with_connector(config, self.connector())
            .await
            .expect("in-memory client connect failed")
    }
}

async fn dispatch_request(
    storage: &MemoryStorage,
    notifier: &TopicNotifier,
    fail_commits: &AtomicUsize,
    request: Request,
) -> Response {
    match request {
        Request::Ping => Response::Pong {
            server_version: "test-in-memory".to_string(),
        },
        Request::CreateTopic {
            name,
            retention_ms,
            if_not_exists,
        } => map_err(
            storage
                .create_topic(&name, retention_ms, if_not_exists)
                .await
                .map(|topic| Response::TopicCreated { topic }),
        ),
        Request::DeleteTopic { name } => {
            let res = storage.delete_topic(&name).await;
            if matches!(res, Ok(true)) {
                notifier.notify(&name);
            }
            map_err(res.map(|deleted| Response::TopicDeleted { deleted }))
        }
        Request::ListTopics => map_err(
            storage
                .list_topics()
                .await
                .map(|topics| Response::TopicList { topics }),
        ),
        Request::TopicMetadata { name } => map_err(
            storage
                .topic_metadata(&name)
                .await
                .map(|topic| Response::TopicMetadata { topic }),
        ),
        Request::Publish {
            topic,
            auto_create_topic,
            messages,
        } => {
            let res = storage.publish(&topic, auto_create_topic, &messages).await;
            if res.is_ok() {
                notifier.notify(&topic);
            }
            map_err(res.map(|r| Response::Published {
                base_offset: r.base_offset,
                count: r.count,
            }))
        }
        Request::Fetch {
            topic,
            offset,
            max_messages,
            wait_timeout_ms,
        } => {
            let deadline = Instant::now() + Duration::from_millis(u64::from(wait_timeout_ms));
            loop {
                let mut rx = notifier.subscribe(&topic);
                match storage.fetch(&topic, offset, max_messages).await {
                    Ok(fetched) if !fetched.records.is_empty() || wait_timeout_ms == 0 => {
                        return Response::Fetched {
                            topic,
                            high_watermark: fetched.high_watermark,
                            records: fetched.records,
                        };
                    }
                    Ok(fetched) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Response::Fetched {
                                topic,
                                high_watermark: fetched.high_watermark,
                                records: Vec::new(),
                            };
                        }
                        if tokio::time::timeout(remaining, rx.recv()).await.is_err() {
                            return Response::Fetched {
                                topic,
                                high_watermark: fetched.high_watermark,
                                records: Vec::new(),
                            };
                        }
                    }
                    Err(err) => return server_err_to_response(err),
                }
            }
        }
        Request::CommitOffset {
            group_id,
            topic,
            next_offset,
        } => {
            if decrement_if_nonzero(fail_commits) {
                return Response::Error {
                    code: ServerErrorCode::Internal,
                    message: "simulated transient commit failure".to_string(),
                };
            }
            map_err(
                storage
                    .commit_offset(&group_id, &topic, next_offset)
                    .await
                    .map(|next_offset| Response::OffsetCommitted {
                        group_id,
                        topic,
                        next_offset,
                    }),
            )
        }
        Request::GetOffset { group_id, topic } => map_err(
            storage
                .get_offset(&group_id, &topic)
                .await
                .map(|next_offset| Response::OffsetFetched {
                    group_id,
                    topic,
                    next_offset,
                }),
        ),
        Request::ResetOffset {
            group_id,
            topic,
            target,
        } => map_err(
            storage
                .reset_offset(&group_id, &topic, target)
                .await
                .map(|next_offset| Response::OffsetCommitted {
                    group_id,
                    topic,
                    next_offset,
                }),
        ),
    }
}

fn decrement_if_nonzero(counter: &AtomicUsize) -> bool {
    let mut cur = counter.load(Ordering::SeqCst);
    while cur > 0 {
        match counter.compare_exchange_weak(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(next) => cur = next,
        }
    }
    false
}

fn map_err(res: Result<Response, ServerError>) -> Response {
    match res {
        Ok(resp) => resp,
        Err(err) => server_err_to_response(err),
    }
}

fn server_err_to_response(err: ServerError) -> Response {
    let code = match &err {
        ServerError::InvalidRequest(_) => ServerErrorCode::InvalidRequest,
        ServerError::TopicNotFound(_) => ServerErrorCode::TopicNotFound,
        ServerError::TopicAlreadyExists(_) => ServerErrorCode::TopicAlreadyExists,
        _ => ServerErrorCode::Internal,
    };
    Response::Error {
        code,
        message: err.to_string(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestOrder {
    order_id: u64,
    item: String,
}

type OrderLogEntry = (TestOrder, Option<String>, u64);

#[derive(Clone, Default)]
struct OrderLog {
    entries: Arc<Mutex<Vec<OrderLogEntry>>>,
}

#[derive(Clone, Default)]
struct TextLog {
    lines: Arc<Mutex<Vec<String>>>,
}

#[derive(Clone, Default)]
struct AttemptLog {
    attempts: Arc<Mutex<Vec<(u64, u32)>>>,
}

#[listen("orders", group = "billing", wait_timeout_ms = 100)]
async fn handle_order_in_mem(
    Json(order): Json<TestOrder>,
    State(log): State<OrderLog>,
    ctx: MessageContext,
    producer: Producer,
) -> ListenerResult {
    let key = ctx.key_str().transpose()?.map(str::to_string);
    log.entries
        .lock()
        .await
        .push((order.clone(), key, ctx.offset));
    producer
        .send_text("audit-log", format!("order:{}", order.order_id))
        .await?;
    Ok(())
}

#[listen("audit-log", wait_timeout_ms = 100)]
async fn handle_audit_in_mem(Text(line): Text, State(log): State<TextLog>) {
    log.lines.lock().await.push(line);
}

#[listen("ticks", wait_timeout_ms = 100)]
async fn handle_tick_in_mem() {}

#[tokio::test]
async fn in_memory_listen_macro_chaining_extractors_and_auto_create() {
    let broker = InMemoryBroker::new();
    let client = broker.connect_client(ClientConfig::new("in-memory")).await;

    let order_log = OrderLog::default();
    let text_log = TextLog::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Start listeners BEFORE any producer publishes — topics must auto-create cleanly!
    let app = PgStreamApp::from_client(client.clone())
        .with_state(order_log.clone())
        .with_state(text_log.clone())
        .listener(handle_order_in_mem)
        .listener(handle_audit_in_mem)
        .listener(handle_tick_in_mem);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    let deadline = Instant::now() + Duration::from_secs(3);
    while client.topic_metadata("orders").await.is_err()
        || client.topic_metadata("audit-log").await.is_err()
        || client.topic_metadata("ticks").await.is_err()
    {
        assert!(
            Instant::now() < deadline,
            "listeners did not auto-create topics"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    client
        .send_json_with_key(
            "orders",
            "k1",
            &TestOrder {
                order_id: 10,
                item: "book".to_string(),
            },
        )
        .await
        .unwrap();
    client
        .send_json_with_key(
            "orders",
            "k2",
            &TestOrder {
                order_id: 20,
                item: "pen".to_string(),
            },
        )
        .await
        .unwrap();
    client.send_raw("ticks", b"t".as_slice()).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if text_log.lines.lock().await.len() == 2
            && client
                .get_offset("handle_tick_in_mem", "ticks")
                .await
                .unwrap()
                == Some(1)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for chained listeners"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    let orders = order_log.entries.lock().await;
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].0.order_id, 10);
    assert_eq!(orders[0].1.as_deref(), Some("k1"));
    assert_eq!(orders[1].0.order_id, 20);
    assert_eq!(orders[1].1.as_deref(), Some("k2"));
    assert_eq!(*text_log.lines.lock().await, vec!["order:10", "order:20"]);
    assert_eq!(
        client.get_offset("billing", "orders").await.unwrap(),
        Some(2)
    );
    assert_eq!(
        client
            .get_offset("handle_audit_in_mem", "audit-log")
            .await
            .unwrap(),
        Some(2)
    );
}

#[listen(
    "payments",
    group = "payments-group",
    dlq = "payments.dlq",
    max_retries = 2,
    retry_backoff_ms = 15,
    wait_timeout_ms = 100
)]
async fn handle_payment_in_mem(
    Json(order): Json<TestOrder>,
    State(log): State<AttemptLog>,
    ctx: MessageContext,
) -> Result<(), String> {
    log.attempts
        .lock()
        .await
        .push((order.order_id, ctx.attempt));
    match order.order_id {
        1 if ctx.attempt < 2 => Err("temporary timeout".to_string()),
        2 => Err("permanent decline".to_string()),
        _ => Ok(()),
    }
}

#[tokio::test]
async fn in_memory_retries_dlq_headers_and_deserialization_routing() {
    let broker = InMemoryBroker::new();
    // Disable client auto_create_topics to prove DLQ auto-creation works unconditionally!
    let app_client = broker
        .connect_client(ClientConfig::new("in-memory").with_auto_create_topics(false))
        .await;
    let admin = broker.connect_client(ClientConfig::new("in-memory")).await;

    let attempt_log = AttemptLog::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(app_client)
        .with_state(attempt_log.clone())
        .listener(handle_payment_in_mem);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    let deadline = Instant::now() + Duration::from_secs(3);
    while admin.topic_metadata("payments").await.is_err() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    admin
        .send_json_with_key(
            "payments",
            "p1",
            &TestOrder {
                order_id: 1,
                item: "retry-ok".to_string(),
            },
        )
        .await
        .unwrap();
    admin
        .publish(
            "payments",
            PublishMessage::new(
                serde_json::to_vec(&TestOrder {
                    order_id: 2,
                    item: "perm-fail".to_string(),
                })
                .unwrap(),
            )
            .with_key("p2")
            .with_header("trace-id", "t-123"),
        )
        .await
        .unwrap();
    admin
        .publish(
            "payments",
            PublishMessage::new("not-json").with_key("p-bad"),
        )
        .await
        .unwrap();
    admin
        .send_json(
            "payments",
            &TestOrder {
                order_id: 3,
                item: "ok".to_string(),
            },
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if admin
            .get_offset("payments-group", "payments")
            .await
            .unwrap()
            == Some(4)
        {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    assert_eq!(
        *attempt_log.attempts.lock().await,
        vec![(1, 0), (1, 1), (1, 2), (2, 0), (2, 1), (2, 2), (3, 0)]
    );

    let dlq = admin
        .fetch("payments.dlq", 0, 10, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(dlq.records.len(), 2);
    assert_eq!(dlq.records[0].key.as_deref(), Some(b"p2".as_slice()));
    assert_eq!(
        dlq.records[0].headers.get("trace-id").map(String::as_str),
        Some("t-123")
    );
    assert_eq!(
        dlq.records[0]
            .headers
            .get("x-pgstream-source-topic")
            .map(String::as_str),
        Some("payments")
    );
    assert_eq!(
        dlq.records[0]
            .headers
            .get("x-pgstream-source-group")
            .map(String::as_str),
        Some("payments-group")
    );
    assert_eq!(
        dlq.records[0]
            .headers
            .get("x-pgstream-source-offset")
            .map(String::as_str),
        Some("1")
    );
    assert!(
        dlq.records[0]
            .headers
            .get("x-pgstream-error")
            .unwrap()
            .contains("permanent decline")
    );

    assert_eq!(dlq.records[1].payload.as_ref(), b"not-json");
    assert_eq!(
        dlq.records[1]
            .headers
            .get("x-pgstream-source-offset")
            .map(String::as_str),
        Some("2")
    );
}

#[derive(Clone)]
struct SlowSync {
    started: Arc<Notify>,
    finished: Arc<AtomicUsize>,
}

#[listen("slow", group = "slow-grp", wait_timeout_ms = 100)]
async fn handle_slow_in_mem(_rec: Record, State(sync): State<SlowSync>) {
    sync.started.notify_one();
    tokio::time::sleep(Duration::from_millis(120)).await;
    sync.finished.fetch_add(1, Ordering::SeqCst);
}

#[tokio::test]
async fn in_memory_graceful_shutdown_drains_in_flight_and_commits() {
    let broker = InMemoryBroker::new();
    let client = broker.connect_client(ClientConfig::new("in-memory")).await;

    let sync = SlowSync {
        started: Arc::new(Notify::new()),
        finished: Arc::new(AtomicUsize::new(0)),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(sync.clone())
        .listener(handle_slow_in_mem);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client.send_text("slow", "first").await.unwrap();
    client.send_text("slow", "second").await.unwrap();

    tokio::time::timeout(Duration::from_secs(3), sync.started.notified())
        .await
        .expect("handler did not start");
    let _ = shutdown_tx.send(true);

    app_handle.await.unwrap().unwrap();

    assert_eq!(sync.finished.load(Ordering::SeqCst), 1);
    assert_eq!(
        client.get_offset("slow-grp", "slow").await.unwrap(),
        Some(1)
    );
}

#[derive(Clone, Default)]
struct ParallelLog {
    offsets: Arc<Mutex<Vec<u64>>>,
}

#[listen(
    "parallel",
    group = "par-grp",
    concurrency = 4,
    max_batch_size = 10,
    wait_timeout_ms = 100
)]
async fn handle_parallel_in_mem(ctx: MessageContext, State(log): State<ParallelLog>) {
    if ctx.offset == 0 {
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    log.offsets.lock().await.push(ctx.offset);
}

#[tokio::test]
async fn in_memory_concurrent_listener_contiguous_commits() {
    let broker = InMemoryBroker::new();
    let client = broker.connect_client(ClientConfig::new("in-memory")).await;

    let log = ParallelLog::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(log.clone())
        .listener(handle_parallel_in_mem);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client
        .publish_batch(
            "parallel",
            vec![
                PublishMessage::new("0"),
                PublishMessage::new("1"),
                PublishMessage::new("2"),
            ],
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if client.get_offset("par-grp", "parallel").await.unwrap() == Some(3) {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    let mut offsets = log.offsets.lock().await.clone();
    offsets.sort_unstable();
    assert_eq!(offsets, vec![0, 1, 2]);
}

#[listen("reconn", group = "reconn-grp", wait_timeout_ms = 100)]
async fn handle_reconnect_in_mem(Text(msg): Text, State(log): State<TextLog>) {
    log.lines.lock().await.push(msg);
}

#[tokio::test]
async fn in_memory_auto_reconnect_with_exponential_backoff_and_listener_recovery() {
    let broker = InMemoryBroker::new();
    let client = broker
        .connect_client(
            ClientConfig::new("in-memory")
                .with_auto_reconnect(true)
                .with_reconnect_initial_backoff(Duration::from_millis(20))
                .with_reconnect_max_backoff(Duration::from_millis(60))
                .with_max_reconnect_attempts(Some(15)),
        )
        .await;

    let log = TextLog::default();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(log.clone())
        .listener(handle_reconnect_in_mem);

    let app_handle = tokio::spawn(async move { app.run(shutdown_rx).await });

    client.send_text("reconn", "before").await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while log.lines.lock().await.is_empty() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Take broker offline, wait briefly so reconnect actually backs off, then bring online!
    broker.take_offline();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(!client.is_connected());

    let bring_back_online = Arc::clone(&broker.online);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(70)).await;
        bring_back_online.store(true, Ordering::SeqCst);
    });

    // Transparently reconnects with backoff while broker comes back up!
    assert_eq!(client.ping().await.unwrap(), "test-in-memory");
    assert!(broker.connections_accepted.load(Ordering::SeqCst) >= 2);

    client.send_text("reconn", "after").await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while log.lines.lock().await.len() < 2 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let _ = shutdown_tx.send(true);
    app_handle.await.unwrap().unwrap();

    assert_eq!(*log.lines.lock().await, vec!["before", "after"]);
}

#[derive(Clone, Default)]
struct FailCounter {
    calls: Arc<AtomicUsize>,
}

#[listen(
    "hold-offset",
    group = "hold-grp",
    max_retries = 1,
    retry_backoff_ms = 15,
    wait_timeout_ms = 100
)]
async fn handle_fail_no_dlq(
    _raw: RawBytes,
    State(counter): State<FailCounter>,
) -> Result<(), &'static str> {
    counter.calls.fetch_add(1, Ordering::SeqCst);
    Err("db down")
}

#[tokio::test]
async fn in_memory_consumer_auto_create_and_no_dlq_holds_offset() {
    let broker = InMemoryBroker::new();
    let client = broker.connect_client(ClientConfig::new("in-memory")).await;

    // Consumer auto-creates missing topic with retention
    let consumer = client
        .consumer(
            ConsumerConfig::new("g1", "auto-topic")
                .with_topic_retention(Some(Duration::from_secs(600))),
        )
        .await
        .unwrap();
    assert_eq!(consumer.current_offset(), 0);
    assert_eq!(
        client
            .topic_metadata("auto-topic")
            .await
            .unwrap()
            .retention_ms,
        Some(600_000)
    );

    // Explicit auto_create_topic = false returns TopicNotFound
    let err = client
        .consumer(ConsumerConfig::new("g2", "never-created").with_auto_create_topic(false))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ServerErrorCode::TopicNotFound,
            ..
        }
    ));

    // Permanent failure with no DLQ must NEVER commit offset!
    let counter = FailCounter::default();
    let (tx, rx) = watch::channel(false);
    let app = PgStreamApp::from_client(client.clone())
        .with_state(counter.clone())
        .listener(handle_fail_no_dlq);
    let app_handle = tokio::spawn(async move { app.run(rx).await });

    client
        .send_raw("hold-offset", b"poison".as_slice())
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while counter.calls.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let _ = tx.send(true);
    app_handle.await.unwrap().unwrap();
    assert_eq!(
        client.get_offset("hold-grp", "hold-offset").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn in_memory_dropping_client_aborts_background_tasks_cleanly() {
    let closed_notify = Arc::new(Notify::new());
    let notify_clone = Arc::clone(&closed_notify);

    let connector: ConnectorFn = Arc::new(move || {
        let notify = Arc::clone(&notify_clone);
        Box::pin(async move {
            let (client_io, mut server_io) = duplex(8 * 1024);
            let (client_r, client_w) = tokio::io::split(client_io);

            // Server side waits until the client closes both halves (which happens ONLY when
            // both client reader & writer background tasks are aborted on PgStreamClient drop!).
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                let mut buf = [0u8; 16];
                let _ = server_io.read(&mut buf).await;
                notify.notify_one();
            });

            Ok((
                Box::new(client_r) as BoxedReader,
                Box::new(client_w) as BoxedWriter,
            ))
        })
    });

    let client = PgStreamClient::connect_with_connector(ClientConfig::new("in-memory"), connector)
        .await
        .unwrap();
    drop(client);

    tokio::time::timeout(Duration::from_secs(2), closed_notify.notified())
        .await
        .expect("background reader/writer tasks leaked after PgStreamClient drop");
}

#[tokio::test]
async fn in_memory_correlation_id_zero_error_fails_pending_cleanly() {
    let connector: ConnectorFn = Arc::new(|| {
        Box::pin(async {
            let (client_io, server_io) = duplex(8 * 1024);
            let (client_r, client_w) = tokio::io::split(client_io);
            let (mut server_r, mut server_w) = tokio::io::split(server_io);

            tokio::spawn(async move {
                let _ = read_request_frame(&mut server_r, DEFAULT_MAX_FRAME_SIZE).await;
                let frame = ResponseFrame {
                    correlation_id: 0,
                    response: Response::Error {
                        code: ServerErrorCode::ProtocolError,
                        message: "corrupt wire frame".to_string(),
                    },
                };
                let _ = write_response_frame(&mut server_w, &frame, DEFAULT_MAX_FRAME_SIZE).await;
            });

            Ok((
                Box::new(client_r) as BoxedReader,
                Box::new(client_w) as BoxedWriter,
            ))
        })
    });

    let client = PgStreamClient::connect_with_connector(
        ClientConfig::new("in-memory").with_auto_reconnect(false),
        connector,
    )
    .await
    .unwrap();

    let err = client.ping().await.unwrap_err();
    assert!(matches!(
        err,
        ClientError::Server {
            code: ServerErrorCode::ProtocolError,
            ref message,
        } if message.contains("corrupt wire frame")
    ));
}

#[derive(Clone)]
struct MissingDep;

#[listen("missing-dep-topic", wait_timeout_ms = 100)]
async fn needs_dep_in_mem(_dep: State<MissingDep>) {}

#[tokio::test]
async fn in_memory_missing_state_fails_fast() {
    let broker = InMemoryBroker::new();
    let client = broker.connect_client(ClientConfig::new("in-memory")).await;

    let (_tx, rx) = watch::channel(false);
    let app = PgStreamApp::from_client(client.clone()).listener(needs_dep_in_mem);
    let handle = tokio::spawn(async move { app.run(rx).await });

    client.send_text("missing-dep-topic", "go").await.unwrap();

    let err = tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("did not fail fast")
        .unwrap()
        .unwrap_err();

    assert!(
        matches!(err, ClientError::InvalidArgument(ref msg) if msg.contains("MissingDep")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn in_memory_oversized_frame_keeps_shared_connection_alive() {
    let broker = InMemoryBroker::new();
    let client = broker
        .connect_client(
            ClientConfig::new("in-memory")
                .with_max_frame_size(128)
                .with_auto_reconnect(false),
        )
        .await;

    assert_eq!(client.ping().await.unwrap(), "test-in-memory");
    assert_eq!(broker.connections_accepted.load(Ordering::SeqCst), 1);

    // Oversized publish fails locally with FrameTooLarge without tearing down the socket!
    let err = client
        .send_raw("oversized", vec![b'x'; 512])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ClientError::Protocol(ProtocolError::FrameTooLarge { .. })
    ));

    // Shared connection MUST still be healthy with zero reconnects!
    assert!(client.is_connected());
    assert_eq!(broker.connections_accepted.load(Ordering::SeqCst), 1);
    assert_eq!(client.ping().await.unwrap(), "test-in-memory");
    client.send_text("healthy", "ok").await.unwrap();
}

#[listen(
    "commit-retry-seq",
    group = "commit-seq-grp",
    retry_backoff_ms = 20,
    wait_timeout_ms = 100
)]
async fn handle_commit_retry_seq(_text: Text, State(counter): State<FailCounter>) {
    counter.calls.fetch_add(1, Ordering::SeqCst);
}

#[tokio::test]
async fn in_memory_transient_commit_failure_recovers_without_crashing_sequential() {
    let broker = InMemoryBroker::new();
    // Fail 4 commits -> exceeds commit_with_retry's 3 attempts so outer listener loop must recover!
    broker.fail_commits_remaining.store(4, Ordering::SeqCst);

    let client = broker.connect_client(ClientConfig::new("in-memory")).await;
    let counter = FailCounter::default();
    let (tx, rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(counter.clone())
        .listener(handle_commit_retry_seq);
    let handle = tokio::spawn(async move { app.run(rx).await });

    client.send_text("commit-retry-seq", "msg").await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if client
            .get_offset("commit-seq-grp", "commit-retry-seq")
            .await
            .unwrap()
            == Some(1)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "listener did not recover from transient commit error"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = tx.send(true);
    handle.await.unwrap().unwrap();
    assert!(counter.calls.load(Ordering::SeqCst) >= 2);
}

#[derive(Clone, Default)]
struct ConcurrentDrainState {
    completed_second: Arc<AtomicUsize>,
}

#[listen(
    "commit-retry-par",
    group = "commit-par-grp",
    concurrency = 2,
    max_batch_size = 10,
    retry_backoff_ms = 20,
    wait_timeout_ms = 100
)]
async fn handle_commit_retry_par(ctx: MessageContext, State(state): State<ConcurrentDrainState>) {
    // Make offset 1 finish slightly AFTER offset 0's commit fails, proving in-flight task
    // is drained to completion instead of aborted!
    if ctx.offset == 1 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        state.completed_second.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn in_memory_transient_commit_failure_drains_concurrent_tasks_and_recovers() {
    let broker = InMemoryBroker::new();
    // Fail 4 commits -> offset 0's commit_with_retry (3 attempts) fails while offset 1 is still sleeping!
    broker.fail_commits_remaining.store(4, Ordering::SeqCst);

    let client = broker.connect_client(ClientConfig::new("in-memory")).await;
    let state = ConcurrentDrainState::default();
    let (tx, rx) = watch::channel(false);

    let app = PgStreamApp::from_client(client.clone())
        .with_state(state.clone())
        .listener(handle_commit_retry_par);
    let handle = tokio::spawn(async move { app.run(rx).await });

    client
        .publish_batch(
            "commit-retry-par",
            vec![PublishMessage::new("0"), PublishMessage::new("1")],
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if client
            .get_offset("commit-par-grp", "commit-retry-par")
            .await
            .unwrap()
            == Some(2)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "concurrent listener did not recover from transient commit error"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = tx.send(true);
    handle.await.unwrap().unwrap();
    // Offset 1 completed during the first batch (drained, not aborted) AND again on retry!
    assert!(state.completed_second.load(Ordering::SeqCst) >= 2);
}
