//! Kafka-inspired TCP message broker backed by PostgreSQL.
//!
//! `pgstream-server` can be run as a standalone broker binary (`pgstream-server`)
//! or embedded directly inside any Rust application or test suite via
//! [`PgStreamServer`].
//!
//! # Architecture
//!
//! - **Per-topic monotonic offsets (`FOR UPDATE`)**: Each publish transaction locks
//!   only the target row in `pgstream_topics` (`SELECT next_offset ... FOR UPDATE`),
//!   producing strictly monotonic, gap-free, commit-ordered offsets per topic while
//!   allowing publishes to different topics to proceed concurrently.
//! - **Batched `UNNEST` writes**: Multi-message publishes are inserted in bounded
//!   chunks via PostgreSQL `UNNEST` arrays inside a single transaction.
//! - **Real-time long-polling (`LISTEN`/`NOTIFY`)**: Publishers issue transactional
//!   `pg_notify` on [`PG_NOTIFY_CHANNEL`] (`pgstream_events`). Each broker node runs
//!   a reconnecting `PgListener` (with capped exponential backoff) that fans out
//!   wakeups through its local [`TopicNotifier`]. Deleted topics also notify waiters
//!   so long-polling fetches fail immediately with `TopicNotFound`.
//! - **Horizontal scaling**: Broker nodes are stateless; multiple `pgstream-server`
//!   instances can share one PostgreSQL database behind any TCP load balancer.
//! - **Retention & graceful shutdown**: A background retention task periodically
//!   deletes expired messages per topic `retention_ms` and prunes idle notifier
//!   channels. On shutdown, the accept loop closes and active connections drain
//!   in-flight requests before flushing and closing sockets.
//!
//! # Embedding with PostgreSQL
//!
//! ```rust,no_run
//! use std::time::Duration;
//! use pgstream_server::{PgStreamServer, PostgresStorage, ServerConfig};
//! use tokio::sync::watch;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let storage = PostgresStorage::connect(
//!     "postgres://pgstream:pgstream@localhost:5432/pgstream",
//!     20,
//! )
//! .await?;
//!
//! let config = ServerConfig {
//!     listen_addr: "0.0.0.0:9092".to_string(),
//!     retention_interval: Duration::from_secs(30),
//!     ..ServerConfig::default()
//! };
//!
//! let (shutdown_tx, shutdown_rx) = watch::channel(false);
//! tokio::spawn(async move {
//!     let _ = tokio::signal::ctrl_c().await;
//!     let _ = shutdown_tx.send(true);
//! });
//!
//! // Runs embedded migrations, starts LISTEN/NOTIFY, and serves TCP traffic.
//! PgStreamServer::serve_postgres(storage, config, true, shutdown_rx).await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Embedding with `MemoryStorage` for Tests
//!
//! [`MemoryStorage`] implements the exact same [`Storage`] contract (offsets,
//! consumer groups, and retention semantics) in memory without needing PostgreSQL:
//!
//! ```rust,no_run
//! use pgstream_server::{MemoryStorage, PgStreamServer, ServerConfig};
//!
//! # async fn test_server() -> Result<(), Box<dyn std::error::Error>> {
//! let config = ServerConfig {
//!     listen_addr: "127.0.0.1:0".to_string(),
//!     ..ServerConfig::default()
//! };
//! let server = PgStreamServer::new(MemoryStorage::new(), config).spawn().await?;
//! let addr = server.addr();
//! println!("embedded broker listening on {addr}");
//!
//! // Connect a client to `addr`, run assertions, then shut down cleanly:
//! server.shutdown().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Standalone CLI Usage
//!
//! ```text
//! pgstream-server \
//!   --database-url postgres://pgstream:pgstream@localhost:5432/pgstream \
//!   --listen 0.0.0.0:9092 \
//!   --db-max-connections 20 \
//!   --auto-migrate true \
//!   --max-wait-timeout-ms 30000 \
//!   --retention-interval-secs 30
//! ```
//!
//! All flags can also be supplied via environment variables: `DATABASE_URL`,
//! `PGSTREAM_LISTEN`, `PGSTREAM_DB_MAX_CONNECTIONS`, `PGSTREAM_AUTO_MIGRATE`,
//! `PGSTREAM_MAX_WAIT_MS`, and `PGSTREAM_RETENTION_INTERVAL_SECS`.

pub mod error;
pub mod handler;
pub mod notify;
pub mod retention;
pub mod storage;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use pgstream_protocol::DEFAULT_MAX_FRAME_SIZE;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{error, info};

pub use error::ServerError;
pub use notify::TopicNotifier;
pub use storage::memory::MemoryStorage;
pub use storage::postgres::{PG_NOTIFY_CHANNEL, PostgresStorage};
pub use storage::{FetchResult, PublishResult, Storage};

/// Configuration for [`PgStreamServer`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// TCP socket address to bind (e.g. `"0.0.0.0:9092"`).
    pub listen_addr: String,
    /// Maximum wire frame body size in bytes (default: 16 MiB).
    pub max_frame_size: usize,
    /// Maximum concurrent in-flight requests per TCP connection (default: 64).
    pub max_in_flight_per_conn: usize,
    /// Upper bound for `Fetch.max_messages` (default: 1000).
    pub max_fetch_records: u32,
    /// Upper bound for `Fetch.wait_timeout_ms` (default: 30_000 ms).
    pub max_wait_timeout_ms: u32,
    /// Interval between background retention cleanup runs (default: 30s).
    pub retention_interval: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:9092".to_string(),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            max_in_flight_per_conn: 64,
            max_fetch_records: 1000,
            max_wait_timeout_ms: 30_000,
            retention_interval: Duration::from_secs(30),
        }
    }
}

/// Handle to a running [`PgStreamServer`] instance spawned in the background.
pub struct RunningServer {
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<Result<(), ServerError>>,
}

impl RunningServer {
    /// Returns the actual bound TCP socket address (useful when binding to port `0`).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Signals graceful shutdown and waits for the server task to finish.
    pub async fn shutdown(self) -> Result<(), ServerError> {
        let _ = self.shutdown_tx.send(true);
        self.join_handle
            .await
            .map_err(|e| ServerError::Internal(format!("server task join error: {e}")))?
    }
}

/// Embeddable `pgstream` TCP broker server.
pub struct PgStreamServer<S: Storage> {
    storage: Arc<S>,
    notifier: Arc<TopicNotifier>,
    config: Arc<ServerConfig>,
}

impl<S: Storage> PgStreamServer<S> {
    /// Creates a new server wrapping any [`Storage`] implementation.
    pub fn new(storage: S, config: ServerConfig) -> Self {
        Self {
            storage: Arc::new(storage),
            notifier: Arc::new(TopicNotifier::new()),
            config: Arc::new(config),
        }
    }

    /// Returns a shared reference to the server's [`TopicNotifier`].
    pub fn notifier(&self) -> Arc<TopicNotifier> {
        Arc::clone(&self.notifier)
    }

    /// Returns a shared reference to the underlying storage.
    pub fn storage(&self) -> Arc<S> {
        Arc::clone(&self.storage)
    }

    /// Binds a [`TcpListener`] and spawns the accept loop in a background task.
    pub async fn spawn(self) -> Result<RunningServer, ServerError> {
        let listener = TcpListener::bind(&self.config.listen_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let join_handle =
            tokio::spawn(async move { self.serve_with_listener(listener, shutdown_rx).await });

        Ok(RunningServer {
            addr,
            shutdown_tx,
            join_handle,
        })
    }

    /// Serves incoming TCP connections on `listener` until `shutdown` transitions to `true`.
    pub async fn serve_with_listener(
        self,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), ServerError> {
        let local_addr = listener.local_addr()?;
        info!(%local_addr, "pgstream server listening");

        let retention_handle = retention::spawn_retention_task(
            Arc::clone(&self.storage),
            Arc::clone(&self.notifier),
            self.config.retention_interval,
            shutdown.clone(),
        );

        let mut conn_tasks = JoinSet::new();

        loop {
            while conn_tasks.try_join_next().is_some() {}

            if *shutdown.borrow() {
                info!("pgstream server received shutdown signal");
                break;
            }

            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        info!("pgstream server received shutdown signal");
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer)) => {
                            let storage = Arc::clone(&self.storage);
                            let notifier = Arc::clone(&self.notifier);
                            let config = Arc::clone(&self.config);
                            let conn_shutdown = shutdown.clone();
                            conn_tasks.spawn(async move {
                                handler::handle_connection(
                                    stream,
                                    peer,
                                    storage,
                                    notifier,
                                    config,
                                    conn_shutdown,
                                )
                                .await;
                            });
                        }
                        Err(err) => {
                            error!(error = %err, "failed to accept TCP connection");
                            tokio::select! {
                                _ = shutdown.changed() => {
                                    if *shutdown.borrow() {
                                        break;
                                    }
                                }
                                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                            }
                        }
                    }
                }
            }
        }

        // Stop accepting new connections while draining active ones cleanly.
        drop(listener);
        while conn_tasks.join_next().await.is_some() {}
        let _ = retention_handle.await;
        Ok(())
    }
}

impl PgStreamServer<PostgresStorage> {
    /// Connects to PostgreSQL, optionally runs migrations, starts the `LISTEN/NOTIFY`
    /// background listener, and serves TCP traffic until `shutdown` becomes `true`.
    pub async fn serve_postgres(
        storage: PostgresStorage,
        config: ServerConfig,
        run_migrations: bool,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), ServerError> {
        if run_migrations {
            info!("running PostgreSQL migrations");
            storage.migrate().await?;
        }

        let listener = TcpListener::bind(&config.listen_addr).await?;
        let server = Self::new(storage, config);
        let pg_listener_handle = server
            .storage
            .spawn_listener(server.notifier(), shutdown.clone());

        let result = server.serve_with_listener(listener, shutdown).await;
        let _ = pg_listener_handle.await;
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use pgstream_protocol::{
        DEFAULT_MAX_FRAME_SIZE, MAX_RETENTION_MS, OffsetTarget, PublishMessage, Request,
        RequestFrame, Response, ServerErrorCode, TopicInfo, read_response_frame,
        write_request_frame,
    };
    use tokio::io::{AsyncWriteExt, duplex};
    use tokio::sync::{Notify, watch};

    use super::*;
    use crate::storage::postgres::{
        PG_LISTENER_INITIAL_BACKOFF, PG_LISTENER_MAX_BACKOFF, next_backoff,
    };

    #[tokio::test]
    async fn memory_storage_concurrent_publishes_are_gap_free() {
        let storage = Arc::new(MemoryStorage::new());
        let mut handles = Vec::new();
        for worker in 0..16u32 {
            let st = Arc::clone(&storage);
            handles.push(tokio::spawn(async move {
                let batch: Vec<PublishMessage> = (0..10)
                    .map(|i| PublishMessage::new(format!("w{worker}-m{i}")))
                    .collect();
                st.publish("orders", true, &batch).await.unwrap()
            }));
        }

        let mut base_offsets = Vec::new();
        for h in handles {
            let res = h.await.unwrap();
            assert_eq!(res.count, 10);
            base_offsets.push(res.base_offset);
        }
        base_offsets.sort_unstable();
        let expected_bases: Vec<u64> = (0..16).map(|i| i * 10).collect();
        assert_eq!(base_offsets, expected_bases);

        let all = storage.fetch("orders", 0, 200).await.unwrap();
        assert_eq!(all.high_watermark, 160);
        assert_eq!(all.records.len(), 160);
        for (i, rec) in all.records.iter().enumerate() {
            assert_eq!(rec.offset, i as u64);
        }

        // Binary-search seek from middle offset
        let slice = storage.fetch("orders", 85, 10).await.unwrap();
        assert_eq!(slice.records.len(), 10);
        assert_eq!(slice.records.first().unwrap().offset, 85);
        assert_eq!(slice.records.last().unwrap().offset, 94);

        // Fetch past high watermark returns empty records
        let tail = storage.fetch("orders", 160, 10).await.unwrap();
        assert!(tail.records.is_empty());
        assert_eq!(tail.high_watermark, 160);
    }

    #[tokio::test]
    async fn retention_boundaries_and_expiration() {
        let storage = MemoryStorage::new();

        // Invalid bounds rejected
        for bad in [0, -1, i64::MIN, MAX_RETENTION_MS + 1, i64::MAX] {
            let err = storage
                .create_topic("bad_ret", Some(bad), false)
                .await
                .unwrap_err();
            assert_eq!(err.wire_code(), ServerErrorCode::InvalidRequest);
        }

        // Max allowed retention succeeds and cleanup does not overflow or delete fresh records
        let info = storage
            .create_topic("max_ret", Some(MAX_RETENTION_MS), false)
            .await
            .unwrap();
        assert_eq!(info.retention_ms, Some(MAX_RETENTION_MS));
        storage
            .publish("max_ret", false, &[PublishMessage::new("keep")])
            .await
            .unwrap();
        assert_eq!(storage.cleanup_expired().await.unwrap(), 0);
        assert_eq!(
            storage.fetch("max_ret", 0, 10).await.unwrap().records.len(),
            1
        );

        // Short retention expires cleanly and advances earliest_offset
        storage
            .create_topic("short_ret", Some(20), false)
            .await
            .unwrap();
        storage
            .publish(
                "short_ret",
                false,
                &[PublishMessage::new("a"), PublishMessage::new("b")],
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(storage.cleanup_expired().await.unwrap(), 2);

        let meta = storage.topic_metadata("short_ret").await.unwrap();
        assert_eq!(meta.earliest_offset, 2);
        assert_eq!(meta.next_offset, 2);
    }

    #[tokio::test]
    async fn storage_error_codes_and_offset_bounds() {
        let storage = MemoryStorage::new();

        assert_eq!(
            storage
                .topic_metadata("missing")
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::TopicNotFound
        );
        assert_eq!(
            storage
                .publish("missing", false, &[PublishMessage::new("x")])
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::TopicNotFound
        );
        assert_eq!(
            storage
                .publish("t1", true, &[])
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::InvalidRequest
        );

        storage.create_topic("t1", None, false).await.unwrap();
        assert_eq!(
            storage
                .create_topic("t1", None, false)
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::TopicAlreadyExists
        );
        let existing = storage.create_topic("t1", Some(100), true).await.unwrap();
        assert_eq!(existing.retention_ms, None);

        let over_i64_max = (i64::MAX as u64) + 1;
        assert_eq!(
            storage
                .fetch("t1", over_i64_max, 1)
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::InvalidRequest
        );
        assert_eq!(
            storage
                .commit_offset("g1", "t1", over_i64_max)
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::InvalidRequest
        );
        assert_eq!(
            storage
                .reset_offset("g1", "t1", OffsetTarget::Explicit(over_i64_max))
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::InvalidRequest
        );

        storage.commit_offset("g1", "t1", 5).await.unwrap();
        assert_eq!(storage.get_offset("g1", "t1").await.unwrap(), Some(5));
        assert!(storage.delete_topic("t1").await.unwrap());
        assert!(!storage.delete_topic("t1").await.unwrap());
        assert_eq!(
            storage
                .get_offset("g1", "t1")
                .await
                .unwrap_err()
                .wire_code(),
            ServerErrorCode::TopicNotFound
        );

        // PostgresStorage::connect rejects 0 pool connections cleanly without panicking.
        let pg_err = PostgresStorage::connect("postgres://localhost/pgstream", 0)
            .await
            .unwrap_err();
        assert_eq!(pg_err.wire_code(), ServerErrorCode::InvalidRequest);
    }

    #[tokio::test]
    async fn long_poll_wakes_immediately_on_topic_delete() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .create_topic("ephemeral", None, false)
            .await
            .unwrap();
        let notifier = Arc::new(TopicNotifier::new());
        let config = Arc::new(ServerConfig::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "test-client",
            Arc::clone(&storage),
            Arc::clone(&notifier),
            config,
            shutdown_rx,
        ));

        let start = Instant::now();
        // Start a 10-second long-poll Fetch
        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 1,
                request: Request::Fetch {
                    topic: "ephemeral".to_string(),
                    offset: 0,
                    max_messages: 10,
                    wait_timeout_ms: 10_000,
                },
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .await
        .unwrap();

        // Give the server task a moment to enter the long-poll wait
        tokio::time::sleep(Duration::from_millis(30)).await;

        // Delete the topic over the same pipelined connection
        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 2,
                request: Request::DeleteTopic {
                    name: "ephemeral".to_string(),
                },
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .await
        .unwrap();

        let mut got_fetch_err = false;
        let mut got_deleted = false;
        for _ in 0..2 {
            let resp = tokio::time::timeout(
                Duration::from_secs(2),
                read_response_frame(&mut client_r, DEFAULT_MAX_FRAME_SIZE),
            )
            .await
            .expect("timed out waiting for response after DeleteTopic")
            .unwrap();

            match resp.correlation_id {
                1 => {
                    assert!(matches!(
                        resp.response,
                        Response::Error {
                            code: ServerErrorCode::TopicNotFound,
                            ..
                        }
                    ));
                    got_fetch_err = true;
                }
                2 => {
                    assert_eq!(resp.response, Response::TopicDeleted { deleted: true });
                    got_deleted = true;
                }
                other => panic!("unexpected correlation_id {other}"),
            }
        }

        assert!(got_fetch_err && got_deleted);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "long-poll should wake immediately on DeleteTopic, took {:?}",
            start.elapsed()
        );

        let _ = shutdown_tx.send(true);
        drop(client_w);
        conn_task.await.unwrap();
    }

    struct GatedPublishStorage {
        inner: MemoryStorage,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl Storage for GatedPublishStorage {
        async fn create_topic(
            &self,
            name: &str,
            retention_ms: Option<i64>,
            if_not_exists: bool,
        ) -> Result<TopicInfo, ServerError> {
            self.inner
                .create_topic(name, retention_ms, if_not_exists)
                .await
        }
        async fn delete_topic(&self, name: &str) -> Result<bool, ServerError> {
            self.inner.delete_topic(name).await
        }
        async fn list_topics(&self) -> Result<Vec<TopicInfo>, ServerError> {
            self.inner.list_topics().await
        }
        async fn topic_metadata(&self, name: &str) -> Result<TopicInfo, ServerError> {
            self.inner.topic_metadata(name).await
        }
        async fn publish(
            &self,
            topic: &str,
            auto_create_topic: bool,
            messages: &[PublishMessage],
        ) -> Result<PublishResult, ServerError> {
            self.entered.notify_one();
            self.release.notified().await;
            self.inner.publish(topic, auto_create_topic, messages).await
        }
        async fn fetch(
            &self,
            topic: &str,
            offset: u64,
            max_messages: u32,
        ) -> Result<FetchResult, ServerError> {
            self.inner.fetch(topic, offset, max_messages).await
        }
        async fn commit_offset(
            &self,
            group_id: &str,
            topic: &str,
            next_offset: u64,
        ) -> Result<u64, ServerError> {
            self.inner.commit_offset(group_id, topic, next_offset).await
        }
        async fn get_offset(
            &self,
            group_id: &str,
            topic: &str,
        ) -> Result<Option<u64>, ServerError> {
            self.inner.get_offset(group_id, topic).await
        }
        async fn reset_offset(
            &self,
            group_id: &str,
            topic: &str,
            target: OffsetTarget,
        ) -> Result<u64, ServerError> {
            self.inner.reset_offset(group_id, topic, target).await
        }
        async fn cleanup_expired(&self) -> Result<u64, ServerError> {
            self.inner.cleanup_expired().await
        }
    }

    #[tokio::test]
    async fn graceful_shutdown_drains_in_flight_request_before_closing_writer() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let storage = Arc::new(GatedPublishStorage {
            inner: MemoryStorage::new(),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let notifier = Arc::new(TopicNotifier::new());
        let config = Arc::new(ServerConfig::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "drain-test",
            Arc::clone(&storage),
            notifier,
            config,
            shutdown_rx,
        ));

        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 42,
                request: Request::Publish {
                    topic: "drain_topic".to_string(),
                    auto_create_topic: true,
                    messages: vec![PublishMessage::new("important")],
                },
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .await
        .unwrap();

        // Wait until the spawned request task is actively inside storage.publish()
        entered.notified().await;

        // Trigger graceful server shutdown while the request is still in-flight
        shutdown_tx.send(true).unwrap();

        // Let the in-flight storage operation finish
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.notify_one();

        // Client MUST receive the in-flight Published response before EOF
        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            read_response_frame(&mut client_r, DEFAULT_MAX_FRAME_SIZE),
        )
        .await
        .expect("timed out waiting for drained response")
        .expect("in-flight response was dropped during shutdown");

        assert_eq!(resp.correlation_id, 42);
        assert_eq!(
            resp.response,
            Response::Published {
                base_offset: 0,
                count: 1,
            }
        );

        // Connection task exits cleanly once drained
        tokio::time::timeout(Duration::from_secs(2), conn_task)
            .await
            .expect("connection task hung on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn graceful_shutdown_wakes_long_poll_fetch_immediately() {
        let storage = Arc::new(MemoryStorage::new());
        storage
            .publish("events", true, &[PublishMessage::new("first")])
            .await
            .unwrap();
        let notifier = Arc::new(TopicNotifier::new());
        let config = Arc::new(ServerConfig::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "long-poll-shutdown",
            Arc::clone(&storage),
            notifier,
            config,
            shutdown_rx,
        ));

        let start = Instant::now();
        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 55,
                request: Request::Fetch {
                    topic: "events".to_string(),
                    offset: 1,
                    max_messages: 10,
                    wait_timeout_ms: 10_000,
                },
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(30)).await;
        shutdown_tx.send(true).unwrap();

        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            read_response_frame(&mut client_r, DEFAULT_MAX_FRAME_SIZE),
        )
        .await
        .expect("timed out waiting for long-poll shutdown response")
        .unwrap();

        assert_eq!(resp.correlation_id, 55);
        assert_eq!(
            resp.response,
            Response::Fetched {
                topic: "events".to_string(),
                high_watermark: 1,
                records: Vec::new(),
            }
        );
        assert!(start.elapsed() < Duration::from_secs(2));

        drop(client_w);
        tokio::time::timeout(Duration::from_secs(2), conn_task)
            .await
            .expect("connection task hung on long-poll shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn client_half_close_drains_in_flight_request() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let storage = Arc::new(GatedPublishStorage {
            inner: MemoryStorage::new(),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let notifier = Arc::new(TopicNotifier::new());
        let config = Arc::new(ServerConfig::default());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "half-close-test",
            Arc::clone(&storage),
            notifier,
            config,
            shutdown_rx,
        ));

        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 7,
                request: Request::Publish {
                    topic: "half_close".to_string(),
                    auto_create_topic: true,
                    messages: vec![PublishMessage::new("payload")],
                },
            },
            DEFAULT_MAX_FRAME_SIZE,
        )
        .await
        .unwrap();

        entered.notified().await;
        // Client closes its write half while still reading responses
        client_w.shutdown().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.notify_one();

        let resp = read_response_frame(&mut client_r, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(resp.correlation_id, 7);
        assert_eq!(
            resp.response,
            Response::Published {
                base_offset: 0,
                count: 1,
            }
        );

        conn_task.await.unwrap();
    }

    #[tokio::test]
    async fn malformed_frame_and_oversized_response_handled_cleanly() {
        // 1. Malformed magic bytes produce a ProtocolError response and clean close
        let storage = Arc::new(MemoryStorage::new());
        let notifier = Arc::new(TopicNotifier::new());
        let config = Arc::new(ServerConfig::default());
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "malformed-test",
            Arc::clone(&storage),
            Arc::clone(&notifier),
            config,
            shutdown_rx,
        ));

        client_w.write_all(b"BAD_MAGIC_12").await.unwrap();
        let resp = read_response_frame(&mut client_r, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap();
        assert_eq!(resp.correlation_id, 0);
        assert!(matches!(
            resp.response,
            Response::Error {
                code: ServerErrorCode::ProtocolError,
                ..
            }
        ));
        drop(client_w);
        conn_task.await.unwrap();

        // 2. Oversized response frame sends ProtocolError without killing connection
        storage
            .publish("big", true, &[PublishMessage::new(vec![b'x'; 200])])
            .await
            .unwrap();
        let small_config = Arc::new(ServerConfig {
            max_frame_size: 160,
            max_in_flight_per_conn: 0, // also verify 0 does not panic
            max_fetch_records: 0,      // also verify 0 does not panic
            ..ServerConfig::default()
        });
        let (shutdown_tx2, shutdown_rx2) = watch::channel(false);

        let (client_stream, server_stream) = duplex(64 * 1024);
        let (server_r, server_w) = tokio::io::split(server_stream);
        let (mut client_r, mut client_w) = tokio::io::split(client_stream);

        let conn_task = tokio::spawn(handler::handle_io(
            server_r,
            server_w,
            "oversize-resp-test",
            Arc::clone(&storage),
            notifier,
            small_config,
            shutdown_rx2,
        ));

        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 10,
                request: Request::Fetch {
                    topic: "big".to_string(),
                    offset: 0,
                    max_messages: 10,
                    wait_timeout_ms: 0,
                },
            },
            160,
        )
        .await
        .unwrap();

        let err_resp = read_response_frame(&mut client_r, 160).await.unwrap();
        assert_eq!(err_resp.correlation_id, 10);
        assert!(matches!(
            err_resp.response,
            Response::Error {
                code: ServerErrorCode::ProtocolError,
                ..
            }
        ));

        // Connection is still usable afterwards
        write_request_frame(
            &mut client_w,
            &RequestFrame {
                correlation_id: 11,
                request: Request::Ping,
            },
            160,
        )
        .await
        .unwrap();
        let pong = read_response_frame(&mut client_r, 160).await.unwrap();
        assert_eq!(pong.correlation_id, 11);
        assert!(matches!(pong.response, Response::Pong { .. }));

        let _ = shutdown_tx2.send(true);
        drop(client_w);
        conn_task.await.unwrap();
    }

    #[tokio::test]
    async fn retention_task_zero_interval_does_not_panic_and_notifier_prunes_idle() {
        let storage = Arc::new(MemoryStorage::new());
        let notifier = Arc::new(TopicNotifier::new());
        let (_tx, rx) = watch::channel(false);

        let handle =
            retention::spawn_retention_task(storage, Arc::clone(&notifier), Duration::ZERO, rx);
        handle.await.unwrap();

        let active_rx = notifier.subscribe("active");
        {
            let _idle_rx = notifier.subscribe("idle");
        }
        assert_eq!(notifier.channel_count(), 2);
        notifier.prune_idle();
        assert_eq!(notifier.channel_count(), 1);
        drop(active_rx);
        notifier.prune_idle();
        assert_eq!(notifier.channel_count(), 0);
    }

    #[test]
    fn pg_listener_backoff_grows_exponentially_and_caps() {
        let mut d = PG_LISTENER_INITIAL_BACKOFF;
        assert_eq!(d, Duration::from_millis(200));
        d = next_backoff(d);
        assert_eq!(d, Duration::from_millis(400));
        d = next_backoff(d);
        assert_eq!(d, Duration::from_millis(800));
        for _ in 0..20 {
            d = next_backoff(d);
        }
        assert_eq!(d, PG_LISTENER_MAX_BACKOFF);
    }
}
