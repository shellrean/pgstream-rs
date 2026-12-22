use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use pgstream_protocol::{
    MAX_RETENTION_MS, OffsetTarget, PublishMessage, Record, TopicInfo, validate_identifier,
};
use sqlx::postgres::{PgListener, PgPoolOptions};
use sqlx::{PgPool, Row};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::ServerError;
use crate::notify::TopicNotifier;
use crate::storage::{FetchResult, PublishResult, Storage};

/// PostgreSQL `LISTEN`/`NOTIFY` channel used to broadcast new message arrivals across broker nodes.
pub const PG_NOTIFY_CHANNEL: &str = "pgstream_events";

/// Initial reconnect backoff for `PgListener` after a connection or listen error.
pub(crate) const PG_LISTENER_INITIAL_BACKOFF: Duration = Duration::from_millis(200);

/// Maximum reconnect backoff cap for `PgListener`.
pub(crate) const PG_LISTENER_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Minimum healthy uptime before resetting `PgListener` reconnect backoff.
const PG_LISTENER_HEALTHY_RESET: Duration = Duration::from_secs(5);

/// Maximum number of messages inserted per `UNNEST` statement within a single publish transaction.
const UNNEST_CHUNK_SIZE: usize = 1_000;

/// Maximum retry attempts when resolving concurrent create/delete races.
const RACE_RETRY_ATTEMPTS: usize = 3;

/// Computes the next exponential backoff duration, capped at [`PG_LISTENER_MAX_BACKOFF`].
pub(crate) fn next_backoff(current: Duration) -> Duration {
    current
        .max(PG_LISTENER_INITIAL_BACKOFF)
        .saturating_mul(2)
        .min(PG_LISTENER_MAX_BACKOFF)
}

/// Sleeps for `delay` or returns `true` if `shutdown` transitions to `true`.
async fn sleep_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    let sleeper = tokio::time::sleep(delay);
    tokio::pin!(sleeper);
    loop {
        if *shutdown.borrow() {
            return true;
        }
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return true;
                }
            }
            _ = &mut sleeper => {
                return false;
            }
        }
    }
}

fn validate_retention(retention_ms: Option<i64>) -> Result<(), ServerError> {
    if let Some(ms) = retention_ms
        && !(1..=MAX_RETENTION_MS).contains(&ms)
    {
        return Err(ServerError::InvalidRequest(format!(
            "retention_ms must be between 1 and {MAX_RETENTION_MS}"
        )));
    }
    Ok(())
}

fn non_negative_i64_to_u64(value: i64, field: &str) -> Result<u64, ServerError> {
    u64::try_from(value)
        .map_err(|_| ServerError::Internal(format!("unexpected negative {field}: {value}")))
}

/// PostgreSQL-backed storage engine for `pgstream`.
#[derive(Debug, Clone)]
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Connects to PostgreSQL with a connection pool.
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self, ServerError> {
        if max_connections == 0 {
            return Err(ServerError::InvalidRequest(
                "db max_connections must be greater than 0".to_string(),
            ));
        }
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    /// Wraps an existing [`PgPool`].
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Returns a reference to the underlying [`PgPool`].
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Runs embedded SQL migrations to initialize or upgrade the `pgstream` schema.
    pub async fn migrate(&self) -> Result<(), ServerError> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    /// Spawns a background task that listens on PostgreSQL `LISTEN pgstream_events`
    /// and forwards notifications to [`TopicNotifier`].
    ///
    /// Uses capped exponential backoff on reconnect failures and notifies all waiters
    /// on reconnect so no long-polling consumer misses records committed while disconnected.
    pub fn spawn_listener(
        &self,
        notifier: Arc<TopicNotifier>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let pool = self.pool.clone();
        tokio::spawn(async move {
            let mut backoff = PG_LISTENER_INITIAL_BACKOFF;

            loop {
                if *shutdown.borrow() {
                    debug!("PgListener shutting down");
                    break;
                }

                let mut listener = match PgListener::connect_with(&pool).await {
                    Ok(l) => l,
                    Err(err) => {
                        warn!(
                            error = %err,
                            retry_in_ms = backoff.as_millis() as u64,
                            "failed to connect PgListener; backing off"
                        );
                        if sleep_or_shutdown(backoff, &mut shutdown).await {
                            break;
                        }
                        backoff = next_backoff(backoff);
                        continue;
                    }
                };

                if let Err(err) = listener.listen(PG_NOTIFY_CHANNEL).await {
                    warn!(
                        error = %err,
                        retry_in_ms = backoff.as_millis() as u64,
                        "failed to LISTEN on {PG_NOTIFY_CHANNEL}; backing off"
                    );
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        break;
                    }
                    backoff = next_backoff(backoff);
                    continue;
                }

                let connected_at = Instant::now();
                info!(channel = PG_NOTIFY_CHANNEL, "PostgreSQL LISTEN active");
                notifier.notify_all();

                loop {
                    if *shutdown.borrow() {
                        debug!("PgListener shutting down");
                        return;
                    }

                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                debug!("PgListener shutting down");
                                return;
                            }
                        }
                        res = listener.try_recv() => {
                            match res {
                                Ok(Some(notification)) => {
                                    backoff = PG_LISTENER_INITIAL_BACKOFF;
                                    let topic = notification.payload();
                                    debug!(topic, "received PostgreSQL NOTIFY");
                                    notifier.notify(topic);
                                }
                                Ok(None) => {
                                    warn!("PgListener lost connection and reconnected; waking all waiters");
                                    notifier.notify_all();
                                }
                                Err(err) => {
                                    if connected_at.elapsed() >= PG_LISTENER_HEALTHY_RESET {
                                        backoff = PG_LISTENER_INITIAL_BACKOFF;
                                    }
                                    warn!(
                                        error = %err,
                                        retry_in_ms = backoff.as_millis() as u64,
                                        "PgListener receive error; restarting listener"
                                    );
                                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                                        return;
                                    }
                                    backoff = next_backoff(backoff);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        })
    }
}

#[async_trait]
impl Storage for PostgresStorage {
    async fn create_topic(
        &self,
        name: &str,
        retention_ms: Option<i64>,
        if_not_exists: bool,
    ) -> Result<TopicInfo, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_retention(retention_ms)?;

        if !if_not_exists {
            let res = sqlx::query(
                r#"
                INSERT INTO pgstream_topics (name, retention_ms)
                VALUES ($1, $2)
                RETURNING
                    name,
                    next_offset AS earliest_offset,
                    next_offset,
                    retention_ms,
                    (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at_ms
                "#,
            )
            .bind(name)
            .bind(retention_ms)
            .fetch_one(&self.pool)
            .await;

            return match res {
                Ok(row) => row_to_topic_info(row),
                Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                    Err(ServerError::TopicAlreadyExists(name.to_string()))
                }
                Err(err) => Err(ServerError::Database(err)),
            };
        }

        // `if_not_exists: true`: insert atomically with RETURNING; on conflict, fetch
        // existing metadata. Retry cleanly if a concurrent `delete_topic` removes the
        // row between the conflict and the metadata query.
        for _ in 0..RACE_RETRY_ATTEMPTS {
            let inserted = sqlx::query(
                r#"
                INSERT INTO pgstream_topics (name, retention_ms)
                VALUES ($1, $2)
                ON CONFLICT (name) DO NOTHING
                RETURNING
                    name,
                    next_offset AS earliest_offset,
                    next_offset,
                    retention_ms,
                    (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS created_at_ms
                "#,
            )
            .bind(name)
            .bind(retention_ms)
            .fetch_optional(&self.pool)
            .await?;

            if let Some(row) = inserted {
                return row_to_topic_info(row);
            }

            match self.topic_metadata(name).await {
                Ok(info) => return Ok(info),
                Err(ServerError::TopicNotFound(_)) => continue,
                Err(err) => return Err(err),
            }
        }

        Err(ServerError::Internal(format!(
            "concurrent create/delete race prevented resolving topic '{name}'"
        )))
    }

    async fn delete_topic(&self, name: &str) -> Result<bool, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query("DELETE FROM pgstream_topics WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        let deleted = res.rows_affected() > 0;
        if deleted {
            // Wake long-polling waiters across all broker nodes immediately.
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(PG_NOTIFY_CHANNEL)
                .bind(name)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(deleted)
    }

    async fn list_topics(&self) -> Result<Vec<TopicInfo>, ServerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                t.name,
                COALESCE(
                    (SELECT m.msg_offset FROM pgstream_messages m WHERE m.topic = t.name ORDER BY m.msg_offset ASC LIMIT 1),
                    t.next_offset
                ) AS earliest_offset,
                t.next_offset,
                t.retention_ms,
                (EXTRACT(EPOCH FROM t.created_at) * 1000)::BIGINT AS created_at_ms
            FROM pgstream_topics t
            ORDER BY t.name ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(row_to_topic_info).collect()
    }

    async fn topic_metadata(&self, name: &str) -> Result<TopicInfo, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let row = sqlx::query(
            r#"
            SELECT
                t.name,
                COALESCE(
                    (SELECT m.msg_offset FROM pgstream_messages m WHERE m.topic = t.name ORDER BY m.msg_offset ASC LIMIT 1),
                    t.next_offset
                ) AS earliest_offset,
                t.next_offset,
                t.retention_ms,
                (EXTRACT(EPOCH FROM t.created_at) * 1000)::BIGINT AS created_at_ms
            FROM pgstream_topics t
            WHERE t.name = $1
            "#,
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => row_to_topic_info(row),
            None => Err(ServerError::TopicNotFound(name.to_string())),
        }
    }

    async fn publish(
        &self,
        topic: &str,
        auto_create_topic: bool,
        messages: &[PublishMessage],
    ) -> Result<PublishResult, ServerError> {
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        if messages.is_empty() {
            return Err(ServerError::InvalidRequest(
                "publish batch cannot be empty".to_string(),
            ));
        }

        let count_u32 = u32::try_from(messages.len()).map_err(|_| {
            ServerError::InvalidRequest("publish batch exceeds u32::MAX".to_string())
        })?;
        let count = i64::from(count_u32);

        let mut tx = self.pool.begin().await?;

        // Lock the topic row so offsets within this topic are strictly monotonic,
        // gap-free, and commit-ordered. Different topics proceed concurrently.
        let base_offset: i64 = if auto_create_topic {
            let mut locked = None;
            for _ in 0..RACE_RETRY_ATTEMPTS {
                sqlx::query(
                    "INSERT INTO pgstream_topics (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
                )
                .bind(topic)
                .execute(&mut *tx)
                .await?;

                if let Some(offset) = sqlx::query_scalar(
                    "SELECT next_offset FROM pgstream_topics WHERE name = $1 FOR UPDATE",
                )
                .bind(topic)
                .fetch_optional(&mut *tx)
                .await?
                {
                    locked = Some(offset);
                    break;
                }
            }
            locked.ok_or_else(|| ServerError::TopicNotFound(topic.to_string()))?
        } else {
            match sqlx::query_scalar(
                "SELECT next_offset FROM pgstream_topics WHERE name = $1 FOR UPDATE",
            )
            .bind(topic)
            .fetch_optional(&mut *tx)
            .await?
            {
                Some(offset) => offset,
                None => return Err(ServerError::TopicNotFound(topic.to_string())),
            }
        };

        let base_offset_u64 = non_negative_i64_to_u64(base_offset, "next_offset")?;
        let next_offset = base_offset
            .checked_add(count)
            .ok_or_else(|| ServerError::Internal("topic offset overflow".to_string()))?;

        sqlx::query("UPDATE pgstream_topics SET next_offset = $2 WHERE name = $1")
            .bind(topic)
            .bind(next_offset)
            .execute(&mut *tx)
            .await?;

        let chunk_cap = messages.len().min(UNNEST_CHUNK_SIZE);
        let mut offsets = Vec::with_capacity(chunk_cap);
        let mut keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(chunk_cap);
        let mut payloads: Vec<Vec<u8>> = Vec::with_capacity(chunk_cap);
        let mut headers: Vec<serde_json::Value> = Vec::with_capacity(chunk_cap);

        let mut current_offset = base_offset;
        for chunk in messages.chunks(UNNEST_CHUNK_SIZE) {
            offsets.clear();
            keys.clear();
            payloads.clear();
            headers.clear();

            for msg in chunk {
                offsets.push(current_offset);
                current_offset += 1;
                keys.push(msg.key.as_ref().map(|k| k.to_vec()));
                payloads.push(msg.payload.to_vec());
                let json_headers = serde_json::to_value(&msg.headers).map_err(|e| {
                    ServerError::Internal(format!("failed to serialize headers: {e}"))
                })?;
                headers.push(json_headers);
            }

            sqlx::query(
                r#"
                INSERT INTO pgstream_messages (topic, msg_offset, msg_key, payload, headers)
                SELECT $1, u.msg_offset, u.msg_key, u.payload, u.headers
                FROM UNNEST($2::BIGINT[], $3::BYTEA[], $4::BYTEA[], $5::JSONB[])
                    AS u(msg_offset, msg_key, payload, headers)
                "#,
            )
            .bind(topic)
            .bind(&offsets)
            .bind(&keys)
            .bind(&payloads)
            .bind(&headers)
            .execute(&mut *tx)
            .await?;
        }

        // Transactional NOTIFY: listeners are woken only once this transaction commits.
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(PG_NOTIFY_CHANNEL)
            .bind(topic)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;

        Ok(PublishResult {
            base_offset: base_offset_u64,
            count: count_u32,
        })
    }

    async fn fetch(
        &self,
        topic: &str,
        offset: u64,
        max_messages: u32,
    ) -> Result<FetchResult, ServerError> {
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let offset_i64 = i64::try_from(offset)
            .map_err(|_| ServerError::InvalidRequest("offset exceeds i64::MAX".to_string()))?;
        let limit = i64::from(max_messages.max(1));

        let topic_next_offset: i64 =
            match sqlx::query_scalar("SELECT next_offset FROM pgstream_topics WHERE name = $1")
                .bind(topic)
                .fetch_optional(&self.pool)
                .await?
            {
                Some(v) => v,
                None => return Err(ServerError::TopicNotFound(topic.to_string())),
            };
        let topic_next_offset_u64 = non_negative_i64_to_u64(topic_next_offset, "next_offset")?;

        let rows = sqlx::query(
            r#"
            SELECT
                msg_offset,
                (EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT AS timestamp_ms,
                msg_key,
                payload,
                headers
            FROM pgstream_messages
            WHERE topic = $1 AND msg_offset >= $2
            ORDER BY msg_offset ASC
            LIMIT $3
            "#,
        )
        .bind(topic)
        .bind(offset_i64)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let msg_offset: i64 = row.try_get("msg_offset")?;
            let timestamp_ms: i64 = row.try_get("timestamp_ms")?;
            let msg_key: Option<Vec<u8>> = row.try_get("msg_key")?;
            let payload: Vec<u8> = row.try_get("payload")?;
            let headers_json: serde_json::Value = row.try_get("headers")?;
            let headers: BTreeMap<String, String> =
                serde_json::from_value(headers_json).unwrap_or_default();

            records.push(Record {
                offset: non_negative_i64_to_u64(msg_offset, "msg_offset")?,
                timestamp_ms,
                key: msg_key.map(Bytes::from),
                payload: Bytes::from(payload),
                headers,
            });
        }

        let high_watermark = records.last().map_or(topic_next_offset_u64, |r| {
            topic_next_offset_u64.max(r.offset.saturating_add(1))
        });

        Ok(FetchResult {
            topic: topic.to_string(),
            high_watermark,
            records,
        })
    }

    async fn commit_offset(
        &self,
        group_id: &str,
        topic: &str,
        next_offset: u64,
    ) -> Result<u64, ServerError> {
        validate_identifier(group_id).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let offset_i64 = i64::try_from(next_offset)
            .map_err(|_| ServerError::InvalidRequest("next_offset exceeds i64::MAX".to_string()))?;

        let res = sqlx::query(
            r#"
            INSERT INTO pgstream_consumer_offsets (group_id, topic, next_offset, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (group_id, topic)
            DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = NOW()
            "#,
        )
        .bind(group_id)
        .bind(topic)
        .bind(offset_i64)
        .execute(&self.pool)
        .await;

        if let Err(sqlx::Error::Database(db_err)) = res {
            if db_err.code().as_deref() == Some("23503") {
                return Err(ServerError::TopicNotFound(topic.to_string()));
            }
            return Err(ServerError::Database(sqlx::Error::Database(db_err)));
        } else {
            res?;
        }

        Ok(next_offset)
    }

    async fn get_offset(&self, group_id: &str, topic: &str) -> Result<Option<u64>, ServerError> {
        validate_identifier(group_id).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;

        let exists: Option<i32> =
            sqlx::query_scalar("SELECT 1 FROM pgstream_topics WHERE name = $1")
                .bind(topic)
                .fetch_optional(&self.pool)
                .await?;
        if exists.is_none() {
            return Err(ServerError::TopicNotFound(topic.to_string()));
        }

        let offset: Option<i64> = sqlx::query_scalar(
            "SELECT next_offset FROM pgstream_consumer_offsets WHERE group_id = $1 AND topic = $2",
        )
        .bind(group_id)
        .bind(topic)
        .fetch_optional(&self.pool)
        .await?;

        offset
            .map(|v| non_negative_i64_to_u64(v, "consumer next_offset"))
            .transpose()
    }

    async fn reset_offset(
        &self,
        group_id: &str,
        topic: &str,
        target: OffsetTarget,
    ) -> Result<u64, ServerError> {
        validate_identifier(group_id).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let meta = self.topic_metadata(topic).await?;
        let resolved = match target {
            OffsetTarget::Earliest => meta.earliest_offset,
            OffsetTarget::Latest => meta.next_offset,
            OffsetTarget::Explicit(offset) => offset,
        };
        self.commit_offset(group_id, topic, resolved).await
    }

    async fn cleanup_expired(&self) -> Result<u64, ServerError> {
        let res = sqlx::query(
            r#"
            DELETE FROM pgstream_messages m
            USING pgstream_topics t
            WHERE m.topic = t.name
              AND t.retention_ms IS NOT NULL
              AND t.retention_ms > 0
              AND t.retention_ms <= $1
              AND m.created_at < NOW() - (t.retention_ms * INTERVAL '1 millisecond')
            "#,
        )
        .bind(MAX_RETENTION_MS)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }
}

fn row_to_topic_info(row: sqlx::postgres::PgRow) -> Result<TopicInfo, ServerError> {
    let earliest: i64 = row.try_get("earliest_offset")?;
    let next: i64 = row.try_get("next_offset")?;
    Ok(TopicInfo {
        name: row.try_get("name")?,
        earliest_offset: non_negative_i64_to_u64(earliest, "earliest_offset")?,
        next_offset: non_negative_i64_to_u64(next, "next_offset")?,
        retention_ms: row.try_get("retention_ms")?,
        created_at_ms: row.try_get("created_at_ms")?,
    })
}
