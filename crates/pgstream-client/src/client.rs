use std::time::Duration;

use bytes::Bytes;
use pgstream_protocol::{OffsetTarget, PublishMessage, Record, Request, Response, TopicInfo};
use serde::Serialize;

use crate::connection::Connection;
use crate::{ClientConfig, ClientError, Consumer, ConsumerConfig, Producer};

/// Acknowledgement returned after publishing one or more messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishAck {
    /// Offset assigned to the first message in the published batch.
    pub base_offset: u64,
    /// Number of messages committed in the batch.
    pub count: u32,
}

/// Batch of records returned by a `Fetch` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchBatch {
    pub topic: String,
    /// Current high watermark (next offset to be assigned) of the topic.
    pub high_watermark: u64,
    pub records: Vec<Record>,
}

/// Cheaply cloneable async client for communicating with a `pgstream-server` broker.
#[derive(Debug, Clone)]
pub struct PgStreamClient {
    conn: Connection,
    auto_create_topics: bool,
}

impl PgStreamClient {
    /// Connects to a `pgstream-server` at `addr` (e.g. `"127.0.0.1:9092"`).
    pub async fn connect(addr: impl Into<String>) -> Result<Self, ClientError> {
        Self::connect_with_config(ClientConfig::new(addr)).await
    }

    /// Connects to a `pgstream-server` using custom [`ClientConfig`].
    pub async fn connect_with_config(config: ClientConfig) -> Result<Self, ClientError> {
        let auto_create_topics = config.auto_create_topics;
        let conn = Connection::connect(config).await?;
        Ok(Self {
            conn,
            auto_create_topics,
        })
    }

    #[cfg(test)]
    pub(crate) async fn connect_with_connector(
        config: ClientConfig,
        connector: crate::connection::ConnectorFn,
    ) -> Result<Self, ClientError> {
        let auto_create_topics = config.auto_create_topics;
        let conn = Connection::connect_with_connector(config, connector).await?;
        Ok(Self {
            conn,
            auto_create_topics,
        })
    }

    /// Returns whether this client automatically creates missing topics on publish.
    pub fn auto_create_topics(&self) -> bool {
        self.auto_create_topics
    }

    /// Returns `true` if the underlying TCP transport is currently alive.
    pub fn is_connected(&self) -> bool {
        self.conn.is_connected()
    }

    /// Returns a lightweight [`Producer`] sharing this client's TCP connection.
    pub fn producer(&self) -> Producer {
        Producer::new(self.clone())
    }

    /// Creates and initializes a [`Consumer`] for a consumer group + topic.
    pub async fn consumer(&self, config: ConsumerConfig) -> Result<Consumer, ClientError> {
        Consumer::new(self.clone(), config).await
    }

    /// Sends a `Ping` request and returns the broker's version string.
    pub async fn ping(&self) -> Result<String, ClientError> {
        match self.conn.request(Request::Ping, Duration::ZERO).await? {
            Response::Pong { server_version } => Ok(server_version),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Creates a new topic, failing if it already exists.
    pub async fn create_topic(
        &self,
        name: impl Into<String>,
        retention: Option<Duration>,
    ) -> Result<TopicInfo, ClientError> {
        self.create_topic_inner(name.into(), retention, false).await
    }

    /// Creates a topic if it does not already exist, returning its metadata either way.
    pub async fn create_topic_if_not_exists(
        &self,
        name: impl Into<String>,
        retention: Option<Duration>,
    ) -> Result<TopicInfo, ClientError> {
        self.create_topic_inner(name.into(), retention, true).await
    }

    async fn create_topic_inner(
        &self,
        name: String,
        retention: Option<Duration>,
        if_not_exists: bool,
    ) -> Result<TopicInfo, ClientError> {
        let retention_ms = match retention {
            None => None,
            Some(d) => {
                let ms = i64::try_from(d.as_millis())
                    .map_err(|_| ClientError::InvalidArgument("retention too large".to_string()))?;
                if ms <= 0 {
                    return Err(ClientError::InvalidArgument(
                        "retention must be greater than 0ms".to_string(),
                    ));
                }
                Some(ms)
            }
        };

        match self
            .conn
            .request(
                Request::CreateTopic {
                    name,
                    retention_ms,
                    if_not_exists,
                },
                Duration::ZERO,
            )
            .await?
        {
            Response::TopicCreated { topic } => Ok(topic),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Deletes a topic and all of its messages and consumer group offsets.
    pub async fn delete_topic(&self, name: impl Into<String>) -> Result<bool, ClientError> {
        match self
            .conn
            .request(Request::DeleteTopic { name: name.into() }, Duration::ZERO)
            .await?
        {
            Response::TopicDeleted { deleted } => Ok(deleted),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Lists all topics and their offset bounds.
    pub async fn list_topics(&self) -> Result<Vec<TopicInfo>, ClientError> {
        match self
            .conn
            .request(Request::ListTopics, Duration::ZERO)
            .await?
        {
            Response::TopicList { topics } => Ok(topics),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Fetches metadata for a single topic.
    pub async fn topic_metadata(&self, name: impl Into<String>) -> Result<TopicInfo, ClientError> {
        match self
            .conn
            .request(Request::TopicMetadata { name: name.into() }, Duration::ZERO)
            .await?
        {
            Response::TopicMetadata { topic } => Ok(topic),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Publishes a single message to `topic`.
    pub async fn publish(
        &self,
        topic: impl Into<String>,
        message: PublishMessage,
    ) -> Result<PublishAck, ClientError> {
        self.publish_batch(topic, vec![message]).await
    }

    /// Publishes a raw binary payload to `topic`.
    pub async fn send_raw(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Bytes>,
    ) -> Result<PublishAck, ClientError> {
        self.publish(topic, PublishMessage::new(payload)).await
    }

    /// Publishes a UTF-8 text payload to `topic` with `content-type: text/plain; charset=utf-8`.
    pub async fn send_text(
        &self,
        topic: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<PublishAck, ClientError> {
        let msg = PublishMessage::new(text.into())
            .with_header("content-type", "text/plain; charset=utf-8");
        self.publish(topic, msg).await
    }

    /// Serializes `value` as JSON and publishes it to `topic` with `content-type: application/json`.
    pub async fn send_json<T: Serialize>(
        &self,
        topic: impl Into<String>,
        value: &T,
    ) -> Result<PublishAck, ClientError> {
        let bytes = serde_json::to_vec(value)?;
        let msg = PublishMessage::new(bytes).with_header("content-type", "application/json");
        self.publish(topic, msg).await
    }

    /// Serializes `value` as JSON and publishes it to `topic` with a routing key and
    /// `content-type: application/json`.
    pub async fn send_json_with_key<T: Serialize>(
        &self,
        topic: impl Into<String>,
        key: impl AsRef<[u8]>,
        value: &T,
    ) -> Result<PublishAck, ClientError> {
        let bytes = serde_json::to_vec(value)?;
        let msg = PublishMessage::new(bytes)
            .with_key(Bytes::copy_from_slice(key.as_ref()))
            .with_header("content-type", "application/json");
        self.publish(topic, msg).await
    }

    /// Atomically publishes a batch of messages to `topic` in a single PostgreSQL transaction.
    pub async fn publish_batch(
        &self,
        topic: impl Into<String>,
        messages: Vec<PublishMessage>,
    ) -> Result<PublishAck, ClientError> {
        if messages.is_empty() {
            return Err(ClientError::InvalidArgument(
                "cannot publish an empty batch".to_string(),
            ));
        }

        match self
            .conn
            .request(
                Request::Publish {
                    topic: topic.into(),
                    auto_create_topic: self.auto_create_topics,
                    messages,
                },
                Duration::ZERO,
            )
            .await?
        {
            Response::Published { base_offset, count } => Ok(PublishAck { base_offset, count }),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Pulls up to `max_messages` starting at `offset`, optionally long-polling up to
    /// `wait_timeout` if no records are immediately available.
    pub async fn fetch(
        &self,
        topic: impl Into<String>,
        offset: u64,
        max_messages: u32,
        wait_timeout: Duration,
    ) -> Result<FetchBatch, ClientError> {
        let wait_timeout_ms = u32::try_from(wait_timeout.as_millis()).unwrap_or(u32::MAX);
        match self
            .conn
            .request(
                Request::Fetch {
                    topic: topic.into(),
                    offset,
                    max_messages,
                    wait_timeout_ms,
                },
                wait_timeout,
            )
            .await?
        {
            Response::Fetched {
                topic,
                high_watermark,
                records,
            } => Ok(FetchBatch {
                topic,
                high_watermark,
                records,
            }),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Commits `next_offset` (the next offset to consume) for `(group_id, topic)`.
    pub async fn commit_offset(
        &self,
        group_id: impl Into<String>,
        topic: impl Into<String>,
        next_offset: u64,
    ) -> Result<u64, ClientError> {
        match self
            .conn
            .request(
                Request::CommitOffset {
                    group_id: group_id.into(),
                    topic: topic.into(),
                    next_offset,
                },
                Duration::ZERO,
            )
            .await?
        {
            Response::OffsetCommitted { next_offset, .. } => Ok(next_offset),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Returns the committed `next_offset` for `(group_id, topic)`, or `None` if never committed.
    pub async fn get_offset(
        &self,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Option<u64>, ClientError> {
        match self
            .conn
            .request(
                Request::GetOffset {
                    group_id: group_id.into(),
                    topic: topic.into(),
                },
                Duration::ZERO,
            )
            .await?
        {
            Response::OffsetFetched { next_offset, .. } => Ok(next_offset),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    /// Resets a consumer group's committed offset to `Earliest`, `Latest`, or an explicit offset.
    pub async fn reset_offset(
        &self,
        group_id: impl Into<String>,
        topic: impl Into<String>,
        target: OffsetTarget,
    ) -> Result<u64, ClientError> {
        match self
            .conn
            .request(
                Request::ResetOffset {
                    group_id: group_id.into(),
                    topic: topic.into(),
                    target,
                },
                Duration::ZERO,
            )
            .await?
        {
            Response::OffsetCommitted { next_offset, .. } => Ok(next_offset),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }
}
