pub mod memory;
pub mod postgres;

use async_trait::async_trait;
use pgstream_protocol::{OffsetTarget, PublishMessage, Record, TopicInfo};

use crate::ServerError;

/// Result of publishing one or more messages to a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishResult {
    pub base_offset: u64,
    pub count: u32,
}

/// Result of fetching records from a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResult {
    pub topic: String,
    pub high_watermark: u64,
    pub records: Vec<Record>,
}

/// Storage backend abstraction for `pgstream-server`.
///
/// Implemented by [`postgres::PostgresStorage`] for production deployments and
/// [`memory::MemoryStorage`] for lightweight testing.
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    async fn create_topic(
        &self,
        name: &str,
        retention_ms: Option<i64>,
        if_not_exists: bool,
    ) -> Result<TopicInfo, ServerError>;

    async fn delete_topic(&self, name: &str) -> Result<bool, ServerError>;

    async fn list_topics(&self) -> Result<Vec<TopicInfo>, ServerError>;

    async fn topic_metadata(&self, name: &str) -> Result<TopicInfo, ServerError>;

    async fn publish(
        &self,
        topic: &str,
        auto_create_topic: bool,
        messages: &[PublishMessage],
    ) -> Result<PublishResult, ServerError>;

    async fn fetch(
        &self,
        topic: &str,
        offset: u64,
        max_messages: u32,
    ) -> Result<FetchResult, ServerError>;

    async fn commit_offset(
        &self,
        group_id: &str,
        topic: &str,
        next_offset: u64,
    ) -> Result<u64, ServerError>;

    async fn get_offset(&self, group_id: &str, topic: &str) -> Result<Option<u64>, ServerError>;

    async fn reset_offset(
        &self,
        group_id: &str,
        topic: &str,
        target: OffsetTarget,
    ) -> Result<u64, ServerError>;

    /// Deletes messages older than each topic's configured `retention_ms`.
    /// Returns the total number of deleted messages.
    async fn cleanup_expired(&self) -> Result<u64, ServerError>;
}
