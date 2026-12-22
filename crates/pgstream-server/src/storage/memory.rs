use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::RwLock;

use async_trait::async_trait;
use chrono::Utc;
use pgstream_protocol::{
    MAX_RETENTION_MS, OffsetTarget, PublishMessage, Record, TopicInfo, validate_identifier,
};

use crate::ServerError;
use crate::storage::{FetchResult, PublishResult, Storage};

fn validate_offset(offset: u64, field: &str) -> Result<u64, ServerError> {
    if i64::try_from(offset).is_err() {
        return Err(ServerError::InvalidRequest(format!(
            "{field} exceeds i64::MAX"
        )));
    }
    Ok(offset)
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

#[derive(Debug, Clone)]
struct TopicState {
    next_offset: u64,
    retention_ms: Option<i64>,
    created_at_ms: i64,
    records: VecDeque<Record>,
}

impl TopicState {
    fn new(retention_ms: Option<i64>) -> Self {
        Self {
            next_offset: 0,
            retention_ms,
            created_at_ms: Utc::now().timestamp_millis(),
            records: VecDeque::new(),
        }
    }

    fn earliest_offset(&self) -> u64 {
        self.records.front().map_or(self.next_offset, |r| r.offset)
    }

    fn info(&self, name: &str) -> TopicInfo {
        TopicInfo {
            name: name.to_string(),
            earliest_offset: self.earliest_offset(),
            next_offset: self.next_offset,
            retention_ms: self.retention_ms,
            created_at_ms: self.created_at_ms,
        }
    }
}

#[derive(Debug, Default)]
struct Inner {
    topics: BTreeMap<String, TopicState>,
    offsets: HashMap<(String, String), u64>,
}

/// In-memory [`Storage`] backend with identical offset, consumer-group, and retention
/// semantics to [`super::postgres::PostgresStorage`]. Ideal for fast unit/integration
/// tests without needing a running PostgreSQL instance.
#[derive(Debug, Default)]
pub struct MemoryStorage {
    inner: RwLock<Inner>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Storage for MemoryStorage {
    async fn create_topic(
        &self,
        name: &str,
        retention_ms: Option<i64>,
        if_not_exists: bool,
    ) -> Result<TopicInfo, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_retention(retention_ms)?;

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.topics.get(name) {
            if if_not_exists {
                return Ok(existing.info(name));
            }
            return Err(ServerError::TopicAlreadyExists(name.to_string()));
        }

        let state = TopicState::new(retention_ms);
        let info = state.info(name);
        guard.topics.insert(name.to_string(), state);
        Ok(info)
    }

    async fn delete_topic(&self, name: &str) -> Result<bool, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let removed = guard.topics.remove(name).is_some();
        if removed {
            guard.offsets.retain(|(_, t), _| t != name);
        }
        Ok(removed)
    }

    async fn list_topics(&self) -> Result<Vec<TopicInfo>, ServerError> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .topics
            .iter()
            .map(|(name, state)| state.info(name))
            .collect())
    }

    async fn topic_metadata(&self, name: &str) -> Result<TopicInfo, ServerError> {
        validate_identifier(name).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard
            .topics
            .get(name)
            .map(|state| state.info(name))
            .ok_or_else(|| ServerError::TopicNotFound(name.to_string()))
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
        let count_u64 = u64::from(count_u32);

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if auto_create_topic && !guard.topics.contains_key(topic) {
            guard
                .topics
                .insert(topic.to_string(), TopicState::new(None));
        }

        let state = guard
            .topics
            .get_mut(topic)
            .ok_or_else(|| ServerError::TopicNotFound(topic.to_string()))?;

        let base_offset = state.next_offset;
        let next_offset = base_offset
            .checked_add(count_u64)
            .filter(|&n| i64::try_from(n).is_ok())
            .ok_or_else(|| ServerError::Internal("topic offset overflow".to_string()))?;

        let now_ms = Utc::now().timestamp_millis();

        for (i, msg) in messages.iter().enumerate() {
            state.records.push_back(Record {
                offset: base_offset + i as u64,
                timestamp_ms: now_ms,
                key: msg.key.clone(),
                payload: msg.payload.clone(),
                headers: msg.headers.clone(),
            });
        }
        state.next_offset = next_offset;

        Ok(PublishResult {
            base_offset,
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
        validate_offset(offset, "offset")?;

        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let state = guard
            .topics
            .get(topic)
            .ok_or_else(|| ServerError::TopicNotFound(topic.to_string()))?;

        let limit = max_messages.max(1) as usize;
        let start = state.records.partition_point(|r| r.offset < offset);
        let records = state.records.range(start..).take(limit).cloned().collect();

        Ok(FetchResult {
            topic: topic.to_string(),
            high_watermark: state.next_offset,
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
        validate_offset(next_offset, "next_offset")?;

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if !guard.topics.contains_key(topic) {
            return Err(ServerError::TopicNotFound(topic.to_string()));
        }
        guard
            .offsets
            .insert((group_id.to_string(), topic.to_string()), next_offset);
        Ok(next_offset)
    }

    async fn get_offset(&self, group_id: &str, topic: &str) -> Result<Option<u64>, ServerError> {
        validate_identifier(group_id).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if !guard.topics.contains_key(topic) {
            return Err(ServerError::TopicNotFound(topic.to_string()));
        }
        Ok(guard
            .offsets
            .get(&(group_id.to_string(), topic.to_string()))
            .copied())
    }

    async fn reset_offset(
        &self,
        group_id: &str,
        topic: &str,
        target: OffsetTarget,
    ) -> Result<u64, ServerError> {
        validate_identifier(group_id).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        validate_identifier(topic).map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
        if let OffsetTarget::Explicit(offset) = target {
            validate_offset(offset, "next_offset")?;
        }

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let state = guard
            .topics
            .get(topic)
            .ok_or_else(|| ServerError::TopicNotFound(topic.to_string()))?;
        let resolved = match target {
            OffsetTarget::Earliest => state.earliest_offset(),
            OffsetTarget::Latest => state.next_offset,
            OffsetTarget::Explicit(offset) => offset,
        };
        guard
            .offsets
            .insert((group_id.to_string(), topic.to_string()), resolved);
        Ok(resolved)
    }

    async fn cleanup_expired(&self) -> Result<u64, ServerError> {
        let now_ms = Utc::now().timestamp_millis();
        let mut deleted = 0u64;
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        for state in guard.topics.values_mut() {
            if let Some(retention_ms) = state.retention_ms {
                let cutoff = now_ms.saturating_sub(retention_ms);
                while let Some(front) = state.records.front() {
                    if front.timestamp_ms < cutoff {
                        state.records.pop_front();
                        deleted += 1;
                    } else {
                        break;
                    }
                }
            }
        }
        Ok(deleted)
    }
}
