use pgstream_protocol::{OffsetTarget, Record};

use crate::{ClientError, ConsumerConfig, OffsetReset, PgStreamClient};

/// Pull-based consumer group reader supporting long-polling, offset commits, and replay/seek.
#[derive(Debug)]
pub struct Consumer {
    client: PgStreamClient,
    config: ConsumerConfig,
    next_offset: u64,
}

impl Consumer {
    pub(crate) async fn new(
        client: PgStreamClient,
        config: ConsumerConfig,
    ) -> Result<Self, ClientError> {
        if config.auto_create_topic {
            client
                .create_topic_if_not_exists(&config.topic, config.topic_retention)
                .await?;
        }

        let next_offset = match client.get_offset(&config.group_id, &config.topic).await? {
            Some(offset) => offset,
            None => {
                let meta = client.topic_metadata(&config.topic).await?;
                match config.offset_reset {
                    OffsetReset::Earliest => meta.earliest_offset,
                    OffsetReset::Latest => meta.next_offset,
                }
            }
        };

        Ok(Self {
            client,
            config,
            next_offset,
        })
    }

    /// Returns the consumer group ID.
    pub fn group_id(&self) -> &str {
        &self.config.group_id
    }

    /// Returns the subscribed topic name.
    pub fn topic(&self) -> &str {
        &self.config.topic
    }

    /// Returns the next offset that will be requested on the next [`Self::poll`].
    pub fn current_offset(&self) -> u64 {
        self.next_offset
    }

    /// Sets the local cursor without persisting to the broker.
    ///
    /// Useful when manually managing per-record commits or rewinding after a failed record.
    pub fn set_offset(&mut self, next_offset: u64) {
        self.next_offset = next_offset;
    }

    /// Polls for up to `max_batch_size` records, long-polling on the server up to
    /// `wait_timeout` if no new records are currently available.
    ///
    /// Advances the local cursor to `last_record.offset + 1`. If `auto_commit` is enabled,
    /// commits the updated cursor to PostgreSQL before advancing the cursor and returning.
    pub async fn poll(&mut self) -> Result<Vec<Record>, ClientError> {
        let batch = self
            .client
            .fetch(
                &self.config.topic,
                self.next_offset,
                self.config.max_batch_size,
                self.config.wait_timeout,
            )
            .await?;

        if let Some(last) = batch.records.last() {
            let next = last.offset.saturating_add(1);
            if self.config.auto_commit {
                self.client
                    .commit_offset(&self.config.group_id, &self.config.topic, next)
                    .await?;
            }
            self.next_offset = next;
        }

        Ok(batch.records)
    }

    /// Commits the consumer's current `next_offset` cursor to PostgreSQL.
    pub async fn commit(&self) -> Result<u64, ClientError> {
        self.client
            .commit_offset(&self.config.group_id, &self.config.topic, self.next_offset)
            .await
    }

    /// Commits an explicit `next_offset` for this consumer group and updates the local cursor.
    pub async fn commit_offset(&mut self, next_offset: u64) -> Result<u64, ClientError> {
        let committed = self
            .client
            .commit_offset(&self.config.group_id, &self.config.topic, next_offset)
            .await?;
        self.next_offset = committed;
        Ok(committed)
    }

    /// Resets and persists the consumer group's offset to `Earliest`, `Latest`, or an explicit
    /// offset (enabling replay from any historical point in the log).
    pub async fn seek(&mut self, target: OffsetTarget) -> Result<u64, ClientError> {
        let resolved = self
            .client
            .reset_offset(&self.config.group_id, &self.config.topic, target)
            .await?;
        self.next_offset = resolved;
        Ok(resolved)
    }
}
