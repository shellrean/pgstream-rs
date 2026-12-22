use bytes::Bytes;
use pgstream_protocol::PublishMessage;
use serde::Serialize;

use crate::{ClientError, PgStreamClient, PublishAck};

/// High-level producer helper backed by a shared [`PgStreamClient`].
#[derive(Debug, Clone)]
pub struct Producer {
    client: PgStreamClient,
}

impl Producer {
    pub(crate) fn new(client: PgStreamClient) -> Self {
        Self { client }
    }

    /// Publishes a raw binary payload to `topic`.
    pub async fn send(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Bytes>,
    ) -> Result<PublishAck, ClientError> {
        self.client.send_raw(topic, payload).await
    }

    /// Publishes a raw binary payload to `topic`.
    pub async fn send_raw(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Bytes>,
    ) -> Result<PublishAck, ClientError> {
        self.client.send_raw(topic, payload).await
    }

    /// Publishes a UTF-8 text payload to `topic` with `content-type: text/plain; charset=utf-8`.
    pub async fn send_text(
        &self,
        topic: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<PublishAck, ClientError> {
        self.client.send_text(topic, text).await
    }

    /// Publishes a message with an explicit key and payload.
    pub async fn send_with_key(
        &self,
        topic: impl Into<String>,
        key: impl Into<Bytes>,
        payload: impl Into<Bytes>,
    ) -> Result<PublishAck, ClientError> {
        self.client
            .publish(topic, PublishMessage::new(payload).with_key(key))
            .await
    }

    /// Serializes `value` as JSON and publishes it with `content-type: application/json`.
    pub async fn send_json<T: Serialize>(
        &self,
        topic: impl Into<String>,
        value: &T,
    ) -> Result<PublishAck, ClientError> {
        self.client.send_json(topic, value).await
    }

    /// Serializes `value` as JSON and publishes it with a routing key and
    /// `content-type: application/json`.
    pub async fn send_json_with_key<T: Serialize>(
        &self,
        topic: impl Into<String>,
        key: impl AsRef<[u8]>,
        value: &T,
    ) -> Result<PublishAck, ClientError> {
        self.client.send_json_with_key(topic, key, value).await
    }

    /// Publishes a fully customized [`PublishMessage`] (key, headers, payload).
    pub async fn publish(
        &self,
        topic: impl Into<String>,
        message: PublishMessage,
    ) -> Result<PublishAck, ClientError> {
        self.client.publish(topic, message).await
    }

    /// Atomically publishes a batch of messages in one transaction.
    pub async fn publish_batch(
        &self,
        topic: impl Into<String>,
        messages: Vec<PublishMessage>,
    ) -> Result<PublishAck, ClientError> {
        self.client.publish_batch(topic, messages).await
    }
}
