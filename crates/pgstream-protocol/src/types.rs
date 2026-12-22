use std::collections::BTreeMap;

use bytes::Bytes;

use crate::ProtocolError;

/// Protocol magic bytes (`"PG"`).
pub const PROTOCOL_MAGIC: [u8; 2] = *b"PG";

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u8 = 1;

/// Fixed frame header size in bytes:
/// magic (2) + version (1) + opcode (1) + correlation_id (4) + body_len (4).
pub const FRAME_HEADER_LEN: usize = 12;

/// Default maximum frame payload size (16 MiB).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// Maximum length for topic names and consumer group IDs.
pub const MAX_IDENTIFIER_LEN: usize = 255;

/// Maximum allowed topic retention duration in milliseconds (100 years).
///
/// Bounded to prevent PostgreSQL `INTERVAL` and signed 64-bit timestamp overflow
/// during retention cleanup. Use `None` for indefinite retention.
pub const MAX_RETENTION_MS: i64 = 100 * 365 * 24 * 60 * 60 * 1_000;

/// Validates a topic name or consumer group identifier.
///
/// Allowed characters: ASCII alphanumeric, `-`, `_`, `.`. Must be non-empty and <= 255 bytes.
pub fn validate_identifier(name: &str) -> Result<(), ProtocolError> {
    if name.is_empty() || name.len() > MAX_IDENTIFIER_LEN {
        return Err(ProtocolError::InvalidIdentifier(format!(
            "identifier length must be between 1 and {MAX_IDENTIFIER_LEN}, got {}",
            name.len()
        )));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ProtocolError::InvalidIdentifier(format!(
            "identifier '{name}' contains invalid characters (allowed: A-Z, a-z, 0-9, '-', '_', '.')"
        )));
    }
    Ok(())
}

/// Metadata describing a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicInfo {
    pub name: String,
    /// Lowest currently retained offset (equals `next_offset` when empty).
    pub earliest_offset: u64,
    /// Next offset that will be assigned to the next published message (high watermark).
    pub next_offset: u64,
    /// Optional retention duration in milliseconds (`None` = retain indefinitely).
    pub retention_ms: Option<i64>,
    /// Topic creation timestamp in milliseconds since Unix epoch.
    pub created_at_ms: i64,
}

/// A message to be published to a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishMessage {
    pub key: Option<Bytes>,
    pub payload: Bytes,
    pub headers: BTreeMap<String, String>,
}

impl PublishMessage {
    /// Creates a new message with the given binary payload.
    pub fn new(payload: impl Into<Bytes>) -> Self {
        Self {
            key: None,
            payload: payload.into(),
            headers: BTreeMap::new(),
        }
    }

    /// Attaches an optional routing/ordering key.
    pub fn with_key(mut self, key: impl Into<Bytes>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Adds a key-value header to the message.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    /// Replaces all headers.
    pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Self {
        self.headers = headers;
        self
    }
}

/// A persisted record fetched from a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub timestamp_ms: i64,
    pub key: Option<Bytes>,
    pub payload: Bytes,
    pub headers: BTreeMap<String, String>,
}

/// Target position when resetting a consumer group's offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetTarget {
    /// Earliest available offset in the topic.
    Earliest,
    /// Latest (high watermark / next_offset) in the topic.
    Latest,
    /// Explicit 0-based offset.
    Explicit(u64),
}

/// Structured server error codes returned over the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum ServerErrorCode {
    InvalidRequest = 1,
    TopicNotFound = 2,
    TopicAlreadyExists = 3,
    Internal = 4,
    ProtocolError = 5,
}

impl ServerErrorCode {
    pub fn from_u16(value: u16) -> Self {
        match value {
            1 => Self::InvalidRequest,
            2 => Self::TopicNotFound,
            3 => Self::TopicAlreadyExists,
            5 => Self::ProtocolError,
            _ => Self::Internal,
        }
    }
}
