use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::{
    FRAME_HEADER_LEN, OffsetTarget, PROTOCOL_MAGIC, PROTOCOL_VERSION, ProtocolError,
    PublishMessage, Record, ServerErrorCode, TopicInfo,
};

/// Wire opcodes for requests (`0x01..=0x7F`) and responses (`0x80..=0xFF`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OpCode {
    // Requests
    Ping = 0x01,
    CreateTopic = 0x02,
    DeleteTopic = 0x03,
    ListTopics = 0x04,
    TopicMetadata = 0x05,
    Publish = 0x06,
    Fetch = 0x07,
    CommitOffset = 0x08,
    GetOffset = 0x09,
    ResetOffset = 0x0A,

    // Responses
    Error = 0x80,
    Pong = 0x81,
    TopicCreated = 0x82,
    TopicDeleted = 0x83,
    TopicList = 0x84,
    TopicMetadataResp = 0x85,
    Published = 0x86,
    Fetched = 0x87,
    OffsetCommitted = 0x88,
    OffsetFetched = 0x89,
}

impl OpCode {
    /// Returns `true` if this opcode represents a client-to-server request.
    pub const fn is_request(self) -> bool {
        (self as u8) < 0x80
    }

    /// Returns `true` if this opcode represents a server-to-client response.
    pub const fn is_response(self) -> bool {
        (self as u8) >= 0x80
    }
}

impl TryFrom<u8> for OpCode {
    type Error = ProtocolError;

    fn try_from(value: u8) -> Result<Self, ProtocolError> {
        match value {
            0x01 => Ok(Self::Ping),
            0x02 => Ok(Self::CreateTopic),
            0x03 => Ok(Self::DeleteTopic),
            0x04 => Ok(Self::ListTopics),
            0x05 => Ok(Self::TopicMetadata),
            0x06 => Ok(Self::Publish),
            0x07 => Ok(Self::Fetch),
            0x08 => Ok(Self::CommitOffset),
            0x09 => Ok(Self::GetOffset),
            0x0A => Ok(Self::ResetOffset),
            0x80 => Ok(Self::Error),
            0x81 => Ok(Self::Pong),
            0x82 => Ok(Self::TopicCreated),
            0x83 => Ok(Self::TopicDeleted),
            0x84 => Ok(Self::TopicList),
            0x85 => Ok(Self::TopicMetadataResp),
            0x86 => Ok(Self::Published),
            0x87 => Ok(Self::Fetched),
            0x88 => Ok(Self::OffsetCommitted),
            0x89 => Ok(Self::OffsetFetched),
            other => Err(ProtocolError::UnknownOpCode(other)),
        }
    }
}

/// Client-to-server requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Ping,
    CreateTopic {
        name: String,
        retention_ms: Option<i64>,
        if_not_exists: bool,
    },
    DeleteTopic {
        name: String,
    },
    ListTopics,
    TopicMetadata {
        name: String,
    },
    Publish {
        topic: String,
        auto_create_topic: bool,
        messages: Vec<PublishMessage>,
    },
    Fetch {
        topic: String,
        offset: u64,
        max_messages: u32,
        wait_timeout_ms: u32,
    },
    CommitOffset {
        group_id: String,
        topic: String,
        next_offset: u64,
    },
    GetOffset {
        group_id: String,
        topic: String,
    },
    ResetOffset {
        group_id: String,
        topic: String,
        target: OffsetTarget,
    },
}

/// Server-to-client responses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Error {
        code: ServerErrorCode,
        message: String,
    },
    Pong {
        server_version: String,
    },
    TopicCreated {
        topic: TopicInfo,
    },
    TopicDeleted {
        deleted: bool,
    },
    TopicList {
        topics: Vec<TopicInfo>,
    },
    TopicMetadata {
        topic: TopicInfo,
    },
    Published {
        base_offset: u64,
        count: u32,
    },
    Fetched {
        topic: String,
        high_watermark: u64,
        records: Vec<Record>,
    },
    OffsetCommitted {
        group_id: String,
        topic: String,
        next_offset: u64,
    },
    OffsetFetched {
        group_id: String,
        topic: String,
        next_offset: Option<u64>,
    },
}

/// A framed request envelope with correlation ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestFrame {
    pub correlation_id: u32,
    pub request: Request,
}

/// A framed response envelope with correlation ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseFrame {
    pub correlation_id: u32,
    pub response: Response,
}

/// Decoded raw frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: u8,
    pub opcode: OpCode,
    pub correlation_id: u32,
    pub body_len: u32,
}

impl FrameHeader {
    pub fn decode(buf: &[u8; FRAME_HEADER_LEN]) -> Result<Self, ProtocolError> {
        let magic = [buf[0], buf[1]];
        if magic != PROTOCOL_MAGIC {
            return Err(ProtocolError::InvalidMagic(magic));
        }
        let version = buf[2];
        if version != PROTOCOL_VERSION {
            return Err(ProtocolError::UnsupportedVersion(version));
        }
        let opcode = OpCode::try_from(buf[3])?;
        let correlation_id = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let body_len = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);

        Ok(Self {
            version,
            opcode,
            correlation_id,
            body_len,
        })
    }

    pub fn encode(&self, out: &mut BytesMut) {
        out.put_slice(&PROTOCOL_MAGIC);
        out.put_u8(self.version);
        out.put_u8(self.opcode as u8);
        out.put_u32(self.correlation_id);
        out.put_u32(self.body_len);
    }
}

impl Request {
    pub fn opcode(&self) -> OpCode {
        match self {
            Self::Ping => OpCode::Ping,
            Self::CreateTopic { .. } => OpCode::CreateTopic,
            Self::DeleteTopic { .. } => OpCode::DeleteTopic,
            Self::ListTopics => OpCode::ListTopics,
            Self::TopicMetadata { .. } => OpCode::TopicMetadata,
            Self::Publish { .. } => OpCode::Publish,
            Self::Fetch { .. } => OpCode::Fetch,
            Self::CommitOffset { .. } => OpCode::CommitOffset,
            Self::GetOffset { .. } => OpCode::GetOffset,
            Self::ResetOffset { .. } => OpCode::ResetOffset,
        }
    }

    pub fn encode_body(&self, out: &mut BytesMut) -> Result<(), ProtocolError> {
        match self {
            Self::Ping | Self::ListTopics => {}
            Self::CreateTopic {
                name,
                retention_ms,
                if_not_exists,
            } => {
                put_string(out, name)?;
                put_opt_i64(out, *retention_ms);
                put_bool(out, *if_not_exists);
            }
            Self::DeleteTopic { name } | Self::TopicMetadata { name } => {
                put_string(out, name)?;
            }
            Self::Publish {
                topic,
                auto_create_topic,
                messages,
            } => {
                put_string(out, topic)?;
                put_bool(out, *auto_create_topic);
                put_u32_len(out, messages.len())?;
                for msg in messages {
                    put_opt_bytes(out, msg.key.as_ref())?;
                    put_bytes(out, &msg.payload)?;
                    put_headers(out, &msg.headers)?;
                }
            }
            Self::Fetch {
                topic,
                offset,
                max_messages,
                wait_timeout_ms,
            } => {
                put_string(out, topic)?;
                out.put_u64(*offset);
                out.put_u32(*max_messages);
                out.put_u32(*wait_timeout_ms);
            }
            Self::CommitOffset {
                group_id,
                topic,
                next_offset,
            } => {
                put_string(out, group_id)?;
                put_string(out, topic)?;
                out.put_u64(*next_offset);
            }
            Self::GetOffset { group_id, topic } => {
                put_string(out, group_id)?;
                put_string(out, topic)?;
            }
            Self::ResetOffset {
                group_id,
                topic,
                target,
            } => {
                put_string(out, group_id)?;
                put_string(out, topic)?;
                match target {
                    OffsetTarget::Earliest => out.put_u8(0),
                    OffsetTarget::Latest => out.put_u8(1),
                    OffsetTarget::Explicit(offset) => {
                        out.put_u8(2);
                        out.put_u64(*offset);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn decode_body(opcode: OpCode, mut buf: Bytes) -> Result<Self, ProtocolError> {
        let req = match opcode {
            OpCode::Ping => Self::Ping,
            OpCode::CreateTopic => {
                let name = get_string(&mut buf, "CreateTopic.name")?;
                let retention_ms = get_opt_i64(&mut buf, "CreateTopic.retention_ms")?;
                let if_not_exists = get_bool(&mut buf, "CreateTopic.if_not_exists")?;
                Self::CreateTopic {
                    name,
                    retention_ms,
                    if_not_exists,
                }
            }
            OpCode::DeleteTopic => {
                let name = get_string(&mut buf, "DeleteTopic.name")?;
                Self::DeleteTopic { name }
            }
            OpCode::ListTopics => Self::ListTopics,
            OpCode::TopicMetadata => {
                let name = get_string(&mut buf, "TopicMetadata.name")?;
                Self::TopicMetadata { name }
            }
            OpCode::Publish => {
                let topic = get_string(&mut buf, "Publish.topic")?;
                let auto_create_topic = get_bool(&mut buf, "Publish.auto_create_topic")?;
                let count = get_checked_count(
                    &mut buf,
                    MIN_PUBLISH_MESSAGE_BYTES,
                    "Publish.count",
                    "Publish.messages",
                )?;
                let mut messages = Vec::with_capacity(count.min(MAX_PREALLOC_ITEMS));
                for _ in 0..count {
                    let key = get_opt_bytes(&mut buf, "PublishMessage.key")?;
                    let payload = get_bytes(&mut buf, "PublishMessage.payload")?;
                    let headers = get_headers(&mut buf, "PublishMessage.headers")?;
                    messages.push(PublishMessage {
                        key,
                        payload,
                        headers,
                    });
                }
                Self::Publish {
                    topic,
                    auto_create_topic,
                    messages,
                }
            }
            OpCode::Fetch => {
                let topic = get_string(&mut buf, "Fetch.topic")?;
                let offset = get_u64(&mut buf, "Fetch.offset")?;
                let max_messages = get_u32(&mut buf, "Fetch.max_messages")?;
                let wait_timeout_ms = get_u32(&mut buf, "Fetch.wait_timeout_ms")?;
                Self::Fetch {
                    topic,
                    offset,
                    max_messages,
                    wait_timeout_ms,
                }
            }
            OpCode::CommitOffset => {
                let group_id = get_string(&mut buf, "CommitOffset.group_id")?;
                let topic = get_string(&mut buf, "CommitOffset.topic")?;
                let next_offset = get_u64(&mut buf, "CommitOffset.next_offset")?;
                Self::CommitOffset {
                    group_id,
                    topic,
                    next_offset,
                }
            }
            OpCode::GetOffset => {
                let group_id = get_string(&mut buf, "GetOffset.group_id")?;
                let topic = get_string(&mut buf, "GetOffset.topic")?;
                Self::GetOffset { group_id, topic }
            }
            OpCode::ResetOffset => {
                let group_id = get_string(&mut buf, "ResetOffset.group_id")?;
                let topic = get_string(&mut buf, "ResetOffset.topic")?;
                let tag = get_u8(&mut buf, "ResetOffset.target")?;
                let target = match tag {
                    0 => OffsetTarget::Earliest,
                    1 => OffsetTarget::Latest,
                    2 => OffsetTarget::Explicit(get_u64(&mut buf, "ResetOffset.offset")?),
                    other => {
                        return Err(ProtocolError::InvalidDiscriminant {
                            context: "OffsetTarget",
                            value: other,
                        });
                    }
                };
                Self::ResetOffset {
                    group_id,
                    topic,
                    target,
                }
            }
            other => return Err(ProtocolError::UnknownOpCode(other as u8)),
        };

        if buf.has_remaining() {
            return Err(ProtocolError::TrailingBytes(buf.remaining()));
        }
        Ok(req)
    }
}

impl Response {
    pub fn opcode(&self) -> OpCode {
        match self {
            Self::Error { .. } => OpCode::Error,
            Self::Pong { .. } => OpCode::Pong,
            Self::TopicCreated { .. } => OpCode::TopicCreated,
            Self::TopicDeleted { .. } => OpCode::TopicDeleted,
            Self::TopicList { .. } => OpCode::TopicList,
            Self::TopicMetadata { .. } => OpCode::TopicMetadataResp,
            Self::Published { .. } => OpCode::Published,
            Self::Fetched { .. } => OpCode::Fetched,
            Self::OffsetCommitted { .. } => OpCode::OffsetCommitted,
            Self::OffsetFetched { .. } => OpCode::OffsetFetched,
        }
    }

    pub fn encode_body(&self, out: &mut BytesMut) -> Result<(), ProtocolError> {
        match self {
            Self::Error { code, message } => {
                out.put_u16(*code as u16);
                put_string(out, message)?;
            }
            Self::Pong { server_version } => {
                put_string(out, server_version)?;
            }
            Self::TopicCreated { topic } | Self::TopicMetadata { topic } => {
                put_topic_info(out, topic)?;
            }
            Self::TopicDeleted { deleted } => {
                put_bool(out, *deleted);
            }
            Self::TopicList { topics } => {
                put_u32_len(out, topics.len())?;
                for topic in topics {
                    put_topic_info(out, topic)?;
                }
            }
            Self::Published { base_offset, count } => {
                out.put_u64(*base_offset);
                out.put_u32(*count);
            }
            Self::Fetched {
                topic,
                high_watermark,
                records,
            } => {
                put_string(out, topic)?;
                out.put_u64(*high_watermark);
                put_u32_len(out, records.len())?;
                for record in records {
                    out.put_u64(record.offset);
                    out.put_i64(record.timestamp_ms);
                    put_opt_bytes(out, record.key.as_ref())?;
                    put_bytes(out, &record.payload)?;
                    put_headers(out, &record.headers)?;
                }
            }
            Self::OffsetCommitted {
                group_id,
                topic,
                next_offset,
            } => {
                put_string(out, group_id)?;
                put_string(out, topic)?;
                out.put_u64(*next_offset);
            }
            Self::OffsetFetched {
                group_id,
                topic,
                next_offset,
            } => {
                put_string(out, group_id)?;
                put_string(out, topic)?;
                put_opt_u64(out, *next_offset);
            }
        }
        Ok(())
    }

    pub fn decode_body(opcode: OpCode, mut buf: Bytes) -> Result<Self, ProtocolError> {
        let resp = match opcode {
            OpCode::Error => {
                let code = ServerErrorCode::from_u16(get_u16(&mut buf, "Error.code")?);
                let message = get_string(&mut buf, "Error.message")?;
                Self::Error { code, message }
            }
            OpCode::Pong => {
                let server_version = get_string(&mut buf, "Pong.server_version")?;
                Self::Pong { server_version }
            }
            OpCode::TopicCreated => {
                let topic = get_topic_info(&mut buf)?;
                Self::TopicCreated { topic }
            }
            OpCode::TopicDeleted => {
                let deleted = get_bool(&mut buf, "TopicDeleted.deleted")?;
                Self::TopicDeleted { deleted }
            }
            OpCode::TopicList => {
                let count = get_checked_count(
                    &mut buf,
                    MIN_TOPIC_INFO_BYTES,
                    "TopicList.count",
                    "TopicList.topics",
                )?;
                let mut topics = Vec::with_capacity(count.min(MAX_PREALLOC_ITEMS));
                for _ in 0..count {
                    topics.push(get_topic_info(&mut buf)?);
                }
                Self::TopicList { topics }
            }
            OpCode::TopicMetadataResp => {
                let topic = get_topic_info(&mut buf)?;
                Self::TopicMetadata { topic }
            }
            OpCode::Published => {
                let base_offset = get_u64(&mut buf, "Published.base_offset")?;
                let count = get_u32(&mut buf, "Published.count")?;
                Self::Published { base_offset, count }
            }
            OpCode::Fetched => {
                let topic = get_string(&mut buf, "Fetched.topic")?;
                let high_watermark = get_u64(&mut buf, "Fetched.high_watermark")?;
                let count = get_checked_count(
                    &mut buf,
                    MIN_RECORD_BYTES,
                    "Fetched.count",
                    "Fetched.records",
                )?;
                let mut records = Vec::with_capacity(count.min(MAX_PREALLOC_ITEMS));
                for _ in 0..count {
                    let offset = get_u64(&mut buf, "Record.offset")?;
                    let timestamp_ms = get_i64(&mut buf, "Record.timestamp_ms")?;
                    let key = get_opt_bytes(&mut buf, "Record.key")?;
                    let payload = get_bytes(&mut buf, "Record.payload")?;
                    let headers = get_headers(&mut buf, "Record.headers")?;
                    records.push(Record {
                        offset,
                        timestamp_ms,
                        key,
                        payload,
                        headers,
                    });
                }
                Self::Fetched {
                    topic,
                    high_watermark,
                    records,
                }
            }
            OpCode::OffsetCommitted => {
                let group_id = get_string(&mut buf, "OffsetCommitted.group_id")?;
                let topic = get_string(&mut buf, "OffsetCommitted.topic")?;
                let next_offset = get_u64(&mut buf, "OffsetCommitted.next_offset")?;
                Self::OffsetCommitted {
                    group_id,
                    topic,
                    next_offset,
                }
            }
            OpCode::OffsetFetched => {
                let group_id = get_string(&mut buf, "OffsetFetched.group_id")?;
                let topic = get_string(&mut buf, "OffsetFetched.topic")?;
                let next_offset = get_opt_u64(&mut buf, "OffsetFetched.next_offset")?;
                Self::OffsetFetched {
                    group_id,
                    topic,
                    next_offset,
                }
            }
            other => return Err(ProtocolError::UnknownOpCode(other as u8)),
        };

        if buf.has_remaining() {
            return Err(ProtocolError::TrailingBytes(buf.remaining()));
        }
        Ok(resp)
    }
}

// Minimum encoded byte widths used to reject impossible counts before allocation.
const MIN_PUBLISH_MESSAGE_BYTES: usize = 1 + 4 + 2;
const MIN_TOPIC_INFO_BYTES: usize = 4 + 8 + 8 + 1 + 8;
const MIN_RECORD_BYTES: usize = 8 + 8 + 1 + 4 + 2;
const MIN_HEADER_ENTRY_BYTES: usize = 4 + 4;
const MAX_PREALLOC_ITEMS: usize = 1024;

// --- Encoding helpers ---

fn put_u32_len(out: &mut BytesMut, len: usize) -> Result<(), ProtocolError> {
    let len_u32 = u32::try_from(len).map_err(|_| ProtocolError::FrameTooLarge {
        len,
        max: u32::MAX as usize,
    })?;
    out.put_u32(len_u32);
    Ok(())
}

fn put_bool(out: &mut BytesMut, value: bool) {
    out.put_u8(u8::from(value));
}

fn put_string(out: &mut BytesMut, value: &str) -> Result<(), ProtocolError> {
    put_u32_len(out, value.len())?;
    out.put_slice(value.as_bytes());
    Ok(())
}

fn put_bytes(out: &mut BytesMut, value: &[u8]) -> Result<(), ProtocolError> {
    put_u32_len(out, value.len())?;
    out.put_slice(value);
    Ok(())
}

fn put_opt_bytes(out: &mut BytesMut, value: Option<&Bytes>) -> Result<(), ProtocolError> {
    match value {
        None => out.put_u8(0),
        Some(b) => {
            out.put_u8(1);
            put_bytes(out, b)?;
        }
    }
    Ok(())
}

fn put_opt_i64(out: &mut BytesMut, value: Option<i64>) {
    match value {
        None => out.put_u8(0),
        Some(v) => {
            out.put_u8(1);
            out.put_i64(v);
        }
    }
}

fn put_opt_u64(out: &mut BytesMut, value: Option<u64>) {
    match value {
        None => out.put_u8(0),
        Some(v) => {
            out.put_u8(1);
            out.put_u64(v);
        }
    }
}

fn put_headers(
    out: &mut BytesMut,
    headers: &BTreeMap<String, String>,
) -> Result<(), ProtocolError> {
    let count = u16::try_from(headers.len()).map_err(|_| ProtocolError::FrameTooLarge {
        len: headers.len(),
        max: u16::MAX as usize,
    })?;
    out.put_u16(count);
    for (k, v) in headers {
        put_string(out, k)?;
        put_string(out, v)?;
    }
    Ok(())
}

fn put_topic_info(out: &mut BytesMut, topic: &TopicInfo) -> Result<(), ProtocolError> {
    put_string(out, &topic.name)?;
    out.put_u64(topic.earliest_offset);
    out.put_u64(topic.next_offset);
    put_opt_i64(out, topic.retention_ms);
    out.put_i64(topic.created_at_ms);
    Ok(())
}

// --- Decoding helpers ---

fn get_checked_count(
    buf: &mut Bytes,
    min_item_bytes: usize,
    count_context: &'static str,
    items_context: &'static str,
) -> Result<usize, ProtocolError> {
    let raw_count = get_u32(buf, count_context)?;
    let count = usize::try_from(raw_count).map_err(|_| ProtocolError::UnexpectedEof {
        context: items_context,
    })?;
    if count > buf.remaining() / min_item_bytes {
        return Err(ProtocolError::UnexpectedEof {
            context: items_context,
        });
    }
    Ok(count)
}

fn ensure_remaining(
    buf: &Bytes,
    needed: usize,
    context: &'static str,
) -> Result<(), ProtocolError> {
    if buf.remaining() < needed {
        Err(ProtocolError::UnexpectedEof { context })
    } else {
        Ok(())
    }
}

fn get_u8(buf: &mut Bytes, context: &'static str) -> Result<u8, ProtocolError> {
    ensure_remaining(buf, 1, context)?;
    Ok(buf.get_u8())
}

fn get_u16(buf: &mut Bytes, context: &'static str) -> Result<u16, ProtocolError> {
    ensure_remaining(buf, 2, context)?;
    Ok(buf.get_u16())
}

fn get_u32(buf: &mut Bytes, context: &'static str) -> Result<u32, ProtocolError> {
    ensure_remaining(buf, 4, context)?;
    Ok(buf.get_u32())
}

fn get_u64(buf: &mut Bytes, context: &'static str) -> Result<u64, ProtocolError> {
    ensure_remaining(buf, 8, context)?;
    Ok(buf.get_u64())
}

fn get_i64(buf: &mut Bytes, context: &'static str) -> Result<i64, ProtocolError> {
    ensure_remaining(buf, 8, context)?;
    Ok(buf.get_i64())
}

fn get_bool(buf: &mut Bytes, context: &'static str) -> Result<bool, ProtocolError> {
    match get_u8(buf, context)? {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(ProtocolError::InvalidDiscriminant {
            context,
            value: other,
        }),
    }
}

fn get_bytes(buf: &mut Bytes, context: &'static str) -> Result<Bytes, ProtocolError> {
    let raw_len = get_u32(buf, context)?;
    let len = usize::try_from(raw_len).map_err(|_| ProtocolError::UnexpectedEof { context })?;
    ensure_remaining(buf, len, context)?;
    Ok(buf.split_to(len))
}

fn get_opt_bytes(buf: &mut Bytes, context: &'static str) -> Result<Option<Bytes>, ProtocolError> {
    match get_u8(buf, context)? {
        0 => Ok(None),
        1 => Ok(Some(get_bytes(buf, context)?)),
        other => Err(ProtocolError::InvalidDiscriminant {
            context,
            value: other,
        }),
    }
}

fn get_string(buf: &mut Bytes, context: &'static str) -> Result<String, ProtocolError> {
    let raw = get_bytes(buf, context)?;
    String::from_utf8(raw.to_vec()).map_err(|source| ProtocolError::InvalidUtf8 { context, source })
}

fn get_opt_i64(buf: &mut Bytes, context: &'static str) -> Result<Option<i64>, ProtocolError> {
    match get_u8(buf, context)? {
        0 => Ok(None),
        1 => Ok(Some(get_i64(buf, context)?)),
        other => Err(ProtocolError::InvalidDiscriminant {
            context,
            value: other,
        }),
    }
}

fn get_opt_u64(buf: &mut Bytes, context: &'static str) -> Result<Option<u64>, ProtocolError> {
    match get_u8(buf, context)? {
        0 => Ok(None),
        1 => Ok(Some(get_u64(buf, context)?)),
        other => Err(ProtocolError::InvalidDiscriminant {
            context,
            value: other,
        }),
    }
}

fn get_headers(
    buf: &mut Bytes,
    context: &'static str,
) -> Result<BTreeMap<String, String>, ProtocolError> {
    let count = usize::from(get_u16(buf, context)?);
    if count > buf.remaining() / MIN_HEADER_ENTRY_BYTES {
        return Err(ProtocolError::UnexpectedEof { context });
    }
    let mut map = BTreeMap::new();
    for _ in 0..count {
        let k = get_string(buf, context)?;
        let v = get_string(buf, context)?;
        map.insert(k, v);
    }
    Ok(map)
}

fn get_topic_info(buf: &mut Bytes) -> Result<TopicInfo, ProtocolError> {
    let name = get_string(buf, "TopicInfo.name")?;
    let earliest_offset = get_u64(buf, "TopicInfo.earliest_offset")?;
    let next_offset = get_u64(buf, "TopicInfo.next_offset")?;
    let retention_ms = get_opt_i64(buf, "TopicInfo.retention_ms")?;
    let created_at_ms = get_i64(buf, "TopicInfo.created_at_ms")?;
    Ok(TopicInfo {
        name,
        earliest_offset,
        next_offset,
        retention_ms,
        created_at_ms,
    })
}
