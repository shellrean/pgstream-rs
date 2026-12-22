//! Binary wire protocol, framing codec, and shared domain types for `pgstream`.
//!
//! `pgstream-protocol` defines the versioned TCP protocol spoken between
//! `pgstream-server` brokers and client libraries. It is intentionally minimal,
//! self-contained, and uses [`bytes::Bytes`] for zero-copy payload and key
//! slicing during decoding.
//!
//! # Wire Frame Layout (v1)
//!
//! Every request and response travels as a big-endian length-prefixed frame with
//! a fixed 12-byte [`FrameHeader`] ([`FRAME_HEADER_LEN`]):
//!
//! ```text
//!  0      1      2      3      4      5      6      7      8      9     10     11
//! +------+------+------+------+------+------+------+------+------+------+------+------+
//! | 'P'  | 'G'  | ver  |  op  |      correlation_id       |         body_len          |
//! +------+------+------+------+------+------+------+------+------+------+------+------+
//! |                               body (body_len bytes)                               |
//! +-----------------------------------------------------------------------------------+
//! ```
//!
//! - **magic** (`2` bytes): ASCII `"PG"` ([`PROTOCOL_MAGIC`]).
//! - **ver** (`1` byte): Protocol version, currently `1` ([`PROTOCOL_VERSION`]).
//! - **op** (`1` byte): [`OpCode`] identifying the request (`0x01..=0x0A`) or
//!   response (`0x80..=0x89`).
//! - **correlation_id** (`4` bytes, `u32`): Client-assigned ID echoed verbatim
//!   in the matching [`ResponseFrame`] to support full-duplex pipelining.
//! - **body_len** (`4` bytes, `u32`): Byte length of the following body, bounded
//!   by `max_frame_size` (default [`DEFAULT_MAX_FRAME_SIZE`], 16 MiB).
//!
//! # OpCodes
//!
//! | Direction | OpCode | Name |
//! |-----------|--------|------|
//! | Request | `0x01` | [`OpCode::Ping`] |
//! | Request | `0x02` | [`OpCode::CreateTopic`] |
//! | Request | `0x03` | [`OpCode::DeleteTopic`] |
//! | Request | `0x04` | [`OpCode::ListTopics`] |
//! | Request | `0x05` | [`OpCode::TopicMetadata`] |
//! | Request | `0x06` | [`OpCode::Publish`] |
//! | Request | `0x07` | [`OpCode::Fetch`] |
//! | Request | `0x08` | [`OpCode::CommitOffset`] |
//! | Request | `0x09` | [`OpCode::GetOffset`] |
//! | Request | `0x0A` | [`OpCode::ResetOffset`] |
//! | Response | `0x80` | [`OpCode::Error`] (carries [`ServerErrorCode`]) |
//! | Response | `0x81` | [`OpCode::Pong`] |
//! | Response | `0x82` | [`OpCode::TopicCreated`] |
//! | Response | `0x83` | [`OpCode::TopicDeleted`] |
//! | Response | `0x84` | [`OpCode::TopicList`] |
//! | Response | `0x85` | [`OpCode::TopicMetadataResp`] |
//! | Response | `0x86` | [`OpCode::Published`] |
//! | Response | `0x87` | [`OpCode::Fetched`] |
//! | Response | `0x88` | [`OpCode::OffsetCommitted`] |
//! | Response | `0x89` | [`OpCode::OffsetFetched`] |
//!
//! # Safety & Framing Hardening
//!
//! - **Zero-copy slicing**: Decoded keys and payloads in [`PublishMessage`] and
//!   [`Record`] are zero-copy [`bytes::Bytes`] slices carved from the received
//!   frame buffer.
//! - **Bounded allocation**: [`read_request_frame`] and [`read_response_frame`]
//!   validate opcode direction before reading the body and grow read buffers
//!   incrementally rather than pre-allocating `body_len` up front.
//! - **Checked lengths & counts**: Encoders use checked `u32::try_from` conversions,
//!   decoders validate collection counts against remaining bytes before allocating,
//!   and trailing bytes are rejected with [`ProtocolError::TrailingBytes`].
//! - **Domain limits**: Topic and consumer group names are checked with
//!   [`validate_identifier`] (up to [`MAX_IDENTIFIER_LEN`] bytes), and topic
//!   retention durations are bounded by [`MAX_RETENTION_MS`].
//!
//! # Example: Encoding and Decoding a Request Frame
//!
//! ```rust
//! use pgstream_protocol::{
//!     DEFAULT_MAX_FRAME_SIZE, FRAME_HEADER_LEN, FrameHeader, PublishMessage, Request,
//!     RequestFrame, encode_request_frame, validate_identifier,
//! };
//!
//! // Validate topic identifier before publishing.
//! validate_identifier("orders.v1")?;
//!
//! let frame = RequestFrame {
//!     correlation_id: 7,
//!     request: Request::Publish {
//!         topic: "orders.v1".to_string(),
//!         auto_create_topic: true,
//!         messages: vec![
//!             PublishMessage::new(br#"{"order_id":42}"#.as_slice())
//!                 .with_key("order-42")
//!                 .with_header("content-type", "application/json"),
//!         ],
//!     },
//! };
//!
//! // Encode into a 12-byte big-endian header + binary body.
//! let wire = encode_request_frame(&frame, DEFAULT_MAX_FRAME_SIZE)?;
//! assert!(wire.len() > FRAME_HEADER_LEN);
//!
//! // Decode the header and body back into a Request.
//! let header_bytes: [u8; FRAME_HEADER_LEN] = wire[..FRAME_HEADER_LEN].try_into().unwrap();
//! let header = FrameHeader::decode(&header_bytes)?;
//! assert_eq!(header.correlation_id, 7);
//!
//! let decoded = Request::decode_body(header.opcode, wire.slice(FRAME_HEADER_LEN..))?;
//! assert_eq!(decoded, frame.request);
//! # Ok::<(), pgstream_protocol::ProtocolError>(())
//! ```

pub mod codec;
pub mod error;
pub mod frame;
pub mod types;

pub use codec::{
    encode_request_frame, encode_response_frame, read_request_frame, read_response_frame,
    write_request_frame, write_response_frame,
};
pub use error::ProtocolError;
pub use frame::{FrameHeader, OpCode, Request, RequestFrame, Response, ResponseFrame};
pub use types::{
    DEFAULT_MAX_FRAME_SIZE, FRAME_HEADER_LEN, MAX_IDENTIFIER_LEN, MAX_RETENTION_MS, OffsetTarget,
    PROTOCOL_MAGIC, PROTOCOL_VERSION, PublishMessage, Record, ServerErrorCode, TopicInfo,
    validate_identifier,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bytes::Bytes;
    use tokio::io::duplex;

    use super::*;

    #[tokio::test]
    async fn roundtrip_all_requests() {
        let requests = vec![
            Request::Ping,
            Request::CreateTopic {
                name: "orders.v1".to_string(),
                retention_ms: Some(86_400_000),
                if_not_exists: true,
            },
            Request::DeleteTopic {
                name: "orders.v1".to_string(),
            },
            Request::ListTopics,
            Request::TopicMetadata {
                name: "orders.v1".to_string(),
            },
            Request::Publish {
                topic: "orders.v1".to_string(),
                auto_create_topic: true,
                messages: vec![
                    PublishMessage::new("hello")
                        .with_key("k1")
                        .with_header("content-type", "text/plain"),
                    PublishMessage::new(vec![0u8, 1, 2, 255]),
                ],
            },
            Request::Fetch {
                topic: "orders.v1".to_string(),
                offset: 42,
                max_messages: 100,
                wait_timeout_ms: 5000,
            },
            Request::CommitOffset {
                group_id: "billing".to_string(),
                topic: "orders.v1".to_string(),
                next_offset: 100,
            },
            Request::GetOffset {
                group_id: "billing".to_string(),
                topic: "orders.v1".to_string(),
            },
            Request::ResetOffset {
                group_id: "billing".to_string(),
                topic: "orders.v1".to_string(),
                target: OffsetTarget::Earliest,
            },
            Request::ResetOffset {
                group_id: "billing".to_string(),
                topic: "orders.v1".to_string(),
                target: OffsetTarget::Latest,
            },
            Request::ResetOffset {
                group_id: "billing".to_string(),
                topic: "orders.v1".to_string(),
                target: OffsetTarget::Explicit(7),
            },
        ];

        let (mut client, mut server) = duplex(64 * 1024);
        for (i, req) in requests.into_iter().enumerate() {
            let frame = RequestFrame {
                correlation_id: i as u32 + 1,
                request: req,
            };
            write_request_frame(&mut client, &frame, DEFAULT_MAX_FRAME_SIZE)
                .await
                .unwrap();
            let decoded = read_request_frame(&mut server, DEFAULT_MAX_FRAME_SIZE)
                .await
                .unwrap();
            assert_eq!(frame, decoded);
        }
    }

    #[tokio::test]
    async fn roundtrip_all_responses() {
        let mut headers = BTreeMap::new();
        headers.insert("trace-id".to_string(), "abc-123".to_string());

        let topic = TopicInfo {
            name: "events".to_string(),
            earliest_offset: 0,
            next_offset: 12,
            retention_ms: None,
            created_at_ms: 1_700_000_000_000,
        };

        let responses = vec![
            Response::Error {
                code: ServerErrorCode::TopicNotFound,
                message: "topic 'missing' not found".to_string(),
            },
            Response::Pong {
                server_version: "0.1.0".to_string(),
            },
            Response::TopicCreated {
                topic: topic.clone(),
            },
            Response::TopicDeleted { deleted: true },
            Response::TopicList {
                topics: vec![topic.clone()],
            },
            Response::TopicMetadata { topic },
            Response::Published {
                base_offset: 10,
                count: 2,
            },
            Response::Fetched {
                topic: "events".to_string(),
                high_watermark: 12,
                records: vec![Record {
                    offset: 10,
                    timestamp_ms: 1_700_000_001_000,
                    key: Some(Bytes::from_static(b"user-1")),
                    payload: Bytes::from_static(b"{\"ok\":true}"),
                    headers,
                }],
            },
            Response::OffsetCommitted {
                group_id: "g1".to_string(),
                topic: "events".to_string(),
                next_offset: 11,
            },
            Response::OffsetFetched {
                group_id: "g1".to_string(),
                topic: "events".to_string(),
                next_offset: Some(11),
            },
            Response::OffsetFetched {
                group_id: "g2".to_string(),
                topic: "events".to_string(),
                next_offset: None,
            },
        ];

        let (mut server, mut client) = duplex(64 * 1024);
        for (i, resp) in responses.into_iter().enumerate() {
            let frame = ResponseFrame {
                correlation_id: i as u32 + 100,
                response: resp,
            };
            write_response_frame(&mut server, &frame, DEFAULT_MAX_FRAME_SIZE)
                .await
                .unwrap();
            let decoded = read_response_frame(&mut client, DEFAULT_MAX_FRAME_SIZE)
                .await
                .unwrap();
            assert_eq!(frame, decoded);
        }
    }

    #[test]
    fn identifier_validation_works() {
        assert!(validate_identifier("orders").is_ok());
        assert!(validate_identifier("orders.v1-prod_us").is_ok());
        assert!(validate_identifier("a").is_ok());
        assert!(validate_identifier(&"a".repeat(MAX_IDENTIFIER_LEN)).is_ok());
        assert!(validate_identifier("").is_err());
        assert!(validate_identifier("bad topic").is_err());
        assert!(validate_identifier("bad/topic").is_err());
        assert!(validate_identifier("tøpic").is_err());
        assert!(validate_identifier("bad\0topic").is_err());
        assert!(validate_identifier(&"a".repeat(MAX_IDENTIFIER_LEN + 1)).is_err());
    }

    #[test]
    fn rejects_invalid_magic_and_version() {
        let mut bad_magic = [0u8; FRAME_HEADER_LEN];
        bad_magic[0] = b'X';
        bad_magic[1] = b'Y';
        assert!(matches!(
            FrameHeader::decode(&bad_magic),
            Err(ProtocolError::InvalidMagic([b'X', b'Y']))
        ));

        let mut bad_ver = [0u8; FRAME_HEADER_LEN];
        bad_ver[0] = b'P';
        bad_ver[1] = b'G';
        bad_ver[2] = 99;
        assert!(matches!(
            FrameHeader::decode(&bad_ver),
            Err(ProtocolError::UnsupportedVersion(99))
        ));

        let mut bad_op = [0u8; FRAME_HEADER_LEN];
        bad_op[0] = b'P';
        bad_op[1] = b'G';
        bad_op[2] = PROTOCOL_VERSION;
        bad_op[3] = 0x7F;
        assert!(matches!(
            FrameHeader::decode(&bad_op),
            Err(ProtocolError::UnknownOpCode(0x7F))
        ));
    }

    #[test]
    fn server_error_code_mapping() {
        assert_eq!(
            ServerErrorCode::from_u16(1),
            ServerErrorCode::InvalidRequest
        );
        assert_eq!(ServerErrorCode::from_u16(2), ServerErrorCode::TopicNotFound);
        assert_eq!(
            ServerErrorCode::from_u16(3),
            ServerErrorCode::TopicAlreadyExists
        );
        assert_eq!(ServerErrorCode::from_u16(4), ServerErrorCode::Internal);
        assert_eq!(ServerErrorCode::from_u16(5), ServerErrorCode::ProtocolError);
        assert_eq!(ServerErrorCode::from_u16(0), ServerErrorCode::Internal);
        assert_eq!(ServerErrorCode::from_u16(999), ServerErrorCode::Internal);
    }

    #[tokio::test]
    async fn rejects_wrong_direction_opcode_before_reading_body() {
        use tokio::io::AsyncWriteExt;

        // Send a response opcode (Pong) with a huge body_len to read_request_frame.
        // It must be rejected immediately without waiting for the body.
        let (mut writer, mut reader) = duplex(64);
        let mut header = bytes::BytesMut::with_capacity(FRAME_HEADER_LEN);
        FrameHeader {
            version: PROTOCOL_VERSION,
            opcode: OpCode::Pong,
            correlation_id: 1,
            body_len: DEFAULT_MAX_FRAME_SIZE as u32,
        }
        .encode(&mut header);
        writer.write_all(&header).await.unwrap();
        drop(writer);

        let err = read_request_frame(&mut reader, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap_err();
        assert!(matches!(err, ProtocolError::UnknownOpCode(0x81)));

        // And request opcode (Ping) to read_response_frame.
        let (mut writer, mut reader) = duplex(64);
        let mut header = bytes::BytesMut::with_capacity(FRAME_HEADER_LEN);
        FrameHeader {
            version: PROTOCOL_VERSION,
            opcode: OpCode::Ping,
            correlation_id: 2,
            body_len: DEFAULT_MAX_FRAME_SIZE as u32,
        }
        .encode(&mut header);
        writer.write_all(&header).await.unwrap();
        drop(writer);

        let err = read_response_frame(&mut reader, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap_err();
        assert!(matches!(err, ProtocolError::UnknownOpCode(0x01)));
    }

    #[tokio::test]
    async fn rejects_oversized_frames_on_encode_and_read() {
        use tokio::io::AsyncWriteExt;

        let req = RequestFrame {
            correlation_id: 1,
            request: Request::DeleteTopic {
                name: "very-long-topic-name".to_string(),
            },
        };
        assert!(matches!(
            encode_request_frame(&req, 8),
            Err(ProtocolError::FrameTooLarge { len: _, max: 8 })
        ));

        let resp = ResponseFrame {
            correlation_id: 1,
            response: Response::Pong {
                server_version: "0.1.0-long-version".to_string(),
            },
        };
        assert!(matches!(
            encode_response_frame(&resp, 8),
            Err(ProtocolError::FrameTooLarge { len: _, max: 8 })
        ));

        let (mut writer, mut reader) = duplex(64);
        let mut header = bytes::BytesMut::with_capacity(FRAME_HEADER_LEN);
        FrameHeader {
            version: PROTOCOL_VERSION,
            opcode: OpCode::Publish,
            correlation_id: 7,
            body_len: 1025,
        }
        .encode(&mut header);
        writer.write_all(&header).await.unwrap();
        drop(writer);

        let err = read_request_frame(&mut reader, 1024).await.unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::FrameTooLarge {
                len: 1025,
                max: 1024
            }
        ));
    }

    #[tokio::test]
    async fn spoofed_large_body_len_with_eof_fails_cleanly() {
        use tokio::io::AsyncWriteExt;

        let (mut writer, mut reader) = duplex(64);
        let mut header = bytes::BytesMut::with_capacity(FRAME_HEADER_LEN);
        FrameHeader {
            version: PROTOCOL_VERSION,
            opcode: OpCode::Publish,
            correlation_id: 1,
            body_len: DEFAULT_MAX_FRAME_SIZE as u32,
        }
        .encode(&mut header);
        writer.write_all(&header).await.unwrap();
        writer.write_all(&[1, 2, 3]).await.unwrap();
        drop(writer);

        let err = read_request_frame(&mut reader, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap_err();
        match err {
            ProtocolError::Io(io_err) => {
                assert_eq!(io_err.kind(), std::io::ErrorKind::UnexpectedEof);
            }
            other => panic!("expected UnexpectedEof Io error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn clean_eof_vs_partial_header_eof() {
        use tokio::io::AsyncWriteExt;

        let (writer, mut reader) = duplex(64);
        drop(writer);
        assert!(matches!(
            read_request_frame(&mut reader, DEFAULT_MAX_FRAME_SIZE).await,
            Err(ProtocolError::ConnectionClosed)
        ));

        let (mut writer, mut reader) = duplex(64);
        writer.write_all(b"PG\x01\x01\x00").await.unwrap();
        drop(writer);
        match read_request_frame(&mut reader, DEFAULT_MAX_FRAME_SIZE).await {
            Err(ProtocolError::Io(io_err)) => {
                assert_eq!(io_err.kind(), std::io::ErrorKind::UnexpectedEof);
            }
            other => panic!("expected UnexpectedEof Io error, got {other:?}"),
        }
    }

    #[test]
    fn rejects_trailing_bytes_invalid_discriminants_and_utf8() {
        use bytes::{BufMut, BytesMut};

        // Trailing bytes on Ping request
        let err = Request::decode_body(OpCode::Ping, Bytes::from_static(&[0x42])).unwrap_err();
        assert!(matches!(err, ProtocolError::TrailingBytes(1)));

        // Trailing bytes on TopicDeleted response
        let err = Response::decode_body(OpCode::TopicDeleted, Bytes::from_static(&[1, 0xAA, 0xBB]))
            .unwrap_err();
        assert!(matches!(err, ProtocolError::TrailingBytes(2)));

        // Invalid bool discriminant in CreateTopic
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u8(0); // retention_ms = None
        buf.put_u8(2); // invalid bool
        let err = Request::decode_body(OpCode::CreateTopic, buf.freeze()).unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::InvalidDiscriminant { value: 2, .. }
        ));

        // Invalid Option tag in CreateTopic.retention_ms
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u8(7); // invalid Option tag
        let err = Request::decode_body(OpCode::CreateTopic, buf.freeze()).unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::InvalidDiscriminant { value: 7, .. }
        ));

        // Invalid OffsetTarget tag in ResetOffset
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"g");
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u8(9);
        let err = Request::decode_body(OpCode::ResetOffset, buf.freeze()).unwrap_err();
        assert!(matches!(
            err,
            ProtocolError::InvalidDiscriminant {
                context: "OffsetTarget",
                value: 9
            }
        ));

        // Invalid UTF-8 in DeleteTopic.name
        let mut buf = BytesMut::new();
        buf.put_u32(2);
        buf.put_slice(&[0xFF, 0xFE]);
        let err = Request::decode_body(OpCode::DeleteTopic, buf.freeze()).unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidUtf8 { .. }));
    }

    #[test]
    fn rejects_untrusted_huge_counts_without_allocating() {
        use bytes::{BufMut, BytesMut};

        // Publish with count = u32::MAX and 0 message bytes remaining
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u8(0); // auto_create_topic
        buf.put_u32(u32::MAX);
        assert!(matches!(
            Request::decode_body(OpCode::Publish, buf.freeze()),
            Err(ProtocolError::UnexpectedEof {
                context: "Publish.messages"
            })
        ));

        // TopicList with count = u32::MAX
        let mut buf = BytesMut::new();
        buf.put_u32(u32::MAX);
        assert!(matches!(
            Response::decode_body(OpCode::TopicList, buf.freeze()),
            Err(ProtocolError::UnexpectedEof {
                context: "TopicList.topics"
            })
        ));

        // Fetched with count = u32::MAX
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u64(0); // high_watermark
        buf.put_u32(u32::MAX);
        assert!(matches!(
            Response::decode_body(OpCode::Fetched, buf.freeze()),
            Err(ProtocolError::UnexpectedEof {
                context: "Fetched.records"
            })
        ));

        // PublishMessage with headers count = u16::MAX
        let mut buf = BytesMut::new();
        buf.put_u32(1);
        buf.put_slice(b"t");
        buf.put_u8(0); // auto_create
        buf.put_u32(1); // 1 message
        buf.put_u8(0); // key = None
        buf.put_u32(0); // empty payload
        buf.put_u16(u16::MAX); // bogus headers count
        assert!(matches!(
            Request::decode_body(OpCode::Publish, buf.freeze()),
            Err(ProtocolError::UnexpectedEof {
                context: "PublishMessage.headers"
            })
        ));
    }

    #[tokio::test]
    async fn large_frame_above_initial_read_cap_roundtrips() {
        let big_payload = vec![0xABu8; 128 * 1024];
        let frame = RequestFrame {
            correlation_id: 99,
            request: Request::Publish {
                topic: "large".to_string(),
                auto_create_topic: false,
                messages: vec![PublishMessage::new(big_payload)],
            },
        };

        let (mut client, mut server) = duplex(256 * 1024);
        let write_frame = frame.clone();
        let writer = tokio::spawn(async move {
            write_request_frame(&mut client, &write_frame, DEFAULT_MAX_FRAME_SIZE)
                .await
                .unwrap();
        });
        let decoded = read_request_frame(&mut server, DEFAULT_MAX_FRAME_SIZE)
            .await
            .unwrap();
        writer.await.unwrap();
        assert_eq!(frame, decoded);
    }
}
