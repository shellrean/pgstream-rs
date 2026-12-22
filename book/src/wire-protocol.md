# Wire Protocol Specification (v1)

`pgstream` uses a compact, custom binary TCP protocol (`pgstream-protocol`) designed for low overhead, pipelining/multiplexing over a single socket, and easy implementation in any language (Rust, Go, TypeScript, Python, Java, etc.).

All multi-byte integers are encoded in **big-endian (network byte order)**.

## Frame Envelope (12-Byte Fixed Header)

```text
 0      1      2        3        4   5   6   7     8   9   10  11
+------+------+--------+--------+-----------------+-----------------+
| 'P'  | 'G'  | Ver=1  | OpCode | Correlation ID  |   Body Length   |
+------+------+--------+--------+-----------------+-----------------+
|                        Body (Body Length bytes)                   |
+-------------------------------------------------------------------+
```

| Field | Offset | Size | Description |
| --- | --- | --- | --- |
| Magic | `0..2` | 2 bytes | ASCII `"PG"` (`0x50`, `0x47`) |
| Version | `2` | 1 byte | Protocol version (`0x01`) |
| OpCode | `3` | 1 byte | Request (`0x01..=0x7F`) or Response (`0x80..=0xFF`) |
| Correlation ID | `4..8` | `u32` | Non-zero client-assigned ID echoed in response (`0` reserved for unassociated server protocol errors) |
| Body Length | `8..12` | `u32` | Byte length of the body; bounded by `max_frame_size` (default `16 MiB` = `16_777_216`) |

### Multiplexing Rules

- Clients assign a unique non-zero `u32` `correlation_id` per in-flight request (skipping `0` on wrap-around).
- Servers may respond out of order (for example, responding to `Publish` immediately while an earlier long-polling `Fetch` is still waiting on the same TCP connection).
- If the server encounters a frame-level decode error before associating a request, it emits an `Error` (`0x80`) frame with `correlation_id = 0` and `code = 5` (`ProtocolError`).

## Primitive Body Encodings

| Type | Wire Representation |
| --- | --- |
| `bool` | `u8` (`0` = `false`, `1` = `true`; any other value is invalid) |
| `u8` / `u16` / `u32` / `u64` / `i64` | Fixed-width big-endian integer |
| `String` | `u32` byte length + UTF-8 bytes |
| `Bytes` | `u32` byte length + raw bytes |
| `Option<T>` | `u8` tag (`0` = `None`, `1` = `Some`) + encoded `T` if `1` |
| `Vec<T>` | `u32` count + `count` encoded `T` elements |
| `Headers` (`BTreeMap<String, String>`) | `u16` entry count + `count` `(String, String)` pairs |

### Composite Types

- **`TopicInfo`**: `name: String`, `earliest_offset: u64`, `next_offset: u64`, `retention_ms: Option<i64>`, `created_at_ms: i64`
- **`PublishMessage`**: `key: Option<Bytes>`, `payload: Bytes`, `headers: Headers`
- **`Record`**: `offset: u64`, `timestamp_ms: i64`, `key: Option<Bytes>`, `payload: Bytes`, `headers: Headers`
- **`OffsetTarget`**: `u8` tag: `0` = `Earliest`, `1` = `Latest`, `2` = `Explicit(u64)`

## OpCodes & Payloads

### Requests (`0x01..=0x7F`)

| OpCode | Name | Body Fields |
| --- | --- | --- |
| `0x01` | `Ping` | *(empty)* |
| `0x02` | `CreateTopic` | `name: String`, `retention_ms: Option<i64>`, `if_not_exists: bool` |
| `0x03` | `DeleteTopic` | `name: String` |
| `0x04` | `ListTopics` | *(empty)* |
| `0x05` | `TopicMetadata` | `name: String` |
| `0x06` | `Publish` | `topic: String`, `auto_create_topic: bool`, `messages: Vec<PublishMessage>` |
| `0x07` | `Fetch` | `topic: String`, `offset: u64`, `max_messages: u32`, `wait_timeout_ms: u32` |
| `0x08` | `CommitOffset` | `group_id: String`, `topic: String`, `next_offset: u64` |
| `0x09` | `GetOffset` | `group_id: String`, `topic: String` |
| `0x0A` | `ResetOffset` | `group_id: String`, `topic: String`, `target: OffsetTarget` |

### Responses (`0x80..=0xFF`)

| OpCode | Name | Body Fields |
| --- | --- | --- |
| `0x80` | `Error` | `code: u16` (`ServerErrorCode`), `message: String` |
| `0x81` | `Pong` | `server_version: String` |
| `0x82` | `TopicCreated` | `topic: TopicInfo` |
| `0x83` | `TopicDeleted` | `deleted: bool` |
| `0x84` | `TopicList` | `topics: Vec<TopicInfo>` |
| `0x85` | `TopicMetadataResp` | `topic: TopicInfo` |
| `0x86` | `Published` | `base_offset: u64`, `count: u32` |
| `0x87` | `Fetched` | `topic: String`, `high_watermark: u64`, `records: Vec<Record>` |
| `0x88` | `OffsetCommitted` | `group_id: String`, `topic: String`, `next_offset: u64` |
| `0x89` | `OffsetFetched` | `group_id: String`, `topic: String`, `next_offset: Option<u64>` |

## Server Error Codes (`0x80`)

| Code (`u16`) | Variant | Meaning |
| --- | --- | --- |
| `1` | `InvalidRequest` | Validation failure (bad identifier, empty batch, invalid retention/offset) |
| `2` | `TopicNotFound` | Target topic does not exist |
| `3` | `TopicAlreadyExists` | `CreateTopic` called with `if_not_exists = false` on an existing topic |
| `4` | `Internal` | Unexpected server/database error |
| `5` | `ProtocolError` | Wire framing or decoding error |
