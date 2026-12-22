use thiserror::Error;

/// Errors that can occur when encoding, decoding, or framing protocol messages.
#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("invalid protocol magic bytes: expected 'PG', got {0:?}")]
    InvalidMagic([u8; 2]),

    #[error("unsupported protocol version: {0}")]
    UnsupportedVersion(u8),

    #[error("unknown opcode: 0x{0:02x}")]
    UnknownOpCode(u8),

    #[error("frame body length {len} exceeds maximum allowed {max}")]
    FrameTooLarge { len: usize, max: usize },

    #[error("unexpected end of buffer while decoding {context}")]
    UnexpectedEof { context: &'static str },

    #[error("invalid UTF-8 string in {context}: {source}")]
    InvalidUtf8 {
        context: &'static str,
        #[source]
        source: std::string::FromUtf8Error,
    },

    #[error("invalid enum discriminant {value} for {context}")]
    InvalidDiscriminant { context: &'static str, value: u8 },

    #[error("invalid topic or group identifier: {0}")]
    InvalidIdentifier(String),

    #[error("trailing bytes in frame body: {0} bytes remaining")]
    TrailingBytes(usize),

    #[error("connection closed cleanly")]
    ConnectionClosed,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
