use pgstream_protocol::{ProtocolError, ServerErrorCode};
use thiserror::Error;

/// Errors returned by [`crate::PgStreamClient`], [`crate::Producer`], and [`crate::Consumer`].
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("failed to connect to pgstream server: {0}")]
    Connect(std::io::Error),

    #[error("connection closed")]
    ConnectionClosed,

    #[error("request timed out")]
    Timeout,

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("server error ({code:?}): {message}")]
    Server {
        code: ServerErrorCode,
        message: String,
    },

    #[error("unexpected response variant from server")]
    UnexpectedResponse,

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}
