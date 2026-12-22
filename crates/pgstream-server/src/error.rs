use pgstream_protocol::{ProtocolError, ServerErrorCode};
use thiserror::Error;

/// Errors produced by the pgstream broker server.
#[derive(Debug, Error)]
pub enum ServerError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("topic '{0}' not found")]
    TopicNotFound(String),

    #[error("topic '{0}' already exists")]
    TopicAlreadyExists(String),

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl ServerError {
    /// Maps a server error to the wire [`ServerErrorCode`].
    pub fn wire_code(&self) -> ServerErrorCode {
        match self {
            Self::InvalidRequest(_) => ServerErrorCode::InvalidRequest,
            Self::TopicNotFound(_) => ServerErrorCode::TopicNotFound,
            Self::TopicAlreadyExists(_) => ServerErrorCode::TopicAlreadyExists,
            Self::Protocol(_) => ServerErrorCode::ProtocolError,
            Self::Database(_) | Self::Migration(_) | Self::Io(_) | Self::Internal(_) => {
                ServerErrorCode::Internal
            }
        }
    }
}
