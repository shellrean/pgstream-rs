pub mod app;
pub mod client;
pub mod config;
pub mod connection;
pub mod consumer;
pub mod error;
pub mod listener;
pub mod prelude;
pub mod producer;

pub use app::PgStreamApp;
pub use client::{FetchBatch, PgStreamClient, PublishAck};
pub use config::{ClientConfig, ConsumerConfig, OffsetReset};
pub use consumer::Consumer;
pub use error::ClientError;
pub use listener::{
    AppState, BoxHandlerFuture, FromRecord, HandlerContext, HandlerError, HandlerFn,
    IntoHandlerResult, IntoListener, Json, ListenerRegistration, ListenerResult, ListenerSpec,
    MessageContext, RawBytes, State, Text,
};
pub use pgstream_macros::listen;
pub use pgstream_protocol::{OffsetTarget, PublishMessage, Record, ServerErrorCode, TopicInfo};
pub use producer::Producer;

#[cfg(test)]
extern crate self as pgstream_client;

#[cfg(test)]
mod in_memory_tests;
