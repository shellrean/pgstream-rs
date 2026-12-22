//! Ergonomic one-import prelude for building `pgstream` producers and Spring Boot-style
//! `#[listen(...)]` consumers.

pub use crate::{
    ClientError, Consumer, ConsumerConfig, Json, ListenerResult, MessageContext, OffsetReset,
    OffsetTarget, PgStreamApp, PgStreamClient, Producer, PublishMessage, RawBytes, Record, State,
    Text, listen,
};
