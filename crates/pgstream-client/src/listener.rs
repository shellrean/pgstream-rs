use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use pgstream_protocol::Record;
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::{ClientError, OffsetReset, PgStreamClient, Producer};

/// Convenient return type for `#[listen(...)]` handlers that may return any `Error`.
pub type ListenerResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

/// Boxed future returned by a type-erased listener handler.
pub type BoxHandlerFuture = Pin<Box<dyn Future<Output = Result<(), HandlerError>> + Send>>;

/// Type-erased async listener handler function.
pub type HandlerFn = Arc<dyn Fn(HandlerContext) -> BoxHandlerFuture + Send + Sync>;

/// Declarative specification for a [`crate::PgStreamApp`] listener.
#[derive(Debug, Clone)]
pub struct ListenerSpec {
    pub topic: String,
    pub group_id: String,
    pub auto_create_topic: bool,
    pub topic_retention_ms: Option<i64>,
    pub offset_reset: OffsetReset,
    pub max_batch_size: u32,
    pub wait_timeout_ms: u32,
    pub max_retries: u32,
    pub retry_backoff_ms: u64,
    pub dlq_topic: Option<String>,
    pub concurrency: usize,
}

impl ListenerSpec {
    /// Creates a [`ListenerSpec`] with sensible production defaults matching `#[listen(...)]`.
    pub fn new(topic: impl Into<String>, group_id: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            group_id: group_id.into(),
            auto_create_topic: true,
            topic_retention_ms: None,
            offset_reset: OffsetReset::Earliest,
            max_batch_size: 100,
            wait_timeout_ms: 5_000,
            max_retries: 3,
            retry_backoff_ms: 250,
            dlq_topic: None,
            concurrency: 1,
        }
    }

    pub fn with_auto_create_topic(mut self, enabled: bool) -> Self {
        self.auto_create_topic = enabled;
        self
    }

    pub fn with_topic_retention_ms(mut self, retention_ms: Option<i64>) -> Self {
        self.topic_retention_ms = retention_ms;
        self
    }

    pub fn with_offset_reset(mut self, reset: OffsetReset) -> Self {
        self.offset_reset = reset;
        self
    }

    pub fn with_max_batch_size(mut self, max_batch_size: u32) -> Self {
        self.max_batch_size = max_batch_size;
        self
    }

    pub fn with_wait_timeout_ms(mut self, wait_timeout_ms: u32) -> Self {
        self.wait_timeout_ms = wait_timeout_ms;
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_retry_backoff_ms(mut self, retry_backoff_ms: u64) -> Self {
        self.retry_backoff_ms = retry_backoff_ms;
        self
    }

    pub fn with_dlq_topic(mut self, dlq_topic: impl Into<String>) -> Self {
        self.dlq_topic = Some(dlq_topic.into());
        self
    }

    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }
}

/// Errors produced during argument extraction or handler execution.
#[derive(Debug, Error)]
pub enum HandlerError {
    #[error("failed to deserialize message: {0}")]
    Deserialization(String),

    #[error("missing application state of type `{0}`; register it with PgStreamApp::with_state")]
    MissingState(&'static str),

    #[error("listener handler error: {0}")]
    Handler(String),

    #[error("client error: {0}")]
    Client(#[from] ClientError),
}

/// Converts a listener handler's return value into `Result<(), HandlerError>`.
pub trait IntoHandlerResult {
    fn into_handler_result(self) -> Result<(), HandlerError>;
}

impl IntoHandlerResult for () {
    fn into_handler_result(self) -> Result<(), HandlerError> {
        Ok(())
    }
}

impl<E: fmt::Display> IntoHandlerResult for Result<(), E> {
    fn into_handler_result(self) -> Result<(), HandlerError> {
        self.map_err(|err| HandlerError::Handler(err.to_string()))
    }
}

/// Per-delivery metadata available to listener handlers via extraction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageContext {
    pub topic: String,
    pub group_id: String,
    pub offset: u64,
    pub timestamp_ms: i64,
    pub key: Option<Bytes>,
    pub headers: BTreeMap<String, String>,
    pub attempt: u32,
}

impl MessageContext {
    /// Returns the value of header `name`, if present.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    /// Interprets the optional message key as UTF-8.
    pub fn key_str(&self) -> Option<Result<&str, std::str::Utf8Error>> {
        self.key.as_deref().map(std::str::from_utf8)
    }
}

/// Shared type-erased dependency injection container registered on [`crate::PgStreamApp`].
#[derive(Clone, Default)]
pub struct AppState {
    inner: Arc<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
}

impl AppState {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn from_map(map: HashMap<TypeId, Box<dyn Any + Send + Sync>>) -> Self {
        Self {
            inner: Arc::new(map),
        }
    }

    /// Clones and returns the registered state of type `T`, if present.
    pub fn get<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        self.inner
            .get(&TypeId::of::<T>())
            .and_then(|boxed| boxed.downcast_ref::<T>())
            .cloned()
    }
}

impl fmt::Debug for AppState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppState")
            .field("entries", &self.inner.len())
            .finish()
    }
}

/// Owned, `'static` context passed to each listener invocation for extractor evaluation.
#[derive(Debug, Clone)]
pub struct HandlerContext {
    record: Arc<Record>,
    meta: MessageContext,
    state: AppState,
    client: PgStreamClient,
}

impl HandlerContext {
    pub fn new(
        record: Arc<Record>,
        meta: MessageContext,
        state: AppState,
        client: PgStreamClient,
    ) -> Self {
        Self {
            record,
            meta,
            state,
            client,
        }
    }

    pub fn record(&self) -> &Record {
        &self.record
    }

    pub fn context(&self) -> &MessageContext {
        &self.meta
    }

    pub fn state(&self) -> &AppState {
        &self.state
    }

    pub fn client(&self) -> &PgStreamClient {
        &self.client
    }
}

/// Extracts a handler parameter from a [`HandlerContext`].
pub trait FromRecord: Sized {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError>;
}

/// JSON payload extractor for `#[listen(...)]` handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Json<T>(pub T);

impl<T> Json<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Json<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for Json<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T: DeserializeOwned> FromRecord for Json<T> {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        serde_json::from_slice(&ctx.record().payload)
            .map(Json)
            .map_err(|err| HandlerError::Deserialization(err.to_string()))
    }
}

/// UTF-8 text payload extractor for `#[listen(...)]` handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Text(pub String);

impl Text {
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl Deref for Text {
    type Target = String;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for Text {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromRecord for Text {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        String::from_utf8(ctx.record().payload.to_vec())
            .map(Text)
            .map_err(|err| HandlerError::Deserialization(format!("invalid UTF-8 payload: {err}")))
    }
}

/// Raw binary payload extractor for `#[listen(...)]` handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBytes(pub Bytes);

impl RawBytes {
    pub fn into_inner(self) -> Bytes {
        self.0
    }
}

impl Deref for RawBytes {
    type Target = Bytes;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<[u8]> for RawBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl FromRecord for RawBytes {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        Ok(RawBytes(ctx.record().payload.clone()))
    }
}

/// Application state extractor for `#[listen(...)]` handlers (like Axum's `State<T>`).
#[derive(Debug, Clone)]
pub struct State<T>(pub T);

impl<T> State<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for State<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T: Clone + Send + Sync + 'static> FromRecord for State<T> {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        ctx.state()
            .get::<T>()
            .map(State)
            .ok_or_else(|| HandlerError::MissingState(std::any::type_name::<T>()))
    }
}

impl FromRecord for Record {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        Ok(ctx.record().clone())
    }
}

impl FromRecord for MessageContext {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        Ok(ctx.context().clone())
    }
}

impl FromRecord for PgStreamClient {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        Ok(ctx.client().clone())
    }
}

impl FromRecord for Producer {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        Ok(ctx.client().producer())
    }
}

/// Registered listener pairing a [`ListenerSpec`] with its async handler.
#[derive(Clone)]
pub struct ListenerRegistration {
    pub spec: ListenerSpec,
    pub handler: HandlerFn,
}

impl ListenerRegistration {
    /// Creates a new [`ListenerRegistration`].
    ///
    /// Accepts any `Arc<F>` returning a `'static + Send` future yielding `Result<(), HandlerError>`,
    /// including both macro-generated closures and already type-erased [`HandlerFn`] values.
    pub fn new<F, Fut>(spec: ListenerSpec, handler: Arc<F>) -> Self
    where
        F: Fn(HandlerContext) -> Fut + Send + Sync + ?Sized + 'static,
        Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
    {
        let boxed: HandlerFn = Arc::new(move |ctx| Box::pin(handler(ctx)));
        Self {
            spec,
            handler: boxed,
        }
    }
}

impl fmt::Debug for ListenerRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListenerRegistration")
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

/// Implemented by `#[listen(...)]`-annotated functions and manual [`ListenerRegistration`]s.
pub trait IntoListener {
    fn into_listener(self) -> ListenerRegistration;
}

impl IntoListener for ListenerRegistration {
    fn into_listener(self) -> ListenerRegistration {
        self
    }
}
