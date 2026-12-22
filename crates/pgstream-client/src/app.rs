use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use pgstream_protocol::{PublishMessage, Record, ServerErrorCode};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

use crate::listener::{
    AppState, HandlerContext, HandlerError, HandlerFn, IntoListener, ListenerRegistration,
    ListenerSpec, MessageContext,
};
use crate::{ClientConfig, ClientError, Consumer, ConsumerConfig, PgStreamClient, Producer};

const INITIAL_POLL_ERROR_BACKOFF: Duration = Duration::from_millis(100);
const MAX_POLL_ERROR_BACKOFF: Duration = Duration::from_secs(5);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);

/// Spring Boot-style application runner hosting one or more `#[listen(...)]` consumers
/// with shared dependency-injected state, retries, DLQ routing, and graceful shutdown.
pub struct PgStreamApp {
    client: PgStreamClient,
    state: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    listeners: Vec<ListenerRegistration>,
}

impl PgStreamApp {
    /// Connects to a `pgstream-server` at `addr` using default [`ClientConfig`].
    pub async fn connect(addr: impl Into<String>) -> Result<Self, ClientError> {
        let client = PgStreamClient::connect(addr).await?;
        Ok(Self::from_client(client))
    }

    /// Connects to a `pgstream-server` using custom [`ClientConfig`].
    pub async fn connect_with_config(config: ClientConfig) -> Result<Self, ClientError> {
        let client = PgStreamClient::connect_with_config(config).await?;
        Ok(Self::from_client(client))
    }

    /// Builds a [`PgStreamApp`] around an existing [`PgStreamClient`].
    pub fn from_client(client: PgStreamClient) -> Self {
        Self {
            client,
            state: HashMap::new(),
            listeners: Vec::new(),
        }
    }

    /// Returns a reference to the underlying [`PgStreamClient`].
    pub fn client(&self) -> &PgStreamClient {
        &self.client
    }

    /// Returns a [`Producer`] sharing this app's connection.
    pub fn producer(&self) -> Producer {
        self.client.producer()
    }

    /// Registers a typed state value available to listeners via [`crate::State<T>`].
    ///
    /// May be called multiple times with different types. Registering the same type again
    /// replaces the previous value.
    pub fn with_state<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.state.insert(TypeId::of::<T>(), Box::new(value));
        self
    }

    /// Registers a listener created by `#[listen(...)]` or [`ListenerRegistration`].
    pub fn listener(mut self, listener: impl IntoListener) -> Self {
        self.listeners.push(listener.into_listener());
        self
    }

    /// Runs all registered listeners concurrently until `shutdown_rx` receives `true`
    /// (or its sender is dropped), draining in-flight message handlers and committing
    /// completed offsets cleanly before exiting.
    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<(), ClientError> {
        // Validate specs upfront before spawning tasks.
        let mut seen_groups = HashSet::new();
        for reg in &self.listeners {
            validate_spec(&reg.spec)?;
            if !seen_groups.insert((reg.spec.group_id.clone(), reg.spec.topic.clone())) {
                warn!(
                    topic = %reg.spec.topic,
                    group_id = %reg.spec.group_id,
                    "duplicate listener registered for the same (group_id, topic)"
                );
            }
        }

        if self.listeners.is_empty() {
            wait_for_shutdown(&mut shutdown_rx).await;
            return Ok(());
        }

        let app_state = AppState::from_map(self.state);
        let (internal_shutdown_tx, internal_shutdown_rx) = watch::channel(*shutdown_rx.borrow());

        // Forward external shutdown into internal shutdown channel.
        let forward_tx = internal_shutdown_tx.clone();
        let forward_handle = tokio::spawn(async move {
            wait_for_shutdown(&mut shutdown_rx).await;
            let _ = forward_tx.send(true);
        });

        let mut tasks: JoinSet<Result<(), ClientError>> = JoinSet::new();
        for registration in self.listeners {
            let client = self.client.clone();
            let state = app_state.clone();
            let rx = internal_shutdown_rx.clone();
            tasks.spawn(async move { run_listener(client, state, registration, rx).await });
        }

        let mut first_error: Option<ClientError> = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                        // Trigger graceful shutdown for sibling listeners.
                        let _ = internal_shutdown_tx.send(true);
                    }
                }
                Err(join_err) => {
                    if first_error.is_none() {
                        first_error = Some(ClientError::InvalidArgument(format!(
                            "listener task panicked: {join_err}"
                        )));
                        let _ = internal_shutdown_tx.send(true);
                    }
                }
            }
        }

        forward_handle.abort();
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Runs all registered listeners until `Ctrl-C` (SIGINT) is received.
    pub async fn run_until_ctrl_c(self) -> Result<(), ClientError> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let signal_handle = tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                info!("received Ctrl-C, shutting down PgStreamApp gracefully");
                let _ = shutdown_tx.send(true);
            }
        });

        let result = self.run(shutdown_rx).await;
        signal_handle.abort();
        result
    }
}

fn validate_spec(spec: &ListenerSpec) -> Result<(), ClientError> {
    if spec.topic.trim().is_empty() {
        return Err(ClientError::InvalidArgument(
            "listener topic cannot be empty".to_string(),
        ));
    }
    if spec.group_id.trim().is_empty() {
        return Err(ClientError::InvalidArgument(
            "listener group_id cannot be empty".to_string(),
        ));
    }
    if let Some(dlq) = &spec.dlq_topic
        && dlq.trim().is_empty()
    {
        return Err(ClientError::InvalidArgument(
            "listener dlq_topic cannot be empty".to_string(),
        ));
    }
    if spec.max_batch_size == 0 {
        return Err(ClientError::InvalidArgument(
            "listener max_batch_size must be >= 1".to_string(),
        ));
    }
    if spec.concurrency == 0 {
        return Err(ClientError::InvalidArgument(
            "listener concurrency must be >= 1".to_string(),
        ));
    }
    if let Some(retention_ms) = spec.topic_retention_ms
        && retention_ms <= 0
    {
        return Err(ClientError::InvalidArgument(format!(
            "listener topic_retention_ms must be > 0, got {retention_ms}"
        )));
    }
    Ok(())
}

#[derive(Debug)]
enum RecordOutcome {
    /// Record succeeded or was safely routed to the DLQ — safe to advance committed offset.
    CommitReady,
    /// Permanent failure with no DLQ (or DLQ publish failed) — must NOT commit offset.
    FailedHoldOffset,
    /// Shutdown arrived during retry backoff — must NOT commit offset so record is redelivered.
    ShutdownInterrupted,
    /// Fatal configuration error (e.g. missing `State<T>`) — terminate app loudly.
    Fatal(ClientError),
}

async fn run_listener(
    client: PgStreamClient,
    state: AppState,
    registration: ListenerRegistration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), ClientError> {
    let spec = Arc::new(registration.spec);
    let handler = registration.handler;

    let retention = spec
        .topic_retention_ms
        .map(|ms| Duration::from_millis(ms as u64));

    let consumer_cfg = ConsumerConfig::new(spec.group_id.clone(), spec.topic.clone())
        .with_offset_reset(spec.offset_reset)
        .with_max_batch_size(spec.max_batch_size)
        .with_wait_timeout(Duration::from_millis(u64::from(spec.wait_timeout_ms)))
        .with_auto_commit(false)
        .with_auto_create_topic(spec.auto_create_topic)
        .with_topic_retention(retention);

    let mut consumer =
        match init_consumer_with_retry(&client, &consumer_cfg, &mut shutdown_rx).await? {
            Some(consumer) => consumer,
            None => return Ok(()),
        };

    info!(
        topic = %spec.topic,
        group_id = %spec.group_id,
        offset = consumer.current_offset(),
        concurrency = spec.concurrency,
        "listener started"
    );

    let mut poll_error_backoff = INITIAL_POLL_ERROR_BACKOFF;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let records = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            res = consumer.poll() => {
                match res {
                    Ok(records) => {
                        poll_error_backoff = INITIAL_POLL_ERROR_BACKOFF;
                        records
                    }
                    Err(err) if is_transient_error(&err) => {
                        warn!(
                            topic = %spec.topic,
                            group_id = %spec.group_id,
                            error = %err,
                            backoff_ms = poll_error_backoff.as_millis() as u64,
                            "transient poll error; retrying after backoff"
                        );
                        tokio::select! {
                            biased;
                            _ = wait_for_shutdown(&mut shutdown_rx) => break,
                            _ = tokio::time::sleep(poll_error_backoff) => {}
                        }
                        poll_error_backoff = (poll_error_backoff * 2).min(MAX_POLL_ERROR_BACKOFF);
                        continue;
                    }
                    Err(err) => {
                        error!(
                            topic = %spec.topic,
                            group_id = %spec.group_id,
                            error = %err,
                            "fatal consumer poll error"
                        );
                        return Err(err);
                    }
                }
            }
        };

        if records.is_empty() {
            continue;
        }

        if spec.concurrency == 1 {
            match process_batch_sequential(
                &client,
                &state,
                &spec,
                &handler,
                &mut consumer,
                records,
                &mut shutdown_rx,
            )
            .await?
            {
                BatchDisposition::Continue => {}
                BatchDisposition::BackoffAndRetry => {
                    let delay = Duration::from_millis(spec.retry_backoff_ms.max(200))
                        .min(MAX_POLL_ERROR_BACKOFF);
                    tokio::select! {
                        biased;
                        _ = wait_for_shutdown(&mut shutdown_rx) => break,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
                BatchDisposition::Shutdown => break,
            }
        } else {
            match process_batch_concurrent(
                &client,
                &state,
                &spec,
                &handler,
                &mut consumer,
                records,
                &mut shutdown_rx,
            )
            .await?
            {
                BatchDisposition::Continue => {}
                BatchDisposition::BackoffAndRetry => {
                    let delay = Duration::from_millis(spec.retry_backoff_ms.max(200))
                        .min(MAX_POLL_ERROR_BACKOFF);
                    tokio::select! {
                        biased;
                        _ = wait_for_shutdown(&mut shutdown_rx) => break,
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
                BatchDisposition::Shutdown => break,
            }
        }
    }

    info!(
        topic = %spec.topic,
        group_id = %spec.group_id,
        "listener stopped cleanly"
    );
    Ok(())
}

enum BatchDisposition {
    Continue,
    BackoffAndRetry,
    Shutdown,
}

async fn init_consumer_with_retry(
    client: &PgStreamClient,
    config: &ConsumerConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<Consumer>, ClientError> {
    let mut backoff = INITIAL_POLL_ERROR_BACKOFF;
    loop {
        if *shutdown_rx.borrow() {
            return Ok(None);
        }

        let res = tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => return Ok(None),
            res = client.consumer(config.clone()) => res,
        };

        match res {
            Ok(consumer) => return Ok(Some(consumer)),
            Err(err) if is_transient_error(&err) => {
                warn!(
                    topic = %config.topic,
                    group_id = %config.group_id,
                    error = %err,
                    backoff_ms = backoff.as_millis() as u64,
                    "transient error initializing consumer; retrying after backoff"
                );
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(shutdown_rx) => return Ok(None),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_POLL_ERROR_BACKOFF);
            }
            Err(err) => return Err(err),
        }
    }
}

async fn process_batch_sequential(
    client: &PgStreamClient,
    state: &AppState,
    spec: &Arc<ListenerSpec>,
    handler: &HandlerFn,
    consumer: &mut Consumer,
    records: Vec<Record>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<BatchDisposition, ClientError> {
    for record in records {
        if *shutdown_rx.borrow() {
            // Rewind cursor to the first unstarted record before exiting.
            consumer.set_offset(record.offset);
            return Ok(BatchDisposition::Shutdown);
        }

        let record_offset = record.offset;
        let outcome = process_single_record(
            client,
            state,
            spec,
            handler,
            Arc::new(record),
            shutdown_rx.clone(),
        )
        .await;

        match outcome {
            RecordOutcome::CommitReady => {
                let next_offset = record_offset.saturating_add(1);
                match commit_with_retry(client, &spec.group_id, &spec.topic, next_offset).await {
                    Ok(()) => consumer.set_offset(next_offset),
                    Err(err) if is_transient_error(&err) => {
                        warn!(
                            topic = %spec.topic,
                            group_id = %spec.group_id,
                            offset = record_offset,
                            error = %err,
                            "transient offset commit failure; holding offset and backing off"
                        );
                        consumer.set_offset(record_offset);
                        return Ok(BatchDisposition::BackoffAndRetry);
                    }
                    Err(err) => {
                        consumer.set_offset(record_offset);
                        return Err(err);
                    }
                }
            }
            RecordOutcome::FailedHoldOffset => {
                consumer.set_offset(record_offset);
                return Ok(BatchDisposition::BackoffAndRetry);
            }
            RecordOutcome::ShutdownInterrupted => {
                consumer.set_offset(record_offset);
                return Ok(BatchDisposition::Shutdown);
            }
            RecordOutcome::Fatal(err) => {
                consumer.set_offset(record_offset);
                return Err(err);
            }
        }
    }

    Ok(BatchDisposition::Continue)
}

async fn process_batch_concurrent(
    client: &PgStreamClient,
    state: &AppState,
    spec: &Arc<ListenerSpec>,
    handler: &HandlerFn,
    consumer: &mut Consumer,
    records: Vec<Record>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<BatchDisposition, ClientError> {
    let total = records.len();
    let offsets: Vec<u64> = records.iter().map(|r| r.offset).collect();
    let semaphore = Arc::new(Semaphore::new(spec.concurrency));
    let mut join_set: JoinSet<(usize, RecordOutcome)> = JoinSet::new();
    let mut spawned_count = 0usize;

    for (idx, record) in records.into_iter().enumerate() {
        if *shutdown_rx.borrow() {
            break;
        }

        let permit = tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => break,
            permit = Arc::clone(&semaphore).acquire_owned() => match permit {
                Ok(p) => p,
                Err(_) => break,
            },
        };

        if *shutdown_rx.borrow() {
            drop(permit);
            break;
        }

        let client = client.clone();
        let state = state.clone();
        let spec = Arc::clone(spec);
        let handler = Arc::clone(handler);
        let rx = shutdown_rx.clone();
        spawned_count = idx + 1;

        join_set.spawn(async move {
            let _permit = permit;
            let outcome =
                process_single_record(&client, &state, &spec, &handler, Arc::new(record), rx).await;
            (idx, outcome)
        });
    }

    let mut outcomes: Vec<Option<RecordOutcome>> = (0..spawned_count).map(|_| None).collect();
    let mut next_commit_idx = 0usize;
    let mut last_committed_next_offset: Option<u64> = None;
    let mut fatal_err: Option<ClientError> = None;
    let mut commit_failed = false;
    let mut held_failure = false;
    let mut interrupted = spawned_count < total;

    // Drain EVERY spawned task to completion (graceful in-flight drain) while committing
    // only the highest contiguous prefix of `CommitReady` outcomes. Never early-return
    // inside this loop so in-flight handlers are never aborted mid-execution.
    while let Some(joined) = join_set.join_next().await {
        let (idx, outcome) = match joined {
            Ok(pair) => pair,
            Err(join_err) => {
                if fatal_err.is_none() {
                    fatal_err = Some(ClientError::InvalidArgument(format!(
                        "listener worker panicked: {join_err}"
                    )));
                }
                continue;
            }
        };

        outcomes[idx] = Some(outcome);

        // Advance contiguous commit watermark as far as possible without mutating
        // `next_commit_idx` until the commit actually succeeds.
        if !commit_failed && fatal_err.is_none() {
            let mut candidate_idx = next_commit_idx;
            let mut advance_to: Option<u64> = None;
            while candidate_idx < spawned_count {
                match outcomes[candidate_idx].as_ref() {
                    Some(RecordOutcome::CommitReady) => {
                        advance_to = Some(offsets[candidate_idx].saturating_add(1));
                        candidate_idx += 1;
                    }
                    _ => break,
                }
            }

            if let Some(next_offset) = advance_to {
                match commit_with_retry(client, &spec.group_id, &spec.topic, next_offset).await {
                    Ok(()) => {
                        next_commit_idx = candidate_idx;
                        last_committed_next_offset = Some(next_offset);
                    }
                    Err(err) if is_transient_error(&err) => {
                        warn!(
                            topic = %spec.topic,
                            group_id = %spec.group_id,
                            next_offset,
                            error = %err,
                            "transient offset commit failure in concurrent batch; draining in-flight tasks and holding offset"
                        );
                        commit_failed = true;
                        held_failure = true;
                    }
                    Err(err) => {
                        commit_failed = true;
                        if fatal_err.is_none() {
                            fatal_err = Some(err);
                        }
                    }
                }
            }
        }
    }

    // Inspect the first non-committed outcome after the contiguous prefix.
    if next_commit_idx < spawned_count {
        match outcomes[next_commit_idx].take() {
            Some(RecordOutcome::Fatal(err)) => {
                if fatal_err.is_none() {
                    fatal_err = Some(err);
                }
            }
            Some(RecordOutcome::FailedHoldOffset) => held_failure = true,
            Some(RecordOutcome::ShutdownInterrupted) => interrupted = true,
            _ => {}
        }
    }

    // Scan remaining slots for any fatal error that occurred after a failure.
    for slot in &mut outcomes {
        if let Some(RecordOutcome::Fatal(err)) = slot.take()
            && fatal_err.is_none()
        {
            fatal_err = Some(err);
        }
    }

    // Set consumer cursor to the first uncommitted offset (never skipping ahead!).
    if next_commit_idx < total {
        consumer.set_offset(offsets[next_commit_idx]);
    } else if let Some(committed) = last_committed_next_offset {
        consumer.set_offset(committed);
    }

    if let Some(err) = fatal_err {
        return Err(err);
    }
    if *shutdown_rx.borrow() || interrupted {
        return Ok(BatchDisposition::Shutdown);
    }
    if held_failure {
        return Ok(BatchDisposition::BackoffAndRetry);
    }

    Ok(BatchDisposition::Continue)
}

async fn process_single_record(
    client: &PgStreamClient,
    state: &AppState,
    spec: &ListenerSpec,
    handler: &HandlerFn,
    record: Arc<Record>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> RecordOutcome {
    let mut last_err: Option<HandlerError> = None;

    for attempt in 0..=spec.max_retries {
        let meta = MessageContext {
            topic: spec.topic.clone(),
            group_id: spec.group_id.clone(),
            offset: record.offset,
            timestamp_ms: record.timestamp_ms,
            key: record.key.clone(),
            headers: record.headers.clone(),
            attempt,
        };

        let ctx = HandlerContext::new(Arc::clone(&record), meta, state.clone(), client.clone());
        match (handler)(ctx).await {
            Ok(()) => return RecordOutcome::CommitReady,
            Err(HandlerError::MissingState(type_name)) => {
                error!(
                    topic = %spec.topic,
                    group_id = %spec.group_id,
                    offset = record.offset,
                    type_name,
                    "missing application state for listener"
                );
                return RecordOutcome::Fatal(ClientError::InvalidArgument(
                    HandlerError::MissingState(type_name).to_string(),
                ));
            }
            Err(err @ HandlerError::Deserialization(_)) => {
                warn!(
                    topic = %spec.topic,
                    group_id = %spec.group_id,
                    offset = record.offset,
                    error = %err,
                    "deserialization failed; skipping retries"
                );
                last_err = Some(err);
                break;
            }
            Err(err) => {
                warn!(
                    topic = %spec.topic,
                    group_id = %spec.group_id,
                    offset = record.offset,
                    attempt,
                    max_retries = spec.max_retries,
                    error = %err,
                    "listener handler failed"
                );
                last_err = Some(err);

                if attempt < spec.max_retries {
                    let backoff = retry_backoff(spec.retry_backoff_ms, attempt);
                    debug!(
                        topic = %spec.topic,
                        group_id = %spec.group_id,
                        offset = record.offset,
                        backoff_ms = backoff.as_millis() as u64,
                        "backing off before retry"
                    );
                    tokio::select! {
                        biased;
                        _ = wait_for_shutdown(&mut shutdown_rx) => {
                            return RecordOutcome::ShutdownInterrupted;
                        }
                        _ = tokio::time::sleep(backoff) => {}
                    }
                }
            }
        }
    }

    let err_msg = last_err
        .map(|e| e.to_string())
        .unwrap_or_else(|| "unknown handler error".to_string());

    if let Some(dlq_topic) = &spec.dlq_topic {
        match publish_to_dlq(client, spec, &record, dlq_topic, &err_msg).await {
            Ok(()) => {
                warn!(
                    topic = %spec.topic,
                    group_id = %spec.group_id,
                    offset = record.offset,
                    dlq_topic = %dlq_topic,
                    error = %err_msg,
                    "routed permanently failed message to DLQ"
                );
                RecordOutcome::CommitReady
            }
            Err(dlq_err) => {
                error!(
                    topic = %spec.topic,
                    group_id = %spec.group_id,
                    offset = record.offset,
                    dlq_topic = %dlq_topic,
                    error = %dlq_err,
                    "failed to publish message to DLQ; holding offset"
                );
                RecordOutcome::FailedHoldOffset
            }
        }
    } else {
        error!(
            topic = %spec.topic,
            group_id = %spec.group_id,
            offset = record.offset,
            error = %err_msg,
            "message permanently failed with no DLQ configured; holding offset"
        );
        RecordOutcome::FailedHoldOffset
    }
}

async fn publish_to_dlq(
    client: &PgStreamClient,
    spec: &ListenerSpec,
    record: &Record,
    dlq_topic: &str,
    err_msg: &str,
) -> Result<(), ClientError> {
    let mut headers = record.headers.clone();
    headers.insert("x-pgstream-source-topic".to_string(), spec.topic.clone());
    headers.insert("x-pgstream-source-group".to_string(), spec.group_id.clone());
    headers.insert(
        "x-pgstream-source-offset".to_string(),
        record.offset.to_string(),
    );
    headers.insert("x-pgstream-error".to_string(), err_msg.to_string());

    let mut msg = PublishMessage::new(record.payload.clone()).with_headers(headers);
    if let Some(key) = &record.key {
        msg = msg.with_key(key.clone());
    }

    // Ensure the DLQ topic exists even if the client disabled `auto_create_topics`.
    client.create_topic_if_not_exists(dlq_topic, None).await?;
    client.publish(dlq_topic, msg).await?;
    Ok(())
}

async fn commit_with_retry(
    client: &PgStreamClient,
    group_id: &str,
    topic: &str,
    next_offset: u64,
) -> Result<(), ClientError> {
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..3u32 {
        match client.commit_offset(group_id, topic, next_offset).await {
            Ok(_) => return Ok(()),
            Err(err) if is_transient_error(&err) && attempt < 2 => {
                warn!(
                    topic,
                    group_id,
                    next_offset,
                    attempt,
                    error = %err,
                    "transient offset commit error; retrying"
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

fn retry_backoff(base_ms: u64, attempt: u32) -> Duration {
    let factor = 1u64.checked_shl(attempt).unwrap_or(u64::MAX);
    let ms = base_ms.saturating_mul(factor);
    Duration::from_millis(ms).min(MAX_RETRY_BACKOFF)
}

fn is_transient_error(err: &ClientError) -> bool {
    matches!(
        err,
        ClientError::ConnectionClosed
            | ClientError::Connect(_)
            | ClientError::Timeout
            | ClientError::Server {
                code: ServerErrorCode::Internal,
                ..
            }
    )
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_backoff_never_overflows() {
        assert_eq!(retry_backoff(250, 0), Duration::from_millis(250));
        assert_eq!(retry_backoff(250, 1), Duration::from_millis(500));
        assert_eq!(retry_backoff(250, 2), Duration::from_millis(1000));
        assert_eq!(retry_backoff(250, 63), MAX_RETRY_BACKOFF);
        assert_eq!(retry_backoff(250, 100), MAX_RETRY_BACKOFF);
    }

    #[test]
    fn validate_spec_rejects_invalid_values() {
        let mut spec = ListenerSpec::new("orders", "billing");
        assert!(validate_spec(&spec).is_ok());

        spec.topic_retention_ms = Some(0);
        assert!(validate_spec(&spec).is_err());

        spec.topic_retention_ms = Some(-10);
        assert!(validate_spec(&spec).is_err());

        spec.topic_retention_ms = Some(1000);
        spec.concurrency = 0;
        assert!(validate_spec(&spec).is_err());

        spec.concurrency = 1;
        spec.max_batch_size = 0;
        assert!(validate_spec(&spec).is_err());

        spec.max_batch_size = 10;
        spec.dlq_topic = Some("   ".to_string());
        assert!(validate_spec(&spec).is_err());

        spec.dlq_topic = Some("orders.dlq".to_string());
        assert!(validate_spec(&spec).is_ok());
    }
}
