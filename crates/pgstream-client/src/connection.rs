use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pgstream_protocol::{
    ProtocolError, Request, RequestFrame, Response, encode_request_frame, read_response_frame,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, RwLock, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::{ClientConfig, ClientError};

type PendingSender = oneshot::Sender<Result<Response, ClientError>>;
pub(crate) type BoxedReader = Box<dyn AsyncRead + Unpin + Send>;
pub(crate) type BoxedWriter = Box<dyn AsyncWrite + Unpin + Send>;
pub(crate) type ConnectFuture =
    Pin<Box<dyn Future<Output = Result<(BoxedReader, BoxedWriter), ClientError>> + Send>>;
pub(crate) type ConnectorFn = Arc<dyn Fn() -> ConnectFuture + Send + Sync>;

#[derive(Debug, Default)]
struct PendingState {
    closed: bool,
    map: HashMap<u32, PendingSender>,
}

type SharedPending = Arc<Mutex<PendingState>>;

#[derive(Debug)]
struct EncodedFrame {
    correlation_id: u32,
    payload: Bytes,
}

/// Owns a single socket's background reader/writer tasks.
///
/// Each transport instance has its own `alive` flag and `pending` state, so a late
/// disconnect on a superseded socket can never affect a newly established one.
/// Dropping the last `Arc<ActiveTransport>` aborts both tasks immediately.
#[derive(Debug)]
struct ActiveTransport {
    write_tx: mpsc::Sender<EncodedFrame>,
    pending: SharedPending,
    alive: Arc<AtomicBool>,
    cancel_tx: watch::Sender<bool>,
    writer_handle: JoinHandle<()>,
    reader_handle: JoinHandle<()>,
}

impl ActiveTransport {
    async fn connect_with(
        connector: &ConnectorFn,
        max_frame_size: usize,
    ) -> Result<Self, ClientError> {
        let (reader, writer) = (connector)().await?;
        Ok(Self::from_io(reader, writer, max_frame_size))
    }

    fn from_io(mut reader: BoxedReader, mut writer: BoxedWriter, max_frame_size: usize) -> Self {
        let (write_tx, mut write_rx) = mpsc::channel::<EncodedFrame>(256);
        let pending: SharedPending = Arc::new(Mutex::new(PendingState::default()));
        let alive = Arc::new(AtomicBool::new(true));
        let (cancel_tx, mut writer_cancel_rx) = watch::channel(false);
        let mut reader_cancel_rx = cancel_tx.subscribe();

        // Writer task
        let pending_writer = Arc::clone(&pending);
        let alive_writer = Arc::clone(&alive);
        let cancel_writer = cancel_tx.clone();
        let writer_handle = tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut writer_cancel_rx) => break,
                    maybe_frame = write_rx.recv() => match maybe_frame {
                        Some(frame) => frame,
                        None => break,
                    },
                };

                let corr_id = frame.correlation_id;
                let write_res = async {
                    writer.write_all(&frame.payload).await?;
                    writer.flush().await
                }
                .await;
                if let Err(err) = write_res {
                    debug!(error = %err, "client writer task stopped");
                    alive_writer.store(false, Ordering::Release);
                    let _ = cancel_writer.send(true);
                    if let Ok(mut state) = pending_writer.lock() {
                        state.closed = true;
                        if let Some(tx) = state.map.remove(&corr_id) {
                            let _ = tx.send(Err(ClientError::Protocol(ProtocolError::Io(err))));
                        }
                        fail_all(&mut state.map, || ClientError::ConnectionClosed);
                    }
                    break;
                }
            }
            alive_writer.store(false, Ordering::Release);
            let _ = cancel_writer.send(true);
        });

        // Reader task
        let pending_reader = Arc::clone(&pending);
        let alive_reader = Arc::clone(&alive);
        let cancel_reader = cancel_tx.clone();
        let reader_handle = tokio::spawn(async move {
            loop {
                let read_res = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut reader_cancel_rx) => break,
                    res = read_response_frame(&mut reader, max_frame_size) => res,
                };

                match read_res {
                    Ok(frame) => {
                        if frame.correlation_id == 0 {
                            match frame.response {
                                Response::Error { code, message } => {
                                    warn!(
                                        ?code,
                                        %message,
                                        "received unassociated server error frame (correlation_id=0)"
                                    );
                                    alive_reader.store(false, Ordering::Release);
                                    let _ = cancel_reader.send(true);
                                    if let Ok(mut state) = pending_reader.lock() {
                                        state.closed = true;
                                        fail_all(&mut state.map, || ClientError::Server {
                                            code,
                                            message: message.clone(),
                                        });
                                    }
                                    break;
                                }
                                other => {
                                    debug!(
                                        response = ?other,
                                        "ignoring unexpected frame with correlation_id=0"
                                    );
                                }
                            }
                            continue;
                        }

                        let tx = pending_reader
                            .lock()
                            .ok()
                            .and_then(|mut state| state.map.remove(&frame.correlation_id));
                        if let Some(tx) = tx {
                            let _ = tx.send(Ok(frame.response));
                        }
                    }
                    Err(ProtocolError::ConnectionClosed) => {
                        debug!("server closed connection");
                        alive_reader.store(false, Ordering::Release);
                        let _ = cancel_reader.send(true);
                        if let Ok(mut state) = pending_reader.lock() {
                            state.closed = true;
                            fail_all(&mut state.map, || ClientError::ConnectionClosed);
                        }
                        break;
                    }
                    Err(err) => {
                        debug!(error = %err, "client reader task stopped on protocol error");
                        alive_reader.store(false, Ordering::Release);
                        let _ = cancel_reader.send(true);
                        if let Ok(mut state) = pending_reader.lock() {
                            state.closed = true;
                            fail_all(&mut state.map, || ClientError::ConnectionClosed);
                        }
                        break;
                    }
                }
            }
            alive_reader.store(false, Ordering::Release);
            let _ = cancel_reader.send(true);
        });

        Self {
            write_tx,
            pending,
            alive,
            cancel_tx,
            writer_handle,
            reader_handle,
        }
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    /// Registers a pending correlation ID atomically with the transport's `closed` state.
    ///
    /// Returns `Err(ClientError::ConnectionClosed)` if the transport has already closed,
    /// guaranteeing no request is inserted after the reader/writer has drained the map.
    fn register_pending(
        &self,
        correlation_id: u32,
        tx: PendingSender,
    ) -> Result<PendingGuard, ClientError> {
        let mut state = self
            .pending
            .lock()
            .map_err(|_| ClientError::ConnectionClosed)?;
        if state.closed || !self.is_alive() {
            return Err(ClientError::ConnectionClosed);
        }
        state.map.insert(correlation_id, tx);
        Ok(PendingGuard {
            pending: Arc::clone(&self.pending),
            correlation_id,
            active: true,
        })
    }
}

impl Drop for ActiveTransport {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        let _ = self.cancel_tx.send(true);
        self.writer_handle.abort();
        self.reader_handle.abort();
        if let Ok(mut state) = self.pending.lock() {
            state.closed = true;
            fail_all(&mut state.map, || ClientError::ConnectionClosed);
        }
    }
}

/// RAII guard that removes an unresolved `correlation_id` from `pending` if the
/// awaiting future is dropped or cancelled (e.g. via `tokio::select!`).
struct PendingGuard {
    pending: SharedPending,
    correlation_id: u32,
    active: bool,
}

impl PendingGuard {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if self.active
            && let Ok(mut state) = self.pending.lock()
        {
            state.map.remove(&self.correlation_id);
        }
    }
}

struct ConnectionInner {
    config: ClientConfig,
    connector: ConnectorFn,
    transport: RwLock<Option<Arc<ActiveTransport>>>,
    reconnect_lock: AsyncMutex<()>,
    next_id: AtomicU32,
}

impl fmt::Debug for ConnectionInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionInner")
            .field("addr", &self.config.addr)
            .field("auto_reconnect", &self.config.auto_reconnect)
            .finish_non_exhaustive()
    }
}

/// Multiplexed persistent TCP connection to a `pgstream-server` broker with
/// automatic reconnect and clean task teardown on drop.
#[derive(Debug, Clone)]
pub(crate) struct Connection {
    inner: Arc<ConnectionInner>,
}

impl Connection {
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let addr = config.addr.clone();
        let connect_timeout = config.connect_timeout;
        let connector: ConnectorFn = Arc::new(move || {
            let addr = addr.clone();
            Box::pin(async move {
                let stream = tokio::time::timeout(connect_timeout, TcpStream::connect(&addr))
                    .await
                    .map_err(|_| ClientError::Timeout)?
                    .map_err(ClientError::Connect)?;
                let _ = stream.set_nodelay(true);
                let (reader, writer) = stream.into_split();
                Ok((
                    Box::new(reader) as BoxedReader,
                    Box::new(writer) as BoxedWriter,
                ))
            })
        });
        Self::connect_with_connector(config, connector).await
    }

    pub(crate) async fn connect_with_connector(
        config: ClientConfig,
        connector: ConnectorFn,
    ) -> Result<Self, ClientError> {
        let transport = ActiveTransport::connect_with(&connector, config.max_frame_size).await?;
        Ok(Self {
            inner: Arc::new(ConnectionInner {
                config,
                connector,
                transport: RwLock::new(Some(Arc::new(transport))),
                reconnect_lock: AsyncMutex::new(()),
                next_id: AtomicU32::new(1),
            }),
        })
    }

    pub fn is_connected(&self) -> bool {
        self.inner
            .transport
            .try_read()
            .ok()
            .and_then(|guard| guard.as_ref().map(|t| t.is_alive()))
            .unwrap_or(false)
    }

    fn next_correlation_id(&self) -> u32 {
        next_non_zero_id(&self.inner.next_id)
    }

    async fn get_or_reconnect(&self) -> Result<Arc<ActiveTransport>, ClientError> {
        // Fast path: reuse healthy active transport.
        {
            let guard = self.inner.transport.read().await;
            if let Some(transport) = guard.as_ref()
                && transport.is_alive()
            {
                return Ok(Arc::clone(transport));
            }
        }

        if !self.inner.config.auto_reconnect {
            return Err(ClientError::ConnectionClosed);
        }

        // Slow path: serialize reconnect attempts across concurrent callers.
        let _reconnect_guard = self.inner.reconnect_lock.lock().await;

        // Double-check in case another caller just finished reconnecting.
        {
            let guard = self.inner.transport.read().await;
            if let Some(transport) = guard.as_ref()
                && transport.is_alive()
            {
                return Ok(Arc::clone(transport));
            }
        }

        // Drop dead transport immediately so old tasks/sockets are released.
        {
            let mut guard = self.inner.transport.write().await;
            *guard = None;
        }

        if self.inner.config.max_reconnect_attempts == Some(0) {
            return Err(ClientError::ConnectionClosed);
        }

        let mut attempt: u32 = 0;
        let mut backoff = self.inner.config.reconnect_initial_backoff;
        let max_backoff = self.inner.config.reconnect_max_backoff.max(backoff);

        loop {
            attempt = attempt.saturating_add(1);
            match ActiveTransport::connect_with(
                &self.inner.connector,
                self.inner.config.max_frame_size,
            )
            .await
            {
                Ok(new_transport) => {
                    let new_transport = Arc::new(new_transport);
                    let mut guard = self.inner.transport.write().await;
                    *guard = Some(Arc::clone(&new_transport));
                    info!(
                        addr = %self.inner.config.addr,
                        attempt,
                        "reconnected to pgstream server"
                    );
                    return Ok(new_transport);
                }
                Err(err) => {
                    if let Some(max_attempts) = self.inner.config.max_reconnect_attempts
                        && attempt >= max_attempts
                    {
                        warn!(
                            addr = %self.inner.config.addr,
                            attempt,
                            error = %err,
                            "reconnect attempts exhausted"
                        );
                        return Err(err);
                    }

                    warn!(
                        addr = %self.inner.config.addr,
                        attempt,
                        backoff_ms = backoff.as_millis() as u64,
                        error = %err,
                        "reconnect attempt failed; backing off"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(max_backoff);
                }
            }
        }
    }

    /// Sends a request frame and awaits its correlated response.
    ///
    /// If the previous socket has already dropped and `auto_reconnect` is enabled,
    /// transparently re-establishes the connection before transmitting the frame.
    /// If the socket drops *while* the request is in-flight, fails cleanly with
    /// [`ClientError::ConnectionClosed`] so callers can decide whether to retry.
    pub async fn request(
        &self,
        request: Request,
        extra_timeout: Duration,
    ) -> Result<Response, ClientError> {
        // Pre-encode locally before touching the shared transport so validation/size errors
        // (e.g. `ProtocolError::FrameTooLarge`) never tear down a healthy connection.
        let correlation_id = self.next_correlation_id();
        let frame = RequestFrame {
            correlation_id,
            request,
        };
        let payload = encode_request_frame(&frame, self.inner.config.max_frame_size)?;

        let mut transport = self.get_or_reconnect().await?;
        let (mut tx, mut rx) = oneshot::channel();

        // If the transport closed between `get_or_reconnect()` and `register_pending()`,
        // nothing has been transmitted yet, so re-establish once and register on the fresh socket.
        let mut guard = match transport.register_pending(correlation_id, tx) {
            Ok(guard) => guard,
            Err(ClientError::ConnectionClosed) if self.inner.config.auto_reconnect => {
                transport = self.get_or_reconnect().await?;
                let (new_tx, new_rx) = oneshot::channel();
                tx = new_tx;
                rx = new_rx;
                transport.register_pending(correlation_id, tx)?
            }
            Err(err) => return Err(err),
        };

        let encoded = EncodedFrame {
            correlation_id,
            payload,
        };

        if transport.write_tx.send(encoded).await.is_err() {
            // Guard cleans up `pending` on drop.
            return Err(ClientError::ConnectionClosed);
        }

        let timeout = self
            .inner
            .config
            .request_timeout
            .saturating_add(extra_timeout);
        let result = tokio::time::timeout(timeout, rx).await;
        match result {
            Ok(Ok(Ok(Response::Error { code, message }))) => {
                guard.disarm();
                Err(ClientError::Server { code, message })
            }
            Ok(Ok(Ok(resp))) => {
                guard.disarm();
                Ok(resp)
            }
            Ok(Ok(Err(err))) => {
                guard.disarm();
                Err(err)
            }
            Ok(Err(_)) => {
                guard.disarm();
                Err(ClientError::ConnectionClosed)
            }
            Err(_) => {
                // Guard removes `correlation_id` from `pending` on drop.
                Err(ClientError::Timeout)
            }
        }
    }
}

fn next_non_zero_id(counter: &AtomicU32) -> u32 {
    loop {
        let id = counter.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn fail_all(map: &mut HashMap<u32, PendingSender>, make_err: impl Fn() -> ClientError) {
    for (_, tx) in map.drain() {
        let _ = tx.send(Err(make_err()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn correlation_id_skips_zero_on_wraparound() {
        let counter = AtomicU32::new(u32::MAX);
        assert_eq!(next_non_zero_id(&counter), u32::MAX);
        // Next fetch_add returns 0, which must be skipped -> returns 1.
        assert_eq!(next_non_zero_id(&counter), 1);
        assert_eq!(next_non_zero_id(&counter), 2);
    }

    #[test]
    fn correlation_id_skips_initial_zero() {
        let counter = AtomicU32::new(0);
        assert_eq!(next_non_zero_id(&counter), 1);
    }
}
