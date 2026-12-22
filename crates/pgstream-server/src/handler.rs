use std::fmt::Display;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pgstream_protocol::{
    ProtocolError, Request, Response, ResponseFrame, ServerErrorCode, encode_response_frame,
    read_request_frame,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, broadcast::error::RecvError, mpsc, watch};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::notify::TopicNotifier;
use crate::storage::Storage;
use crate::{ServerConfig, ServerError};

const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Handles a single persistent client TCP connection.
///
/// Requests are decoded on a reader loop and dispatched concurrently (bounded by
/// `config.max_in_flight_per_conn`) so long-polling `Fetch` requests never block
/// pipelined `Publish`, `CommitOffset`, or `Ping` requests on the same connection.
pub async fn handle_connection<S: Storage>(
    stream: TcpStream,
    peer: SocketAddr,
    storage: Arc<S>,
    notifier: Arc<TopicNotifier>,
    config: Arc<ServerConfig>,
    shutdown: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let (reader, writer) = stream.into_split();
    handle_io(reader, writer, peer, storage, notifier, config, shutdown).await;
}

/// Core protocol connection loop over any split async reader/writer pair.
pub(crate) async fn handle_io<S, R, W, P>(
    mut reader: R,
    mut writer: W,
    peer: P,
    storage: Arc<S>,
    notifier: Arc<TopicNotifier>,
    config: Arc<ServerConfig>,
    mut shutdown: watch::Receiver<bool>,
) where
    S: Storage,
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
    P: Display + Copy + Send + 'static,
{
    let max_in_flight = config.max_in_flight_per_conn.max(1);
    let (resp_tx, mut resp_rx) = mpsc::channel::<ResponseFrame>(max_in_flight.saturating_mul(2));
    let (conn_cancel_tx, mut conn_cancel_rx) = watch::channel(false);
    let max_frame_size = config.max_frame_size;

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = resp_rx.recv().await {
            let raw = match encode_response_frame(&frame, max_frame_size) {
                Ok(raw) => raw,
                Err(err) => {
                    warn!(
                        %peer,
                        correlation_id = frame.correlation_id,
                        error = %err,
                        "failed encoding response frame"
                    );
                    let err_frame = ResponseFrame {
                        correlation_id: frame.correlation_id,
                        response: Response::Error {
                            code: ServerErrorCode::ProtocolError,
                            message: err.to_string(),
                        },
                    };
                    match encode_response_frame(&err_frame, max_frame_size) {
                        Ok(raw) => raw,
                        Err(err2) => {
                            debug!(%peer, error = %err2, "failed encoding error response frame");
                            let _ = conn_cancel_tx.send(true);
                            break;
                        }
                    }
                }
            };

            if let Err(err) = writer.write_all(&raw).await {
                debug!(%peer, error = %err, "failed writing response frame");
                let _ = conn_cancel_tx.send(true);
                break;
            }
            if let Err(err) = writer.flush().await {
                debug!(%peer, error = %err, "failed flushing response frame");
                let _ = conn_cancel_tx.send(true);
                break;
            }
        }
    });

    let in_flight = Arc::new(Semaphore::new(max_in_flight));
    let mut tasks = JoinSet::new();

    loop {
        while tasks.try_join_next().is_some() {}

        if *shutdown.borrow() || *conn_cancel_rx.borrow() {
            debug!(%peer, "closing connection on shutdown or writer failure");
            break;
        }

        let frame = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    debug!(%peer, "closing connection on server shutdown");
                    break;
                }
                continue;
            }
            _ = conn_cancel_rx.changed() => {
                if *conn_cancel_rx.borrow() {
                    debug!(%peer, "closing connection after writer failure");
                    break;
                }
                continue;
            }
            res = read_request_frame(&mut reader, config.max_frame_size) => {
                match res {
                    Ok(frame) => frame,
                    Err(ProtocolError::ConnectionClosed) => {
                        debug!(%peer, "client disconnected cleanly");
                        break;
                    }
                    Err(err) => {
                        warn!(%peer, error = %err, "protocol error on client connection");
                        let _ = resp_tx.send(ResponseFrame {
                            correlation_id: 0,
                            response: Response::Error {
                                code: ServerErrorCode::ProtocolError,
                                message: err.to_string(),
                            },
                        }).await;
                        break;
                    }
                }
            }
        };

        let permit = loop {
            if *shutdown.borrow() || *conn_cancel_rx.borrow() {
                break None;
            }
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break None;
                    }
                }
                _ = conn_cancel_rx.changed() => {
                    if *conn_cancel_rx.borrow() {
                        break None;
                    }
                }
                res = in_flight.clone().acquire_owned() => {
                    break res.ok();
                }
            }
        };
        let Some(permit) = permit else {
            break;
        };

        let storage = Arc::clone(&storage);
        let notifier = Arc::clone(&notifier);
        let config = Arc::clone(&config);
        let resp_tx = resp_tx.clone();
        let mut req_shutdown = shutdown.clone();
        let mut req_cancel = conn_cancel_rx.clone();

        tasks.spawn(async move {
            let _permit = permit;
            let correlation_id = frame.correlation_id;
            let response = match dispatch_request(
                frame.request,
                &storage,
                &notifier,
                &config,
                &mut req_shutdown,
                &mut req_cancel,
            )
            .await
            {
                Ok(resp) => resp,
                Err(err) => Response::Error {
                    code: err.wire_code(),
                    message: err.to_string(),
                },
            };

            let _ = resp_tx
                .send(ResponseFrame {
                    correlation_id,
                    response,
                })
                .await;
        });
    }

    // Drain all in-flight request tasks so they finish enqueueing responses while
    // `writer_task` concurrently writes them to the socket.
    while tasks.join_next().await.is_some() {}

    // Close the response channel only after every request task has completed,
    // then wait for `writer_task` to flush all remaining responses.
    drop(resp_tx);
    let _ = writer_task.await;
}

async fn dispatch_request<S: Storage>(
    request: Request,
    storage: &Arc<S>,
    notifier: &Arc<TopicNotifier>,
    config: &ServerConfig,
    shutdown: &mut watch::Receiver<bool>,
    conn_cancel: &mut watch::Receiver<bool>,
) -> Result<Response, ServerError> {
    match request {
        Request::Ping => Ok(Response::Pong {
            server_version: SERVER_VERSION.to_string(),
        }),

        Request::CreateTopic {
            name,
            retention_ms,
            if_not_exists,
        } => {
            let topic = storage
                .create_topic(&name, retention_ms, if_not_exists)
                .await?;
            Ok(Response::TopicCreated { topic })
        }

        Request::DeleteTopic { name } => {
            let deleted = storage.delete_topic(&name).await?;
            if deleted {
                // Wake any long-polling Fetch waiters on this topic immediately so
                // they observe TopicNotFound instead of stalling until timeout.
                notifier.notify(&name);
            }
            Ok(Response::TopicDeleted { deleted })
        }

        Request::ListTopics => {
            let topics = storage.list_topics().await?;
            Ok(Response::TopicList { topics })
        }

        Request::TopicMetadata { name } => {
            let topic = storage.topic_metadata(&name).await?;
            Ok(Response::TopicMetadata { topic })
        }

        Request::Publish {
            topic,
            auto_create_topic,
            messages,
        } => {
            let published = storage
                .publish(&topic, auto_create_topic, &messages)
                .await?;
            // Fast-path wakeup for local waiters on this broker node (PostgreSQL
            // LISTEN/NOTIFY wakes waiters on all other broker nodes as well).
            notifier.notify(&topic);
            Ok(Response::Published {
                base_offset: published.base_offset,
                count: published.count,
            })
        }

        Request::Fetch {
            topic,
            offset,
            max_messages,
            wait_timeout_ms,
        } => {
            let max_records = config.max_fetch_records.max(1);
            let capped_max = max_messages.clamp(1, max_records);
            let capped_wait_ms = wait_timeout_ms.min(config.max_wait_timeout_ms);

            // Subscribe BEFORE querying storage to avoid missing a commit or delete
            // between the empty query and starting the long-poll wait.
            let mut rx = notifier.subscribe(&topic);

            let fetched = storage.fetch(&topic, offset, capped_max).await?;
            let mut last_high_watermark = fetched.high_watermark;
            if !fetched.records.is_empty()
                || capped_wait_ms == 0
                || *shutdown.borrow()
                || *conn_cancel.borrow()
            {
                return Ok(Response::Fetched {
                    topic: fetched.topic,
                    high_watermark: last_high_watermark,
                    records: fetched.records,
                });
            }

            let deadline = Instant::now() + Duration::from_millis(u64::from(capped_wait_ms));
            loop {
                if *shutdown.borrow() || *conn_cancel.borrow() {
                    return Ok(Response::Fetched {
                        topic,
                        high_watermark: last_high_watermark,
                        records: Vec::new(),
                    });
                }

                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    let final_fetch = storage.fetch(&topic, offset, capped_max).await?;
                    return Ok(Response::Fetched {
                        topic: final_fetch.topic,
                        high_watermark: final_fetch.high_watermark,
                        records: final_fetch.records,
                    });
                }

                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            return Ok(Response::Fetched {
                                topic,
                                high_watermark: last_high_watermark,
                                records: Vec::new(),
                            });
                        }
                    }
                    _ = conn_cancel.changed() => {
                        if *conn_cancel.borrow() {
                            return Ok(Response::Fetched {
                                topic,
                                high_watermark: last_high_watermark,
                                records: Vec::new(),
                            });
                        }
                    }
                    wait_res = tokio::time::timeout(remaining, rx.recv()) => {
                        match wait_res {
                            Ok(Ok(())) | Ok(Err(RecvError::Lagged(_))) => {
                                let fetched = storage.fetch(&topic, offset, capped_max).await?;
                                last_high_watermark = fetched.high_watermark;
                                if !fetched.records.is_empty() {
                                    return Ok(Response::Fetched {
                                        topic: fetched.topic,
                                        high_watermark: last_high_watermark,
                                        records: fetched.records,
                                    });
                                }
                            }
                            Ok(Err(RecvError::Closed)) | Err(_) => {
                                let final_fetch = storage.fetch(&topic, offset, capped_max).await?;
                                return Ok(Response::Fetched {
                                    topic: final_fetch.topic,
                                    high_watermark: final_fetch.high_watermark,
                                    records: final_fetch.records,
                                });
                            }
                        }
                    }
                }
            }
        }

        Request::CommitOffset {
            group_id,
            topic,
            next_offset,
        } => {
            let committed = storage
                .commit_offset(&group_id, &topic, next_offset)
                .await?;
            Ok(Response::OffsetCommitted {
                group_id,
                topic,
                next_offset: committed,
            })
        }

        Request::GetOffset { group_id, topic } => {
            let next_offset = storage.get_offset(&group_id, &topic).await?;
            Ok(Response::OffsetFetched {
                group_id,
                topic,
                next_offset,
            })
        }

        Request::ResetOffset {
            group_id,
            topic,
            target,
        } => {
            let next_offset = storage.reset_offset(&group_id, &topic, target).await?;
            Ok(Response::OffsetCommitted {
                group_id,
                topic,
                next_offset,
            })
        }
    }
}
