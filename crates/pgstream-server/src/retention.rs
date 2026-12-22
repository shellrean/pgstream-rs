use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tracing::{debug, warn};

use crate::notify::TopicNotifier;
use crate::storage::Storage;

/// Spawns a periodic background task that enforces per-topic `retention_ms`
/// and prunes idle notification channels.
pub fn spawn_retention_task<S: Storage>(
    storage: Arc<S>,
    notifier: Arc<TopicNotifier>,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if interval.is_zero() {
            warn!("retention_interval is 0; background retention cleanup disabled");
            return;
        }

        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            if *shutdown.borrow() {
                debug!("retention worker shutting down");
                break;
            }

            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        debug!("retention worker shutting down");
                        break;
                    }
                }
                _ = ticker.tick() => {
                    match storage.cleanup_expired().await {
                        Ok(deleted) if deleted > 0 => {
                            debug!(deleted, "retention cleanup removed expired records");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            warn!(error = %err, "retention cleanup failed");
                        }
                    }
                    notifier.prune_idle();
                }
            }
        }
    })
}
