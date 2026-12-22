use std::collections::HashMap;
use std::sync::RwLock;

use tokio::sync::broadcast;

const CHANNEL_CAPACITY: usize = 256;

/// In-process pub/sub notification hub waking long-polling `Fetch` requests
/// whenever new records are committed to a topic (fed by both local publishes
/// and PostgreSQL `LISTEN/NOTIFY`).
#[derive(Debug, Default)]
pub struct TopicNotifier {
    channels: RwLock<HashMap<String, broadcast::Sender<()>>>,
}

impl TopicNotifier {
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribes to arrival notifications for `topic`.
    ///
    /// Callers MUST subscribe *before* querying storage so no commit between
    /// the query and the await can be missed.
    pub fn subscribe(&self, topic: &str) -> broadcast::Receiver<()> {
        {
            let guard = self.channels.read().unwrap_or_else(|e| e.into_inner());
            if let Some(tx) = guard.get(topic) {
                return tx.subscribe();
            }
        }

        let mut guard = self.channels.write().unwrap_or_else(|e| e.into_inner());
        let tx = guard
            .entry(topic.to_string())
            .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0);
        tx.subscribe()
    }

    /// Wakes all waiters subscribed to `topic`.
    pub fn notify(&self, topic: &str) {
        let guard = self.channels.read().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = guard.get(topic) {
            let _ = tx.send(());
        }
    }

    /// Wakes waiters across every topic (used after a `PgListener` reconnect).
    pub fn notify_all(&self) {
        let guard = self.channels.read().unwrap_or_else(|e| e.into_inner());
        for tx in guard.values() {
            let _ = tx.send(());
        }
    }

    /// Removes idle channels with zero active subscribers to prevent unbounded growth.
    pub fn prune_idle(&self) {
        let mut guard = self.channels.write().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, tx| tx.receiver_count() > 0);
    }

    #[cfg(test)]
    pub(crate) fn channel_count(&self) -> usize {
        self.channels
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}
