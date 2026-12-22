use std::time::Duration;

use pgstream_protocol::DEFAULT_MAX_FRAME_SIZE;

/// Configuration for [`crate::PgStreamClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Server address (e.g. `"127.0.0.1:9092"`).
    pub addr: String,
    /// Timeout when establishing the TCP connection (default: 5s).
    pub connect_timeout: Duration,
    /// Base per-request timeout (automatically extended for long-polling `Fetch`, default: 10s).
    pub request_timeout: Duration,
    /// Maximum frame body size in bytes (default: 16 MiB).
    pub max_frame_size: usize,
    /// Automatically create missing topics on publish (default: `true`).
    pub auto_create_topics: bool,
    /// Automatically re-establish dropped TCP connections on subsequent requests (default: `true`).
    pub auto_reconnect: bool,
    /// Initial backoff delay before the first reconnect retry (default: 100ms).
    pub reconnect_initial_backoff: Duration,
    /// Maximum backoff delay between reconnect attempts (default: 5s).
    pub reconnect_max_backoff: Duration,
    /// Maximum number of reconnect attempts per request cycle (`None` = unlimited, default: `Some(5)`).
    pub max_reconnect_attempts: Option<u32>,
}

impl ClientConfig {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            auto_create_topics: true,
            auto_reconnect: true,
            reconnect_initial_backoff: Duration::from_millis(100),
            reconnect_max_backoff: Duration::from_secs(5),
            max_reconnect_attempts: Some(5),
        }
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub fn with_max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.max_frame_size = max_frame_size;
        self
    }

    pub fn with_auto_create_topics(mut self, enabled: bool) -> Self {
        self.auto_create_topics = enabled;
        self
    }

    pub fn with_auto_reconnect(mut self, enabled: bool) -> Self {
        self.auto_reconnect = enabled;
        self
    }

    pub fn with_reconnect_initial_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_initial_backoff = backoff;
        self
    }

    pub fn with_reconnect_max_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_max_backoff = backoff;
        self
    }

    pub fn with_max_reconnect_attempts(mut self, max_attempts: Option<u32>) -> Self {
        self.max_reconnect_attempts = max_attempts;
        self
    }
}

/// Strategy used when a consumer group has no committed offset yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OffsetReset {
    /// Start reading from the earliest retained offset in the topic.
    #[default]
    Earliest,
    /// Start reading only new messages published after consumer initialization.
    Latest,
}

/// Configuration for [`crate::Consumer`].
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    pub group_id: String,
    pub topic: String,
    pub offset_reset: OffsetReset,
    pub max_batch_size: u32,
    pub wait_timeout: Duration,
    pub auto_commit: bool,
    /// Automatically create the subscribed topic if it does not exist yet (default: `true`).
    pub auto_create_topic: bool,
    /// Optional retention duration used when auto-creating the topic (default: `None`).
    pub topic_retention: Option<Duration>,
}

impl ConsumerConfig {
    pub fn new(group_id: impl Into<String>, topic: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            topic: topic.into(),
            offset_reset: OffsetReset::Earliest,
            max_batch_size: 100,
            wait_timeout: Duration::from_secs(5),
            auto_commit: false,
            auto_create_topic: true,
            topic_retention: None,
        }
    }

    pub fn with_offset_reset(mut self, reset: OffsetReset) -> Self {
        self.offset_reset = reset;
        self
    }

    pub fn with_max_batch_size(mut self, max_batch_size: u32) -> Self {
        self.max_batch_size = max_batch_size.max(1);
        self
    }

    pub fn with_wait_timeout(mut self, wait_timeout: Duration) -> Self {
        self.wait_timeout = wait_timeout;
        self
    }

    pub fn with_auto_commit(mut self, auto_commit: bool) -> Self {
        self.auto_commit = auto_commit;
        self
    }

    pub fn with_auto_create_topic(mut self, enabled: bool) -> Self {
        self.auto_create_topic = enabled;
        self
    }

    pub fn with_topic_retention(mut self, retention: Option<Duration>) -> Self {
        self.topic_retention = retention;
        self
    }
}
