-- pgstream core schema: append-only topics, ordered log messages, and consumer group offsets.

CREATE TABLE IF NOT EXISTS pgstream_topics (
    name            TEXT PRIMARY KEY,
    next_offset     BIGINT NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    retention_ms    BIGINT CHECK (retention_ms IS NULL OR retention_ms > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pgstream_messages (
    topic           TEXT NOT NULL REFERENCES pgstream_topics(name) ON DELETE CASCADE,
    msg_offset      BIGINT NOT NULL CHECK (msg_offset >= 0),
    msg_key         BYTEA,
    payload         BYTEA NOT NULL,
    headers         JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, msg_offset)
);

-- Supports efficient retention cleanup queries per topic.
CREATE INDEX IF NOT EXISTS idx_pgstream_messages_topic_created_at
    ON pgstream_messages (topic, created_at);

CREATE TABLE IF NOT EXISTS pgstream_consumer_offsets (
    group_id        TEXT NOT NULL,
    topic           TEXT NOT NULL REFERENCES pgstream_topics(name) ON DELETE CASCADE,
    next_offset     BIGINT NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, topic)
);
