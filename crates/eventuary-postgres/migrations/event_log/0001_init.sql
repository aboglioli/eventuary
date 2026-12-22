CREATE TABLE IF NOT EXISTS {events} (
    sequence BIGSERIAL PRIMARY KEY,
    id UUID NOT NULL UNIQUE,
    organization TEXT NOT NULL,
    namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    event_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    content_type TEXT NOT NULL,
    metadata JSONB NOT NULL,
    partition_key TEXT,
    partition_hash BIGINT,
    partition_id BIGINT,
    partition_count BIGINT,
    partition_strategy TEXT,
    timestamp TIMESTAMPTZ NOT NULL,
    schema_version INTEGER NOT NULL,
    spec_version INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_timestamp ON {events} (timestamp);
