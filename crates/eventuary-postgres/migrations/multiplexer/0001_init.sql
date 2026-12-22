CREATE TABLE IF NOT EXISTS {multiplexer_completions} (
    event_id      UUID        NOT NULL,
    subscriber_id TEXT        NOT NULL,
    completed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, subscriber_id)
);
