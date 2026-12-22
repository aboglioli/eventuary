CREATE TABLE IF NOT EXISTS {multiplexer_completions} (
    event_id      TEXT NOT NULL,
    subscriber_id TEXT NOT NULL,
    completed_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (event_id, subscriber_id)
);
