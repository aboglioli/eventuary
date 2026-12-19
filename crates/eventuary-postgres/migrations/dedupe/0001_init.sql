CREATE TABLE IF NOT EXISTS {dedupe_keys} (
    event_id     UUID        NOT NULL PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
