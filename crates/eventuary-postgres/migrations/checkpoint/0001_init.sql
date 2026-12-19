CREATE TABLE IF NOT EXISTS {offsets} (
    consumer_group_id TEXT  NOT NULL,
    stream_id         TEXT  NOT NULL,
    cursor_id         TEXT  NOT NULL,
    cursor            JSONB NOT NULL,
    cursor_order      BYTEA NOT NULL,
    PRIMARY KEY (consumer_group_id, stream_id, cursor_id)
);
