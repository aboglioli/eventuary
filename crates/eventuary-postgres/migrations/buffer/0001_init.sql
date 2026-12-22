CREATE TABLE IF NOT EXISTS {buffer_entries} (
    id        BIGSERIAL    PRIMARY KEY,
    event     JSONB        NOT NULL,
    cursor    JSONB        NOT NULL,
    pushed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_buffer_entries_pushed_at ON {buffer_entries} (pushed_at);
