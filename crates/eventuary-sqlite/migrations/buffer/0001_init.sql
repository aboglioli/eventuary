CREATE TABLE IF NOT EXISTS {buffer_entries} (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    event     TEXT    NOT NULL,
    cursor    TEXT    NOT NULL,
    pushed_at TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

DROP INDEX IF EXISTS idx_buffer_entries_pushed_at;

CREATE INDEX IF NOT EXISTS "{buffer_entries_name}_pushed_at_idx" ON {buffer_entries} (pushed_at);
