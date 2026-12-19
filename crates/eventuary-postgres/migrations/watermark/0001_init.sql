CREATE TABLE IF NOT EXISTS {watermarks} (
    key        TEXT        NOT NULL PRIMARY KEY,
    ts         TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
