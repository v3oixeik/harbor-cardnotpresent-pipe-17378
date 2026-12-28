-- CNP fraud feature pipeline schema. PostgreSQL 16 dialect.
-- The idempotency key is the composite primary key below.
CREATE TABLE IF NOT EXISTS cnp_events (
    event_id TEXT NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    ts BIGINT NOT NULL CHECK (ts > 0),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    currency TEXT NOT NULL CHECK (currency IN ('USD', 'EUR', 'GBP')),
    device_hash TEXT NOT NULL CHECK (device_hash ~ '^[0-9a-f]{64}$'),
    account_id TEXT NOT NULL,
    PRIMARY KEY (event_id, partition_id)
);
CREATE INDEX IF NOT EXISTS idx_cnp_device_ts ON cnp_events (device_hash, ts);
CREATE INDEX IF NOT EXISTS idx_cnp_account_ts ON cnp_events (account_id, ts);

CREATE TABLE IF NOT EXISTS pipeline_dlq (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT,
    partition_id INTEGER,
    error_code TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS feature_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    feature_asof_ts BIGINT NOT NULL,
    device_velocity_24h INTEGER NOT NULL DEFAULT 0,
    label INTEGER CHECK (label IN (0, 1)),
    dispute_reason TEXT
);

CREATE TABLE IF NOT EXISTS disputes (
    event_id TEXT NOT NULL,
    dispute_recorded_at BIGINT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (event_id, dispute_recorded_at)
);

CREATE TABLE IF NOT EXISTS pipeline_watermarks (
    pipeline_name TEXT PRIMARY KEY,
    watermark_ts BIGINT NOT NULL,
    snapshot_digest TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
