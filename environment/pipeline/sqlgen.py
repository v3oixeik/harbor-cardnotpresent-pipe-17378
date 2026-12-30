"""SQL generation matching the container schema.

The schema file defines five tables with the same keys and
checks as the Python contract. This module renders the
parameterised insert statements and literal insert values
for those tables, so a loader can move a pipeline run into
the database without hand writing SQL per row. Literals are
escaped by doubling single quotes, integers render as plain
numbers, and missing optional text renders as NULL. The
generated statements name the same tables and columns as
the schema, and the DDL fragment here mirrors its primary
keys and check clauses for review purposes.
"""

from .constants import (
    TABLE_DISPUTES,
    TABLE_DLQ,
    TABLE_EVENTS,
    TABLE_SNAPSHOTS,
    TABLE_WATERMARKS,
)


def _literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ValueError("unsupported literal type: %r" % (type(value),))


def insert_event_sql():
    return (
        "INSERT INTO %s (event_id, partition_id, ts, amount_cents, "
        "currency, device_hash, account_id) VALUES "
        "($1, $2, $3, $4, $5, $6, $7) "
        "ON CONFLICT (event_id, partition_id) DO NOTHING;"
        % TABLE_EVENTS
    )


def insert_dlq_sql():
    return (
        "INSERT INTO %s (event_id, partition_id, error_code, raw_payload) "
        "VALUES ($1, $2, $3, $4);" % TABLE_DLQ
    )


def insert_snapshot_sql():
    return (
        "INSERT INTO %s (snapshot_id, event_id, feature_asof_ts, "
        "device_velocity_24h, label, dispute_reason) VALUES "
        "($1, $2, $3, $4, $5, $6) "
        "ON CONFLICT (snapshot_id) DO NOTHING;" % TABLE_SNAPSHOTS
    )


def insert_dispute_sql():
    return (
        "INSERT INTO %s (event_id, dispute_recorded_at, reason) VALUES "
        "($1, $2, $3) ON CONFLICT (event_id, dispute_recorded_at) "
        "DO NOTHING;" % TABLE_DISPUTES
    )


def upsert_watermark_sql():
    return (
        "INSERT INTO %s (pipeline_name, watermark_ts, snapshot_digest) "
        "VALUES ($1, $2, $3) ON CONFLICT (pipeline_name) DO UPDATE SET "
        "watermark_ts = EXCLUDED.watermark_ts, "
        "snapshot_digest = EXCLUDED.snapshot_digest;" % TABLE_WATERMARKS
    )


def event_values_literal(row):
    fields = ("event_id", "partition_id", "ts", "amount_cents",
              "currency", "device_hash", "account_id")
    rendered = ", ".join(_literal(row[field]) for field in fields)
    return "INSERT INTO %s VALUES (%s);" % (TABLE_EVENTS, rendered)


def snapshot_values_literal(row):
    rendered = ", ".join((
        _literal(row["snapshot_id"]),
        _literal(row["event_id"]),
        _literal(row["feature_asof_ts"]),
        _literal(row.get("device_velocity_24h", 0)),
        _literal(row.get("label", 0)),
        _literal(row.get("dispute_reason")),
    ))
    return "INSERT INTO %s VALUES (%s);" % (TABLE_SNAPSHOTS, rendered)


def dlq_values_literal(row):
    import json as _json
    payload = _json.dumps(row["event"], sort_keys=True, separators=(",", ":"))
    event = row["event"]
    event_id = event.get("event_id") if isinstance(event, dict) else None
    partition = event.get("partition_id") if isinstance(event, dict) else None
    rendered = ", ".join((
        _literal(event_id),
        _literal(partition),
        _literal(row["error_code"]),
        _literal(payload),
    ))
    return "INSERT INTO %s VALUES (%s);" % (TABLE_DLQ, rendered)


def event_table_ddl():
    return (
        "CREATE TABLE IF NOT EXISTS cnp_events (event_id TEXT NOT NULL, "
        "partition_id INTEGER NOT NULL CHECK (partition_id >= 0), "
        "ts BIGINT NOT NULL CHECK (ts > 0), "
        "amount_cents BIGINT NOT NULL CHECK (amount_cents > 0), "
        "currency TEXT NOT NULL CHECK (currency IN ('USD', 'EUR', 'GBP')), "
        "device_hash TEXT NOT NULL CHECK (device_hash ~ '^[0-9a-f]{64}$'), "
        "account_id TEXT NOT NULL, PRIMARY KEY (event_id, partition_id));"
    )


def all_insert_statements():
    return {
        "events": insert_event_sql(),
        "dlq": insert_dlq_sql(),
        "snapshots": insert_snapshot_sql(),
        "disputes": insert_dispute_sql(),
        "watermarks": upsert_watermark_sql(),
    }
