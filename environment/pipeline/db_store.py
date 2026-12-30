"""Live database store for pipeline rows using pg8000.

The store connects only when PGHOST is set. Without that
variable every call reports live False and touches no network.
A live connection is always closed in a finally block.
"""
import json
import os
import pathlib


def live_db_config():
    host = os.environ.get("PGHOST")
    if not host:
        return None
    return {
        "host": host,
        "port": int(os.environ.get("PGPORT", "5432")),
        "database": os.environ.get("PGDATABASE", "cnp_pipeline"),
        "user": os.environ.get("PGUSER", "pipeline"),
        "password": os.environ.get("PGPASSWORD", ""),
    }


def connect_db(config=None):
    cfg = config if config is not None else live_db_config()
    if cfg is None:
        return None
    import pg8000.dbapi
    return pg8000.dbapi.connect(
        host=cfg["host"], port=cfg["port"], database=cfg["database"],
        user=cfg["user"], password=cfg["password"])


def schema_sql_text():
    here = pathlib.Path(__file__).resolve()
    for base in (here.parents[2], here.parents[3], here.parents[1]):
        path = base / "db" / "init" / "schema.sql"
        if path.is_file():
            return path.read_text()
    return ""


def health_check_db(config=None):
    conn = connect_db(config)
    if conn is None:
        return False
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT 1")
            row = cur.fetchone()
            return row is not None and row[0] == 1
        finally:
            cur.close()
    except Exception:
        return False
    finally:
        conn.close()


def persist_events(valid, dlq, config=None):
    conn = connect_db(config)
    if conn is None:
        return {"live": False, "inserted": 0, "dlq_inserted": 0}
    inserted = 0
    dlq_inserted = 0
    try:
        cur = conn.cursor()
        try:
            for row in valid:
                cur.execute(
                    "INSERT INTO cnp_events (event_id, partition_id, ts, "
                    "amount_cents, currency, device_hash, account_id) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (event_id, partition_id) DO NOTHING",
                    (row["event_id"], row["partition_id"], row["ts"],
                     row["amount_cents"], row["currency"],
                     row["device_hash"], row["account_id"]))
                inserted += 1
            for row in dlq:
                event = row["event"]
                event_id = event.get("event_id") if isinstance(event, dict) else None
                partition = event.get("partition_id") if isinstance(event, dict) else None
                cur.execute(
                    "INSERT INTO pipeline_dlq (event_id, partition_id, "
                    "error_code, raw_payload) VALUES (%s, %s, %s, %s)",
                    (event_id, partition, row["error_code"],
                     json.dumps(event, sort_keys=True, default=str)))
                dlq_inserted += 1
            conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()
    return {"live": True, "inserted": inserted, "dlq_inserted": dlq_inserted}


def count_events(config=None):
    conn = connect_db(config)
    if conn is None:
        return 0
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM cnp_events")
            return int(cur.fetchone()[0])
        finally:
            cur.close()
    finally:
        conn.close()


def table_columns(config=None):
    conn = connect_db(config)
    if conn is None:
        return []
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = %s ORDER BY ordinal_position",
                ("cnp_events",))
            return [row[0] for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        conn.close()
