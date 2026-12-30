"""Live integration tests against real Postgres, Redis, and HTTP.

These tests run only when REQUIRE_LIVE_INFRA=1 or PGHOST is
set, which is the verify service in docker compose. Offline
they return immediately and pass as no ops. When live they
use native pg8000, native redis, and urllib directly, never
through a test double, to check persisted rows, table
structure, cache keys and TTL, command growth, and real TCP
HTTP end to end behavior.
"""
import hashlib
import json
import os
import pathlib
import sys
import uuid

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

LIVE = os.environ.get("REQUIRE_LIVE_INFRA") == "1" or bool(os.environ.get("PGHOST"))
API_BASE = os.environ.get("API_BASE_URL", "http://api:8080").rstrip("/")
DEV = hashlib.sha256(b"live-test").hexdigest()


def _db_config():
    return {
        "host": os.environ.get("PGHOST", "db"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "database": os.environ.get("PGDATABASE", "cnp_pipeline"),
        "user": os.environ.get("PGUSER", "pipeline"),
        "password": os.environ.get("PGPASSWORD", ""),
    }


def _probe_event():
    return {"event_id": "live-" + uuid.uuid4().hex[:12], "partition_id": 0,
            "ts": 1700005000, "amount_cents": 1234, "currency": "USD",
            "device_hash": DEV, "account_id": "acct-live-1"}


def test_live_db_persist_and_count():
    if not LIVE:
        return
    import pg8000.dbapi
    from environment.pipeline.config import PipelineConfig
    from environment.pipeline.service import run_pipeline
    cfg = _db_config()
    conn = pg8000.dbapi.connect(**cfg)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM cnp_events")
            before = int(cur.fetchone()[0])
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = %s ORDER BY ordinal_position",
                ("cnp_events",))
            columns = [row[0] for row in cur.fetchall()]
        finally:
            cur.close()
    finally:
        conn.close()
    assert columns == ["event_id", "partition_id", "ts", "amount_cents",
                       "currency", "device_hash", "account_id"]
    probe = _probe_event()
    result = run_pipeline([probe], [], PipelineConfig(watermark_ts=1700006000))
    assert result["valid_count"] == 1
    assert result["persistence"]["db"]["live"] is True
    conn = pg8000.dbapi.connect(**cfg)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM cnp_events")
            after = int(cur.fetchone()[0])
            cur.execute("SELECT amount_cents FROM cnp_events WHERE event_id = %s",
                        (probe["event_id"],))
            row = cur.fetchone()
        finally:
            cur.close()
    finally:
        conn.close()
    assert after == before + 1
    assert row is not None and row[0] == 1234


def test_live_db_tables_present():
    if not LIVE:
        return
    import pg8000.dbapi
    cfg = _db_config()
    conn = pg8000.dbapi.connect(**cfg)
    try:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = %s ORDER BY table_name",
                ("public",))
            tables = {row[0] for row in cur.fetchall()}
        finally:
            cur.close()
    finally:
        conn.close()
    for name in ("cnp_events", "pipeline_dlq", "feature_snapshots",
                 "disputes", "pipeline_watermarks"):
        assert name in tables


def test_live_redis_keys_ttl_and_stats():
    if not LIVE:
        return
    import redis
    from environment.pipeline.cache_store import cache_stats, cache_velocity, get_cached_velocity
    client = redis.Redis(host=os.environ.get("REDIS_HOST", "cache"),
                         port=int(os.environ.get("REDIS_PORT", "6379")),
                         db=0, socket_timeout=5, decode_responses=True)
    try:
        before = int(client.info("stats")["total_commands_processed"])
        assert client.ping() is True
    finally:
        client.close()
    key = "live-dev-" + uuid.uuid4().hex[:8]
    result = cache_velocity({key: 3}, ttl=3600)
    assert result["live"] is True
    assert get_cached_velocity(key) == 3
    client = redis.Redis(host=os.environ.get("REDIS_HOST", "cache"),
                         port=int(os.environ.get("REDIS_PORT", "6379")),
                         db=0, socket_timeout=5, decode_responses=True)
    try:
        ttl = client.ttl("velocity:device:" + key)
        after = int(client.info("stats")["total_commands_processed"])
    finally:
        client.close()
    assert 0 < ttl <= 3600
    assert after > before
    stats = cache_stats()
    assert stats["live"] is True and stats["total_commands_processed"] >= after


def test_live_http_end_to_end():
    if not LIVE:
        return
    import urllib.request
    from environment.pipeline.config import PipelineConfig
    from environment.pipeline.service import run_pipeline
    probe = _probe_event()
    body = json.dumps([probe]).encode()
    req = urllib.request.Request(API_BASE + "/events", data=body,
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        assert resp.status == 200
        payload = json.loads(resp.read().decode())
    assert payload["valid_count"] == 1
    assert payload["all_checks_passed"] is True
    with urllib.request.urlopen(API_BASE + "/health", timeout=10) as resp:
        assert resp.status == 200
        health = json.loads(resp.read().decode())
    assert health["db_ok"] is True
    assert health["cache_ok"] is True
    assert health["status"] == "ok"
    with urllib.request.urlopen(API_BASE + "/summary", timeout=10) as resp:
        assert resp.status == 200
        summary = json.loads(resp.read().decode())
    assert summary["input_count"] == 0
