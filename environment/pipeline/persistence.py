"""Persistence bridge between a pipeline run and live stores.

One call persists valid rows and DLQ rows to the live
database when PGHOST is set, and caches device velocity in
the live cache when REDIS_HOST is set. Without those
variables the bridge reports live False and writes nothing
to a network. It never writes the same key twice.
"""
from .cache_store import cache_velocity
from .db_store import persist_events, schema_sql_text
from .sqlgen import all_insert_statements, event_table_ddl


def persist_run(valid, dlq, velocity_by_device):
    db_result = persist_events(valid, dlq)
    cache_result = cache_velocity(velocity_by_device)
    return {
        "db": db_result,
        "cache": cache_result,
        "live": bool(db_result.get("live") or cache_result.get("live")),
        "schema_present": bool(schema_sql_text()),
        "statements": sorted(all_insert_statements().keys()),
        "ddl_present": bool(event_table_ddl()),
    }


def verify_persisted_counts(expected_events):
    from .db_store import count_events
    actual = count_events()
    return {"expected": expected_events, "actual": actual,
            "match": actual == expected_events}
