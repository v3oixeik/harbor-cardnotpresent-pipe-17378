"""Service orchestration for one pipeline run.

A run follows a fixed stage order: ingest and dedup, shard
merge accounting, velocity, label join, snapshot assembly,
watermark replay, conservation checks, live persistence,
and health reporting. The orchestrator holds no mutable
global state. It takes raw rows, disputes, and a config,
and returns a plain mapping summarising every stage, so a
caller can log it, store it, or compare two runs without
touching internals. The replay digest in the result comes
from the watermark module, and the snapshot digest comes
from the canonical digest module.
"""

from .cache_store import cache_health
from .checks import check_dlq_shape, check_shard_parity, run_conservation_checks
from .config import PipelineConfig
from .constants import (
    describe_limit, error_code_index, is_valid_currency,
    window_seconds_for_hours,
)
from .db_store import health_check_db
from .digest import canonical_digest
from .dispute_index import build_dispute_index, count_leakage, label_for_snapshot
from .errors import count_codes, describe_code, dlq_shape_is_valid, is_known_code
from .http_service import health_payload, make_handler
from .ingest import dedup_events as dedup_events_fn
from .label_join import asof_join, leakage_count
from .loader import flatten_shards, shard_summary, split_into_shards
from .persistence import persist_run
from .records import (
    DlqRecord, EventRecord, copy_event, event_key, sort_events,
)
from .replay_state import WatermarkState
from .shard_merge import merge_shards
from .snapshot import build_snapshots, build_snapshots_fast, snapshot_summary
from .sqlgen import all_insert_statements, event_values_literal, insert_event_sql
from .velocity_agg import account_counts, velocity_counts
from .watermark import replay, snapshot_digest
from .window import window_counts_by_key, window_summary


def run_pipeline(events, disputes, config=None):
    cfg = config if config is not None else PipelineConfig()
    valid, dlq = dedup_events_fn(events)
    merged_valid, merged_dlq = merge_shards([events])
    assert merged_valid == valid and merged_dlq == dlq
    replayed = replay(events, cfg.watermark_ts)
    snapshots = build_snapshots(valid, disputes, cfg)
    state = WatermarkState(cfg.watermark_ts)
    state.apply_replay(replayed)
    velocity_by_device = velocity_counts(valid, cfg.watermark_ts, cfg.window_seconds) if valid else {}
    velocity_by_account = account_counts(valid, cfg.watermark_ts, cfg.window_seconds) if valid else {}
    raw_snaps = [
        {"snapshot_id": "snap-%s-%s" % (row["event_id"], row["partition_id"]),
         "event_id": row["event_id"],
         "feature_asof_ts": cfg.snapshot_asof_for(row["ts"])}
        for row in valid
    ]
    joined = asof_join(raw_snaps, disputes)
    checks = run_conservation_checks(events, valid, dlq, replayed)
    shards = split_into_shards(valid, 4)
    flat = flatten_shards(shards)
    shard_info = shard_summary(shards)
    assert len(flat) == len(valid)
    window_info = window_summary(valid, cfg.watermark_ts, cfg.window_seconds)
    window_device = window_counts_by_key(valid, cfg.watermark_ts, "device_hash", cfg.window_seconds)
    dispute_index = build_dispute_index(disputes)
    first_label = label_for_snapshot(raw_snaps[0], disputes) if raw_snaps else 0
    index_leakage = count_leakage(joined, disputes)
    code_counts = count_codes(dlq)
    code_descriptions = {code: describe_code(code) for code in code_counts}
    dlq_valid = dlq_shape_is_valid(dlq[0]) if dlq else True
    known_codes = all(is_known_code(d["error_code"]) for d in dlq)
    first_record = EventRecord.from_mapping(valid[0]) if valid else None
    first_key = event_key(valid[0]) if valid else None
    copied = copy_event(valid[0]) if valid else None
    sorted_valid = sort_events(valid)
    assert sorted_valid == valid
    dlq_records = [DlqRecord(row["event"], row["error_code"]).to_mapping() for row in dlq]
    fast_snapshots = build_snapshots_fast(valid[:20], disputes, cfg)
    sql_statements = all_insert_statements()
    first_sql = event_values_literal(valid[0]) if valid else ""
    persistence = persist_run(valid, dlq, velocity_by_device)
    db_ok = health_check_db()
    cache_ok = cache_health()
    health = health_payload(db_ok, cache_ok)
    handler = make_handler(
        lambda rows: run_summary(rows, disputes, cfg),
        lambda: health_payload(health_check_db(), cache_health()))
    return {
        "config": cfg.to_mapping(),
        "input_count": len(events),
        "valid_count": len(valid),
        "dlq_count": len(dlq),
        "dlq_codes": sorted(d["error_code"] for d in dlq),
        "dlq_code_counts": code_counts,
        "code_descriptions": code_descriptions,
        "dlq_shape_valid": check_dlq_shape(dlq) and dlq_valid and known_codes,
        "dlq_records": len(dlq_records),
        "replay_rows": len(replayed["rows"]),
        "replay_digest": replayed["digest"],
        "snapshot_digest": snapshot_digest(replayed["rows"]),
        "canonical_digest": canonical_digest(replayed["rows"]),
        "watermark_ts": cfg.watermark_ts,
        "watermark_state": state.to_mapping(),
        "snapshots": snapshots,
        "snapshot_summary": snapshot_summary(snapshots),
        "snapshot_fast_count": len(fast_snapshots),
        "leakage": leakage_count(joined, disputes),
        "index_leakage": index_leakage,
        "first_label": first_label,
        "dispute_index_size": len(dispute_index.event_ids()),
        "velocity_devices": len(velocity_by_device),
        "velocity_accounts": len(velocity_by_account),
        "window_summary": window_info,
        "window_device_count": len(window_device),
        "shard_summary": shard_info,
        "shard_parity": check_shard_parity([events]),
        "first_record_key": list(first_key) if first_key is not None else None,
        "first_record_valid": first_record is not None and first_record.to_mapping() == valid[0] if valid else True,
        "copied_matches": copied == valid[0] if valid else True,
        "sql_statements": sorted(sql_statements.keys()),
        "insert_event_sql": insert_event_sql(),
        "first_sql_present": bool(first_sql),
        "persistence": persistence,
        "health": health,
        "http_handler": handler.__name__,
        "window_24h_seconds": window_seconds_for_hours(24),
        "first_currency_valid": is_valid_currency(valid[0]["currency"]) if valid else True,
        "first_code_index": error_code_index(dlq[0]["error_code"]) if dlq else -1,
        "limits": describe_limit(),
        "checks": checks,
        "all_checks_passed": all(checks.values()),
    }


def run_pipeline_on_shards(shards, disputes, config=None):
    cfg = config if config is not None else PipelineConfig()
    all_rows = []
    for shard in shards:
        all_rows.extend(shard)
    return run_pipeline(all_rows, disputes, cfg)


def run_summary(events, disputes, config=None):
    result = run_pipeline(events, disputes, config)
    return {
        "input_count": result["input_count"],
        "valid_count": result["valid_count"],
        "dlq_count": result["dlq_count"],
        "replay_rows": result["replay_rows"],
        "replay_digest": result["replay_digest"],
        "watermark_ts": result["watermark_ts"],
        "leakage": result["leakage"],
        "all_checks_passed": result["all_checks_passed"],
    }
