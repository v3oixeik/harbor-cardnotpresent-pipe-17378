"""Layer tests for the service, snapshot, shard, SQL, and state modules.

These tests cover the second layer that sits on the four core
modules. Pure layer helpers are correct from the start and pass
on the legacy baseline. Coupled tests that run through ingest,
velocity, label join, or replay fail on the baseline and pass
under both independent fixes, which keeps the NOP gradient.
No test pins a literal digest from one implementation.
"""
import hashlib
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from environment.pipeline.checks import (
    check_conservation,
    check_dlq_shape,
    check_replay_parity,
    full_check_report,
    run_conservation_checks,
)
from environment.pipeline.cli import build_parser, run_from_args
from environment.pipeline.config import PipelineConfig
from environment.pipeline.constants import (
    DEFAULT_WINDOW_SECONDS,
    DIGEST_FIELDS,
    ERROR_CODES,
    MAX_AMOUNT_CENTS,
    VALID_CURRENCIES,
)
from environment.pipeline.digest import (
    canonical_digest,
    canonical_rows,
    digest_of_projected,
    empty_digest,
)
from environment.pipeline.dispute_index import (
    DisputeIndex,
    count_leakage,
    earliest_dispute,
    label_for_snapshot,
)
from environment.pipeline.errors import (
    ValidationError,
    count_codes,
    describe_code,
    dlq_shape_is_valid,
)
from environment.pipeline.ingest import dedup_events
from environment.pipeline.label_join import asof_join, leakage_count
from environment.pipeline.loader import (
    combined_events,
    flatten_shards,
    load_and_dedup,
    shard_summary,
    split_by_partition,
    split_into_shards,
)
from environment.pipeline.records import (
    DlqRecord,
    EventRecord,
    SnapshotRecord,
    copy_event,
    event_key,
    sort_events,
)
from environment.pipeline.replay_state import WatermarkState
from environment.pipeline.service import (
    run_pipeline,
    run_pipeline_on_shards,
    run_summary,
)
from environment.pipeline.shard_merge import (
    conservation_check,
    merge_orders_agree,
    merge_shards,
    merge_with_accounting,
)
from environment.pipeline.snapshot import (
    build_snapshots,
    build_snapshots_fast,
    snapshot_id_for,
    snapshot_summary,
)
from environment.pipeline.sqlgen import (
    all_insert_statements,
    dlq_values_literal,
    event_table_ddl,
    event_values_literal,
    insert_event_sql,
    insert_snapshot_sql,
    snapshot_values_literal,
    upsert_watermark_sql,
)
from environment.pipeline.velocity_agg import velocity_counts
from environment.pipeline.watermark import advance_watermark, replay, snapshot_digest
from environment.pipeline.window import (
    count_in_window,
    in_window,
    window_bounds,
    window_summary,
)
from environment.seed_cnp_events import generate

DEV_A = hashlib.sha256(b"a").hexdigest()
DEV_B = hashlib.sha256(b"b").hexdigest()


def ev(event_id="e1", partition_id=0, ts=1000, amount=500, currency="USD",
       device=DEV_A, account="acct-1"):
    return {"event_id": event_id, "partition_id": partition_id, "ts": ts,
            "amount_cents": amount, "currency": currency, "device_hash": device,
            "account_id": account}


def cfg(watermark=100000, window=86400):
    return PipelineConfig(window_seconds=window, watermark_ts=watermark)


def test_constants_contract_values():
    assert VALID_CURRENCIES == {"USD", "EUR", "GBP"}
    assert MAX_AMOUNT_CENTS == 100000000
    assert DEFAULT_WINDOW_SECONDS == 86400
    assert ERROR_CODES[0] == "not_a_mapping"
    assert ERROR_CODES[-1] == "bad_account"
    assert len(DIGEST_FIELDS) == 7
    assert "event_id" in DIGEST_FIELDS and "ts" in DIGEST_FIELDS


def test_records_roundtrip_and_key():
    rec = EventRecord("e1", 2, 1000, 500, "USD", DEV_A, "acct-1")
    row = rec.to_mapping()
    assert EventRecord.from_mapping(row) == rec
    assert rec.key() == ("e1", 2)
    assert event_key(row) == ("e1", 2)
    assert copy_event(row) == row and copy_event(row) is not row
    assert sort_events([ev("b", ts=2000), ev("a", ts=1000)])[0]["event_id"] == "a"


def test_records_snapshot_and_dlq_shapes():
    snap = SnapshotRecord("s1", "e1", 2000, device_velocity=3, label=1,
                          dispute_reason="risk")
    assert snap.to_mapping()["device_velocity_24h"] == 3
    assert SnapshotRecord.from_mapping(snap.to_mapping()).label == 1
    dlq = DlqRecord(ev("bad", currency="XXX"), "bad_currency")
    assert dlq_shape_is_valid(dlq.to_mapping())
    assert dlq.to_mapping()["error_code"] == "bad_currency"
    try:
        DlqRecord(ev(), "no_such_code")
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


def test_errors_catalogue_and_counts():
    assert describe_code("bad_amount").startswith("amount_cents")
    assert describe_code("unknown-code") == "unknown code"
    err = ValidationError("bad_currency", "XXX")
    assert err.code == "bad_currency"
    dlq = [{"event": ev("a"), "error_code": "bad_currency"},
           {"event": ev("b"), "error_code": "bad_currency"},
           {"event": ev("c"), "error_code": "bad_amount"}]
    assert count_codes(dlq) == {"bad_currency": 2, "bad_amount": 1}
    assert dlq_shape_is_valid(dlq[0])
    assert not dlq_shape_is_valid({"event": ev("a"), "error_code": "bad_currency",
                                   "extra": 1})


def test_config_defaults_and_variants():
    base = PipelineConfig()
    assert base.window_seconds == 86400 and base.watermark_ts == 0
    assert base.snapshot_asof_for(1000) == 4600
    moved = base.with_watermark(5000)
    assert moved.watermark_ts == 5000 and base.watermark_ts == 0
    assert moved != base
    assert PipelineConfig.from_mapping({"window_seconds": 3600}).window_seconds == 3600
    try:
        PipelineConfig.from_mapping({"surprise_key": 1})
        raise AssertionError("expected ValueError")
    except ValueError:
        pass
    try:
        PipelineConfig(window_seconds=0)
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


def test_window_half_open_boundaries():
    low, high = window_bounds(1000 + 86400)
    assert (low, high) == (1000, 1000 + 86400)
    assert not in_window(1000, 1000 + 86400)
    assert in_window(1001, 1000 + 86400)
    assert in_window(1000 + 86400, 1000 + 86400)
    assert not in_window(1000 + 86401, 1000 + 86400)
    assert count_in_window([1000, 1001, 1000 + 86400, 1000 + 86401],
                           1000 + 86400) == 2
    summary = window_summary([ev("a", ts=1000), ev("b", ts=2000)],
                             asof_ts=2000, window_seconds=86400)
    assert summary["inside"] == 2 and summary["outside"] == 0


def test_dispute_index_earliest_and_leakage():
    disputes = [{"event_id": "e1", "dispute_recorded_at": 3000, "reason": "late"},
                {"event_id": "e1", "dispute_recorded_at": 1000, "reason": "early"},
                {"event_id": "e1", "dispute_recorded_at": 9000, "reason": "future"}]
    index = DisputeIndex(disputes)
    assert index.earliest_qualifying("e1", 5000)["reason"] == "early"
    assert index.earliest_qualifying("e1", 500) is None
    assert index.qualifying_count("e1", 5000) == 2
    assert earliest_dispute(disputes, "e1", 5000)["reason"] == "early"
    assert label_for_snapshot({"event_id": "e1", "feature_asof_ts": 5000},
                              disputes) == (1, "early")
    assert label_for_snapshot({"event_id": "e1", "feature_asof_ts": 500},
                              disputes) == (0, None)
    joined = [{"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 500,
               "label": 1}]
    assert count_leakage(joined, disputes) == 1


def test_digest_canonical_invariants():
    rows = [ev("a", ts=1000), ev("b", ts=2000), ev("c", ts=3000)]
    assert canonical_digest(rows) == canonical_digest(list(reversed(rows)))
    assert canonical_digest(rows) == canonical_digest(rows + rows)
    assert canonical_digest(rows) != canonical_digest([ev("a", ts=1000, amount=501),
                                                       ev("b", ts=2000),
                                                       ev("c", ts=3000)])
    assert canonical_digest(rows) != canonical_digest([ev("a", ts=1000, currency="EUR"),
                                                       ev("b", ts=2000),
                                                       ev("c", ts=3000)])
    assert empty_digest() == hashlib.sha256(b"").hexdigest()
    assert canonical_digest([]) == empty_digest()
    projected = canonical_rows(rows)
    assert digest_of_projected(projected) == canonical_digest(rows)
    assert [r["event_id"] for r in projected] == ["a", "b", "c"]


def test_shard_merge_order_and_accounting():
    shards = [[ev("a", 0, 1000), ev("b", 1, 2000), ev("x", 0, 1500, currency="XXX")],
              [ev("c", 2, 3000), ev("a", 0, 1000)],
              [ev("d", 3, 4000, device=DEV_B), ev("b", 1, 2000)]]
    valid, dlq = merge_shards(shards)
    assert [r["event_id"] for r in valid] == ["a", "b", "c", "d"]
    assert [d["error_code"] for d in dlq] == ["bad_currency"]
    assert merge_orders_agree(shards, [[2, 1, 0], [1, 0, 2], [0, 2, 1]])
    accounting = merge_with_accounting(shards)
    assert accounting["input_count"] == 7
    assert accounting["valid_count"] == 4 and accounting["dlq_count"] == 1
    check = conservation_check(
        [r for s in shards for r in s], valid, dlq)
    assert check["balanced"] and check["dropped_duplicates"] == 2


def test_snapshot_assembly_matches_fast_path():
    rows = [ev("a", ts=1000), ev("b", ts=1100), ev("c", ts=2000, device=DEV_B)]
    disputes = [{"event_id": "a", "dispute_recorded_at": 1500, "reason": "risk"},
                {"event_id": "b", "dispute_recorded_at": 99999, "reason": "risk"}]
    built = build_snapshots(rows, disputes, cfg())
    fast = build_snapshots_fast(rows, disputes, cfg())
    assert built == fast
    by_id = {r["event_id"]: r for r in built}
    assert by_id["a"]["label"] == 1 and by_id["a"]["dispute_reason"] == "risk"
    assert by_id["b"]["label"] == 0
    assert by_id["a"]["device_velocity_24h"] == 2
    assert by_id["c"]["device_velocity_24h"] == 1
    assert [r["snapshot_id"] for r in built] == sorted(r["snapshot_id"] for r in built)
    assert snapshot_id_for(ev("a", 0)) == "snap-a-0"
    summary = snapshot_summary(built)
    assert summary["count"] == 3 and summary["labeled"] == 1


def test_sqlgen_statements_and_literals():
    statements = all_insert_statements()
    assert "cnp_events" in statements["events"]
    assert "ON CONFLICT (event_id, partition_id)" in statements["events"]
    assert "$1" in statements["events"] and "$7" in statements["events"]
    assert "feature_snapshots" in statements["snapshots"]
    assert "pipeline_watermarks" in statements["watermarks"]
    assert insert_event_sql() == statements["events"]
    assert insert_snapshot_sql() == statements["snapshots"]
    assert upsert_watermark_sql() == statements["watermarks"]
    literal = event_values_literal(ev("e1", amount=500))
    assert literal.startswith("INSERT INTO cnp_events VALUES (")
    assert "'e1'" in literal and "500" in literal
    quoted = event_values_literal(ev("o'brien", account="acct-'x"))
    assert "o''brien" in quoted
    snap_literal = snapshot_values_literal({
        "snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 2000,
        "device_velocity_24h": 2, "label": 1, "dispute_reason": None})
    assert snap_literal.endswith("NULL);")
    dlq_literal = dlq_values_literal({"event": ev("bad", currency="XXX"),
                                      "error_code": "bad_currency"})
    assert "bad_currency" in dlq_literal
    ddl = event_table_ddl()
    assert "PRIMARY KEY (event_id, partition_id)" in ddl
    assert "currency IN ('USD', 'EUR', 'GBP')" in ddl


def test_replay_state_advance_and_rollback():
    rows = [ev("a", ts=1000), ev("b", ts=2000), ev("late1", ts=8000)]
    state = WatermarkState(5000)
    first = state.run_replay(rows)
    assert [r["event_id"] for r in first["rows"]] == ["a", "b"]
    assert state.last_row_count == 2
    assert state.advance(3000) == 5000
    assert state.try_rollback(1000) is True
    assert state.watermark_ts == 5000
    second = state.advance_and_replay(rows, 9000)
    assert [r["event_id"] for r in second["rows"]] == ["a", "b", "late1"]
    assert second["digest"] == snapshot_digest(rows)
    assert state.history[-1]["watermark_ts"] == 9000
    assert advance_watermark(5000, 3000) == 5000


def test_checks_report_on_clean_run():
    rows = [ev("a", ts=1000), ev("b", ts=2000), ev("a", ts=1000),
            ev("bad", ts=3000, currency="XXX")]
    valid, dlq = dedup_events(rows)
    assert check_conservation(rows, valid, dlq)
    assert check_dlq_shape(dlq)
    assert check_replay_parity(rows, 5000)
    replayed = replay(rows, 5000)
    checks = run_conservation_checks(rows, valid, dlq, replayed)
    assert all(checks.values())
    report = full_check_report(rows, [], 5000)
    assert report["passed"] and report["valid"] == 2 and report["dlq"] == 1


def test_service_run_small_pipeline():
    rows = [ev("a", ts=1000), ev("b", ts=2000), ev("a", ts=1000),
            ev("bad", ts=3000, currency="XXX")]
    disputes = [{"event_id": "a", "dispute_recorded_at": 1500, "reason": "risk"}]
    result = run_pipeline(rows, disputes, cfg(watermark=5000))
    assert result["input_count"] == 4
    assert result["valid_count"] == 2 and result["dlq_count"] == 1
    assert result["replay_rows"] == 2
    assert result["leakage"] == 0
    assert result["all_checks_passed"] is True
    assert result["snapshot_summary"]["count"] == 2
    assert result["snapshot_summary"]["labeled"] == 1
    assert result["replay_digest"] == snapshot_digest(rows[:2])
    summary = run_summary(rows, disputes, cfg(watermark=5000))
    assert summary["valid_count"] == 2 and summary["all_checks_passed"] is True


def test_service_shard_run_agrees_with_flat_run():
    rows = [ev("a", 0, 1000), ev("b", 1, 2000), ev("c", 2, 3000)]
    disputes = []
    flat = run_pipeline(rows, disputes, cfg(watermark=5000))
    sharded = run_pipeline_on_shards([[rows[0], rows[2]], [rows[1]]], disputes,
                                     cfg(watermark=5000))
    assert sharded["valid_count"] == flat["valid_count"]
    assert sharded["replay_digest"] == flat["replay_digest"]
    assert sharded["snapshots"] == flat["snapshots"]


def test_loader_combined_and_partition_split():
    data = generate(n_events=40, n_late=5, n_disputes=3, n_corrupt=3)
    combined = combined_events(data)
    assert len(combined) == 48
    loaded = load_and_dedup(data)
    assert loaded["input_count"] == 48
    assert loaded["valid_count"] + loaded["dlq_count"] <= 48
    shards = split_by_partition(combined, shard_count=8)
    assert sum(len(s) for s in shards) == 48
    assert shard_summary(shards)["total_rows"] == 48
    assert sorted(flatten_shards(shards), key=lambda r: r["event_id"]) == sorted(combined, key=lambda r: r["event_id"])
    assert len(flatten_shards(split_into_shards(combined, 3))) == 48
    valid, dlq = dedup_events(combined)
    assert len(valid) == loaded["valid_count"]


def test_cli_small_run_summary():
    summary = run_from_args(["--watermark", "0", "--window", "86400", "--limit", "50"])
    assert summary["input_count"] == 50
    assert summary["valid_count"] == 50
    assert summary["replay_rows"] == 0
    assert summary["all_checks_passed"] is True
    parser = build_parser()
    parsed = parser.parse_args(["--watermark", "100", "--window", "3600"])
    assert parsed.watermark == 100 and parsed.window == 3600


def test_coupled_service_late_duplicate_and_rollback():
    early = [ev("a", ts=10000), ev("b", ts=10100)]
    late = ev("late1", ts=10800)
    disputes = [{"event_id": "a", "dispute_recorded_at": 20000, "reason": "risk"}]
    before = run_pipeline(early + [late], disputes, cfg(watermark=10200))
    assert [s["event_id"] for s in before["snapshots"]] == ["a", "b", "late1"]
    assert before["replay_rows"] == 2
    advanced = run_pipeline(early + [late], disputes, cfg(watermark=11000))
    assert advanced["replay_rows"] == 3
    assert advanced["replay_digest"] == snapshot_digest(early + [late])
    doubled = run_pipeline(early + [late] + early + [late], disputes,
                           cfg(watermark=11000))
    assert doubled["replay_digest"] == advanced["replay_digest"]
    assert doubled["valid_count"] == advanced["valid_count"]


def test_coupled_snapshot_velocity_label_agree():
    rows = [ev("a", ts=5000), ev("b", ts=5100), ev("c", ts=5200, device=DEV_B)]
    disputes = [{"event_id": "b", "dispute_recorded_at": 6000, "reason": "risk"}]
    snapshots = build_snapshots(rows, disputes, cfg())
    by_id = {r["event_id"]: r for r in snapshots}
    assert by_id["a"]["device_velocity_24h"] == 2
    assert by_id["b"]["label"] == 1
    assert by_id["c"]["label"] == 0
    assert velocity_counts(rows, 5200 + 3600) == {DEV_A: 2, DEV_B: 1}
    joined = asof_join(
        [{"snapshot_id": "s-%s" % r["event_id"], "event_id": r["event_id"],
          "feature_asof_ts": r["ts"] + 3600} for r in rows], disputes)
    assert leakage_count(joined, disputes) == 0


def test_coupled_full_fixture_service_counts():
    data = generate(n_events=200, n_late=30, n_disputes=10, n_corrupt=6)
    combined = data["events"] + data["late"] + data["corrupt"]
    valid, dlq = dedup_events(combined)
    expected_valid = len(data["events"]) + len(data["late"])
    assert len(valid) == expected_valid
    assert len(dlq) == len(data["corrupt"])
    result = run_pipeline(combined, data["disputes"], cfg(watermark=10 ** 12))
    assert result["valid_count"] == expected_valid
    assert result["replay_rows"] == expected_valid
    assert result["all_checks_passed"] is True
    assert result["leakage"] == 0
