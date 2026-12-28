"""Behavior tests for the CNP pipeline refactor.

Tests assert observable behavior only. No literal digest from a
specific implementation is pinned, so a second valid design passes.
"""
import copy
import hashlib
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from environment.pipeline.ingest import dedup_events, validate_event
from environment.pipeline.velocity_agg import account_counts, device_velocity, velocity_counts
from environment.pipeline.label_join import asof_join, leakage_count
from environment.pipeline.watermark import advance_watermark, replay, snapshot_digest
from environment.seed_cnp_events import generate, fixture_digest

DEV_A = hashlib.sha256(b"a").hexdigest()
DEV_B = hashlib.sha256(b"b").hexdigest()

def ev(event_id="e1", partition_id=0, ts=1000, amount=500, currency="USD", device=DEV_A, account="acct-1"):
    return {"event_id": event_id, "partition_id": partition_id, "ts": ts,
            "amount_cents": amount, "currency": currency, "device_hash": device,
            "account_id": account}

def test_dedup_same_key_keeps_one():
    valid, dlq = dedup_events([ev(), ev(), ev()])
    assert len(valid) == 1 and dlq == []

def test_same_event_other_partition_kept():
    valid, _ = dedup_events([ev(partition_id=0), ev(partition_id=1)])
    assert len(valid) == 2

def test_first_occurrence_wins():
    valid, _ = dedup_events([ev(amount=500), ev(amount=999)])
    assert valid[0]["amount_cents"] == 500

def test_output_sorted_by_ts_then_id():
    valid, _ = dedup_events([ev("e2", ts=2000), ev("e1", ts=2000), ev("e3", ts=500)])
    assert [r["event_id"] for r in valid] == ["e3", "e1", "e2"]

def test_bad_currency_quarantined():
    valid, dlq = dedup_events([ev(), ev("e2", currency="XXX")])
    assert len(valid) == 1 and len(dlq) == 1 and dlq[0]["error_code"] == "bad_currency"

def test_negative_amount_quarantined():
    _, dlq = dedup_events([ev(amount=-1)])
    assert dlq[0]["error_code"] == "bad_amount"

def test_zero_amount_quarantined():
    _, dlq = dedup_events([ev(amount=0)])
    assert dlq[0]["error_code"] == "bad_amount"

def test_bool_amount_quarantined():
    _, dlq = dedup_events([ev(amount=True)])
    assert dlq[0]["error_code"] == "bad_amount"

def test_huge_amount_quarantined():
    _, dlq = dedup_events([ev(amount=100000001)])
    assert dlq[0]["error_code"] == "amount_too_large"

def test_bad_device_hash_quarantined():
    _, dlq = dedup_events([ev(device="xyz")])
    assert dlq[0]["error_code"] == "bad_device_hash"

def test_uppercase_device_hash_quarantined():
    _, dlq = dedup_events([ev(device=DEV_A.upper())])
    assert dlq[0]["error_code"] == "bad_device_hash"

def test_bad_partition_quarantined():
    _, dlq = dedup_events([ev(partition_id=-1)])
    assert dlq[0]["error_code"] == "bad_partition"

def test_bad_timestamp_quarantined():
    _, dlq = dedup_events([ev(ts=0)])
    assert dlq[0]["error_code"] == "bad_timestamp"

def test_empty_event_id_quarantined():
    _, dlq = dedup_events([ev(event_id="")])
    assert dlq[0]["error_code"] == "bad_event_id"

def test_validate_valid_row_is_none():
    assert validate_event(ev()) is None
    assert validate_event(ev(currency="EUR")) is None
    assert validate_event(ev(currency="GBP")) is None

def test_velocity_window_half_open():
    rows = [ev("a", ts=1000), ev("b", ts=1000 + 86400), ev("c", ts=1000 + 86401)]
    counts = velocity_counts(rows, asof_ts=1000 + 86400)
    assert counts[DEV_A] == 1

def test_velocity_excludes_future():
    rows = [ev("a", ts=5000), ev("b", ts=9000)]
    assert velocity_counts(rows, asof_ts=5000)[DEV_A] == 1

def test_velocity_dedups_internally():
    rows = [ev("a", ts=5000), ev("a", ts=5000), ev("b", ts=5000)]
    assert device_velocity(rows, DEV_A, asof_ts=5000) == 2

def test_velocity_per_device_and_account():
    rows = [ev("a", ts=5000), ev("b", ts=5000, device=DEV_B, account="acct-2")]
    assert velocity_counts(rows, 5000) == {DEV_A: 1, DEV_B: 1}
    assert account_counts(rows, 5000) == {"acct-1": 1, "acct-2": 1}

def test_velocity_custom_window():
    rows = [ev("a", ts=100), ev("b", ts=1000)]
    assert device_velocity(rows, DEV_A, asof_ts=1000, window_seconds=100) == 1

def test_velocity_ignores_corrupt():
    rows = [ev("a", ts=5000), ev("b", ts=5000, currency="XXX")]
    assert device_velocity(rows, DEV_A, asof_ts=5000) == 1

def test_asof_future_dispute_not_leaked():
    snaps = [{"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 1000}]
    disputes = [{"event_id": "e1", "dispute_recorded_at": 2000, "reason": "risk"}]
    joined = asof_join(snaps, disputes)
    assert joined[0]["label"] == 0 and joined[0]["dispute_reason"] is None
    assert leakage_count(joined, disputes) == 0

def test_asof_boundary_dispute_counts():
    snaps = [{"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 1000}]
    disputes = [{"event_id": "e1", "dispute_recorded_at": 1000, "reason": "risk"}]
    assert asof_join(snaps, disputes)[0]["label"] == 1

def test_asof_earliest_reason_wins():
    snaps = [{"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 5000}]
    disputes = [{"event_id": "e1", "dispute_recorded_at": 3000, "reason": "late_reason"},
                {"event_id": "e1", "dispute_recorded_at": 1000, "reason": "early_reason"}]
    assert asof_join(snaps, disputes)[0]["dispute_reason"] == "early_reason"

def test_asof_no_mutation_and_sorted():
    snaps = [{"snapshot_id": "s2", "event_id": "e2", "feature_asof_ts": 1000},
             {"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 1000}]
    original = copy.deepcopy(snaps)
    joined = asof_join(snaps, [])
    assert snaps == original
    assert [r["snapshot_id"] for r in joined] == ["s1", "s2"]
    assert all(r["label"] == 0 for r in joined)

def test_leakage_count_detects_bad_join():
    joined = [{"snapshot_id": "s1", "event_id": "e1", "feature_asof_ts": 1000, "label": 1}]
    disputes = [{"event_id": "e1", "dispute_recorded_at": 9999, "reason": "risk"}]
    assert leakage_count(joined, disputes) == 1

def test_digest_order_invariant():
    rows = [ev("a", ts=1000), ev("b", ts=2000), ev("c", ts=3000)]
    assert snapshot_digest(rows) == snapshot_digest(list(reversed(rows)))

def test_digest_dedup_invariant():
    rows = [ev("a", ts=1000), ev("b", ts=2000)]
    assert snapshot_digest(rows) == snapshot_digest(rows + rows)

def test_digest_changes_with_amount():
    assert snapshot_digest([ev(amount=500)]) != snapshot_digest([ev(amount=501)])

def test_digest_empty_is_sha256_of_empty_or_stable():
    assert snapshot_digest([]) == snapshot_digest([])
    assert len(snapshot_digest([])) == 64

def test_replay_respects_watermark():
    rows = [ev("a", ts=1000), ev("b", ts=5000), ev("c", ts=9000)]
    result = replay(rows, watermark_ts=5000)
    assert [r["event_id"] for r in result["rows"]] == ["a", "b"]

def test_replay_parity_partial_vs_backfill():
    data = generate(n_events=600, n_late=90, n_disputes=10, n_corrupt=9)
    all_rows = data["events"] + data["late"] + data["corrupt"]
    watermark = 1700000000 + 3 * 86400
    partial = replay(all_rows, watermark)
    backfill_rows = [r for r in all_rows if isinstance(r.get("ts"), int) and r["ts"] <= watermark]
    assert partial["digest"] == snapshot_digest(backfill_rows)
    assert len(partial["dlq"]) == 9

def test_replay_rerun_idempotent():
    rows = [ev("a", ts=1000), ev("b", ts=2000)]
    first = replay(rows, 5000)
    second = replay(rows + rows, 5000)
    assert first["digest"] == second["digest"]
    assert len(second["rows"]) == 2

def test_watermark_never_regresses():
    assert advance_watermark(5000, 3000) == 5000
    assert advance_watermark(5000, 7000) == 7000
    assert advance_watermark(5000, 5000) == 5000

def test_seed_fixture_shape_and_determinism():
    data = generate()
    assert len(data["events"]) == 12000
    assert len(data["late"]) == 900
    assert len(data["disputes"]) == 350
    assert len(data["corrupt"]) == 45
    assert fixture_digest() == fixture_digest()

def test_full_fixture_invariants():
    data = generate()
    combined = data["events"] + data["late"] + data["corrupt"]
    valid, dlq = dedup_events(combined)
    assert len(valid) == 12900
    assert len(dlq) == 45
    codes = sorted(d["error_code"] for d in dlq)
    assert codes.count("bad_currency") == 15
    assert codes.count("bad_amount") == 15
    assert codes.count("bad_device_hash") == 15
    again, _ = dedup_events(combined + combined)
    assert len(again) == 12900
    assert snapshot_digest(valid) == snapshot_digest(again)

def test_full_fixture_zero_leakage():
    data = generate()
    snaps = [{"snapshot_id": f"s{i}", "event_id": e["event_id"],
              "feature_asof_ts": e["ts"] + 3600} for i, e in enumerate(data["events"][:2000])]
    joined = asof_join(snaps, data["disputes"])
    assert leakage_count(joined, data["disputes"]) == 0

def test_velocity_default_window_is_24h():
    rows = [ev("a", ts=50000), ev("b", ts=50000 + 12 * 3600)]
    assert velocity_counts(rows, asof_ts=50000 + 12 * 3600)[DEV_A] == 2

def test_digest_changes_with_currency():
    assert snapshot_digest([ev(currency="USD")]) != snapshot_digest([ev(currency="EUR")])
