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


# Coupled fault, late arrival, rollback, and concurrency invariants.
# Each test crosses at least two modules, so a single module fix fails.

def test_coupled_corrupt_row_never_claims_dedup_key():
    rows = [ev("k1", currency="XXX"), ev("k1", amount=700)]
    valid, dlq = dedup_events(rows)
    assert [r["amount_cents"] for r in valid] == [700]
    assert [d["error_code"] for d in dlq] == ["bad_currency"]

def test_coupled_corrupt_duplicate_never_evicts_valid():
    rows = [ev("k1", amount=700), ev("k1", currency="XXX"), ev("k1", amount=999)]
    valid, dlq = dedup_events(rows)
    assert [r["amount_cents"] for r in valid] == [700]
    assert len(dlq) == 1
    assert len(valid) + len(dlq) + 1 == len(rows)

def test_coupled_row_conservation_on_mixed_stream():
    rows = [ev("a", ts=1000), ev("a", ts=1000), ev("b", ts=2000, currency="XXX"),
            ev("c", ts=3000, amount=-5), ev("d", ts=4000), ev("d", ts=4000)]
    valid, dlq = dedup_events(rows)
    duplicates = len(rows) - len(valid) - len(dlq)
    assert (len(valid), len(dlq), duplicates) == (2, 2, 2)
    assert sorted(d["error_code"] for d in dlq) == ["bad_amount", "bad_currency"]

def test_coupled_shard_merge_order_and_concurrency_invariant():
    from concurrent.futures import ThreadPoolExecutor
    shards = [
        [ev("a", 0, 1000), ev("b", 1, 2000), ev("x", 0, 1500, currency="XXX")],
        [ev("c", 2, 3000), ev("a", 0, 1000)],
        [ev("d", 3, 4000, device=DEV_B), ev("b", 1, 2000)],
    ]
    def merge(order):
        rows = [row for i in order for row in shards[i]]
        valid, dlq = dedup_events(rows)
        return valid, sorted(d["error_code"] for d in dlq), snapshot_digest(rows)
    baseline = merge([0, 1, 2])
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(merge, [[2, 1, 0], [1, 2, 0], [2, 0, 1]]))
    assert all(result == baseline for result in results)
    assert [r["event_id"] for r in baseline[0]] == ["a", "b", "c", "d"]

def test_coupled_late_arrival_advance_then_rollback_attempt():
    early = [ev("a", ts=1000), ev("b", ts=2000)]
    late = ev("late1", ts=8000)
    first = replay(early + [late], watermark_ts=5000)
    assert [r["event_id"] for r in first["rows"]] == ["a", "b"]
    advanced_to = advance_watermark(5000, 9000)
    second = replay(early + [late], advanced_to)
    assert [r["event_id"] for r in second["rows"]] == ["a", "b", "late1"]
    assert second["digest"] == snapshot_digest(early + [late])
    rolled = advance_watermark(advanced_to, 5000)
    assert rolled == 9000
    third = replay(early + [late], rolled)
    assert third["digest"] == second["digest"] and third["rows"] == second["rows"]

def test_coupled_late_duplicate_changes_neither_velocity_nor_label():
    rows = [ev("a", ts=10000), ev("b", ts=10100)]
    snaps = [{"snapshot_id": "s1", "event_id": "a", "feature_asof_ts": 10200}]
    disputes = [{"event_id": "a", "dispute_recorded_at": 20000, "reason": "risk"}]
    before_counts = velocity_counts(rows, asof_ts=10200)
    before_join = asof_join(snaps, disputes)
    doubled = rows + rows + [ev("bad", ts=10150, currency="XXX")]
    assert velocity_counts(doubled, asof_ts=10200) == before_counts == {DEV_A: 2}
    assert asof_join(snaps, disputes) == before_join
    assert before_join[0]["label"] == 0
    assert leakage_count(before_join, disputes) == 0

def test_coupled_velocity_and_replay_agree_on_window_edge():
    rows = [ev("edge_out", ts=1000), ev("edge_in", ts=1000 + 86400),
            ev("future", ts=1000 + 86401)]
    asof = 1000 + 86400
    assert device_velocity(rows, DEV_A, asof_ts=asof) == 1
    replayed = replay(rows, watermark_ts=asof)
    assert [r["event_id"] for r in replayed["rows"]] == ["edge_out", "edge_in"]
    assert replayed["digest"] == snapshot_digest(rows[:2])

def test_coupled_account_device_count_sums_match_valid_in_window():
    rows = [ev("a", ts=5000), ev("b", ts=5100, device=DEV_B, account="acct-2"),
            ev("c", ts=5200, account="acct-2"), ev("c", ts=5200, account="acct-2"),
            ev("bad", ts=5300, amount=0)]
    by_device = velocity_counts(rows, asof_ts=6000)
    by_account = account_counts(rows, asof_ts=6000)
    assert sum(by_device.values()) == sum(by_account.values()) == 3
    assert by_account == {"acct-1": 1, "acct-2": 2}

def test_coupled_digest_partition_and_field_sensitivity():
    rows = [ev("a", 0, 1000), ev("a", 1, 1000), ev("b", 0, 2000, device=DEV_B)]
    assert snapshot_digest(rows) == snapshot_digest(list(reversed(rows)))
    moved = [dict(r) for r in rows]
    moved[1]["partition_id"] = 7
    assert snapshot_digest(rows) != snapshot_digest(moved)
    retimed = [dict(r) for r in rows]
    retimed[0]["ts"] = 1001
    assert snapshot_digest(rows) != snapshot_digest(retimed)

def test_coupled_full_fixture_shuffled_shards_same_digest():
    import random
    data = generate(n_events=900, n_late=120, n_disputes=20, n_corrupt=12)
    rows = data["events"] + data["late"] + data["corrupt"]
    shuffled = list(rows)
    random.Random(99).shuffle(shuffled)
    valid_a, dlq_a = dedup_events(rows)
    valid_b, dlq_b = dedup_events(shuffled)
    assert valid_a == valid_b
    assert sorted(d["error_code"] for d in dlq_a) == sorted(d["error_code"] for d in dlq_b)
    assert snapshot_digest(rows) == snapshot_digest(shuffled + shuffled)

def test_bool_partition_and_timestamp_quarantined():
    _, dlq = dedup_events([ev(partition_id=True)])
    assert dlq[0]["error_code"] == "bad_partition"
    _, dlq = dedup_events([ev(ts=True)])
    assert dlq[0]["error_code"] == "bad_timestamp"

def test_bad_account_and_non_mapping_quarantined():
    _, dlq = dedup_events([ev(account="")])
    assert dlq[0]["error_code"] == "bad_account"
    _, dlq = dedup_events([["not", "a", "mapping"]])
    assert dlq[0]["error_code"] == "not_a_mapping"

def test_validation_order_amount_before_currency():
    _, dlq = dedup_events([ev(amount=-1, currency="XXX")])
    assert dlq[0]["error_code"] == "bad_amount"
    assert validate_event(ev(amount=100000000)) is None

def test_digest_changes_with_device_and_account():
    assert snapshot_digest([ev(device=DEV_A)]) != snapshot_digest([ev(device=DEV_B)])
    assert snapshot_digest([ev(account="acct-1")]) != snapshot_digest([ev(account="acct-2")])
