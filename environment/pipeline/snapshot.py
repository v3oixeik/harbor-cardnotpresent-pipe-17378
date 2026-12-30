"""Feature snapshot assembly from deduped events.

A snapshot is one row per event, taken at an asof instant
derived from the event timestamp plus a lead. Each snapshot
carries the device and account velocity inside the trailing
window ending at that asof instant, plus the AS OF dispute
label for the same instant. Assembly reads the deduped stream
once per stage through the shared velocity and label modules,
so velocity and labels always describe the same rows. Output
rows are sorted by snapshot_id, and input rows are not mutated.
"""

from bisect import bisect_right

from .constants import SNAPSHOT_PREFIX
from .dispute_index import DisputeIndex
from .label_join import asof_join
from .records import SnapshotRecord
from .window import in_window


def snapshot_id_for(event):
    return "%s%s-%s" % (SNAPSHOT_PREFIX, event["event_id"], event["partition_id"])


def _sorted_buckets(valid_rows, field):
    buckets = {}
    for row in valid_rows:
        buckets.setdefault(row[field], []).append(row["ts"])
    for stamps in buckets.values():
        stamps.sort()
    return buckets


def _count_in_bucket(bucket, asof, window_seconds):
    if bucket is None:
        return 0
    high = bisect_right(bucket, asof)
    low = bisect_right(bucket, asof - window_seconds)
    return high - low


def build_snapshots(valid_rows, disputes, config):
    if not valid_rows:
        return []
    device_buckets = _sorted_buckets(valid_rows, "device_hash")
    account_buckets = _sorted_buckets(valid_rows, "account_id")
    raw = []
    for row in valid_rows:
        raw.append({
            "snapshot_id": snapshot_id_for(row),
            "event_id": row["event_id"],
            "feature_asof_ts": config.snapshot_asof_for(row["ts"]),
        })
    joined = asof_join(raw, disputes)
    labeled = {row["event_id"]: row for row in joined}
    snapshots = []
    for row in valid_rows:
        asof = config.snapshot_asof_for(row["ts"])
        label_row = labeled.get(row["event_id"], {})
        snapshots.append({
            "snapshot_id": snapshot_id_for(row),
            "event_id": row["event_id"],
            "feature_asof_ts": asof,
            "device_velocity_24h": _count_in_bucket(
                device_buckets.get(row["device_hash"]), asof, config.window_seconds),
            "account_velocity_24h": _count_in_bucket(
                account_buckets.get(row["account_id"]), asof, config.window_seconds),
            "label": label_row.get("label", 0),
            "dispute_reason": label_row.get("dispute_reason"),
        })
    snapshots.sort(key=lambda r: r["snapshot_id"])
    return snapshots


def build_snapshots_fast(valid_rows, disputes, config):
    index = DisputeIndex(disputes)
    snapshots = []
    for row in valid_rows:
        asof = config.snapshot_asof_for(row["ts"])
        device = sum(
            1 for other in valid_rows
            if other["device_hash"] == row["device_hash"]
            and in_window(other["ts"], asof, config.window_seconds)
        )
        account = sum(
            1 for other in valid_rows
            if other["account_id"] == row["account_id"]
            and in_window(other["ts"], asof, config.window_seconds)
        )
        found = index.earliest_qualifying(row["event_id"], asof)
        snapshots.append({
            "snapshot_id": snapshot_id_for(row),
            "event_id": row["event_id"],
            "feature_asof_ts": asof,
            "device_velocity_24h": device,
            "account_velocity_24h": account,
            "label": 1 if found is not None else 0,
            "dispute_reason": found.get("reason") if found is not None else None,
        })
    snapshots.sort(key=lambda r: r["snapshot_id"])
    return snapshots


def snapshot_records(valid_rows, disputes, config):
    return [
        SnapshotRecord.from_mapping(row)
        for row in build_snapshots(valid_rows, disputes, config)
    ]


def labeled_snapshot_count(snapshots):
    return sum(1 for row in snapshots if row.get("label") == 1)


def snapshot_summary(snapshots):
    if not snapshots:
        return {"count": 0, "labeled": 0, "max_device_velocity": 0,
                "max_account_velocity": 0}
    return {
        "count": len(snapshots),
        "labeled": labeled_snapshot_count(snapshots),
        "max_device_velocity": max(
            row.get("device_velocity_24h", 0) for row in snapshots),
        "max_account_velocity": max(
            row.get("account_velocity_24h", 0) for row in snapshots),
    }
