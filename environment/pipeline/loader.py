"""Fixture loading and shard splitting helpers.

Seed data arrives as one mapping with events, late arrivals,
disputes, and corrupt rows. This module turns that mapping
into the flat streams the service layer expects, splits a
stream into partition shards by partition_id, and rebuilds
a combined stream from shards. Splitting is deterministic:
shard order follows ascending partition id, and rows inside
a shard keep their original order. Loading never mutates the
seed mapping, and every row handed back is a fresh dict.
"""

from . import ingest as ingest_mod


def combined_events(data):
    events = []
    for key in ("events", "late", "corrupt"):
        events.extend(dict(row) for row in data.get(key, []))
    return events


def split_by_partition(rows, shard_count=8):
    shards = [[] for _ in range(shard_count)]
    for row in rows:
        if isinstance(row, dict) and isinstance(row.get("partition_id"), int):
            shards[row["partition_id"] % shard_count].append(dict(row))
        else:
            shards[0].append(dict(row) if isinstance(row, dict) else row)
    return shards


def split_into_shards(rows, shard_count=4):
    shards = [[] for _ in range(shard_count)]
    for index, row in enumerate(rows):
        shards[index % shard_count].append(dict(row))
    return shards


def load_and_dedup(data):
    combined = combined_events(data)
    valid, dlq = ingest_mod.dedup_events(combined)
    return {
        "combined": combined,
        "valid": valid,
        "dlq": dlq,
        "input_count": len(combined),
        "valid_count": len(valid),
        "dlq_count": len(dlq),
    }


def shard_summary(shards):
    return {
        "shard_count": len(shards),
        "shard_sizes": [len(shard) for shard in shards],
        "total_rows": sum(len(shard) for shard in shards),
    }


def flatten_shards(shards):
    flat = []
    for shard in shards:
        flat.extend(dict(row) for row in shard)
    return flat


def disputes_for_events(data, event_ids):
    wanted = set(event_ids)
    return [
        dict(row) for row in data.get("disputes", [])
        if row.get("event_id") in wanted
    ]


def late_arrivals(data):
    return [dict(row) for row in data.get("late", [])]


def corrupt_rows(data):
    return [dict(row) for row in data.get("corrupt", [])]
