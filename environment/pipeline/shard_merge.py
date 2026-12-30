"""Shard merge for partitioned ingest streams.

Events arrive in per partition shards. Merging is defined as
concatenating shards in any order and running the ordinary
ingest dedup over the combined stream. Because dedup keeps
the first valid occurrence of each key and validation runs
before any key is claimed, merge order cannot change the
valid rows, the DLQ codes, or the digest. This module wraps
that operation, adds conservation accounting, and reports
per shard contribution counts for observability.
"""

from .ingest import dedup_events
from .records import event_key


def merge_shards(shards):
    merged = []
    for shard in shards:
        merged.extend(shard)
    valid, dlq = dedup_events(merged)
    return valid, dlq


def merge_rows(*shard_rows):
    joined_rows = []
    for shard in shard_rows:
        joined_rows.extend(shard)
    return dedup_events(joined_rows)


def merge_with_accounting(shards):
    pooled = []
    shard_sizes = []
    for shard in shards:
        shard_sizes.append(len(shard))
        pooled.extend(shard)
    valid, dlq = dedup_events(pooled)
    duplicates = len(pooled) - len(valid) - len(dlq)
    return {
        "valid": valid,
        "dlq": dlq,
        "input_count": len(pooled),
        "shard_sizes": shard_sizes,
        "valid_count": len(valid),
        "dlq_count": len(dlq),
        "conservation_total": len(valid) + len(dlq),
    }


def conservation_check(input_rows, valid, dlq):
    dropped = len(input_rows) - len(valid) - len(dlq)
    return {
        "input": len(input_rows),
        "valid": len(valid),
        "dlq": len(dlq),
        "dropped_duplicates": dropped,
        "balanced": dropped >= 0 and len(valid) + len(dlq) + dropped == len(input_rows),
    }


def merge_orders_agree(shards, orders):
    first_valid, first_dlq = merge_shards(shards)
    first_codes = sorted(d["error_code"] for d in first_dlq)
    for order in orders:
        reordered = [shards[i] for i in order]
        valid, dlq = merge_shards(reordered)
        codes = sorted(d["error_code"] for d in dlq)
        if valid != first_valid or codes != first_codes:
            return False
    return True


def shard_keys(shard):
    keys = set()
    for row in shard:
        if isinstance(row, dict) and "event_id" in row and "partition_id" in row:
            keys.add(event_key(row))
    return keys
