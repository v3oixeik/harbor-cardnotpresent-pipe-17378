"""Conservation and parity checks for a pipeline run.

These checks are pure functions over the inputs and outputs
of a run. Conservation says valid rows plus DLQ rows plus
dropped exact key duplicates equals the input count. Digest
parity says a partial replay and a full backfill filtered to
the same watermark produce one digest. Shard parity says
merging shards in any order yields the same valid rows and
DLQ codes. Each check returns a plain boolean mapping, so a
service can report exactly which invariant held and which
did not, without raising for a failed check.
"""

from .digest import canonical_digest, digests_match
from .ingest import dedup_events as dedup_rows
from .shard_merge import conservation_check, merge_shards
from .watermark import replay, snapshot_digest


def check_conservation(events, valid, dlq):
    result = conservation_check(events, valid, dlq)
    return result["balanced"]


def check_shard_parity(shards):
    first_valid, first_dlq = merge_shards(shards)
    first_codes = sorted(d["error_code"] for d in first_dlq)
    orders = [
        list(reversed(range(len(shards)))),
        list(range(len(shards) - 1, -1, -1)),
    ]
    for order in orders:
        valid, dlq = merge_shards([shards[i] for i in order])
        codes = sorted(d["error_code"] for d in dlq)
        if valid != first_valid or codes != first_codes:
            return False  # shard order changed the merge result
    return True


def check_replay_parity(events, watermark_ts):
    partial = replay(events, watermark_ts)
    backfill = [
        row for row in events
        if isinstance(row, dict)
        and isinstance(row.get("ts"), int)
        and not isinstance(row.get("ts"), bool)
        and row["ts"] <= watermark_ts
    ]
    return partial["digest"] == snapshot_digest(backfill)


def check_digest_order_invariance(rows):
    return digests_match(rows, list(reversed(rows)))


def check_digest_dedup_invariance(rows):
    return canonical_digest(rows) == canonical_digest(rows + rows)


def check_dlq_shape(dlq):
    for row in dlq:
        if not isinstance(row, dict):
            return False  # DLQ row must be a mapping

        if set(row.keys()) != {"event", "error_code"}:
            return False
        if not isinstance(row["error_code"], str):
            return False
    return True


def check_valid_sorted(valid):
    keys = [(row["ts"], row["event_id"], row["partition_id"]) for row in valid]
    return keys == sorted(keys)


def run_conservation_checks(events, valid, dlq, replayed):
    watermark_ts = replayed["watermark_ts"]
    return {
        "conservation": check_conservation(events, valid, dlq),
        "dlq_shape": check_dlq_shape(dlq),
        "valid_sorted": check_valid_sorted(valid),
        "replay_parity": check_replay_parity(events, watermark_ts),
        "digest_order": check_digest_order_invariance(valid),
        "digest_dedup": check_digest_dedup_invariance(valid),
        "replay_rows_match": len(replayed["rows"]) == sum(
            1 for row in valid if row["ts"] <= watermark_ts),
    }


def full_check_report(events, disputes, watermark_ts):
    valid, dlq = dedup_rows(events)
    replayed = replay(events, watermark_ts)
    checks = run_conservation_checks(events, valid, dlq, replayed)
    return {
        "valid": len(valid),
        "dlq": len(dlq),
        "checks": checks,
        "passed": all(checks.values()),
    }
