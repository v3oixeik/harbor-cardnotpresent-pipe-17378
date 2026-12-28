"""Trial implementation: watermark replay and canonical digest."""
import hashlib
import json
from .ingest import dedup_events

_FIELDS = ("account_id", "amount_cents", "currency", "device_hash",
           "event_id", "partition_id", "ts")

def snapshot_digest(rows):
    valid, _ = dedup_events(rows)
    canonical = sorted(
        (tuple(row[field] for field in _FIELDS) for row in valid),
        key=lambda item: (item[4], item[5]))
    body = "\n".join(json.dumps(list(item), separators=(",", ":"))
                     for item in canonical)
    return hashlib.sha256(body.encode()).hexdigest()

def replay(events, watermark_ts):
    valid, dlq = dedup_events(events)
    rows = [row for row in valid if row["ts"] <= watermark_ts]
    return {"rows": rows, "dlq": dlq,
            "digest": snapshot_digest(rows), "watermark_ts": watermark_ts}

def advance_watermark(current, candidate):
    return current if candidate < current else candidate
