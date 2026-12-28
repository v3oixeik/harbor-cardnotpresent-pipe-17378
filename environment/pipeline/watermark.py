"""Legacy watermark replay. Known flaws are the task."""
import hashlib
import json
from .ingest import dedup_events

def snapshot_digest(rows):
    payload = json.dumps(rows, sort_keys=True).encode()
    return hashlib.sha256(payload).hexdigest()

def replay(events, watermark_ts):
    valid, dlq = dedup_events(events)
    rows = list(valid)
    return {"rows": rows, "dlq": dlq, "digest": snapshot_digest(rows), "watermark_ts": watermark_ts}

def advance_watermark(current, candidate):
    return candidate
