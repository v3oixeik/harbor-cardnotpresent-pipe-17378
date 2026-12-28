"""Trial implementation: half open trailing window counts."""
from collections import Counter
from .ingest import dedup_events

def _window_counts(events, asof_ts, window_seconds, field):
    valid, _ = dedup_events(events)
    low = asof_ts - window_seconds
    return dict(Counter(e[field] for e in valid if low < e["ts"] <= asof_ts))

def velocity_counts(events, asof_ts, window_seconds=86400):
    return _window_counts(events, asof_ts, window_seconds, "device_hash")

def account_counts(events, asof_ts, window_seconds=86400):
    return _window_counts(events, asof_ts, window_seconds, "account_id")

def device_velocity(events, device_hash, asof_ts, window_seconds=86400):
    return velocity_counts(events, asof_ts, window_seconds).get(device_hash, 0)
