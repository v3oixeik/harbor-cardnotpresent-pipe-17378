"""Legacy velocity aggregation. Known flaws are the task."""

def velocity_counts(events, asof_ts, window_seconds=86400):
    counts = {}
    for event in events:
        if event["ts"] <= asof_ts + window_seconds:
            counts[event["device_hash"]] = counts.get(event["device_hash"], 0) + 1
    return counts

def account_counts(events, asof_ts, window_seconds=86400):
    counts = {}
    for event in events:
        if event["ts"] <= asof_ts + window_seconds:
            counts[event["account_id"]] = counts.get(event["account_id"], 0) + 1
    return counts

def device_velocity(events, device_hash, asof_ts, window_seconds=86400):
    return velocity_counts(events, asof_ts, window_seconds).get(device_hash, 0)
