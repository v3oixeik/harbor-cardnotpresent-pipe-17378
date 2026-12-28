"""Trial implementation: AS OF dispute label join."""

def _qualifying(snap, disputes):
    rows = [d for d in disputes
            if d["event_id"] == snap["event_id"]
            and d["dispute_recorded_at"] <= snap["feature_asof_ts"]]
    return min(rows, key=lambda d: d["dispute_recorded_at"]) if rows else None

def asof_join(snapshots, disputes):
    out = []
    for snap in snapshots:
        first = _qualifying(snap, disputes)
        row = dict(snap)
        row["label"] = 1 if first else 0
        row["dispute_reason"] = first.get("reason") if first else None
        out.append(row)
    return sorted(out, key=lambda r: r["snapshot_id"])

def leakage_count(joined, disputes):
    return sum(1 for row in joined
               if row.get("label") == 1 and _qualifying(row, disputes) is None)
