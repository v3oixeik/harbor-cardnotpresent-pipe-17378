"""Legacy label join. Known flaws are the task."""

def asof_join(snapshots, disputes):
    out = []
    for snap in snapshots:
        label = 0
        reason = None
        for dispute in disputes:
            if dispute["event_id"] == snap["event_id"]:
                label = 1
                reason = dispute.get("reason")
        row = dict(snap)
        row["label"] = label
        row["dispute_reason"] = reason
        out.append(row)
    return out

def leakage_count(joined, disputes):
    return 0
