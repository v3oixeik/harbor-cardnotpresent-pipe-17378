#!/usr/bin/env python3
"""Checkpoint M3: velocity window and AS OF label join."""
import hashlib
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from environment.pipeline.label_join import asof_join, leakage_count
from environment.pipeline.velocity_agg import device_velocity
from environment.seed_cnp_events import generate

dev = hashlib.sha256(b"a").hexdigest()


def make_event(event_id, ts):
    return {"event_id": event_id, "partition_id": 0, "ts": ts,
            "amount_cents": 500, "currency": "USD", "device_hash": dev,
            "account_id": "acct-1"}


edge = device_velocity(
    [make_event("out", 1000), make_event("in", 1000 + 86400)],
    dev, asof_ts=1000 + 86400)
data = generate()
snaps = [{"snapshot_id": "s%d" % i, "event_id": e["event_id"],
          "feature_asof_ts": e["ts"] + 31 * 86400}
         for i, e in enumerate(data["events"][:2000])]
joined = asof_join(snaps, data["disputes"])
leaked = leakage_count(joined, data["disputes"])
result = {
    "milestone": "M3",
    "window_edge_count": edge,
    "snapshots": len(joined),
    "labeled": sum(r["label"] for r in joined),
    "leakage": leaked,
}
assert edge == 1 and leaked == 0 and sum(r["label"] for r in joined) > 0
print(json.dumps(result, sort_keys=True))
