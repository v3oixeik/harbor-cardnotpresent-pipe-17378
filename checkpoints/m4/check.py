#!/usr/bin/env python3
"""Checkpoint M4: watermark replay parity and audit pack."""
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from environment.pipeline.watermark import (
    advance_watermark,
    replay,
    snapshot_digest,
)
from environment.seed_cnp_events import generate

data = generate(n_events=600, n_late=90, n_disputes=10, n_corrupt=9)
rows = data["events"] + data["late"] + data["corrupt"]
wm = 1700000000 + 3 * 86400
partial = replay(rows, wm)
backfill = [r for r in rows
            if isinstance(r.get("ts"), int) and r["ts"] <= wm]
parity = partial["digest"] == snapshot_digest(backfill)
rolled = advance_watermark(wm, wm - 86400)
rerun = replay(rows + rows, wm)
result = {
    "milestone": "M4",
    "watermark": wm,
    "rows_kept": len(partial["rows"]),
    "dlq": len(partial["dlq"]),
    "parity": parity,
    "rollback_held": rolled == wm,
    "rerun_digest_same": rerun["digest"] == partial["digest"],
}
assert parity and rolled == wm and rerun["digest"] == partial["digest"]
print(json.dumps(result, sort_keys=True))
