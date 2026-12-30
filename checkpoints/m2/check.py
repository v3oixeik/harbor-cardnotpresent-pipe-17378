#!/usr/bin/env python3
"""Checkpoint M2: idempotent ingest and DLQ quarantine."""
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from environment.pipeline.ingest import dedup_events
from environment.seed_cnp_events import generate

data = generate()
rows = data["events"] + data["late"] + data["corrupt"]
valid, dlq = dedup_events(rows)
again, _ = dedup_events(rows + rows)
codes = {}
for row in dlq:
    codes[row["error_code"]] = codes.get(row["error_code"], 0) + 1
result = {
    "milestone": "M2",
    "valid": len(valid),
    "dlq": len(dlq),
    "codes": codes,
    "doubled_valid": len(again),
    "conservation": len(valid) + len(dlq),
}
assert len(valid) == 12900 and len(dlq) == 45 and len(again) == 12900
assert codes == {"bad_amount": 15, "bad_currency": 15, "bad_device_hash": 15}
print(json.dumps(result, sort_keys=True))
