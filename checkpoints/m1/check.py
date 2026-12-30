#!/usr/bin/env python3
"""Checkpoint M1: seed fixture shape on the legacy baseline."""
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from environment.seed_cnp_events import fixture_digest, generate

data = generate()
result = {
    "milestone": "M1",
    "events": len(data["events"]),
    "late": len(data["late"]),
    "disputes": len(data["disputes"]),
    "corrupt": len(data["corrupt"]),
    "fixture_digest": fixture_digest(),
}
assert result["events"] == 12000
assert result["late"] == 900
assert result["disputes"] == 350
assert result["corrupt"] == 45
print(json.dumps(result, sort_keys=True))
