"""Stepwise milestone replay with measured exit criteria.

M1 runs against the shipped legacy baseline. M2 to M4 run in a
temporary copy after the reference patch, in DAG order, each as its
own subprocess so state cannot leak between steps. Every measured
value in audit/milestones_report.json comes from that subprocess.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]

STEP_CODE = {
    "M1": """
import json
from environment.seed_cnp_events import generate, fixture_digest
data = generate()
print(json.dumps({"events": len(data["events"]), "late": len(data["late"]),
                  "disputes": len(data["disputes"]), "corrupt": len(data["corrupt"]),
                  "fixture_digest": fixture_digest()}))
""",
    "M2": """
import json
from environment.pipeline.ingest import dedup_events
from environment.seed_cnp_events import generate
data = generate()
rows = data["events"] + data["late"] + data["corrupt"]
valid, dlq = dedup_events(rows)
again, _ = dedup_events(rows + rows)
codes = {}
for row in dlq:
    codes[row["error_code"]] = codes.get(row["error_code"], 0) + 1
print(json.dumps({"valid": len(valid), "dlq": len(dlq), "codes": codes,
                  "doubled_valid": len(again),
                  "conservation": len(valid) + len(dlq)}))
assert len(valid) == 12900 and len(dlq) == 45 and len(again) == 12900
""",
    "M3": """
import hashlib, json
from environment.pipeline.velocity_agg import device_velocity
from environment.pipeline.label_join import asof_join, leakage_count
from environment.seed_cnp_events import generate
dev = hashlib.sha256(b"a").hexdigest()
def ev(i, ts):
    return {"event_id": i, "partition_id": 0, "ts": ts, "amount_cents": 500,
            "currency": "USD", "device_hash": dev, "account_id": "acct-1"}
edge = device_velocity([ev("out", 1000), ev("in", 1000 + 86400)], dev, asof_ts=1000 + 86400)
data = generate()
snaps = [{"snapshot_id": f"s{i}", "event_id": e["event_id"],
          "feature_asof_ts": e["ts"] + 31 * 86400} for i, e in enumerate(data["events"][:2000])]
joined = asof_join(snaps, data["disputes"])
leaked = leakage_count(joined, data["disputes"])
print(json.dumps({"window_edge_count": edge, "snapshots": len(joined),
                  "labeled": sum(r["label"] for r in joined), "leakage": leaked}))
assert edge == 1 and leaked == 0 and sum(r["label"] for r in joined) > 0
""",
    "M4": """
import json
from environment.pipeline.watermark import advance_watermark, replay, snapshot_digest
from environment.seed_cnp_events import generate
data = generate(n_events=600, n_late=90, n_disputes=10, n_corrupt=9)
rows = data["events"] + data["late"] + data["corrupt"]
wm = 1700000000 + 3 * 86400
partial = replay(rows, wm)
backfill = [r for r in rows if isinstance(r.get("ts"), int) and r["ts"] <= wm]
parity = partial["digest"] == snapshot_digest(backfill)
rolled = advance_watermark(wm, wm - 86400)
rerun = replay(rows + rows, wm)
print(json.dumps({"watermark": wm, "rows_kept": len(partial["rows"]),
                  "dlq": len(partial["dlq"]), "parity": parity,
                  "rollback_held": rolled == wm,
                  "rerun_digest_same": rerun["digest"] == partial["digest"]}))
assert parity and rolled == wm and rerun["digest"] == partial["digest"]
""",
}

def run_step(tree, code):
    start = time.time()
    proc = subprocess.run([sys.executable, "-c", code], cwd=tree,
                          capture_output=True, text=True, timeout=180)
    elapsed_ms = round((time.time() - start) * 1000, 1)
    measured = json.loads(proc.stdout.strip().splitlines()[-1]) if proc.returncode == 0 else {}
    return {"exit_code": proc.returncode, "duration_ms": elapsed_ms,
            "measured": measured, "stderr_tail": proc.stderr.strip()[-300:]}

def main():
    start = time.time()
    dag = json.loads((ROOT / "milestones/DAG.json").read_text())
    nodes = {n["id"]: n for n in dag["milestones"]}
    assert set(nodes) == {"M1", "M2", "M3", "M4"}, nodes.keys()
    remaining = dict(nodes)
    order = []
    while remaining:
        ready = [mid for mid, n in remaining.items()
                 if all(dep in order for dep in n["depends_on"])]
        assert ready, "cycle in milestone DAG"
        for mid in sorted(ready):
            order.append(mid)
            del remaining[mid]
    checkpoints = {}
    for mid in ("m1", "m2", "m3", "m4"):
        folder = ROOT / "checkpoints" / mid
        checkpoints[mid] = json.loads((folder / "state.json").read_text())
        assert (folder / "README.md").exists()
    trace = [json.loads(line) for line in
             (ROOT / "milestones/trace.jsonl").read_text().splitlines() if line.strip()]
    assert len(trace) >= 4
    for entry in trace:
        assert "ts" in entry and "milestone" in entry and "duration_ms" in entry
        assert "tokens" in entry and "steps" in entry
    steps = []
    with tempfile.TemporaryDirectory() as tmp:
        tree = pathlib.Path(tmp) / "tree"
        shutil.copytree(ROOT, tree, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        result = run_step(tree, STEP_CODE["M1"])
        steps.append({"milestone": "M1", "baseline": "legacy", **result})
        proc = subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree,
                              capture_output=True, text=True)
        assert proc.returncode == 0, proc.stderr
        for mid in ("M2", "M3", "M4"):
            result = run_step(tree, STEP_CODE[mid])
            steps.append({"milestone": mid, "baseline": "reference_patch", **result})
    assert all(s["exit_code"] == 0 for s in steps), steps
    report = {
        "dag_acyclic": True,
        "topological_order": order,
        "checkpoints_replayed": sorted(checkpoints),
        "trace_entries": len(trace),
        "steps": steps,
        "elapsed_s": round(time.time() - start, 3),
    }
    (ROOT / "audit/milestones_report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"order": order,
                      "steps": [(s["milestone"], s["exit_code"], s["duration_ms"]) for s in steps]}))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
