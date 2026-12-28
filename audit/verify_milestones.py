"""Replay milestone structure and trace records."""
import json
import pathlib
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]

def main():
    start = time.time()
    dag = json.loads((ROOT / "milestones/DAG.json").read_text())
    nodes = {n["id"]: n for n in dag["milestones"]}
    assert set(nodes) == {"M1", "M2", "M3", "M4"}, nodes.keys()
    # acyclic check by topological removal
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
        state = json.loads((folder / "state.json").read_text())
        assert (folder / "README.md").exists()
        checkpoints[mid] = state
    trace = []
    for line in (ROOT / "milestones/trace.jsonl").read_text().splitlines():
        if line.strip():
            trace.append(json.loads(line))
    assert len(trace) >= 4
    for entry in trace:
        assert "ts" in entry and "milestone" in entry and "duration_ms" in entry
        assert "tokens" in entry and "steps" in entry
    report = {
        "dag_acyclic": True,
        "topological_order": order,
        "checkpoints_replayed": sorted(checkpoints),
        "trace_entries": len(trace),
        "elapsed_s": round(time.time() - start, 3),
    }
    (ROOT / "audit/milestones_report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
