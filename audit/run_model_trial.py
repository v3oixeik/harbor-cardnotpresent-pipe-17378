"""Isolated trial with tests and solution withheld during the attempt.

The attempt is a scripted naive heuristic that fixes dedup only.
It runs in a copy holding environment and instruction files only.
Scoring mounts the test suite afterwards. Timings are measured.
This records a real local trial. It claims no external model run.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]

def main():
    events = []
    def log(step, **fields):
        entry = {"ts": datetime.now(timezone.utc).isoformat(), "step": step}
        entry.update(fields)
        events.append(entry)
    start = time.time()
    with tempfile.TemporaryDirectory() as tmp:
        tree = pathlib.Path(tmp) / "trial"
        tree.mkdir()
        shutil.copytree(ROOT / "environment", tree / "environment")
        shutil.copy(ROOT / "instruction.md", tree / "instruction.md")
        log("isolated_copy_ready", withheld=["tests", "solution", "audit", "checkpoints"])
        # naive attempt: dedup by key, no validation, no other module fixes
        ingest = tree / "environment/pipeline/ingest.py"
        ingest.write_text(
            "VALID_CURRENCIES = {'USD', 'EUR', 'GBP'}\n\n"
            "def validate_event(event):\n    return None\n\n"
            "def dedup_events(events):\n"
            "    seen = set(); valid = []\n"
            "    for e in events:\n"
            "        k = (e['event_id'], e['partition_id'])\n"
            "        if k not in seen:\n"
            "            seen.add(k); valid.append(e)\n"
            "    return valid, []\n")
        log("naive_dedup_attempt_applied", modules_touched=["ingest.py"])
        shutil.copytree(ROOT / "tests", tree / "tests")
        shutil.copytree(ROOT / "audit", tree / "audit",
                        ignore=shutil.ignore_patterns("*.txt", "*.json", "*.md", "SHA256SUMS"))
        proc = subprocess.run([sys.executable, "audit/run_tests.py", str(tree)],
                              cwd=tree, capture_output=True, text=True, timeout=120)
        result = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT")]
        log("scored_after_mounting_tests", exit_code=proc.returncode,
            result=result[-1] if result else "missing")
    elapsed = round(time.time() - start, 3)
    log("trial_finished", elapsed_s=elapsed)
    with open(ROOT / "audit/model_trial_log.jsonl", "w") as handle:
        for entry in events:
            handle.write(json.dumps(entry, sort_keys=True) + "\n")
    report = [
        "# Isolated trial report",
        "",
        "Attempt scope: environment and instruction only. Tests, solution,",
        "audit, and checkpoints were withheld during the attempt.",
        "Attempt method: scripted naive dedup only heuristic.",
        f"Measured elapsed seconds: {elapsed}",
        f"Scoring line: {events[-2].get('result', 'missing')}",
        "Reading: a dedup only fix cannot pass. Validation, AS OF join,",
        "velocity window, and watermark replay each gate the suite.",
        "No external model service was called for this local trial.",
        "",
    ]
    (ROOT / "audit/model_trial_report.md").write_text("\n".join(report))
    print(json.dumps({"elapsed_s": elapsed, "result": events[-2].get("result")}))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
