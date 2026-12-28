"""Isolated trial with tests and solution withheld during the attempt.

The attempt is a scripted naive heuristic that fixes dedup only.
It runs in a copy holding environment and instruction files only.
Scoring mounts the test suite afterwards. Timings are measured.
This records a real local trial. It claims no external model run.
"""
import hashlib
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
        shutil.copytree(ROOT / "environment", tree / "environment", ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copy(ROOT / "instruction.md", tree / "instruction.md")
        inventory = sorted(str(q.relative_to(tree)) for q in tree.rglob("*") if q.is_file())
        log("isolated_copy_ready", withheld=["tests", "solution", "audit", "checkpoints"],
            visible_files=inventory,
            instruction_sha256=hashlib.sha256((tree / "instruction.md").read_bytes()).hexdigest())
        log("attempt_plan", reading=["instruction.md", "environment/pipeline/ingest.py"],
            hypothesis="dedup by key alone may satisfy ingest")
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
        log("naive_dedup_attempt_applied", modules_touched=["ingest.py"],
            modules_untouched=["velocity_agg.py", "label_join.py", "watermark.py"])
        shutil.copytree(ROOT / "tests", tree / "tests")
        shutil.copytree(ROOT / "audit", tree / "audit",
                        ignore=shutil.ignore_patterns("*.txt", "*.json", "*.md", "SHA256SUMS"))
        proc = subprocess.run([sys.executable, "audit/run_tests.py", str(tree)],
                              cwd=tree, capture_output=True, text=True, timeout=120)
        result = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT")]
        failures = [ln.split("::")[-1] for ln in proc.stdout.splitlines()
                    if ln.startswith("FAIL ")]
        log("scored_after_mounting_tests", exit_code=proc.returncode,
            result=result[-1] if result else "missing",
            failed_tests=failures, failed_count=len(failures))
        log("failure_attribution",
            reading="validation, window, AS OF, and replay invariants remain unmet")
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
        f"Scoring line: {[e for e in events if e['step']=='scored_after_mounting_tests'][0].get('result', 'missing')}",
        "Reading: a dedup only fix cannot pass. Validation, AS OF join,",
        "velocity window, and watermark replay each gate the suite.",
        "No external model service was called for this local trial.",
        "",
    ]
    (ROOT / "audit/model_trial_report.md").write_text("\n".join(report))
    scored = [e for e in events if e["step"] == "scored_after_mounting_tests"][0]
    print(json.dumps({"elapsed_s": elapsed, "result": scored.get("result"), "failed_count": scored.get("failed_count")}))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
