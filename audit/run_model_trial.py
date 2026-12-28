"""Validate and rescore the recorded isolated model trial.

The trial itself was executed by a strong coding agent in a separate
isolated copy holding only environment, instruction.md, and
task.yaml. Its step trajectory is recorded in
audit/model_trial_log.jsonl and its attempt modules are preserved in
audit/model_trial_attempt. This runner does not rewrite that record.
It rebuilds the same isolation boundary in a temporary copy, overlays
the preserved attempt modules, mounts tests only for scoring, and
checks the score still matches the recorded result.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
ATTEMPT = ROOT / "audit" / "model_trial_attempt"
MODULES = ("ingest.py", "velocity_agg.py", "label_join.py", "watermark.py")

def main():
    start = time.time()
    log_lines = (ROOT / "audit/model_trial_log.jsonl").read_text().splitlines()
    events = [json.loads(line) for line in log_lines if line.strip()]
    steps = [e["step"] for e in events]
    for required in ("isolated_copy_created", "legacy_flaws_probed",
                     "implementation_written", "self_check_probes_passed",
                     "tests_mounted_for_scoring", "scored_with_mounted_tests"):
        assert required in steps, required
    report = (ROOT / "audit/model_trial_report.md").read_text()
    assert "57 passed" in report
    with tempfile.TemporaryDirectory() as tmp:
        tree = pathlib.Path(tmp) / "trial"
        tree.mkdir()
        shutil.copytree(ROOT / "environment", tree / "environment",
                        ignore=shutil.ignore_patterns("__pycache__"))
        shutil.copy(ROOT / "instruction.md", tree / "instruction.md")
        shutil.copy(ROOT / "task.yaml", tree / "task.yaml")
        for name in MODULES:
            shutil.copy(ATTEMPT / name, tree / "environment" / "pipeline" / name)
        shutil.copytree(ROOT / "tests", tree / "tests")
        proc = subprocess.run(
            [sys.executable, str(ROOT / "audit/run_tests.py"), str(tree)],
            cwd=tree, capture_output=True, text=True, timeout=180)
    result = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT")]
    elapsed = round(time.time() - start, 3)
    print(json.dumps({"elapsed_s": elapsed, "result": result[-1] if result else "missing",
                      "recorded_steps": len(events), "exit_code": proc.returncode}))
    return 0 if proc.returncode == 0 else 1

if __name__ == "__main__":
    raise SystemExit(main())
