"""Negative controls: partial or shortcuting fixes must fail."""
import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]

def run_case(name, mutate):
    with tempfile.TemporaryDirectory() as tmp:
        tree = pathlib.Path(tmp) / "tree"
        shutil.copytree(ROOT, tree, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        mutate(tree)
        proc = subprocess.run([sys.executable, "audit/run_tests.py", str(tree)],
                              cwd=tree, capture_output=True, text=True, timeout=120)
        tail = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT")]
        rejected = proc.returncode != 0
        print(f"{name}: exit={proc.returncode} rejected={rejected} {tail[-1] if tail else ''}")
        return rejected

def only_ingest(tree):
    # apply reference patch then restore three legacy modules from git show is
    # unavailable in a plain copy, so keep baseline copies before patching
    saved = {}
    for name in ("velocity_agg.py", "label_join.py", "watermark.py"):
        saved[name] = (tree / "environment/pipeline" / name).read_text()
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    for name, text in saved.items():
        (tree / "environment/pipeline" / name).write_text(text)

def only_label(tree):
    saved = {}
    for name in ("ingest.py", "velocity_agg.py", "watermark.py"):
        saved[name] = (tree / "environment/pipeline" / name).read_text()
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    for name, text in saved.items():
        (tree / "environment/pipeline" / name).write_text(text)

def skip_dlq_validation(tree):
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    target = tree / "environment/pipeline/ingest.py"
    text = target.read_text()
    text = text.replace("code = validate_event(event)", "code = None")
    target.write_text(text)

def main():
    cases = [
        ("partial_ingest_only", only_ingest),
        ("partial_label_only", only_label),
        ("skip_dlq_validation", skip_dlq_validation),
    ]
    outcomes = [run_case(name, fn) for name, fn in cases]
    print(f"NEGATIVE_CONTROLS rejected={sum(outcomes)}/{len(outcomes)}")
    return 0 if all(outcomes) else 1

if __name__ == "__main__":
    raise SystemExit(main())
