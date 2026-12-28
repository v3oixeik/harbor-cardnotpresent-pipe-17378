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

def _partial(tree, keep):
    saved = {}
    names = ("ingest.py", "velocity_agg.py", "label_join.py", "watermark.py")
    for name in names:
        if name != keep:
            saved[name] = (tree / "environment/pipeline" / name).read_text()
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    for name, text in saved.items():
        (tree / "environment/pipeline" / name).write_text(text)

def only_velocity(tree):
    _partial(tree, "velocity_agg.py")

def only_watermark(tree):
    _partial(tree, "watermark.py")

def constant_digest(tree):
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    target = tree / "environment/pipeline/watermark.py"
    text = target.read_text()
    text = text.replace('return hashlib.sha256("\\n".join(lines).encode()).hexdigest()',
                        'return hashlib.sha256(b"fixed").hexdigest()')
    target.write_text(text)

def future_label_always(tree):
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=tree, check=True,
                   capture_output=True, text=True)
    target = tree / "environment/pipeline/label_join.py"
    text = target.read_text()
    text = text.replace('if d["dispute_recorded_at"] <= snap["feature_asof_ts"]]',
                        'if True]')
    target.write_text(text)

def main():
    cases = [
        ("partial_ingest_only", only_ingest),
        ("partial_label_only", only_label),
        ("skip_dlq_validation", skip_dlq_validation),
        ("partial_velocity_only", only_velocity),
        ("partial_watermark_only", only_watermark),
        ("constant_digest_shortcut", constant_digest),
        ("future_label_always_on", future_label_always),
    ]
    outcomes = [run_case(name, fn) for name, fn in cases]
    print(f"NEGATIVE_CONTROLS rejected={sum(outcomes)}/{len(outcomes)}")
    return 0 if all(outcomes) else 1

if __name__ == "__main__":
    raise SystemExit(main())
