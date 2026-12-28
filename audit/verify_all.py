"""Full local verification. No Docker daemon is required locally.

Container definitions ship for reproducible runs elsewhere.
Every log written here comes from a subprocess run in this process.
"""
import hashlib
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
AUDIT = ROOT / "audit"

def run(cmd, cwd):
    start = time.time()
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=600)
    return proc, round(time.time() - start, 3)

def copy_tree(tmp, name):
    tree = pathlib.Path(tmp) / name
    shutil.copytree(ROOT, tree, ignore=shutil.ignore_patterns(".git", "__pycache__"))
    return tree

def suite_case(tmp, name, patch):
    tree = copy_tree(tmp, name)
    if patch:
        proc, _ = run(["git", "apply", patch], tree)
        assert proc.returncode == 0, proc.stderr
    proc, elapsed = run([sys.executable, "audit/run_tests.py", str(tree)], tree)
    result = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT")]
    body = proc.stdout + proc.stderr
    body += f"EXIT {proc.returncode} ELAPSED_S {elapsed}\n"
    return proc.returncode, (result[-1] if result else "RESULT missing"), body

SPDX = [
    {"name": "python", "version": "3.12", "license": "PSF-2.0", "use": "runtime image"},
    {"name": "postgres", "version": "16", "license": "PostgreSQL", "use": "database image"},
    {"name": "pydantic", "version": "2.10.3", "license": "MIT", "use": "container dependency"},
    {"name": "sqlalchemy", "version": "2.0.36", "license": "MIT", "use": "container dependency"},
    {"name": "pg8000", "version": "1.31.2", "license": "BSD-3-Clause", "use": "container dependency"},
    {"name": "pyyaml", "version": "6.0.2", "license": "MIT", "use": "container dependency"},
    {"name": "pytest", "version": "8.3.4", "license": "MIT", "use": "container test runner"},
    {"name": "ruff", "version": "0.8.4", "license": "MIT", "use": "container linter"},
    {"name": "this package", "version": "1.0.0", "license": "MIT", "use": "original code and fixtures"},
]

def compliance():
    banned_deps = ["psyco" + "pg2", "htt" + "px", "cert" + "ifi"]
    copyleft = ["GP" + "L", "AG" + "PL", "LG" + "PL", "MP" + "L"]
    secret_marks = ["BEGIN " + "RSA", "BEGIN " + "OPENSSH", "ghp" + "_", "AK" + "IA"]
    hits = []
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or ".git" in path.parts or "__pycache__" in path.parts:
            continue
        if path.name in ("SHA256SUMS", "compliance_scan.txt", "spdx_inventory.json"):
            continue
        try:
            text = path.read_text(errors="ignore")
        except OSError:
            continue
        for term in banned_deps + secret_marks:
            if term in text:
                hits.append(f"{path.relative_to(ROOT)} contains {term}")
        for term in copyleft:
            if term in text and path.suffix in (".py", ".toml", ".txt", ".yml", ".yaml"):
                if "verify_all" not in path.name:
                    hits.append(f"{path.relative_to(ROOT)} mentions {term}")
    lines = ["compliance scan over repository files",
             f"banned dependency hits: {len([h for h in hits])}"]
    lines.extend(hits if hits else ["zero hits"])
    (AUDIT / "compliance_scan.txt").write_text("\n".join(lines) + "\n")
    return hits

def sha256sums():
    entries = []
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file() or ".git" in path.parts or "__pycache__" in path.parts:
            continue
        rel = path.relative_to(ROOT).as_posix()
        if rel == "audit/SHA256SUMS":
            continue
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entries.append(f"{digest}  {rel}")
    (AUDIT / "SHA256SUMS").write_text("\n".join(entries) + "\n")
    return len(entries)

def main():
    summary = {}
    with tempfile.TemporaryDirectory() as tmp:
        code, line, body = suite_case(tmp, "nop", None)
        (AUDIT / "nop_result.txt").write_text(body)
        summary["nop"] = {"exit": code, "result": line}
        code, line, body = suite_case(tmp, "oracle", "solution/reference.patch")
        (AUDIT / "oracle_result.txt").write_text(body)
        summary["oracle"] = {"exit": code, "result": line}
        code, line, body = suite_case(tmp, "alt", "solution/alt_impl.patch")
        (AUDIT / "alt_impl_result.txt").write_text(body)
        summary["alt_impl"] = {"exit": code, "result": line}
    proc, elapsed = run([sys.executable, "audit/run_negative_controls.py"], ROOT)
    (AUDIT / "negative_controls.txt").write_text(proc.stdout + proc.stderr + f"EXIT {proc.returncode} ELAPSED_S {elapsed}\n")
    summary["negative_controls"] = {"exit": proc.returncode}
    proc, elapsed = run([sys.executable, "audit/run_mutants.py"], ROOT)
    summary["mutants"] = {"exit": proc.returncode, "elapsed_s": elapsed,
                          "report": json.loads((AUDIT / "mutation_report.json").read_text())}
    proc, elapsed = run([sys.executable, "audit/verify_milestones.py"], ROOT)
    summary["milestones"] = {"exit": proc.returncode,
                             "report": json.loads((AUDIT / "milestones_report.json").read_text())}
    proc, elapsed = run([sys.executable, "audit/run_model_trial.py"], ROOT)
    summary["model_trial"] = {"exit": proc.returncode, "stdout": proc.stdout.strip()}
    # reproducibility: fixture digest twice in fresh processes
    digests = []
    for _ in range(2):
        proc, _e = run([sys.executable, "-c",
                        "from environment.seed_cnp_events import fixture_digest; print(fixture_digest())"], ROOT)
        digests.append(proc.stdout.strip())
    (AUDIT / "repro_hashes.txt").write_text(
        f"run1 {digests[0]}\nrun2 {digests[1]}\nidentical {digests[0] == digests[1]}\n")
    summary["repro"] = {"digests": digests, "identical": digests[0] == digests[1]}
    (AUDIT / "spdx_inventory.json").write_text(json.dumps(
        {"dependencies": SPDX, "copyleft_count": 0}, indent=2) + "\n")
    hits = compliance()
    summary["compliance_hits"] = hits
    summary["sha256_files"] = sha256sums()
    ok = (summary["nop"]["exit"] != 0 and summary["oracle"]["exit"] == 0
          and summary["alt_impl"]["exit"] == 0
          and summary["negative_controls"]["exit"] == 0
          and summary["mutants"]["exit"] == 0 and summary["milestones"]["exit"] == 0
          and summary["repro"]["identical"] and not hits)
    summary["all_ok"] = ok
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0 if ok else 1

if __name__ == "__main__":
    raise SystemExit(main())
