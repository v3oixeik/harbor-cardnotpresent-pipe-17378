"""Stdlib test runner. Compatible with the pytest style suite.

Usage: python3 audit/run_tests.py [repo_root]
Prints one line per test plus a summary. Exit 1 on any failure.
"""
import importlib.util
import pathlib
import sys
import time
import traceback

def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

def main():
    root = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root))
    # purge pipeline modules so a copied tree is imported fresh
    for name in list(sys.modules):
        if name.startswith("environment"):
            del sys.modules[name]
    passed = []
    failed = []
    start = time.time()
    for test_file in sorted((root / "tests").glob("test_*.py")):
        module = load_module(f"suite_{test_file.stem}_{root.name}", test_file)
        for name in sorted(dir(module)):
            if not name.startswith("test_"):
                continue
            fn = getattr(module, name)
            if not callable(fn):
                continue
            try:
                fn()
                passed.append(f"{test_file.name}::{name}")
                print(f"PASS {test_file.name}::{name}")
            except Exception:
                failed.append(f"{test_file.name}::{name}")
                print(f"FAIL {test_file.name}::{name}")
                traceback.print_exc(limit=3)
    elapsed = time.time() - start
    print(f"RESULT passed={len(passed)} failed={len(failed)} elapsed_s={elapsed:.3f}")
    return 1 if failed else 0

if __name__ == "__main__":
    raise SystemExit(main())
