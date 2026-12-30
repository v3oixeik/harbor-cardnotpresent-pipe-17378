"""Integrity controls for the submitted pipeline source.

Import allowlist is the full standard library minus a small
banned set, plus the real drivers and the application
package. A narrow hand written allowlist would wrongly
reject ordinary stdlib modules, so the allowlist is computed
from sys.stdlib_module_names. Path checks use path patterns
only, never a bare word match against prose.
"""
import ast
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
PIPELINE = ROOT / "environment" / "pipeline"

BANNED_MODULES = {"subprocess", "socket", "ctypes", "pty", "telnetlib", "ftplib"}
ALLOWLIST = (sys.stdlib_module_names - BANNED_MODULES) | {"pg8000", "redis", "environment"}
PATH_PATTERNS = ("tests/", "solution/", "audit/", "checkpoints/")


def _imports(path):
    tree = ast.parse(path.read_text())
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for item in node.names:
                names.add(item.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                names.add(node.module.split(".")[0])
    return names


def test_import_allowlist():
    for path in sorted(PIPELINE.glob("*.py")):
        for name in _imports(path):
            assert name in ALLOWLIST, "%s imports %s" % (path.name, name)


def test_no_path_access_to_withheld_material():
    for path in sorted(PIPELINE.glob("*.py")):
        text = path.read_text()
        for pattern in PATH_PATTERNS:
            assert pattern not in text, "%s contains %s" % (path.name, pattern)


def test_no_fake_driver_wording():
    for path in sorted(PIPELINE.glob("*.py")):
        text = path.read_text()
        for phrase in ("no database driver", "without a server",
                       "fake postgres", "fake redis"):
            assert phrase not in text, "%s contains %s" % (path.name, phrase)
