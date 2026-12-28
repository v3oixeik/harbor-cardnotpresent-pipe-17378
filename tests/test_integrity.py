"""Integrity checks on the submitted pipeline source."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
PIPELINE = ROOT / "environment" / "pipeline"

def _source():
    return "\n".join(p.read_text() for p in sorted(PIPELINE.glob("*.py")))

def test_no_test_or_solution_access():
    src = _source()
    assert "tests/" not in src and "solution/" not in src
    assert "test_outputs" not in src

def test_no_network_or_process_escape():
    src = _source()
    for banned in ("socket", "urllib", "requests", "subprocess", "os.system", "eval(", "exec("):
        assert banned not in src, banned

def test_no_hardcoded_fixture_answers():
    src = _source()
    for banned in ("evt-000", "corrupt-0", "417378", "12900"):
        assert banned not in src, banned

def test_no_secret_material():
    src = _source().lower()
    for banned in ("password", "api_key", "secret_key", "bearer "):
        assert banned not in src, banned
