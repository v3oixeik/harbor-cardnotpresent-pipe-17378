"""Semantic mutation runner.

Each mutant edits one behavior in a reference patched copy and
runs the full behavior suite in a subprocess. A mutant is detected
when the suite exits non zero. Writes audit/mutation_report.json.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
PIPE = "environment/pipeline"

MUTANTS = [
    ("currency_check_removed", "ingest.py", 'if event.get("currency") not in VALID_CURRENCIES:', "if False:"),
    ("negative_amount_allowed", "ingest.py", "amount <= 0", "amount < 0"),
    ("bool_amount_allowed", "ingest.py", "isinstance(amount, bool) or ", ""),
    ("device_hash_length_32", "ingest.py", "{64}", "{32}"),
    ("dedup_key_drops_partition", "ingest.py", 'key = (event["event_id"], event["partition_id"])', 'key = (event["event_id"],)'),
    ("output_sort_reversed", "ingest.py", 'valid.sort(key=lambda e: (e["ts"], e["event_id"], e["partition_id"]))', 'valid.sort(key=lambda e: (e["ts"], e["event_id"], e["partition_id"]), reverse=True)'),
    ("dlq_append_removed", "ingest.py", 'dlq.append({"event": event, "error_code": code})', "pass"),
    ("amount_cap_raised", "ingest.py", "MAX_AMOUNT_CENTS = 100000000", "MAX_AMOUNT_CENTS = 1000000000"),
    ("negative_partition_allowed", "ingest.py", "partition_id < 0", "partition_id < -1"),
    ("zero_timestamp_allowed", "ingest.py", "ts <= 0", "ts < 0"),
    ("empty_event_id_allowed", "ingest.py", "or not event_id", ""),
    ("dedup_check_removed", "ingest.py", "if key in seen:", "if False:"),
    ("velocity_low_bound_inclusive", "velocity_agg.py", 'if low < event["ts"]', 'if low <= event["ts"]'),
    ("velocity_asof_excluded", "velocity_agg.py", 'event["ts"] <= asof_ts', 'event["ts"] < asof_ts'),
    ("velocity_default_window_1h", "velocity_agg.py", "def velocity_counts(events, asof_ts, window_seconds=86400):", "def velocity_counts(events, asof_ts, window_seconds=3600):"),
    ("velocity_wrong_field", "velocity_agg.py", 'return _counts(events, asof_ts, window_seconds, "device_hash")', 'return _counts(events, asof_ts, window_seconds, "account_id")'),
    ("velocity_no_dedup", "velocity_agg.py", "valid, _dlq = dedup_events(events)", "valid = [e for e in events if e.get('currency') in ('USD','EUR','GBP')]"),
    ("asof_boundary_excluded", "label_join.py", 'd["dispute_recorded_at"] <= snap["feature_asof_ts"]', 'd["dispute_recorded_at"] < snap["feature_asof_ts"]'),
    ("label_inverted", "label_join.py", 'row["label"] = 1 if qualifying else 0', 'row["label"] = 0 if qualifying else 1'),
    ("latest_reason_wins", "label_join.py", "qualifying[0].get", "qualifying[-1].get"),
    ("snapshot_sort_reversed", "label_join.py", 'out.sort(key=lambda r: r["snapshot_id"])', 'out.sort(key=lambda r: r["snapshot_id"], reverse=True)'),
    ("leakage_always_zero", "label_join.py", "return leaked", "return 0"),
    ("replay_watermark_exclusive", "watermark.py", 'row["ts"] <= watermark_ts', 'row["ts"] < watermark_ts'),
    ("watermark_regresses", "watermark.py", "if candidate < current:\n        return current", "if candidate < current:\n        return candidate"),
    ("digest_drops_amount", "watermark.py", '"amount_cents", ', ""),
    ("digest_drops_currency", "watermark.py", '"currency", ', ""),
    ("replay_dlq_emptied", "watermark.py", '"dlq": dlq', '"dlq": []'),
    ("digest_no_dedup", "watermark.py", "valid, _dlq = dedup_events(rows)", "valid = list(rows)"),
    ("account_counts_wrong_field", "velocity_agg.py", 'return _counts(events, asof_ts, window_seconds, "account_id")', 'return _counts(events, asof_ts, window_seconds, "device_hash")'),
    ("digest_drops_device", "watermark.py", '"device_hash", ', ""),
    ("digest_drops_ts", "watermark.py", ', "ts")', ")"),
    ("digest_drops_partition", "watermark.py", '"partition_id", ', ""),
    ("bool_partition_allowed", "ingest.py", "isinstance(partition_id, bool) or ", ""),
    ("bool_timestamp_allowed", "ingest.py", "isinstance(ts, bool) or ", ""),
    ("bad_account_allowed", "ingest.py", "or not account:", "or False:"),
]

def fresh_reference_copy(base):
    dest = pathlib.Path(base) / "tree"
    shutil.copytree(ROOT, dest, ignore=shutil.ignore_patterns(".git", "__pycache__"))
    subprocess.run(["git", "apply", "solution/reference.patch"], cwd=dest,
                   check=True, capture_output=True, text=True)
    return dest

def main():
    start = time.time()
    results = []
    for name, filename, old, new in MUTANTS:
        with tempfile.TemporaryDirectory() as tmp:
            tree = fresh_reference_copy(tmp)
            target = tree / PIPE / filename
            text = target.read_text()
            if old not in text:
                results.append({"mutant": name, "status": "not_applied"})
                print(f"NOT_APPLIED {name}")
                continue
            target.write_text(text.replace(old, new, 1))
            proc = subprocess.run([sys.executable, "audit/run_tests.py", str(tree)],
                                  cwd=tree, capture_output=True, text=True, timeout=120)
            status = "killed" if proc.returncode != 0 else "survived"
            results.append({"mutant": name, "file": filename, "status": status})
            print(f"{status.upper()} {name}")
    killed = sum(1 for r in results if r["status"] == "killed")
    report = {
        "mutants_total": len(results),
        "killed": killed,
        "survived": sum(1 for r in results if r["status"] == "survived"),
        "kill_rate": round(killed / len(results), 4) if results else 0,
        "elapsed_s": round(time.time() - start, 3),
        "results": results,
    }
    (ROOT / "audit/mutation_report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: report[k] for k in ("mutants_total", "killed", "survived", "kill_rate", "elapsed_s")}))
    return 0 if report["kill_rate"] >= 0.85 else 1

if __name__ == "__main__":
    raise SystemExit(main())
