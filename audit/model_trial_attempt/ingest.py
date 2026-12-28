"""Trial implementation: validated idempotent ingest."""
import re

VALID_CURRENCIES = {"USD", "EUR", "GBP"}
_HASH = re.compile(r"\A[0-9a-f]{64}\Z")
_MAX = 100000000

def _int(value):
    return isinstance(value, int) and not isinstance(value, bool)

def validate_event(event):
    if not isinstance(event, dict):
        return "not_a_mapping"
    if not isinstance(event.get("event_id"), str) or event["event_id"] == "":
        return "bad_event_id"
    if not _int(event.get("partition_id")) or event["partition_id"] < 0:
        return "bad_partition"
    if not _int(event.get("ts")) or event["ts"] <= 0:
        return "bad_timestamp"
    if not _int(event.get("amount_cents")) or event["amount_cents"] <= 0:
        return "bad_amount"
    if event["amount_cents"] > _MAX:
        return "amount_too_large"
    if event.get("currency") not in VALID_CURRENCIES:
        return "bad_currency"
    device = event.get("device_hash")
    if not isinstance(device, str) or not _HASH.match(device):
        return "bad_device_hash"
    if not isinstance(event.get("account_id"), str) or event["account_id"] == "":
        return "bad_account"
    return None

def dedup_events(events):
    seen = set()
    valid, dlq = [], []
    for event in events:
        code = validate_event(event)
        if code is not None:
            dlq.append({"event": event, "error_code": code})
            continue
        key = (event["event_id"], event["partition_id"])
        if key in seen:
            continue
        seen.add(key)
        valid.append(dict(event))
    valid.sort(key=lambda e: (e["ts"], e["event_id"], e["partition_id"]))
    return valid, dlq
