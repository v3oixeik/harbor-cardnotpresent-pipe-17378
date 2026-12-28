"""Deterministic synthetic CNP fixture generator.

Seed 417378 produces 12000 base events, 900 late arrivals,
350 disputes, and 45 corrupt rows. All identifiers are synthetic.
No card numbers, names, or network data exist in this fixture.
"""
import hashlib
import json
import random

BASE_TS = 1700000000
CURRENCIES = ("USD", "EUR", "GBP")

def _device(rng, index):
    return hashlib.sha256(f"device-{index % 700}".encode()).hexdigest()

def generate(seed=417378, n_events=12000, n_late=900, n_disputes=350, n_corrupt=45):
    rng = random.Random(seed)
    events = []
    for i in range(n_events):
        events.append({
            "event_id": f"evt-{i:06d}",
            "partition_id": i % 8,
            "ts": BASE_TS + rng.randrange(0, 7 * 86400),
            "amount_cents": rng.randrange(100, 90000),
            "currency": CURRENCIES[i % 3],
            "device_hash": _device(rng, i),
            "account_id": f"acct-{i % 2400:05d}",
        })
    late = []
    for j in range(n_late):
        late.append({
            "event_id": f"late-{j:06d}",
            "partition_id": j % 8,
            "ts": BASE_TS + rng.randrange(0, 2 * 86400),
            "amount_cents": rng.randrange(100, 50000),
            "currency": CURRENCIES[j % 3],
            "device_hash": _device(rng, j),
            "account_id": f"acct-{j % 2400:05d}",
        })
    disputes = []
    for k in range(n_disputes):
        target = events[(k * 31) % len(events)]
        disputes.append({
            "event_id": target["event_id"],
            "dispute_recorded_at": target["ts"] + rng.randrange(-3600, 30 * 86400),
            "reason": ("risk", "not_received", "duplicate_charge")[k % 3],
        })
    corrupt = []
    for p in range(n_corrupt):
        row = {
            "event_id": f"corrupt-{p:03d}",
            "partition_id": p % 8,
            "ts": BASE_TS + p,
            "amount_cents": 1000,
            "currency": "USD",
            "device_hash": _device(rng, p),
            "account_id": "acct-corrupt",
        }
        if p % 3 == 0:
            row["currency"] = "XXX"
        elif p % 3 == 1:
            row["amount_cents"] = -500
        else:
            row["device_hash"] = "not-a-hash"
        corrupt.append(row)
    return {"events": events, "late": late, "disputes": disputes, "corrupt": corrupt}

def fixture_digest(seed=417378):
    data = generate(seed)
    blob = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()

if __name__ == "__main__":
    data = generate()
    print(json.dumps({k: len(v) for k, v in data.items()}, sort_keys=True))
    print(fixture_digest())
