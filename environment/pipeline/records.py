"""Typed record shapes for events, snapshots, and DLQ rows.

Mappings flow through the pipeline as plain dicts at module
boundaries, because the public functions keep dict signatures.
These helpers give callers a typed view for construction and
inspection without changing the wire shape. A record built here
is always a fresh dict, so callers never share mutable state
with the object they handed in.
"""

from .constants import DIGEST_FIELDS, ERROR_CODES, EVENT_FIELDS


class EventRecord:
    def __init__(self, event_id, partition_id, ts, amount_cents,
                 currency, device_hash, account_id):
        self.event_id = event_id
        self.partition_id = partition_id
        self.ts = ts
        self.amount_cents = amount_cents
        self.currency = currency
        self.device_hash = device_hash
        self.account_id = account_id

    def to_mapping(self):
        return {
            "event_id": self.event_id,
            "partition_id": self.partition_id,
            "ts": self.ts,
            "amount_cents": self.amount_cents,
            "currency": self.currency,
            "device_hash": self.device_hash,
            "account_id": self.account_id,
        }

    def key(self):
        return (self.event_id, self.partition_id)

    @classmethod
    def from_mapping(cls, row):
        return cls(
            event_id=row["event_id"],
            partition_id=row["partition_id"],
            ts=row["ts"],
            amount_cents=row["amount_cents"],
            currency=row["currency"],
            device_hash=row["device_hash"],
            account_id=row["account_id"],
        )

    def projected(self):
        return {field: getattr(self, field) for field in DIGEST_FIELDS}

    def __eq__(self, other):
        if not isinstance(other, EventRecord):
            return NotImplemented
        return self.to_mapping() == other.to_mapping()

    def __repr__(self):
        return (
            "EventRecord(event_id=%r, partition_id=%r, ts=%r, "
            "amount_cents=%r, currency=%r, account_id=%r)"
            % (self.event_id, self.partition_id, self.ts,
               self.amount_cents, self.currency, self.account_id)
        )


class SnapshotRecord:
    def __init__(self, snapshot_id, event_id, feature_asof_ts,
                 device_velocity=0, account_velocity=0,
                 label=0, dispute_reason=None):
        self.snapshot_id = snapshot_id
        self.event_id = event_id
        self.feature_asof_ts = feature_asof_ts
        self.device_velocity = device_velocity
        self.account_velocity = account_velocity
        self.label = label
        self.dispute_reason = dispute_reason

    def to_mapping(self):
        return {
            "snapshot_id": self.snapshot_id,
            "event_id": self.event_id,
            "feature_asof_ts": self.feature_asof_ts,
            "device_velocity_24h": self.device_velocity,
            "account_velocity_24h": self.account_velocity,
            "label": self.label,
            "dispute_reason": self.dispute_reason,
        }

    @classmethod
    def from_mapping(cls, row):
        return cls(
            snapshot_id=row["snapshot_id"],
            event_id=row["event_id"],
            feature_asof_ts=row["feature_asof_ts"],
            device_velocity=row.get("device_velocity_24h", 0),
            account_velocity=row.get("account_velocity_24h", 0),
            label=row.get("label", 0),
            dispute_reason=row.get("dispute_reason"),
        )


class DlqRecord:
    def __init__(self, event, error_code):
        if error_code not in ERROR_CODES:
            raise ValueError("unknown error code: %r" % (error_code,))
        self.event = event
        self.error_code = error_code

    def to_mapping(self):
        return {"event": self.event, "error_code": self.error_code}

    @classmethod
    def from_mapping(cls, row):
        return cls(event=row["event"], error_code=row["error_code"])


def copy_event(row):
    return {field: row[field] for field in EVENT_FIELDS}


def event_key(row):
    return (row["event_id"], row["partition_id"])


def sort_key_for_event(row):
    return (row["ts"], row["event_id"], row["partition_id"])


def sort_events(rows):
    return sorted((dict(row) for row in rows), key=sort_key_for_event)


def is_event_mapping(value):
    return isinstance(value, dict) and all(
        field in value for field in EVENT_FIELDS)
