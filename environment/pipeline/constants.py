"""Shared constants for the card-not-present risk pipeline.

This module is the single place where contract numbers, field
names, table names, and error code ordering live. Every other
pipeline module imports from here instead of repeating literals,
so a contract change touches one file and every consumer follows.
"""

VALID_CURRENCIES = frozenset({"USD", "EUR", "GBP"})
CURRENCY_LIST = ("USD", "EUR", "GBP")

MAX_AMOUNT_CENTS = 100000000
MIN_AMOUNT_CENTS = 1
MIN_TIMESTAMP = 1
MIN_PARTITION_ID = 0

DEFAULT_WINDOW_SECONDS = 86400
DEFAULT_WATERMARK_TS = 0
DEVICE_HASH_LENGTH = 64
DEVICE_HASH_ALPHABET = frozenset("0123456789abcdef")

EVENT_FIELDS = (
    "event_id",
    "partition_id",
    "ts",
    "amount_cents",
    "currency",
    "device_hash",
    "account_id",
)

DIGEST_FIELDS = (
    "event_id",
    "partition_id",
    "device_hash",
    "account_id",
    "amount_cents",
    "currency",
    "ts",
)

ERROR_CODES = (
    "not_a_mapping",
    "bad_event_id",
    "bad_partition",
    "bad_timestamp",
    "bad_amount",
    "amount_too_large",
    "bad_currency",
    "bad_device_hash",
    "bad_account",
)

TABLE_EVENTS = "cnp_events"
TABLE_DLQ = "pipeline_dlq"
TABLE_SNAPSHOTS = "feature_snapshots"
TABLE_DISPUTES = "disputes"
TABLE_WATERMARKS = "pipeline_watermarks"

PIPELINE_NAME = "cnp-risk-etl"
SCHEMA_VERSION = 1
SNAPSHOT_PREFIX = "snap-"
DISPUTE_REASONS = ("risk", "not_received", "duplicate_charge")


def is_valid_currency(value):
    return value in VALID_CURRENCIES


def error_code_index(code):
    try:
        return ERROR_CODES.index(code)
    except ValueError:
        return -1


def window_seconds_for_hours(hours):
    return int(hours) * 3600


def describe_limit():
    return {
        "max_amount_cents": MAX_AMOUNT_CENTS,
        "min_amount_cents": MIN_AMOUNT_CENTS,
        "device_hash_length": DEVICE_HASH_LENGTH,
        "currencies": sorted(VALID_CURRENCIES),
        "default_window_seconds": DEFAULT_WINDOW_SECONDS,
    }
