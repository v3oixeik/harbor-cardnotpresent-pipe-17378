"""Error code catalogue and validation error type.

The ingest contract uses a closed set of codes in a fixed
validation order. This module documents each code once, in
plain language, and gives callers a small exception type for
the cases where a single row check needs to raise instead of
returning a code. The ordering here mirrors the order used
by validate_event, so documentation and behavior cannot drift
apart without a visible mismatch.
"""

from .constants import ERROR_CODES


CODE_DESCRIPTIONS = {
    "not_a_mapping": "input row is not a mapping",
    "bad_event_id": "event_id is missing, empty, or not a string",
    "bad_partition": "partition_id is missing, not an integer, or negative",
    "bad_timestamp": "ts is missing, not an integer, or not positive",
    "bad_amount": "amount_cents is missing, not an integer, or not positive",
    "amount_too_large": "amount_cents is above the contract ceiling",
    "bad_currency": "currency is outside the accepted set",
    "bad_device_hash": "device_hash is not 64 lowercase hex characters",
    "bad_account": "account_id is missing, empty, or not a string",
}


class ValidationError(ValueError):
    def __init__(self, code, detail=""):
        if code not in ERROR_CODES:
            raise ValueError("unknown error code: %r" % (code,))
        self.code = code
        self.detail = detail
        message = CODE_DESCRIPTIONS[code]
        if detail:
            message = "%s: %s" % (message, detail)
        super().__init__(message)


class PipelineError(RuntimeError):
    def __init__(self, stage, detail):
        self.stage = stage
        self.detail = detail
        super().__init__("%s: %s" % (stage, detail))


def describe_code(code):
    return CODE_DESCRIPTIONS.get(code, "unknown code")


def is_known_code(code):
    return code in ERROR_CODES


def codes_in_order():
    return list(ERROR_CODES)


def first_code_for_row(problems):
    for code in ERROR_CODES:
        if code in problems:
            return code
    return None


def dlq_shape_is_valid(row):
    if not isinstance(row, dict):
        return False
    if set(row.keys()) != {"event", "error_code"}:
        return False
    return row["error_code"] in ERROR_CODES


def count_codes(dlq_rows):
    counts = {}
    for row in dlq_rows:
        code = row["error_code"]
        counts[code] = counts.get(code, 0) + 1
    return counts
