"""Canonical digest helpers for snapshot rows.

A digest must be stable under input order and duplication,
and sensitive to every field in a kept row. This module
defines the canonical projection once: dedup with the ingest
rules, project the seven digest fields, sort by event key,
and render one compact JSON line per row. The hash is SHA 256
over the newline joined lines, with the empty set hashing to
the SHA 256 of an empty string. Callers that need a digest
use this module, so two stages can never disagree about the
canonical form they hashed.
"""

import hashlib
import json

from .constants import DIGEST_FIELDS
from .ingest import dedup_events as ingest_dedup


def canonical_rows(rows):
    valid, _dlq = ingest_dedup(rows)
    projected = [
        {field: row[field] for field in DIGEST_FIELDS} for row in valid
    ]
    projected.sort(key=lambda r: (r["event_id"], r["partition_id"]))
    return projected


def canonical_lines(rows):
    return [
        json.dumps(row, sort_keys=True, separators=(",", ":"))
        for row in canonical_rows(rows)
    ]


def canonical_digest(rows):
    lines = canonical_lines(rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def digest_of_projected(projected_rows):
    ordered = sorted(
        (dict(row) for row in projected_rows),
        key=lambda r: (r["event_id"], r["partition_id"]),
    )
    lines = [
        json.dumps(row, sort_keys=True, separators=(",", ":"))
        for row in ordered
    ]
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def digests_match(left_rows, right_rows):
    return canonical_digest(left_rows) == canonical_digest(right_rows)


def digest_changes_on_field(rows, field, new_value):
    if not rows:
        return False
    changed = [dict(row) for row in rows]
    changed[0][field] = new_value
    return canonical_digest(rows) != canonical_digest(changed)


def empty_digest():
    return hashlib.sha256(b"").hexdigest()
