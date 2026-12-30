"""Watermark state machine for replay runs.

A watermark is a single integer that only moves forward.
This class owns that invariant: advancing to a lower value
is a rollback attempt and leaves the stored watermark, the
row set, and the digest unchanged. Each replay is recorded
with its watermark and digest, so a caller can prove that a
rerun at the same watermark reproduces the same digest, and
that a later advance includes exactly the rows up to the new
watermark. The class wraps the watermark module functions
rather than reimplementing their rules.
"""

from .watermark import advance_watermark, replay


class WatermarkState:
    def __init__(self, watermark_ts=0):
        if not isinstance(watermark_ts, int) or isinstance(watermark_ts, bool):
            raise ValueError("watermark_ts must be an integer")
        if watermark_ts < 0:
            raise ValueError("watermark_ts must not be negative")
        self.watermark_ts = watermark_ts
        self.last_digest = None
        self.last_row_count = 0
        self.history = []

    def advance(self, candidate):
        before = self.watermark_ts
        self.watermark_ts = advance_watermark(self.watermark_ts, candidate)
        return self.watermark_ts

    def try_rollback(self, candidate):
        before = self.watermark_ts
        self.watermark_ts = advance_watermark(self.watermark_ts, candidate)
        return self.watermark_ts == before

    def apply_replay(self, replay_result):
        if replay_result["watermark_ts"] != self.watermark_ts:
            raise ValueError("replay watermark does not match state")
        self.last_digest = replay_result["digest"]
        self.last_row_count = len(replay_result["rows"])
        self.history.append({
            "watermark_ts": self.watermark_ts,
            "digest": self.last_digest,
            "rows": self.last_row_count,
            "dlq": len(replay_result["dlq"]),
        })
        return self.last_digest

    def run_replay(self, events):
        result = replay(events, self.watermark_ts)
        self.apply_replay(result)
        return result

    def advance_and_replay(self, events, candidate):
        self.advance(candidate)
        return self.run_replay(events)

    def to_mapping(self):
        return {
            "watermark_ts": self.watermark_ts,
            "last_digest": self.last_digest,
            "last_row_count": self.last_row_count,
            "history": list(self.history),
        }
