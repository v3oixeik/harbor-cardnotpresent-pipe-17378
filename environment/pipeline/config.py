"""Pipeline configuration with explicit defaults.

A run is driven by one PipelineConfig object. Defaults match
the contract in the instruction: a one day trailing window, a
watermark starting at zero, and the standard event ceiling.
Callers that need a shorter window or a later watermark build
a config with those fields set, and every stage reads the
same object, so a run cannot disagree with itself about the
window it used. Config objects are immutable after creation.
"""

from .constants import DEFAULT_WATERMARK_TS, DEFAULT_WINDOW_SECONDS


class PipelineConfig:
    def __init__(self, window_seconds=DEFAULT_WINDOW_SECONDS,
                 watermark_ts=DEFAULT_WATERMARK_TS,
                 pipeline_name="cnp-risk-etl",
                 snapshot_lead_seconds=3600,
                 max_shard_rows=1000000):
        if not isinstance(window_seconds, int) or isinstance(window_seconds, bool):
            raise ValueError("window_seconds must be an integer")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        if not isinstance(watermark_ts, int) or isinstance(watermark_ts, bool):
            raise ValueError("watermark_ts must be an integer")
        if watermark_ts < 0:
            raise ValueError("watermark_ts must not be negative")
        if not isinstance(snapshot_lead_seconds, int):
            raise ValueError("snapshot_lead_seconds must be an integer")
        self.window_seconds = window_seconds
        self.watermark_ts = watermark_ts
        self.pipeline_name = pipeline_name
        self.snapshot_lead_seconds = snapshot_lead_seconds
        self.max_shard_rows = max_shard_rows

    @classmethod
    def from_mapping(cls, values):
        if not isinstance(values, dict):
            raise ValueError("config input must be a mapping")
        known = {
            "window_seconds",
            "watermark_ts",
            "pipeline_name",
            "snapshot_lead_seconds",
            "max_shard_rows",
        }
        unknown = sorted(set(values) - known)
        if unknown:
            raise ValueError("unknown config keys: %s" % (unknown,))
        return cls(
            window_seconds=values.get("window_seconds", DEFAULT_WINDOW_SECONDS),
            watermark_ts=values.get("watermark_ts", DEFAULT_WATERMARK_TS),
            pipeline_name=values.get("pipeline_name", "cnp-risk-etl"),
            snapshot_lead_seconds=values.get("snapshot_lead_seconds", 3600),
            max_shard_rows=values.get("max_shard_rows", 1000000),
        )

    def to_mapping(self):
        return {
            "window_seconds": self.window_seconds,
            "watermark_ts": self.watermark_ts,
            "pipeline_name": self.pipeline_name,
            "snapshot_lead_seconds": self.snapshot_lead_seconds,
            "max_shard_rows": self.max_shard_rows,
        }

    def with_watermark(self, watermark_ts):
        return PipelineConfig(
            window_seconds=self.window_seconds,
            watermark_ts=watermark_ts,
            pipeline_name=self.pipeline_name,
            snapshot_lead_seconds=self.snapshot_lead_seconds,
            max_shard_rows=self.max_shard_rows,
        )

    def with_window(self, window_seconds):
        return PipelineConfig(
            window_seconds=window_seconds,
            watermark_ts=self.watermark_ts,
            pipeline_name=self.pipeline_name,
            snapshot_lead_seconds=self.snapshot_lead_seconds,
            max_shard_rows=self.max_shard_rows,
        )

    def snapshot_asof_for(self, event_ts):
        return event_ts + self.snapshot_lead_seconds

    def __eq__(self, other):
        if not isinstance(other, PipelineConfig):
            return NotImplemented
        return self.to_mapping() == other.to_mapping()

    def __repr__(self):
        return (
            "PipelineConfig(window_seconds=%r, watermark_ts=%r, "
            "pipeline_name=%r)" % (
                self.window_seconds, self.watermark_ts, self.pipeline_name)
        )
