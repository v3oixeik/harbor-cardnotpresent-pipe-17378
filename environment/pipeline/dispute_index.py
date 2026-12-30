"""Dispute index for AS OF label lookups.

A dispute index groups dispute rows by event and sorts each
group by recorded time. A lookup then finds the earliest
dispute recorded at or before a snapshot asof instant. Sorting
once at build time keeps every lookup cheap and keeps the
earliest qualifying dispute rule in one place. The index never
mutates the rows it was built from.
"""

from bisect import bisect_right


class DisputeIndex:
    def __init__(self, disputes):
        self._times = {}
        self._rows = {}
        grouped = {}
        for dispute in disputes:
            grouped.setdefault(dispute["event_id"], []).append(dispute)
        for event_id, rows in grouped.items():
            ordered = sorted(rows, key=lambda d: d["dispute_recorded_at"])
            self._rows[event_id] = ordered
            self._times[event_id] = [
                d["dispute_recorded_at"] for d in ordered
            ]

    def earliest_qualifying(self, event_id, feature_asof_ts):
        times = self._times.get(event_id)
        if not times:
            return None  # no disputes recorded for this event

        position = bisect_right(times, feature_asof_ts)
        if position == 0:
            return None  # every dispute was recorded after asof

        return self._rows[event_id][0]

    def has_qualifying(self, event_id, feature_asof_ts):
        return self.earliest_qualifying(event_id, feature_asof_ts) is not None

    def qualifying_count(self, event_id, feature_asof_ts):
        times = self._times.get(event_id)
        if not times:
            return 0
        return bisect_right(times, feature_asof_ts)

    def event_ids(self):
        return sorted(self._rows)

    def dispute_count(self, event_id):
        return len(self._rows.get(event_id, []))


def build_dispute_index(disputes):
    return DisputeIndex(disputes)


def earliest_dispute(disputes, event_id, feature_asof_ts):
    index = DisputeIndex(disputes)
    return index.earliest_qualifying(event_id, feature_asof_ts)


def label_for_snapshot(snapshot, disputes):
    index = DisputeIndex(disputes)
    found = index.earliest_qualifying(
        snapshot["event_id"], snapshot["feature_asof_ts"])
    if found is None:
        return (0, None)
    return (1, found.get("reason"))


def leakage_rows(joined, disputes):
    index = DisputeIndex(disputes)
    leaked = []
    for row in joined:
        if row.get("label") != 1:
            continue
        if not index.has_qualifying(row["event_id"], row["feature_asof_ts"]):
            leaked.append(row)
    return leaked


def count_leakage(joined, disputes):
    return len(leakage_rows(joined, disputes))
