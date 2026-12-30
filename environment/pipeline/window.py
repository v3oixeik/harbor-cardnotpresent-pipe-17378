"""Trailing window arithmetic for velocity counts.

The window is half open. For an asof instant A and a width W,
the counted interval is (A minus W, A]. The lower bound instant
is excluded and the asof instant itself is included. These
helpers are the only place that arithmetic lives, so velocity
counting, snapshot building, and replay checks all agree on
what counts as inside the window. All functions are pure.
"""

from .constants import DEFAULT_WINDOW_SECONDS


def window_bounds(asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    if not isinstance(asof_ts, int) or isinstance(asof_ts, bool):
        raise ValueError("asof_ts must be an integer")
    if not isinstance(window_seconds, int) or isinstance(window_seconds, bool):
        raise ValueError("window_seconds must be an integer")
    if window_seconds <= 0:
        raise ValueError("window_seconds must be positive")
    return (asof_ts - window_seconds, asof_ts)


def window_start(asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    return window_bounds(asof_ts, window_seconds)[0]


def in_window(event_ts, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    low, high = window_bounds(asof_ts, window_seconds)
    return low < event_ts <= high


def count_in_window(timestamps, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    low, high = window_bounds(asof_ts, window_seconds)
    total = 0
    for stamp in timestamps:
        if low < stamp <= high:
            total += 1
    return total


def split_by_window(rows, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    inside = []
    outside = []
    for row in rows:
        if in_window(row["ts"], asof_ts, window_seconds):
            inside.append(row)
        else:
            outside.append(row)
    return inside, outside


def window_counts_by_key(rows, asof_ts, key_field,
                         window_seconds=DEFAULT_WINDOW_SECONDS):
    counts = {}
    for row in rows:
        if in_window(row["ts"], asof_ts, window_seconds):
            key = row[key_field]
            counts[key] = counts.get(key, 0) + 1
    return counts


def earliest_in_window(rows, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    inside, _ = split_by_window(rows, asof_ts, window_seconds)
    if not inside:
        return None  # empty window has no earliest stamp
    return min(row["ts"] for row in inside)


def latest_in_window(rows, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    inside, _ = split_by_window(rows, asof_ts, window_seconds)
    if not inside:
        return None  # empty window has no latest stamp
    return max(row["ts"] for row in inside)


def window_summary(rows, asof_ts, window_seconds=DEFAULT_WINDOW_SECONDS):
    inside, outside = split_by_window(rows, asof_ts, window_seconds)
    return {
        "asof_ts": asof_ts,
        "window_seconds": window_seconds,
        "window_start": window_bounds(asof_ts, window_seconds)[0],
        "inside": len(inside),
        "outside": len(outside),
        "earliest_inside": earliest_in_window(rows, asof_ts, window_seconds),
        "latest_inside": latest_in_window(rows, asof_ts, window_seconds),
    }
