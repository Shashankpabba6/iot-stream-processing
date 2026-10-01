"""Event parsing + validation. Anything that fails here goes to the DLQ with a reason."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone

from .config import METRICS, VALID_RANGES


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True)
class Reading:
    event_id: str
    device_id: str
    site: str
    event_time: float          # epoch seconds (event time, set by the device)
    values: dict[str, float]


def parse(raw: bytes) -> Reading:
    try:
        d = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise InvalidEvent(f"not json: {e}") from None
    if not isinstance(d, dict):
        raise InvalidEvent("payload is not an object")
    for f in ("event_id", "device_id", "ts"):
        if not d.get(f):
            raise InvalidEvent(f"missing {f}")
    try:
        ts = datetime.fromisoformat(str(d["ts"]).replace("Z", "+00:00"))
    except ValueError:
        raise InvalidEvent(f"bad timestamp {d['ts']!r}") from None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)

    values = {}
    for m in METRICS:
        v = d.get(m)
        if v is None:
            continue  # sensors can be missing a channel; that's allowed
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            raise InvalidEvent(f"{m} is not numeric")
        lo, hi = VALID_RANGES[m]
        if not lo <= v <= hi:
            raise InvalidEvent(f"{m}={v} outside physical range [{lo}, {hi}]")
        values[m] = float(v)
    if not values:
        raise InvalidEvent("no metric values")
    return Reading(str(d["event_id"]), str(d["device_id"]), str(d.get("site", "unknown")), ts.timestamp(), values)
