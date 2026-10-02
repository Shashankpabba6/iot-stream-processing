"""Event-time tumbling windows with a watermark.

The watermark is `max event time seen - allowed lateness`. A window [start, end) is final
once the watermark passes `end`; then it's emitted and its state dropped. An event whose
window has already been emitted is *late* and is routed elsewhere rather than silently
mutating results that were already written downstream.

Watermarks are tracked per partition key (device) here because each device's clock and
network path is independent; a single global watermark would let one fast device declare
everyone else's events late.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

from .models import Reading


@dataclass
class Agg:
    count: int = 0
    total: float = 0.0
    sq: float = 0.0
    lo: float = math.inf
    hi: float = -math.inf

    def add(self, v: float):
        self.count += 1
        self.total += v
        self.sq += v * v
        self.lo = min(self.lo, v)
        self.hi = max(self.hi, v)

    @property
    def mean(self):
        return self.total / self.count if self.count else None

    @property
    def std(self):
        if self.count < 2:
            return 0.0
        var = (self.sq - self.total ** 2 / self.count) / (self.count - 1)
        return math.sqrt(max(var, 0.0))


@dataclass
class WindowState:
    device_id: str
    site: str
    start: float
    end: float
    events: int = 0
    metrics: dict[str, Agg] = field(default_factory=dict)


@dataclass(frozen=True)
class WindowResult:
    device_id: str
    site: str
    window_start: float
    window_end: float
    events: int
    metric: str
    count: int
    mean: float
    std: float
    min: float
    max: float


class TumblingWindows:
    def __init__(self, size_seconds: int, allowed_lateness_seconds: int):
        self.size = size_seconds
        self.lateness = allowed_lateness_seconds
        self.open: dict[tuple[str, float], WindowState] = {}
        self.max_event_time: dict[str, float] = {}
        self.closed_until: dict[str, float] = {}   # per device: windows ending <= this are emitted

    def window_start(self, t: float) -> float:
        return t - (t % self.size)

    def watermark(self, device_id: str) -> float:
        return self.max_event_time.get(device_id, -math.inf) - self.lateness

    def add(self, r: Reading) -> tuple[bool, list[WindowResult]]:
        """Returns (accepted, results emitted because the watermark moved)."""
        start = self.window_start(r.event_time)
        if start + self.size <= self.closed_until.get(r.device_id, -math.inf):
            return False, []  # its window is already closed -> late

        key = (r.device_id, start)
        w = self.open.get(key)
        if w is None:
            w = self.open[key] = WindowState(r.device_id, r.site, start, start + self.size)
        w.events += 1
        for m, v in r.values.items():
            w.metrics.setdefault(m, Agg()).add(v)

        if r.event_time > self.max_event_time.get(r.device_id, -math.inf):
            self.max_event_time[r.device_id] = r.event_time
        return True, self._fire(r.device_id)

    def _fire(self, device_id: str) -> list[WindowResult]:
        wm = self.watermark(device_id)
        ready = sorted(k for k, w in self.open.items() if k[0] == device_id and w.end <= wm)
        out = []
        for k in ready:
            out.extend(self._emit(self.open.pop(k)))
            self.closed_until[device_id] = max(self.closed_until.get(device_id, -math.inf), k[1] + self.size)
        return out

    def flush(self) -> list[WindowResult]:
        """Emit everything (used on shutdown so partial windows aren't lost)."""
        out = []
        for k in sorted(self.open):
            w = self.open.pop(k)
            out.extend(self._emit(w))
            self.closed_until[k[0]] = max(self.closed_until.get(k[0], -math.inf), w.end)
        return out

    @staticmethod
    def _emit(w: WindowState) -> list[WindowResult]:
        return [WindowResult(w.device_id, w.site, w.start, w.end, w.events, m, a.count, a.mean, a.std, a.lo, a.hi)
                for m, a in sorted(w.metrics.items())]
