"""Streaming anomaly detection on window means.

Per device and metric we keep an exponentially weighted mean and variance of the *window
means* (not raw readings, which are noisy). A window is anomalous when its mean is more than
`z_threshold` EW standard deviations from the EW mean, after a warm-up. We also flag a
"stuck sensor": several consecutive windows with zero variance, which raw thresholds miss.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from .windowing import WindowResult


@dataclass
class _State:
    mean: float = 0.0
    var: float = 0.0
    n: int = 0
    flat_windows: int = 0


@dataclass(frozen=True)
class Alert:
    device_id: str
    site: str
    metric: str
    window_start: float
    kind: str          # "spike" | "stuck"
    value: float
    expected: float
    score: float


class EwmaDetector:
    def __init__(self, alpha: float = 0.1, z_threshold: float = 4.0, warmup: int = 10, stuck_windows: int = 5):
        self.alpha = alpha
        self.z = z_threshold
        self.warmup = warmup
        self.stuck_windows = stuck_windows
        self.state: dict[tuple[str, str], _State] = {}

    def update(self, w: WindowResult) -> list[Alert]:
        s = self.state.setdefault((w.device_id, w.metric), _State())
        alerts = []
        x = w.mean

        if s.n >= self.warmup:
            sd = math.sqrt(s.var) if s.var > 0 else 0.0
            z = abs(x - s.mean) / sd if sd > 1e-9 else 0.0
            if z > self.z:
                alerts.append(Alert(w.device_id, w.site, w.metric, w.window_start, "spike", x, s.mean, round(z, 2)))

        s.flat_windows = s.flat_windows + 1 if (w.count >= 3 and w.std == 0.0) else 0
        if s.flat_windows == self.stuck_windows:
            alerts.append(Alert(w.device_id, w.site, w.metric, w.window_start, "stuck", x, x, float(s.flat_windows)))

        # anomalous points don't update the baseline, otherwise a long incident becomes "normal"
        if not any(a.kind == "spike" for a in alerts):
            if s.n == 0:
                s.mean = x
            else:
                diff = x - s.mean
                incr = self.alpha * diff
                s.mean += incr
                s.var = (1 - self.alpha) * (s.var + diff * incr)
            s.n += 1
        return alerts
