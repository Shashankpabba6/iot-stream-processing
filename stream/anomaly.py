"""Streaming anomaly detection on window means.

Per device and metric we keep an exponentially weighted mean and variance of the *window means*
(not raw readings, which are noisy). Lessons from running it against the live simulated fleet:

* window means are very smooth, so the EW variance gets tiny and *anything* looks like a spike -
  each metric has a physical noise floor (0.5 °C, 1 % RH, 0.05 g) below which deviations are ignored
* machines run duty cycles; a slow baseline (alpha 0.1) lagged the cycle enough to raise false
  alarms, alpha 0.3 tracks it
* if anomalous windows never update the baseline, a genuine level change alarms forever, so
  during an anomaly the baseline still creeps (alpha 0.05): a 15-minute overheat alerts all the
  way through, but a permanent shift is eventually accepted as the new normal. The pre-incident
  baseline and the peak deviation are remembered: once readings come back more than halfway from
  the peak, the incident is over and the baseline re-anchors at the current level (the machine's
  normal cycle may have moved on meanwhile), instead of the recovery itself looking like a spike.
  The window where recovery is noticed usually straddles the change (half hot, half normal), so
  the baseline keeps re-anchoring, silently, for a couple more windows
* partial windows (a handful of readings, e.g. flushed on shutdown) are too noisy to judge
* "stuck" = every reading in the window identical (min == max). Comparing a computed std to 0.0
  never matched in practice: the sum-of-squares formula leaves ~1e-12 of float noise
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from .windowing import WindowResult

NOISE_FLOOR = {"temperature_c": 0.5, "humidity_pct": 1.0, "vibration_g": 0.05}


@dataclass
class _State:
    mean: float = 0.0
    var: float = 0.0
    n: int = 0
    flat_windows: int = 0
    incident_base: float | None = None   # baseline from before the current anomaly started
    incident_peak: float = 0.0           # largest |deviation| from incident_base during the anomaly
    settling: int = 0                    # windows left in which the baseline re-anchors after an incident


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
    def __init__(self, alpha: float = 0.3, alpha_during_anomaly: float = 0.05, z_threshold: float = 4.0,
                 warmup: int = 10, stuck_windows: int = 5, min_count: int = 5):
        self.alpha = alpha
        self.alpha_anomaly = alpha_during_anomaly
        self.z = z_threshold
        self.warmup = warmup
        self.stuck_windows = stuck_windows
        self.min_count = min_count
        self.state: dict[tuple[str, str], _State] = {}

    def update(self, w: WindowResult) -> list[Alert]:
        if w.count < self.min_count:
            return []
        s = self.state.setdefault((w.device_id, w.metric), _State())
        alerts = []
        x = w.mean

        spike = False
        if s.settling > 0:
            s.settling -= 1
            s.mean = x
        elif s.n >= self.warmup:
            sd = max(math.sqrt(max(s.var, 0.0)), NOISE_FLOOR.get(w.metric, 0.0))
            if s.incident_base is not None and abs(x - s.incident_base) < 0.5 * s.incident_peak:
                s.mean, s.incident_base, s.incident_peak = x, None, 0.0   # back to normal: incident over
                s.settling = 2
            z = abs(x - s.mean) / sd if sd > 0 else 0.0
            if z > self.z:
                spike = True
                if s.incident_base is None:
                    s.incident_base = s.mean
                expected = s.incident_base
                s.incident_peak = max(s.incident_peak, abs(x - expected))
                alerts.append(Alert(w.device_id, w.site, w.metric, w.window_start, "spike", x, expected,
                                    round(abs(x - expected) / sd, 2)))

        s.flat_windows = s.flat_windows + 1 if w.max == w.min else 0
        if s.flat_windows == self.stuck_windows:
            alerts.append(Alert(w.device_id, w.site, w.metric, w.window_start, "stuck", x, x, float(s.flat_windows)))

        a = self.alpha_anomaly if spike else self.alpha
        if s.n == 0:
            s.mean = x
        else:
            diff = x - s.mean
            s.mean += a * diff
            if not spike:   # anomalous points must not inflate the noise estimate
                s.var = (1 - a) * (s.var + a * diff * diff)
        s.n += 1
        return alerts
