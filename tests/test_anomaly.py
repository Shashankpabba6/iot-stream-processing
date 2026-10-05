import random

from stream.anomaly import EwmaDetector
from stream.windowing import WindowResult


def win(i, mean, std=0.5, count=12, metric="temperature_c"):
    # min/max spread like a real window; a stuck sensor has min == max
    return WindowResult("d1", "s", float(i * 60), float(i * 60 + 60), count, metric, count, mean, std, mean - 2 * std, mean + 2 * std)


def test_no_alerts_on_normal_noise():
    rng = random.Random(1)
    det = EwmaDetector()
    alerts = [a for i in range(300) for a in det.update(win(i, 45 + rng.gauss(0, 0.4)))]
    assert alerts == []


def test_spike_detected_and_does_not_poison_baseline():
    rng = random.Random(2)
    det = EwmaDetector()
    for i in range(50):
        det.update(win(i, 45 + rng.gauss(0, 0.4)))
    spikes = [a for i in range(50, 60) for a in det.update(win(i, 63))]
    assert len(spikes) == 10 and all(a.kind == "spike" for a in spikes)
    assert all(abs(a.expected - 45) < 1 for a in spikes)   # judged against the pre-incident baseline
    # the moment readings are normal again the incident is over - recovery isn't a "spike" too
    assert [a for i in range(60, 80) for a in det.update(win(i, 45 + rng.gauss(0, 0.4)))] == []
    assert abs(det.state[("d1", "temperature_c")].mean - 45) < 1


def test_stuck_sensor():
    det = EwmaDetector(stuck_windows=5)
    for i in range(20):
        det.update(win(i, 45.0 + (i % 3) * 0.1))
    # stuck at a perfectly plausible value: no spike, only the zero-variance pattern gives it away
    stuck = [a for i in range(20, 30) for a in det.update(win(i, 45.1, std=0.0))]
    assert [a.kind for a in stuck] == ["stuck"]   # fires once, not every window


def test_slow_duty_cycle_is_not_a_spike():
    """Regression: the first version alarmed for 70+ windows on a machine's normal ~90 min cycle."""
    import math
    det = EwmaDetector()
    rng = random.Random(3)
    alerts = [a for i in range(400) for a in det.update(win(i, 45 + 3 * math.sin(i / 15) + rng.gauss(0, 0.15), std=0.6))]
    assert alerts == []


def test_partial_windows_are_ignored():
    det = EwmaDetector()
    for i in range(30):
        det.update(win(i, 0.5, std=0.02, metric="vibration_g"))
    assert det.update(win(30, 0.9, std=0.0, count=1, metric="vibration_g")) == []


def test_permanent_level_shift_is_eventually_accepted():
    det = EwmaDetector()
    for i in range(30):
        det.update(win(i, 45))
    alerts = [a for i in range(30, 200) for a in det.update(win(i, 52))]
    assert alerts and alerts[0].window_start == 30 * 60          # alarms straight away...
    assert all(a.window_start < 120 * 60 for a in alerts)       # ...but not forever
