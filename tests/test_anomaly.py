import random

from stream.anomaly import EwmaDetector
from stream.windowing import WindowResult


def win(i, mean, std=0.5, count=12):
    return WindowResult("d1", "s", float(i * 60), float(i * 60 + 60), count, "temperature_c", count, mean, std, mean, mean)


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
    # baseline should still be ~45 after a 10-window incident
    assert abs(det.state[("d1", "temperature_c")].mean - 45) < 1


def test_stuck_sensor():
    det = EwmaDetector(stuck_windows=5)
    for i in range(20):
        det.update(win(i, 45.0 + (i % 3) * 0.1))
    # stuck at a perfectly plausible value: no spike, only the zero-variance pattern gives it away
    stuck = [a for i in range(20, 30) for a in det.update(win(i, 45.1, std=0.0))]
    assert [a.kind for a in stuck] == ["stuck"]   # fires once, not every window
