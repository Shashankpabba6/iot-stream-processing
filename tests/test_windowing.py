from stream.dedup import Deduplicator
from stream.models import Reading
from stream.windowing import TumblingWindows

T0 = 1_790_000_000 - (1_790_000_000 % 60)  # aligned to a minute


def r(t, device="d1", temp=20.0, eid=None):
    return Reading(eid or f"{device}-{t}", device, "s", T0 + t, {"temperature_c": temp})


def test_window_fires_only_after_watermark_passes_end():
    w = TumblingWindows(60, allowed_lateness_seconds=30)
    for t in (1, 20, 59):
        assert w.add(r(t)) == (True, [])
    assert w.add(r(80))[1] == []            # watermark = 50 < 60
    ok, out = w.add(r(95))                  # watermark = 65 -> window [0, 60) closes
    assert ok and len(out) == 1
    assert out[0].count == 3 and out[0].window_start == T0


def test_out_of_order_within_lateness_is_included():
    w = TumblingWindows(60, 30)
    w.add(r(10, temp=10))
    w.add(r(70, temp=99))          # next window; watermark 40
    w.add(r(50, temp=30))          # out of order but window [0,60) still open
    _, out = w.add(r(91))          # watermark 61 -> fire
    assert out[0].count == 2 and out[0].mean == 20


def test_late_event_is_rejected_after_window_closed():
    w = TumblingWindows(60, 30)
    w.add(r(10))
    w.add(r(100))                  # closes [0,60)
    ok, out = w.add(r(30))
    assert not ok and out == []


def test_watermark_is_per_device():
    w = TumblingWindows(60, 30)
    w.add(r(10, device="slow"))
    w.add(r(500, device="fast"))   # must not close the slow device's window
    ok, _ = w.add(r(40, device="slow"))
    assert ok


def test_flush_emits_partial_windows_and_aggregates():
    w = TumblingWindows(60, 30)
    for t, v in [(1, 10.0), (2, 20.0), (3, 30.0)]:
        w.add(r(t, temp=v))
    (res,) = w.flush()
    assert (res.mean, res.min, res.max) == (20.0, 10.0, 30.0)
    assert abs(res.std - 10.0) < 1e-9
    assert w.open == {}


def test_dedup_ttl():
    d = Deduplicator(ttl_seconds=10)
    assert d.seen("a", now=0) is False
    assert d.seen("a", now=5) is True
    assert d.seen("a", now=20) is False   # expired, treated as new
    assert len(d) == 1
