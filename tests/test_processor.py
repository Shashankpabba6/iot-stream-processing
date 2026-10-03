"""Processor logic end to end with a fake sink (no Kafka/Postgres needed)."""
import json

from stream.processor import Processor

T0 = 1_790_000_000 - (1_790_000_000 % 60)


class FakeSink:
    def __init__(self):
        self.windows, self.alerts = [], []

    def write(self, w, a):
        self.windows += w
        self.alerts += a


def msg(i, t, device="d1", temp=40.0):
    from datetime import datetime, timezone
    return json.dumps({"event_id": f"e{i}", "device_id": device, "site": "s",
                       "ts": datetime.fromtimestamp(T0 + t, tz=timezone.utc).isoformat(),
                       "temperature_c": temp}).encode()


def test_counts_duplicates_invalid_and_late():
    sink = FakeSink()
    p = Processor(sink)
    p.handle(None, msg(1, 5), now=0)
    p.handle(None, msg(1, 5), now=1)          # duplicate
    p.handle(None, b"garbage", now=1)         # invalid
    p.handle(None, msg(2, 200), now=2)        # closes window 0
    p.handle(None, msg(3, 10), now=3)         # late
    p.drain()
    assert p.stats == {"consumed": 5, "duplicates": 1, "invalid": 1, "late": 1, "windows": 2, "alerts": 0}
    assert [w.count for w in sink.windows] == [1, 1]


def test_safe_offsets_hold_back_for_open_windows():
    p = Processor(FakeSink())
    p.handle(None, msg(1, 5, device="a"), now=0, partition=0, offset=100)
    p.handle(None, msg(2, 6, device="b"), now=0, partition=0, offset=101)
    p.handle(None, msg(3, 300, device="a"), now=0, partition=0, offset=102)   # closes a's first window
    # b's window (first offset 101) is still open, so we can't commit past it
    assert p.safe_offsets() == {0: 101}
    p.drain()
    assert p.safe_offsets() == {0: 103}
