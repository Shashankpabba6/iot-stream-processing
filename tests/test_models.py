import json

import pytest

from stream.models import InvalidEvent, parse


def ev(**kw):
    d = {"event_id": "e1", "device_id": "d1", "site": "s", "ts": "2026-10-03T10:00:05+00:00", "temperature_c": 41.5}
    d.update(kw)
    return json.dumps(d).encode()


def test_parses_valid_event():
    r = parse(ev(humidity_pct=40))
    assert r.device_id == "d1" and r.values == {"temperature_c": 41.5, "humidity_pct": 40.0}


@pytest.mark.parametrize("payload,err", [
    (b"{oops", "not json"),
    (b"[1,2]", "not an object"),
    (ev(event_id=None), "missing event_id"),
    (ev(ts="yesterday"), "bad timestamp"),
    (ev(temperature_c=999), "outside physical range"),
    (ev(temperature_c="hot"), "not numeric"),
    (ev(temperature_c=True), "not numeric"),
    (json.dumps({"event_id": "e", "device_id": "d", "ts": "2026-10-03T10:00:00Z"}).encode(), "no metric"),
])
def test_rejects_bad_events(payload, err):
    with pytest.raises(InvalidEvent, match=err):
        parse(payload)


def test_naive_timestamp_is_utc():
    assert parse(ev(ts="2026-10-03T10:00:00")).event_time == parse(ev(ts="2026-10-03T10:00:00Z")).event_time
