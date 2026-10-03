"""Postgres sink. Upserts are keyed on the window, so replaying a batch after a crash
(at-least-once delivery) rewrites the same rows instead of double counting."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import psycopg

from .anomaly import Alert
from .windowing import WindowResult

SCHEMA = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"

UPSERT_WINDOW = """
INSERT INTO window_metrics (device_id, site, window_start, window_end, metric, events, n, mean, std, min, max)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (device_id, metric, window_start) DO UPDATE SET
    events = EXCLUDED.events, n = EXCLUDED.n, mean = EXCLUDED.mean, std = EXCLUDED.std,
    min = EXCLUDED.min, max = EXCLUDED.max, updated_at = now()
WHERE window_metrics.n <= EXCLUDED.n   -- a partial replay must never shrink a finished window
"""

INSERT_ALERT = """
INSERT INTO alerts (device_id, site, metric, window_start, kind, value, expected, score)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING
"""


def ts(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def window_row(w: WindowResult) -> tuple:
    return (w.device_id, w.site, ts(w.window_start), ts(w.window_end), w.metric, w.events, w.count,
            w.mean, w.std, w.min, w.max)


def alert_row(a: Alert) -> tuple:
    return (a.device_id, a.site, a.metric, ts(a.window_start), a.kind, a.value, a.expected, a.score)


class PostgresSink:
    def __init__(self, dsn: str):
        self.conn = psycopg.connect(dsn, autocommit=False)
        with self.conn.cursor() as cur:
            cur.execute(SCHEMA.read_text())
        self.conn.commit()

    def write(self, windows: list[WindowResult], alerts: list[Alert]) -> None:
        if not windows and not alerts:
            return
        with self.conn.cursor() as cur:
            if windows:
                cur.executemany(UPSERT_WINDOW, [window_row(w) for w in windows])
            if alerts:
                cur.executemany(INSERT_ALERT, [alert_row(a) for a in alerts])
        self.conn.commit()

    def record_stats(self, s: dict) -> None:
        with self.conn.cursor() as cur:
            cur.execute("INSERT INTO processor_stats (consumed, duplicates, invalid, late, windows, alerts) "
                        "VALUES (%(consumed)s, %(duplicates)s, %(invalid)s, %(late)s, %(windows)s, %(alerts)s)", s)
        self.conn.commit()

    def close(self):
        self.conn.close()
