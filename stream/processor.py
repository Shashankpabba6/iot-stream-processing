"""Consumer: raw telemetry -> validated, de-duplicated, windowed aggregates + alerts.

Delivery semantics: offsets are committed manually, *after* the sink transaction commits.
A crash between the two replays some messages; the sink is idempotent (upserts keyed on the
window) so the end state is the same - effectively-once without Kafka transactions.

Open windows live in memory, so committing "everything consumed so far" would lose them on a
crash. Instead, per partition, we commit the offset of the oldest event that still sits in an
open window (or last offset + 1 if nothing is open). On restart those events are replayed
and the windows rebuilt. A replay can also re-touch windows that were already written but only
see part of their events; the sink refuses to overwrite a window with a smaller event count,
so that can't clobber a complete result.
"""
from __future__ import annotations

import json
import logging
import signal
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from . import config as C
from .anomaly import EwmaDetector
from .dedup import Deduplicator
from .models import InvalidEvent, parse
from .sink import PostgresSink
from .windowing import TumblingWindows

log = logging.getLogger("processor")


class Processor:
    def __init__(self, sink, producer=None):
        self.sink = sink
        self.producer = producer
        self.windows = TumblingWindows(C.WINDOW_SECONDS, C.ALLOWED_LATENESS_SECONDS)
        self.dedup = Deduplicator(C.DEDUP_TTL_SECONDS)
        self.detector = EwmaDetector()
        self.stats = dict(consumed=0, duplicates=0, invalid=0, late=0, windows=0, alerts=0)
        self._pending_windows, self._pending_alerts = [], []
        self.first_offset: dict[tuple[str, float], tuple[int, int]] = {}  # open window -> (partition, offset)
        self.last_offset: dict[int, int] = {}

    def handle(self, key: bytes | None, value: bytes, now: float | None = None,
               partition: int = 0, offset: int | None = None) -> None:
        now = time.time() if now is None else now
        self.stats["consumed"] += 1
        if offset is not None:
            self.last_offset[partition] = offset
        try:
            r = parse(value)
        except InvalidEvent as e:
            self.stats["invalid"] += 1
            self._side_output(C.TOPIC_DLQ, key, {"error": str(e), "payload": value.decode("utf-8", "replace")})
            return
        if self.dedup.seen(r.event_id, now):
            self.stats["duplicates"] += 1
            return
        accepted, emitted = self.windows.add(r)
        if not accepted:
            self.stats["late"] += 1
            self._side_output(C.TOPIC_LATE, key, json.loads(value))
            return
        wkey = (r.device_id, self.windows.window_start(r.event_time))
        if offset is not None and wkey in self.windows.open and wkey not in self.first_offset:
            self.first_offset[wkey] = (partition, offset)
        self._collect(emitted)

    def safe_offsets(self) -> dict[int, int]:
        """Next offset to commit per partition without losing any event of an open window."""
        safe = {p: o + 1 for p, o in self.last_offset.items()}
        for p, o in self.first_offset.values():
            safe[p] = min(safe.get(p, o), o)
        return safe

    def _collect(self, emitted):
        for w in emitted:
            self.first_offset.pop((w.device_id, w.window_start), None)
            self.stats["windows"] += 1
            self._pending_windows.append(w)
            for a in self.detector.update(w):
                self.stats["alerts"] += 1
                self._pending_alerts.append(a)
                self._side_output(C.TOPIC_ALERTS, a.device_id.encode(), a.__dict__)

    def flush_sink(self) -> None:
        self.sink.write(self._pending_windows, self._pending_alerts)
        self._pending_windows, self._pending_alerts = [], []

    def drain(self) -> None:
        self._collect(self.windows.flush())
        self.flush_sink()

    def _side_output(self, topic, key, payload):
        if self.producer is not None:
            self.producer.produce(topic, key=key, value=json.dumps(payload, default=str).encode())
            self.producer.poll(0)


def commit(consumer, proc: Processor) -> None:
    offsets = [TopicPartition(C.TOPIC_RAW, p, o) for p, o in proc.safe_offsets().items()]
    if offsets:
        consumer.commit(offsets=offsets, asynchronous=False)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    consumer = Consumer({
        "bootstrap.servers": C.BROKERS,
        "group.id": "telemetry-processor",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": C.BROKERS, "enable.idempotence": True})
    sink = PostgresSink(C.PG_DSN)
    proc = Processor(sink, producer)
    consumer.subscribe([C.TOPIC_RAW])

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    since_commit, last_stats = 0, time.time()
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                pass
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("kafka error: %s", msg.error())
            else:
                proc.handle(msg.key(), msg.value(), partition=msg.partition(), offset=msg.offset())
                since_commit += 1
            if since_commit >= C.COMMIT_EVERY_MESSAGES or (since_commit and msg is None):
                proc.flush_sink()                       # 1) make results durable
                commit(consumer, proc)                  # 2) then move the offset (only as far as is safe)
                since_commit = 0
            if time.time() - last_stats > 30:
                sink.record_stats(proc.stats)
                log.info("stats %s open_windows=%d", proc.stats, len(proc.windows.open))
                last_stats = time.time()
    finally:
        proc.drain()                            # flushes every open window, so everything is safe now
        commit(consumer, proc)
        sink.record_stats(proc.stats)
        producer.flush(5)
        consumer.close()
        sink.close()
        log.info("shut down cleanly: %s", proc.stats)


if __name__ == "__main__":
    main()
