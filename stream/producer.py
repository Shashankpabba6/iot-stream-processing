"""Simulated fleet of factory sensors publishing to Kafka.

Event time runs `SIM_SPEED` times faster than wall-clock time so a few minutes of demo covers
hours of telemetry. On top of normal readings it injects the things a real fleet does:
out-of-order delivery, genuinely late events, producer retries (duplicates), corrupt payloads,
temperature spikes on an overheating machine, and a sensor that gets stuck.
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from . import config as C

log = logging.getLogger("producer")

N_DEVICES = int(os.getenv("N_DEVICES", "40"))
SIM_SPEED = float(os.getenv("SIM_SPEED", "30"))          # simulated seconds per real second
READ_INTERVAL = float(os.getenv("READ_INTERVAL", "5"))    # simulated seconds between readings per device
DURATION_SIM_MIN = float(os.getenv("DURATION_SIM_MIN", "180"))
SEED = int(os.getenv("SEED", "7"))

SITES = ["pune-plant-1", "chennai-plant-2", "hosur-plant-3"]


class Device:
    def __init__(self, i: int, rng: random.Random):
        self.id = f"dev-{i:03d}"
        self.site = SITES[i % len(SITES)]
        self.base_temp = rng.uniform(38, 55)
        self.base_hum = rng.uniform(30, 55)
        self.base_vib = rng.uniform(0.2, 0.9)
        self.phase = rng.uniform(0, 2 * math.pi)
        self.rng = rng

    def reading(self, t: float, overheating: bool, stuck_value: float | None) -> dict:
        r = self.rng
        cycle = math.sin(t / 900 + self.phase)  # ~1.5h duty cycle
        temp = self.base_temp + 3 * cycle + r.gauss(0, 0.6)
        if overheating:
            temp += 18 + r.gauss(0, 1.5)
        d = {
            "event_id": str(uuid.UUID(int=r.getrandbits(128))),
            "device_id": self.id,
            "site": self.site,
            "ts": datetime.fromtimestamp(t, tz=timezone.utc).isoformat(),
            "temperature_c": round(stuck_value if stuck_value is not None else temp, 2),
            "humidity_pct": round(min(100, max(0, self.base_hum + 4 * cycle + r.gauss(0, 1.2))), 2),
            "vibration_g": round(max(0, self.base_vib * (2.8 if overheating else 1) + r.gauss(0, 0.05)), 3),
        }
        if r.random() < 0.02:
            d.pop("humidity_pct")  # channel dropouts are normal
        return d


def run():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    rng = random.Random(SEED)
    p = Producer({"bootstrap.servers": C.BROKERS, "linger.ms": 20, "acks": "all"})
    devices = [Device(i, rng) for i in range(N_DEVICES)]
    overheat = {devices[3].id: (60, 75), devices[17].id: (120, 128)}   # sim-minute ranges
    stuck = {devices[8].id: (90, 115)}

    t0 = time.time()
    sim_start = t0
    delayed: list[tuple[float, dict]] = []   # (release at sim time, payload) for out-of-order delivery
    sent = dict(ok=0, dup=0, corrupt=0, late=0, reordered=0)
    sim_t = sim_start
    stuck_val: dict[str, float] = {}

    def send(d: dict):
        p.produce(C.TOPIC_RAW, key=d["device_id"].encode(), value=json.dumps(d).encode())

    while (sim_t - sim_start) / 60 < DURATION_SIM_MIN:
        sim_min = (sim_t - sim_start) / 60
        for dev in devices:
            oh = dev.id in overheat and overheat[dev.id][0] <= sim_min < overheat[dev.id][1]
            sv = None
            if dev.id in stuck and stuck[dev.id][0] <= sim_min < stuck[dev.id][1]:
                sv = stuck_val.setdefault(dev.id, round(dev.base_temp, 2))
            d = dev.reading(sim_t + rng.uniform(0, READ_INTERVAL), oh, sv)

            x = rng.random()
            if x < 0.03:                       # arrives a little out of order (within allowed lateness)
                delayed.append((sim_t + rng.uniform(5, 25), d))
                sent["reordered"] += 1
                continue
            if x < 0.035:                      # really late: arrives after its window has closed
                delayed.append((sim_t + rng.uniform(150, 300), d))
                sent["late"] += 1
                continue
            send(d)
            sent["ok"] += 1
            if rng.random() < 0.01:            # producer retry -> duplicate
                send(d)
                sent["dup"] += 1
            if rng.random() < 0.002:           # corrupt / impossible payloads
                bad = rng.choice([b"{not json", json.dumps({**d, "temperature_c": 999}).encode(),
                                  json.dumps({"device_id": dev.id}).encode()])
                p.produce(C.TOPIC_RAW, key=dev.id.encode(), value=bad)
                sent["corrupt"] += 1

        due = [x for x in delayed if x[0] <= sim_t]
        delayed = [x for x in delayed if x[0] > sim_t]
        for _, d in due:
            send(d)
        p.poll(0)

        sim_t += READ_INTERVAL
        # pace against wall clock
        target = t0 + (sim_t - sim_start) / SIM_SPEED
        time.sleep(max(0.0, target - time.time()))
        if int(sim_min) % 15 == 0 and (sim_t - sim_start) % 60 < READ_INTERVAL:
            log.info("sim t=%3.0f min  %s", sim_min, sent)

    for _, d in delayed:
        send(d)
    p.flush(10)
    log.info("done: %s", sent)


if __name__ == "__main__":
    run()
