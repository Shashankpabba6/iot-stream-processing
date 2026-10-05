# IoT Stream Processing

Real-time processing of factory sensor telemetry with **Kafka (Redpanda)** and **Postgres**:
event-time windowing with watermarks, late-data handling, de-duplication, dead-letter queues,
streaming anomaly detection, and effectively-once results via idempotent sinks and careful offset commits.

```mermaid
flowchart LR
    P[producer<br/>40 simulated sensors] -->|telemetry.raw<br/>6 partitions, keyed by device| K[(Redpanda)]
    K --> C[processor]
    C -->|invalid payloads| DLQ[telemetry.dlq]
    C -->|behind watermark| L[telemetry.late]
    C -->|spikes / stuck sensors| A[telemetry.alerts]
    C -->|1-min window aggregates + alerts<br/>idempotent upserts| PG[(Postgres)]
```

## What the processor does

| concern | approach |
|---|---|
| **Event time, not arrival time** | 1-minute tumbling windows on the device's timestamp |
| **Out-of-order data** | per-device watermark = max event time − 30 s allowed lateness. A window closes only when the watermark passes its end |
| **Late data** | events for an already-closed window go to `telemetry.late` instead of silently rewriting published numbers |
| **Why per-device watermarks** | devices have independent clocks and network paths. A global watermark lets one fast device mark everyone else's data as late |
| **Duplicates** (producer retries) | bounded TTL de-dup on `event_id` |
| **Bad payloads** | non-JSON, missing fields, non-numeric or physically impossible values (e.g. 999 °C) go to `telemetry.dlq` with the reason attached |
| **Anomalies** | EWMA mean/variance of *window means* per device and metric. A **spike** is z > 4 against the pre-incident baseline, with a per-metric physical noise floor. A **stuck sensor** is 5 consecutive windows where every reading is identical (`min == max`), which threshold rules can't catch. Details below |
| **Delivery semantics** | manual offset commits **after** the Postgres transaction. Per partition, the committed offset never passes the oldest event still in an open window, so a crash replays it and rebuilds the window. Upserts refuse to overwrite a window with a smaller event count, so a partial replay can't clobber a finished result. The net effect is effectively-once output without Kafka transactions |
| **Shutdown** | SIGTERM drains open windows, flushes, then commits |

## The simulated fleet

`stream/producer.py` runs 40 devices across 3 plants. Event time runs 30× faster than wall-clock time, so
6 minutes of demo covers 3 hours of telemetry. It injects:

- 3% out-of-order delivery (within allowed lateness) and 0.5% truly late events (2.5–5 min)
- 1% duplicates (producer retries) and 0.2% corrupt payloads
- `dev-003` and `dev-017` overheating for a stretch (+18 °C, higher vibration)
- `dev-008` with a temperature sensor stuck at a plausible value for 25 minutes

## What the live run taught the anomaly detector

The first detector passed its unit tests, then misbehaved against the real simulated fleet on Kafka:

| symptom on the live run | cause | fix |
|---|---|---|
| stuck sensor (dev-008) never flagged | `std == 0.0` never matched: the sum-of-squares variance leaves ~1e-12 of float noise | stuck = window `min == max` (exact) |
| two healthy machines "spiking" for 70+ windows | window means are so smooth the EW variance shrank to ~0, a slow baseline (α 0.1) lagged the machines' duty cycle, and flagged windows never updated the baseline, so the alarm locked in | per-metric noise floor (0.5 °C / 1 %RH / 0.05 g), α 0.3, baseline keeps creeping (α 0.05) during an anomaly |
| burst of spikes on shutdown | partial windows with 1–2 readings flushed on stop | ignore windows with < 5 readings |
| alarms continuing *after* an overheat ended | the recovery window straddles the change, so the baseline re-anchored to a half-hot value | remember the pre-incident baseline and peak; recovery = back more than halfway, then re-anchor silently for 2 windows |

A replay harness feeds the producer's exact fleet through the windows and detector offline. Before the
fixes it raised 65 alerts, most of them false. After, it raises **47 alerts, all of them true**: dev-003 overheat
(15 windows), dev-017 overheat (8), and the stuck dev-008 (once, 4 minutes in). Each fix has a regression test:
a slow duty cycle, a partial window, a permanent level shift, and recovery after an incident.

## Run it

```bash
make demo     # starts redpanda + postgres + processor, runs the producer, prints a report
make peek     # last alerts straight off the alerts topic
make test     # unit tests in docker
make down
```

## Tests

The core logic is plain Python, so it's tested without a broker:

- `test_windowing.py`: a window fires only once the watermark passes its end, out-of-order events within
  lateness are included, late events are rejected, watermarks are per device, flush works, de-dup TTL
- `test_anomaly.py`: no false alarms on 300 windows of noise; a 10-window spike is caught and doesn't poison the
  baseline; a stuck sensor at a *normal* value fires exactly once
- `test_models.py`: validation and DLQ reasons
- `test_processor.py`: counters for duplicates / invalid / late, and the safe-offset logic (offsets held back
  while a window on the same partition is still open)

## Layout

```
stream/
  config.py      env-driven settings
  models.py      parse + validate
  dedup.py       TTL de-duplication
  windowing.py   tumbling windows + watermarks
  anomaly.py     EWMA spike + stuck-sensor detection
  sink.py        idempotent Postgres upserts
  processor.py   consumer loop, side outputs, offset management
  producer.py    fleet simulator
  report.py      summary queries
sql/schema.sql
```
