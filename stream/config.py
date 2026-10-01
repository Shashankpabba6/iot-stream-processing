import os

BROKERS = os.getenv("KAFKA_BROKERS", "localhost:19092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "telemetry.raw")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", "telemetry.alerts")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "telemetry.dlq")        # unparseable / invalid payloads
TOPIC_LATE = os.getenv("TOPIC_LATE", "telemetry.late")     # valid but behind the watermark
PG_DSN = os.getenv("PG_DSN", "postgresql://iot:iot@localhost:5432/iot")

WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
ALLOWED_LATENESS_SECONDS = int(os.getenv("ALLOWED_LATENESS_SECONDS", "30"))
DEDUP_TTL_SECONDS = int(os.getenv("DEDUP_TTL_SECONDS", "600"))
COMMIT_EVERY_MESSAGES = int(os.getenv("COMMIT_EVERY_MESSAGES", "500"))

METRICS = ("temperature_c", "humidity_pct", "vibration_g")
VALID_RANGES = {"temperature_c": (-40.0, 125.0), "humidity_pct": (0.0, 100.0), "vibration_g": (0.0, 16.0)}
