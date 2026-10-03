CREATE TABLE IF NOT EXISTS window_metrics (
    device_id     text        NOT NULL,
    site          text        NOT NULL,
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    metric        text        NOT NULL,
    events        int         NOT NULL,
    n             int         NOT NULL,
    mean          double precision,
    std           double precision,
    min           double precision,
    max           double precision,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, metric, window_start)
);

CREATE TABLE IF NOT EXISTS alerts (
    device_id     text        NOT NULL,
    site          text        NOT NULL,
    metric        text        NOT NULL,
    window_start  timestamptz NOT NULL,
    kind          text        NOT NULL,
    value         double precision,
    expected      double precision,
    score         double precision,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, metric, window_start, kind)
);

CREATE TABLE IF NOT EXISTS processor_stats (
    recorded_at   timestamptz NOT NULL DEFAULT now(),
    consumed      bigint,
    duplicates    bigint,
    invalid       bigint,
    late          bigint,
    windows       bigint,
    alerts        bigint
);

CREATE INDEX IF NOT EXISTS idx_window_metrics_time ON window_metrics (window_start);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts (window_start);
