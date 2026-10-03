"""Print what the pipeline produced."""
import psycopg

from . import config as C

QUERIES = {
    "Processor counters (latest)": """
        SELECT consumed, duplicates, invalid, late, windows, alerts FROM processor_stats
        ORDER BY recorded_at DESC LIMIT 1""",
    "Alerts": """
        SELECT kind, device_id, site, metric, to_char(min(window_start), 'HH24:MI') AS first,
               to_char(max(window_start), 'HH24:MI') AS last, count(*) AS windows,
               round(max(score)::numeric, 1) AS max_score
        FROM alerts GROUP BY 1, 2, 3, 4 ORDER BY first""",
    "Site health (per-window temperature)": """
        SELECT site, count(DISTINCT device_id) AS devices, count(*) AS windows,
               round(avg(mean)::numeric, 2) AS avg_temp, round(max(max)::numeric, 2) AS peak_temp,
               round(avg(events)::numeric, 1) AS events_per_window
        FROM window_metrics WHERE metric = 'temperature_c' GROUP BY 1 ORDER BY 1""",
    "Hottest windows": """
        SELECT device_id, to_char(window_start, 'HH24:MI') AS window, round(mean::numeric, 2) AS mean_temp,
               round(max::numeric, 2) AS max_temp
        FROM window_metrics WHERE metric = 'temperature_c' ORDER BY mean DESC LIMIT 5""",
}


def main():
    with psycopg.connect(C.PG_DSN) as conn:
        for title, q in QUERIES.items():
            cur = conn.execute(q)
            cols = [c.name for c in cur.description]
            rows = cur.fetchall()
            widths = [max(len(str(c)), *(len(str(r[i])) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
            print(f"\n## {title}")
            print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
            for r in rows:
                print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))


if __name__ == "__main__":
    main()
