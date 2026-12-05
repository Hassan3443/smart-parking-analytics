"""Stage 6a - load the results into the SQLite warehouse.

The brief asks for a database at the end of the pipeline (SQL or NoSQL). Every
stage writes CSV or JSON, and this stage loads those into output/warehouse.db so
the numbers can be queried with SQL. The dashboard reads from the same file.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.paths import (OUTPUT_DIR, PROCESSED_DIR, WAREHOUSE_DB,
                          ensure_dirs, rel)


def load_table(conn: sqlite3.Connection, name: str, df: pd.DataFrame) -> int:
    df.to_sql(name, conn, if_exists="replace", index=False)
    return int(df.shape[0])


def main() -> dict:
    ensure_dirs()
    sessions = pd.read_csv(PROCESSED_DIR / "sessions.csv")
    windows = pd.read_csv(OUTPUT_DIR / "windows_15m.csv")
    hourly = pd.read_csv(OUTPUT_DIR / "hourly.csv")
    anomalies = pd.read_csv(OUTPUT_DIR / "anomalies.csv")
    insights = json.loads((OUTPUT_DIR / "insights.json").read_text(encoding="utf-8"))
    etl_stats = json.loads((PROCESSED_DIR / "etl_stats.json").read_text(encoding="utf-8"))

    section_usage = pd.DataFrame(insights["sections"])
    peak_hours = pd.DataFrame(insights["peak_hours"]).rename(columns={"hour": "hour_of_day"})
    pipeline_stats = pd.DataFrame([
        {"key": "etl_accepted_events", "value": etl_stats["accepted"]},
        {"key": "etl_rejected_events", "value": etl_stats["rejected"]},
        {"key": "sessions", "value": etl_stats["sessions"]},
        {"key": "mean_occupancy_rate", "value": insights["occupancy"]["mean_rate"]},
        {"key": "peak_occupancy_rate", "value": insights["occupancy"]["max_rate"]},
        {"key": "least_used_section", "value": insights["least_used_section"]},
        {"key": "data_is_simulated", "value": 1},
    ])

    if WAREHOUSE_DB.exists():
        WAREHOUSE_DB.unlink()
    conn = sqlite3.connect(WAREHOUSE_DB)
    counts = {
        "sessions": load_table(conn, "sessions", sessions),
        "windows_15m": load_table(conn, "windows_15m", windows),
        "hourly": load_table(conn, "hourly", hourly),
        "section_usage": load_table(conn, "section_usage", section_usage),
        "peak_hours": load_table(conn, "peak_hours", peak_hours),
        "anomalies": load_table(conn, "anomalies", anomalies),
        "pipeline_stats": load_table(conn, "pipeline_stats", pipeline_stats),
    }
    conn.commit()

    # a couple of queries to show the warehouse answers questions in SQL
    busiest = conn.execute(
        "SELECT section, ROUND(utilization * 100, 1) AS utilisation_pct "
        "FROM section_usage ORDER BY utilization DESC"
    ).fetchall()
    longest = conn.execute(
        "SELECT section, ROUND(AVG(duration_min), 1) AS avg_minutes FROM sessions "
        "WHERE is_open = 0 GROUP BY section ORDER BY avg_minutes DESC"
    ).fetchall()
    conn.close()

    print(f"[06a] warehouse {rel(WAREHOUSE_DB)} with " + ", ".join(f"{k}={v}" for k, v in counts.items()))
    print("[06a] utilisation by section (SQL): " + ", ".join(f"{s} {p}%" for s, p in busiest))
    print("[06a] average stay by section (SQL): " + ", ".join(f"{s} {m} min" for s, m in longest))
    return {"tables": counts, "utilisation": busiest, "avg_stay": longest}


if __name__ == "__main__":
    main()
