"""Stage 3 - windowed aggregation over the cleaned stream.

In the intended deployment this is Spark Structured Streaming: read the
parking.processed topic from Kafka, window by 15 minutes per section, write the
aggregates to the warehouse. infra/spark/streaming_job.py holds that job. This
file computes the same aggregates in pandas so the pipeline runs end to end on
one machine without a cluster.

Aggregates per section per 15 minute window:
  occupied_space_minutes  sum of stay minutes inside the window
  capacity_space_minutes  spaces in the section x 15
  occupancy_rate          occupied / capacity
  sessions_started        cars that parked in the window
  sessions_ended          cars that left in the window
The hourly table rolls the same numbers up to one row per hour and section.
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.paths import OUTPUT_DIR, PROCESSED_DIR, REFERENCE_DIR, ensure_dirs, rel

WINDOW_MIN = 15


def load_sessions() -> pd.DataFrame:
    df = pd.read_csv(PROCESSED_DIR / "sessions.csv")
    df = df[df["is_open"] == 0].copy()
    df["start"] = pd.to_datetime(df["start_ts"], utc=True)
    df["end"] = pd.to_datetime(df["end_ts"], utc=True)
    return df


def section_capacity() -> dict[str, int]:
    with (REFERENCE_DIR / "spaces.csv").open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    capacity: dict[str, int] = {}
    for row in rows:
        capacity[row["section"]] = capacity.get(row["section"], 0) + 1
    return capacity


def build_windows(sessions: pd.DataFrame, capacity: dict[str, int]) -> pd.DataFrame:
    records = []
    step = pd.Timedelta(minutes=WINDOW_MIN)
    for row in sessions.itertuples(index=False):
        window_start = row.start.floor(f"{WINDOW_MIN}min")
        last_window = row.end.floor(f"{WINDOW_MIN}min")   # inclusive, so an exit on a boundary counts
        while window_start <= last_window:
            window_end = window_start + step
            overlap = (min(window_end, row.end) - max(window_start, row.start)).total_seconds() / 60
            # a stay that ends exactly on a boundary has zero overlap with its last
            # window but still counts as an exit there, so the row is always kept
            records.append({
                "window_start": window_start,
                "section": row.section,
                "occupied_space_minutes": max(overlap, 0.0),
                "started": 1 if window_start <= row.start < window_end else 0,
                "ended": 1 if window_start <= row.end < window_end else 0,
            })
            window_start = window_end

    df = pd.DataFrame(records)
    grouped = (df.groupby(["window_start", "section"])
                 .agg(occupied_space_minutes=("occupied_space_minutes", "sum"),
                      sessions_started=("started", "sum"),
                      sessions_ended=("ended", "sum"))
                 .reset_index())
    grouped["capacity_space_minutes"] = grouped["section"].map(
        lambda s: capacity[s] * WINDOW_MIN)
    grouped["spaces"] = grouped["section"].map(capacity)
    grouped["occupancy_rate"] = (grouped["occupied_space_minutes"]
                                 / grouped["capacity_space_minutes"]).round(4)
    grouped["occupied_spaces_avg"] = (grouped["occupied_space_minutes"] / WINDOW_MIN).round(2)
    grouped = grouped.sort_values(["window_start", "section"]).reset_index(drop=True)
    return grouped


def build_hourly(windows: pd.DataFrame, sessions: pd.DataFrame) -> pd.DataFrame:
    windows = windows.copy()
    windows["hour_start"] = windows["window_start"].dt.floor("1h")
    hourly = (windows.groupby(["hour_start", "section"])
                     .agg(occupied_space_minutes=("occupied_space_minutes", "sum"),
                          capacity_space_minutes=("capacity_space_minutes", "sum"),
                          sessions_started=("sessions_started", "sum"),
                          sessions_ended=("sessions_ended", "sum"),
                          occupancy_rate=("occupancy_rate", "mean"))
                     .reset_index())
    hourly["occupancy_rate"] = (hourly["occupied_space_minutes"]
                                / hourly["capacity_space_minutes"]).round(4)
    hourly["occupancy_rate"] = hourly["occupancy_rate"].round(4)

    dwell = (sessions.assign(hour_start=sessions["end"].dt.floor("1h"))
                     .groupby(["hour_start", "section"])["duration_min"].mean()
                     .round(1).rename("avg_dwell_min").reset_index())
    hourly = hourly.merge(dwell, on=["hour_start", "section"], how="left")
    hourly["avg_dwell_min"] = hourly["avg_dwell_min"].fillna(0.0)
    return hourly.sort_values(["hour_start", "section"]).reset_index(drop=True)


def main() -> dict:
    ensure_dirs()
    sessions = load_sessions()
    capacity = section_capacity()
    windows = build_windows(sessions, capacity)
    hourly = build_hourly(windows, sessions)

    windows_csv = OUTPUT_DIR / "windows_15m.csv"
    hourly_csv = OUTPUT_DIR / "hourly.csv"
    windows.to_csv(windows_csv, index=False)
    hourly.to_csv(hourly_csv, index=False)

    stats = {
        "window_minutes": WINDOW_MIN,
        "windows": int(windows.shape[0]),
        "hours": int(hourly.shape[0]),
        "capacity": capacity,
        "total_spaces": sum(capacity.values()),
        "mean_occupancy_rate": round(float(windows["occupancy_rate"].mean()), 4),
        "peak_occupancy_rate": round(float(windows["occupancy_rate"].max()), 4),
        "peak_window": str(windows.loc[windows["occupancy_rate"].idxmax(), "window_start"]),
        "peak_window_section": str(windows.loc[windows["occupancy_rate"].idxmax(), "section"]),
    }
    (OUTPUT_DIR / "window_stats.json").write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")

    print(f"[03] {stats['windows']} section-windows of {WINDOW_MIN} min, {stats['hours']} section-hours")
    print(f"[03] mean occupancy {stats['mean_occupancy_rate']:.1%}, peak {stats['peak_occupancy_rate']:.1%} "
          f"({stats['peak_window_section']} at {stats['peak_window']})")
    print(f"[03] wrote {rel(windows_csv)} and {rel(hourly_csv)}")
    return stats


if __name__ == "__main__":
    main()
