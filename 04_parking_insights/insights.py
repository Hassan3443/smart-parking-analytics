"""Stage 4 - the four questions the project brief asks about the car park.

The brief asks for: how many spaces are free or occupied, the times of day with
the highest demand, the sections drivers rarely use, and how long cars stay in
each area, plus how many cars enter and leave each hour. This stage answers all
of them from the windowed aggregates, over the whole 7 day trace.

Outputs output/insights.json (every number the README and the dashboard quote)
and prints a short summary.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.paths import OUTPUT_DIR, PROCESSED_DIR, ensure_dirs, rel


def main() -> dict:
    ensure_dirs()
    windows = pd.read_csv(OUTPUT_DIR / "windows_15m.csv", parse_dates=["window_start"])
    hourly = pd.read_csv(OUTPUT_DIR / "hourly.csv", parse_dates=["hour_start"])
    sessions = pd.read_csv(PROCESSED_DIR / "sessions.csv")
    sessions = sessions[sessions["is_open"] == 0]

    spaces = windows.groupby("section")["spaces"].max().to_dict()
    total_spaces = int(sum(spaces.values()))

    # occupancy by hour of day, across the whole week
    hourly["hour_of_day"] = hourly["hour_start"].dt.hour
    by_hour = (hourly.groupby("hour_of_day")
                     .agg(occupancy_rate=("occupancy_rate", "mean"),
                          sessions_started=("sessions_started", "sum"),
                          sessions_ended=("sessions_ended", "sum"))
                     .reset_index())
    by_hour["occupancy_rate"] = by_hour["occupancy_rate"].round(4)
    peak_hours = (by_hour.sort_values("occupancy_rate", ascending=False)
                        .head(3)[["hour_of_day", "occupancy_rate"]]
                        .to_dict("records"))
    quiet_hours = (by_hour.sort_values("occupancy_rate")
                         .head(3)[["hour_of_day", "occupancy_rate"]]
                         .to_dict("records"))

    # how busy each section is over the week
    section_usage = (windows.groupby("section")
                            .agg(occupied_space_minutes=("occupied_space_minutes", "sum"),
                                 capacity_space_minutes=("capacity_space_minutes", "sum"),
                                 occupancy_rate=("occupancy_rate", "mean"),
                                 peak_occupancy=("occupancy_rate", "max"))
                            .reset_index())
    section_usage["utilization"] = (section_usage["occupied_space_minutes"]
                                    / section_usage["capacity_space_minutes"]).round(4)
    section_usage["occupancy_rate"] = section_usage["occupancy_rate"].round(4)
    section_usage["peak_occupancy"] = section_usage["peak_occupancy"].round(4)
    section_usage["spaces"] = section_usage["section"].map(spaces)
    section_usage = section_usage.sort_values("utilization", ascending=False)

    # how long cars stay, per section
    dwell = (sessions.groupby("section")["duration_min"]
                     .agg(median="median", mean="mean",
                          p90=lambda s: s.quantile(0.90), max="max")
                     .round(1).reset_index())

    # typical occupancy and free spaces
    occupancy_mean = round(float(windows["occupancy_rate"].mean()), 4)
    occupancy_max = round(float(windows["occupancy_rate"].max()), 4)
    busiest = windows.loc[windows["occupancy_rate"].idxmax()]
    typical_occupied = round(occupancy_mean * total_spaces, 1)
    typical_free = round(total_spaces - typical_occupied, 1)

    entries_total = int(hourly["sessions_started"].sum())
    exits_total = int(hourly["sessions_ended"].sum())
    busiest_hour_volume = by_hour.sort_values("sessions_started", ascending=False).head(1).to_dict("records")[0]

    insights = {
        "data_is_simulated": True,
        "trace_days": 7,
        "total_spaces": total_spaces,
        "spaces_by_section": spaces,
        "occupancy": {
            "mean_rate": occupancy_mean,
            "max_rate": occupancy_max,
            "max_rate_section": str(busiest["section"]),
            "max_rate_window": str(busiest["window_start"]),
            "typical_occupied_spaces": typical_occupied,
            "typical_free_spaces": typical_free,
        },
        "peak_hours": [{"hour": int(r["hour_of_day"]), "occupancy_rate": float(r["occupancy_rate"])}
                       for r in peak_hours],
        "quiet_hours": [{"hour": int(r["hour_of_day"]), "occupancy_rate": float(r["occupancy_rate"])}
                        for r in quiet_hours],
        "sections": section_usage.to_dict("records"),
        "least_used_section": str(section_usage.iloc[-1]["section"]),
        "most_used_section": str(section_usage.iloc[0]["section"]),
        "dwell_minutes": dwell.to_dict("records"),
        "traffic": {
            "entries_total": entries_total,
            "exits_total": exits_total,
            "busiest_hour_of_day": int(busiest_hour_volume["hour_of_day"]),
            "busiest_hour_entries": int(busiest_hour_volume["sessions_started"]),
        },
        "by_hour": by_hour.to_dict("records"),
    }
    (OUTPUT_DIR / "insights.json").write_text(json.dumps(insights, indent=2) + "\n", encoding="utf-8")

    print(f"[04] typical occupancy {occupancy_mean:.1%} ({typical_occupied} of {total_spaces} spaces), "
          f"peak {occupancy_max:.1%} in section {busiest['section']}")
    print("[04] busiest hours: " + ", ".join(
        f"{h['hour']:02d}:00 ({h['occupancy_rate']:.1%})" for h in insights["peak_hours"]))
    print("[04] utilisation by section: " + ", ".join(
        f"{r['section']} {r['utilization']:.1%}" for r in insights["sections"]))
    print("[04] least used section: " + insights["least_used_section"])
    print("[04] median stay: " + ", ".join(
        f"{r['section']} {r['median']:.0f} min" for r in insights["dwell_minutes"]))
    print(f"[04] {entries_total} entries and {exits_total} exits over 7 days")
    print(f"[04] wrote {rel(OUTPUT_DIR / 'insights.json')}")
    return insights


if __name__ == "__main__":
    main()
