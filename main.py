"""Run the whole parking pipeline, stage by stage, from the repository root.

    python main.py

Stages, in order:
  01_simulate_sensors    generate the event feed (simulated) and publish two topics
  02_stream_etl          validate, quarantine bad messages, build parking sessions
  03_streaming_windows   15 minute and hourly aggregates per section
  04_parking_insights    peak hours, section usage, stay lengths, entry and exit counts
  05_anomaly_detection   stale occupancy, overstays, capacity breaches, gate mismatches
  06_dashboard           SQLite warehouse, charts and the static dashboard

Everything is written under data/ and output/. The run is deterministic: the
same seed gives the same numbers.
"""
from __future__ import annotations

import importlib
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STAGES = [
    ("01_simulate_sensors", "simulate"),
    ("02_stream_etl", "etl"),
    ("03_streaming_windows", "windows"),
    ("04_parking_insights", "insights"),
    ("05_anomaly_detection", "anomalies"),
    ("06_dashboard", "warehouse"),
    ("06_dashboard", "dashboard"),
]


def main() -> int:
    for folder in {s[0] for s in STAGES}:
        sys.path.insert(0, str(ROOT / folder))
    sys.path.insert(0, str(ROOT))

    started = time.time()
    results = {}
    for folder, module_name in STAGES:
        module = importlib.import_module(f"{folder}.{module_name}")
        results[module_name] = module.main()

    summary = results["dashboard"]
    elapsed = time.time() - started
    print()
    print("=" * 66)
    print(f"pipeline finished in {elapsed:.1f} s")
    print(f"  spaces: {summary['total_spaces']} in sections "
          + ", ".join(f"{k}={v}" for k, v in summary["spaces_by_section"].items()))
    print(f"  sessions: {summary['sessions']:,} ({summary['open_sessions']} still open at the end)")
    print(f"  events: {summary['events_accepted']:,} accepted, {summary['events_rejected']} quarantined")
    print(f"  occupancy: mean {summary['mean_occupancy_rate']:.1%}, peak {summary['peak_occupancy_rate']:.1%}")
    print("  busiest hours: " + ", ".join(f"{h['hour']:02d}:00" for h in summary["peak_hours"]))
    print(f"  least used section: {summary['least_used_section']}")
    print(f"  anomalies: " + ", ".join(f"{k}={v}" for k, v in summary["anomalies"].items()))
    print("  dashboard: output/dashboard.html")
    print("=" * 66)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
