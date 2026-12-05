"""Stage 5 - find the things that are wrong in the feed and in the car park.

Four checks, each one a rule with a threshold written down in the README:
  stale_occupancy  a space that reports itself occupied and then sends nothing
                   for longer than the 4 hour maximum stay, so either the sensor
                   is stuck or a car left without the sensor noticing
  overstay         a car parked longer than the 4 hour maximum stay
  capacity_breach  a 15 minute window where the measured occupancy is higher
                   than the section has spaces (only possible when a stuck
                   sensor keeps a space marked occupied)
  gate_mismatch    an hour where the gate reads and the sensor starts differ by
                   more than 20%, which points at a missed plate read or a
                   missed sensor event

Outputs output/anomalies.json (counts and examples) and output/anomalies.csv.
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.bus import get_bus
from common.paths import OUTPUT_DIR, PROCESSED_DIR, ensure_dirs, rel

MAX_STAY_MIN = 240
STUCK_HOURS = MAX_STAY_MIN / 60   # a space cannot honestly stay occupied longer than the max stay
MISMATCH_RATIO = 0.20
MISMATCH_MIN_GATES = 5
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse_ts(value: str) -> datetime | None:
    try:
        return datetime.strptime(value, TS_FORMAT).replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def stale_occupancy(windows: pd.DataFrame) -> list[dict]:
    """Spaces that go silent while they still report themselves occupied.

    A free space is silent all night and that is normal, so a plain gap is not a
    fault. The fault is a space that says "occupied" and then reports nothing for
    more than the maximum stay: the sensor either died or the car left without
    it noticing. The two cannot be told apart from the feed alone.
    """
    bus = get_bus()
    last_seen: dict[str, datetime] = {}
    last_state: dict[str, str] = {}
    gaps: list[dict] = []
    section_of: dict[str, str] = {}
    for event in bus.consume("parking.processed"):
        if event["event_type"] != "space_transition":
            continue
        ts = parse_ts(event["ts"])
        if ts is None:
            continue
        space_id = event["space_id"]
        section_of[space_id] = event["section"]
        previous = last_seen.get(space_id)
        if previous is not None and last_state.get(space_id) == "occupied":
            hours = (ts - previous).total_seconds() / 3600
            if hours > STUCK_HOURS:
                gaps.append({
                    "space_id": space_id,
                    "section": section_of[space_id],
                    "silent_from": previous.strftime(TS_FORMAT),
                    "silent_to": ts.strftime(TS_FORMAT),
                    "hours": round(hours, 1),
                })
        last_seen[space_id] = ts
        last_state[space_id] = event["state"]

    busy = windows.groupby("section")["occupancy_rate"].mean().to_dict()
    flagged = [g for g in gaps if busy.get(g["section"], 0) > 0.20]
    return sorted(flagged, key=lambda g: -g["hours"])


def overstays(sessions: pd.DataFrame) -> pd.DataFrame:
    closed = sessions[sessions["is_open"] == 0].copy()
    return closed[closed["duration_min"] > MAX_STAY_MIN].sort_values("duration_min", ascending=False)


def capacity_breaches(windows: pd.DataFrame) -> pd.DataFrame:
    breach = windows[windows["occupied_spaces_avg"] > windows["spaces"]].copy()
    return breach.sort_values("occupied_spaces_avg", ascending=False)


def gate_mismatch(hourly: pd.DataFrame) -> list[dict]:
    """Compare gate entries per hour with sensor-confirmed starts per hour."""
    bus = get_bus()
    gates: dict[tuple[str, str], int] = defaultdict(int)
    for event in bus.consume("parking.processed"):
        if event["event_type"] != "gate_entry":
            continue
        ts = parse_ts(event["ts"])
        if ts is None:
            continue
        gates[(ts.strftime("%Y-%m-%dT%H:00:00Z"), event["section"])] += 1

    rows = []
    for row in hourly.itertuples(index=False):
        key = (row.hour_start.strftime("%Y-%m-%dT%H:00:00Z"), row.section)
        gate_count = gates.get(key, 0)
        if gate_count < MISMATCH_MIN_GATES:
            continue
        diff = abs(gate_count - row.sessions_started) / gate_count
        if diff > MISMATCH_RATIO:
            rows.append({
                "hour_start": key[0],
                "section": row.section,
                "gate_entries": int(gate_count),
                "sensor_starts": int(row.sessions_started),
                "difference_pct": round(diff * 100, 1),
            })
    return sorted(rows, key=lambda r: -r["difference_pct"])


def main() -> dict:
    ensure_dirs()
    sessions = pd.read_csv(PROCESSED_DIR / "sessions.csv")
    windows = pd.read_csv(OUTPUT_DIR / "windows_15m.csv", parse_dates=["window_start"])
    hourly = pd.read_csv(OUTPUT_DIR / "hourly.csv", parse_dates=["hour_start"])

    stale = stale_occupancy(windows)
    long_stays = overstays(sessions)
    breaches = capacity_breaches(windows)
    mismatches = gate_mismatch(hourly)

    rows = []
    for g in stale:
        rows.append({"type": "stale_occupancy", "section": g["section"], "ref": g["space_id"],
                     "detail": f"silent {g['hours']} h from {g['silent_from']}"})
    for s in long_stays.head(20).itertuples(index=False):
        rows.append({"type": "overstay", "section": s.section, "ref": s.session_id,
                     "detail": f"{s.duration_min} min stay from {s.start_ts}"})
    for b in breaches.head(20).itertuples(index=False):
        rows.append({"type": "capacity_breach", "section": b.section,
                     "ref": str(b.window_start),
                     "detail": f"{b.occupied_spaces_avg} occupied of {b.spaces} spaces"})
    for m in mismatches[:20]:
        rows.append({"type": "gate_mismatch", "section": m["section"], "ref": m["hour_start"],
                     "detail": f"{m['gate_entries']} gate entries vs {m['sensor_starts']} sensor starts"})
    pd.DataFrame(rows).to_csv(OUTPUT_DIR / "anomalies.csv", index=False)

    anomalies = {
        "thresholds": {
            "stale_after_hours": STUCK_HOURS,
            "max_stay_minutes": MAX_STAY_MIN,
            "gate_mismatch_ratio": MISMATCH_RATIO,
            "gate_mismatch_min_gates": MISMATCH_MIN_GATES,
        },
        "stale_occupancy": {
            "count": len(stale),
            "worst": stale[:5],
        },
        "overstays": {
            "count": int(len(long_stays)),
            "share_of_sessions_pct": round(100 * len(long_stays) / max(len(sessions), 1), 2),
            "median_minutes": float(long_stays["duration_min"].median()) if len(long_stays) else 0.0,
            "examples": long_stays.head(5)[["session_id", "section", "space_id", "start_ts", "duration_min"]]
                            .to_dict("records"),
        },
        "capacity_breaches": {
            "count": int(len(breaches)),
            "examples": breaches.head(5)[["window_start", "section", "occupied_spaces_avg", "spaces"]]
                                .assign(window_start=lambda d: d["window_start"].astype(str))
                                .to_dict("records"),
        },
        "gate_mismatch": {
            "count": len(mismatches),
            "examples": mismatches[:5],
        },
    }
    (OUTPUT_DIR / "anomalies.json").write_text(json.dumps(anomalies, indent=2, default=str) + "\n",
                                              encoding="utf-8")

    print(f"[05] spaces stuck in the occupied state past the max stay: {len(stale)}"
          + (f" (worst {stale[0]['space_id']} silent {stale[0]['hours']} h)" if stale else ""))
    print(f"[05] overstays over {MAX_STAY_MIN} min: {anomalies['overstays']['count']} "
          f"({anomalies['overstays']['share_of_sessions_pct']}% of sessions)")
    print(f"[05] capacity breaches: {anomalies['capacity_breaches']['count']}")
    print(f"[05] hours with gate/sensor mismatch: {len(mismatches)}")
    print(f"[05] wrote {rel(OUTPUT_DIR / 'anomalies.json')} and {rel(OUTPUT_DIR / 'anomalies.csv')}")
    return anomalies


if __name__ == "__main__":
    main()
