"""Stage 2 - clean, validate and shape the raw events (the ETL step).

In the intended deployment this stage is an Apache NiFi flow: ConsumeKafka from
parking.gate_events and parking.sensor_events, ValidateRecord / UpdateRecord for
the cleaning below, then PublishKafka to parking.processed. infra/nifi/ holds
that flow. This file is the runnable equivalent: same rules, same outputs, so
the rest of the pipeline can be tested without a NiFi instance.

Rules applied:
  - required fields present, timestamps parse, timestamps inside the trace window
  - section and space ids must exist in data/reference/spaces.csv
  - state must be "occupied" or "free"
  - duplicate event_ids dropped
  - sensor transitions are folded into parking sessions per space
  - a session is matched to the gate read in the same section within 120 s to
    recover the plate; sessions that never close stay open and are flagged

Rejected events are written to data/quarantine/rejected.csv with a reason.
"""
from __future__ import annotations

import bisect
import csv
import json
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.bus import get_bus
from common.paths import (PROCESSED_DIR, QUARANTINE_DIR, REFERENCE_DIR,
                          ensure_dirs, rel)

TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
GATE_MATCH_SECONDS = 120


def parse_ts(value: str) -> datetime:
    return datetime.strptime(value, TS_FORMAT).replace(tzinfo=timezone.utc)


def load_config() -> dict:
    return json.loads((REFERENCE_DIR / "sim_config.json").read_text(encoding="utf-8"))


def validate(event: dict, spaces: dict[str, str], start: datetime, end: datetime) -> str | None:
    """Return a rejection reason, or None when the event is good."""
    for field in ("event_id", "event_type", "ts"):
        if not event.get(field):
            return f"missing_{field}"
    try:
        ts = parse_ts(event["ts"])
    except (ValueError, TypeError):
        return "bad_timestamp"
    if not (start <= ts < end):
        return "outside_trace_window"
    if event["event_type"] == "space_transition":
        if event.get("state") not in ("occupied", "free"):
            return "bad_state"
        space_id = event.get("space_id")
        if space_id not in spaces:
            return "unknown_space"
        if event.get("section") != spaces[space_id]:
            return "section_mismatch"
    elif event["event_type"] in ("gate_entry", "gate_exit"):
        if event.get("section") not in set(spaces.values()):
            return "unknown_section"
    else:
        return "unknown_event_type"
    return None


def build_sessions(sensor_events: list[dict], gate_events: list[dict]) -> list[dict]:
    """Fold per-space transitions into parking sessions."""
    by_space: dict[str, list[dict]] = {}
    for event in sensor_events:
        by_space.setdefault(event["space_id"], []).append(event)

    # gate reads per section, pre-parsed to epoch seconds for fast nearest lookup
    gates_by_section: dict[str, list[tuple[float, str]]] = {}
    for event in gate_events:
        if event["event_type"] == "gate_entry":
            gates_by_section.setdefault(event["section"], []).append(
                (parse_ts(event["ts"]).timestamp(), event["plate"] or "")
            )
    for events in gates_by_section.values():
        events.sort()

    sessions: list[dict] = []
    for space_id, events in sorted(by_space.items()):
        events.sort(key=lambda e: e["ts"])
        open_start: datetime | None = None
        for event in events:
            ts = parse_ts(event["ts"])
            if event["state"] == "occupied" and open_start is None:
                open_start = ts
            elif event["state"] == "free" and open_start is not None:
                sessions.append({
                    "space_id": space_id,
                    "section": event["section"],
                    "start_ts": open_start.strftime(TS_FORMAT),
                    "end_ts": ts.strftime(TS_FORMAT),
                    "duration_min": round((ts - open_start).total_seconds() / 60, 1),
                    "is_open": 0,
                })
                open_start = None
        if open_start is not None:
            sessions.append({
                "space_id": space_id,
                "section": events[0]["section"],
                "start_ts": open_start.strftime(TS_FORMAT),
                "end_ts": "",
                "duration_min": "",
                "is_open": 1,
            })

    sessions.sort(key=lambda s: s["start_ts"])

    # recover the plate from the gate read closest to the session start
    for session in sessions:
        start = parse_ts(session["start_ts"]).timestamp()
        gates = gates_by_section.get(session["section"], [])
        plate_value, matched = "", 0
        if gates:
            times = [g[0] for g in gates]
            pos = bisect.bisect_left(times, start)
            candidates = [i for i in (pos - 1, pos) if 0 <= i < len(gates)]
            if candidates:
                best = min(candidates, key=lambda i: abs(gates[i][0] - start))
                if abs(gates[best][0] - start) <= GATE_MATCH_SECONDS:
                    matched = 1
                    plate_value = gates[best][1]
        session["plate"] = plate_value
        session["gate_matched"] = matched

    for i, session in enumerate(sessions, start=1):
        session["session_id"] = f"S{i:06d}"
    return sessions


def main() -> dict:
    ensure_dirs()
    bus = get_bus()
    config = load_config()
    start = parse_ts(config["start"])
    end = start + timedelta(days=config["days"])

    spaces = {}
    with (REFERENCE_DIR / "spaces.csv").open(encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            spaces[row["space_id"]] = row["section"]

    raw_gate = list(bus.consume("parking.gate_events"))
    raw_sensor = list(bus.consume("parking.sensor_events"))

    seen: set[str] = set()
    reasons: Counter = Counter()
    rejected: list[dict] = []
    clean_gate: list[dict] = []
    clean_sensor: list[dict] = []

    for event in raw_gate + raw_sensor:
        reason = validate(event, spaces, start, end)
        if reason is None and event["event_id"] in seen:
            reason = "duplicate_event_id"
        if reason is None:
            seen.add(event["event_id"])
            (clean_sensor if event["event_type"] == "space_transition" else clean_gate).append(event)
        else:
            reasons[reason] += 1
            rejected.append({"event_id": event.get("event_id", ""), "reason": reason})

    clean_gate.sort(key=lambda e: e["ts"])
    clean_sensor.sort(key=lambda e: e["ts"])

    sessions = build_sessions(clean_sensor, clean_gate)

    sessions_csv = PROCESSED_DIR / "sessions.csv"
    fields = ["session_id", "space_id", "section", "start_ts", "end_ts",
              "duration_min", "is_open", "gate_matched", "plate"]
    with sessions_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for session in sessions:
            writer.writerow({k: session.get(k, "") for k in fields})

    with (QUARANTINE_DIR / "rejected.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=["event_id", "reason"])
        writer.writeheader()
        writer.writerows(rejected)

    bus.reset("parking.processed")
    bus.publish("parking.processed", clean_gate + clean_sensor)

    stats = {
        "raw_gate_events": len(raw_gate),
        "raw_sensor_events": len(raw_sensor),
        "accepted": len(clean_gate) + len(clean_sensor),
        "rejected": len(rejected),
        "rejected_by_reason": dict(reasons),
        "sessions": len(sessions),
        "open_sessions": sum(s["is_open"] for s in sessions),
        "sessions_with_plate": sum(1 for s in sessions if s["plate"]),
        "gate_matched": sum(s["gate_matched"] for s in sessions),
    }
    (PROCESSED_DIR / "etl_stats.json").write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")

    print(f"[02] accepted {stats['accepted']} events, rejected {stats['rejected']} "
          f"({', '.join(f'{k}={v}' for k, v in sorted(reasons.items())) or 'none'})")
    print(f"[02] built {stats['sessions']} sessions, {stats['open_sessions']} still open at the end of the trace")
    print(f"[02] plate recovered for {stats['sessions_with_plate']} sessions, "
          f"gate matched for {stats['gate_matched']}")
    print(f"[02] wrote {rel(sessions_csv)} and {rel(QUARANTINE_DIR / 'rejected.csv')}")
    return stats


if __name__ == "__main__":
    main()
