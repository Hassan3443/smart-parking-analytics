"""Stage 1 - simulate the parking sensors and gate cameras.

The project needs a live feed of parking events. There is no public sensor feed
for a specific car park, so this stage generates one: a 7 day trace of a
180 space car park with four sections, written as two event topics.

The data is SIMULATED. Every number downstream comes from this generator, not
from a real car park. The generator is deterministic: same seed, same output.

What it models:
  - arrivals per minute from an hour-of-day curve and a day-of-week multiplier
  - a car picks a section by preference; if that section is full it spills over
    to the next one, and if the whole car park is full the car drives away
  - stay length per section from a lognormal distribution
  - sensors that drop 1.5% of their state changes
  - four stuck sensors that go silent for 8 hours while cars still come and go
  - gate cameras that miss 2% of number plates
  - 0.2% of the feed is malformed (bad state, unknown space, bad timestamp), so
    the ETL stage has something to quarantine

Outputs (topics on the bus):
  parking.gate_events    entry and exit reads from the gate cameras
  parking.sensor_events  occupied/free transitions from the space sensors
Plus data/reference/spaces.csv and data/reference/sim_config.json.
"""
from __future__ import annotations

import heapq
import json
import math
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.bus import get_bus
from common.paths import REFERENCE_DIR, ensure_dirs, rel

SEED = 42
START = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)   # Tuesday: the trace runs to Monday 2026-12-07
DAYS = 7
MINUTES = DAYS * 24 * 60

# section: (spaces, arrival weight, mean stay in minutes)
SECTIONS = {
    "A": {"spaces": 40, "weight": 0.389, "mean_stay_min": 45},
    "B": {"spaces": 60, "weight": 0.349, "mean_stay_min": 75},
    "C": {"spaces": 45, "weight": 0.200, "mean_stay_min": 90},
    "D": {"spaces": 35, "weight": 0.062, "mean_stay_min": 120},
}
STAY_SIGMA = 0.5

# relative arrival intensity per hour of day (index 0 = 00:00)
HOUR_CURVE = [
    0.05, 0.04, 0.03, 0.03, 0.04, 0.07, 0.18, 0.42,
    0.78, 1.00, 0.86, 0.72, 0.78, 0.90, 0.74, 0.62,
    0.70, 0.88, 1.00, 0.82, 0.55, 0.34, 0.18, 0.09,
]
# indexed by datetime.weekday(): Monday=0 .. Sunday=6
DOW_MULT = [1.00, 0.98, 1.00, 0.96, 0.92, 0.78, 0.55]
PEAK_ARRIVALS_PER_MIN = 2.0

SENSOR_DROP_RATE = 0.015
PLATE_MISS_RATE = 0.02
STUCK_SENSORS = 4
STUCK_HOURS = 8

GATES = ["G1", "G2", "G3", "G4"]

# a small share of the feed is malformed, the way real device feeds are
CORRUPT_RATE = 0.002


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def build_spaces(rng: random.Random) -> list[dict]:
    spaces = []
    for section, cfg in SECTIONS.items():
        for i in range(1, cfg["spaces"] + 1):
            spaces.append({"space_id": f"{section}-{i:02d}", "section": section})
    return spaces


def plate(rng: random.Random) -> str:
    letters = "".join(rng.choice("ABCDEFGHJKLMNPRSTUVWXYZ") for _ in range(3))
    digits = "".join(rng.choice("0123456789") for _ in range(4))
    return letters + digits


def simulate() -> tuple[list[dict], list[dict], list[dict], dict]:
    rng = random.Random(SEED)
    spaces = build_spaces(rng)
    free_by_section: dict[str, list[str]] = {s: [] for s in SECTIONS}
    section_of = {}
    for sp in spaces:
        free_by_section[sp["section"]].append(sp["space_id"])
        section_of[sp["space_id"]] = sp["section"]

    # four sensors go silent for a window; they stop reporting but cars still park
    stuck = []
    for space_id in rng.sample([sp["space_id"] for sp in spaces], STUCK_SENSORS):
        start_min = rng.randrange(0, MINUTES - STUCK_HOURS * 60)
        stuck.append({
            "space_id": space_id,
            "start": START + timedelta(minutes=start_min),
            "end": START + timedelta(minutes=start_min + STUCK_HOURS * 60),
        })

    def sensor_muted(space_id: str, ts: datetime) -> bool:
        return any(s["space_id"] == space_id and s["start"] <= ts < s["end"] for s in stuck)

    gate_events: list[dict] = []
    sensor_events: list[dict] = []
    counter = 0

    def emit_gate(ts, event_type, section, space_id):
        nonlocal counter
        counter += 1
        gate_events.append({
            "event_id": f"evt-{counter:07d}",
            "event_type": event_type,
            "ts": iso(ts),
            "gate_id": rng.choice(GATES),
            "section": section,
            "space_id": space_id,
            "plate": None if rng.random() < PLATE_MISS_RATE else plate(rng),
            "source": "camera",
        })

    def emit_sensor(ts, space_id, state):
        nonlocal counter
        if rng.random() < SENSOR_DROP_RATE:
            return
        if sensor_muted(space_id, ts):
            return
        counter += 1
        sensor_events.append({
            "event_id": f"evt-{counter:07d}",
            "event_type": "space_transition",
            "ts": iso(ts),
            "space_id": space_id,
            "section": section_of[space_id],
            "state": state,
            "source": "sensor",
        })

    departures: list[tuple[datetime, str, str]] = []   # (ts, space_id, plate)
    sessions = 0
    turned_away = 0
    section_order = list(SECTIONS)

    for minute in range(MINUTES):
        now = START + timedelta(minutes=minute)

        # departures due this minute
        while departures and departures[0][0] <= now:
            _, space_id, plate_no = heapq.heappop(departures)
            section = section_of[space_id]
            emit_sensor(now, space_id, "free")
            emit_gate(now, "gate_exit", section, space_id)
            free_by_section[section].append(space_id)

        lam = PEAK_ARRIVALS_PER_MIN * HOUR_CURVE[now.hour] * DOW_MULT[now.weekday()]
        arrivals = _poisson(rng, lam)

        for _ in range(arrivals):
            # pick a section by preference, spill over when it is full
            preferred = _weighted_choice(rng, {s: SECTIONS[s]["weight"] for s in section_order})
            order = [preferred] + [s for s in section_order if s != preferred]
            target = next((s for s in order if free_by_section[s]), None)
            if target is None:
                turned_away += 1
                continue
            # pick a free space at random: popping the last one would keep
            # reusing the same few spaces and starve the rest
            free_list = free_by_section[target]
            space_id = free_list.pop(rng.randrange(len(free_list)))
            stay = max(10.0, rng.lognormvariate(math.log(SECTIONS[target]["mean_stay_min"]), STAY_SIGMA))
            leave_at = now + timedelta(minutes=stay)
            emit_sensor(now, space_id, "occupied")
            emit_gate(now, "gate_entry", target, space_id)
            heapq.heappush(departures, (leave_at, space_id, plate_no := plate(rng)))
            sessions += 1

    # cars still parked when the trace ends
    for leave_at, space_id, _ in departures:
        if leave_at > START + timedelta(minutes=MINUTES):
            pass

    # corrupt a small share of the feed so the ETL stage has real work to do
    corrupt_rng = random.Random(SEED + 1)
    corrupted = 0
    for event in sensor_events:
        if corrupt_rng.random() < CORRUPT_RATE:
            choice = corrupt_rng.random()
            if choice < 0.4:
                event["state"] = "unknown"
            elif choice < 0.7:
                event["space_id"] = "Z-99"
            else:
                event["ts"] = "not-a-time"
            corrupted += 1
    for event in gate_events:
        if corrupt_rng.random() < CORRUPT_RATE:
            if corrupt_rng.random() < 0.5:
                event["section"] = "Z"
            else:
                event["ts"] = "2026-13-45T99:99:99Z"
            corrupted += 1

    config = {
        "seed": SEED,
        "corrupt_rate": CORRUPT_RATE,
        "corrupted_events": corrupted,
        "start": iso(START),
        "days": DAYS,
        "sections": SECTIONS,
        "stay_sigma": STAY_SIGMA,
        "peak_arrivals_per_min": PEAK_ARRIVALS_PER_MIN,
        "sensor_drop_rate": SENSOR_DROP_RATE,
        "plate_miss_rate": PLATE_MISS_RATE,
        "stuck_sensors": [{"space_id": s["space_id"], "start": iso(s["start"]), "end": iso(s["end"])} for s in stuck],
        "sessions": sessions,
        "turned_away": turned_away,
        "data_is_simulated": True,
    }
    return gate_events, sensor_events, spaces, config


def _poisson(rng: random.Random, lam: float) -> int:
    if lam <= 0:
        return 0
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def _weighted_choice(rng: random.Random, weights: dict[str, float]) -> str:
    total = sum(weights.values())
    r = rng.random() * total
    upto = 0.0
    for key, w in weights.items():
        upto += w
        if r <= upto:
            return key
    return list(weights)[-1]


def main() -> dict:
    ensure_dirs()
    bus = get_bus()
    bus.reset("parking.gate_events")
    bus.reset("parking.sensor_events")

    gate_events, sensor_events, spaces, config = simulate()
    bus.publish("parking.gate_events", gate_events)
    bus.publish("parking.sensor_events", sensor_events)

    spaces_csv = REFERENCE_DIR / "spaces.csv"
    with spaces_csv.open("w", encoding="utf-8") as fh:
        fh.write("space_id,section\n")
        for sp in spaces:
            fh.write(f"{sp['space_id']},{sp['section']}\n")

    (REFERENCE_DIR / "sim_config.json").write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")

    print(f"[01] simulated {config['sessions']} parking sessions over {DAYS} days")
    print(f"[01] gate events: {len(gate_events)}, sensor events: {len(sensor_events)}")
    print(f"[01] cars turned away (car park full): {config['turned_away']}")
    print(f"[01] wrote {rel(spaces_csv)} and {rel(REFERENCE_DIR / 'sim_config.json')}")
    return {"gate_events": len(gate_events), "sensor_events": len(sensor_events), **config}


if __name__ == "__main__":
    main()
