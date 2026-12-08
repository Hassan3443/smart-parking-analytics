# Real-time smart parking analytics

A streaming pipeline for a 180 space car park: it takes the sensor and gate
camera events, cleans them, aggregates them in 15 minute windows, answers the
questions a car park operator asks, flags what is broken, and writes a dashboard.

**The data is simulated.** There is no public sensor feed for a real car park, so
`01_simulate_sensors` generates a 7 day trace (180 spaces, four sections,
8,409 parking sessions) and every number below comes from that trace. Nothing in
this README is a real car park measurement. The generator is deterministic: the
same seed produces the same events, so the numbers can be reproduced exactly.

## Run it

```bash
pip install -r requirements.txt
python main.py
```

A full run takes about 5 seconds and writes everything to `data/` and `output/`.
The result to open is `output/dashboard.html`. Tests: `python tests/test_pipeline.py`.

## The pipeline, one folder per stage

| Stage | Folder | What it does |
|---|---|---|
| 1 | `01_simulate_sensors/` | Generates the feed: arrivals from an hour-of-day curve and a day-of-week multiplier, stay lengths per section, spillover when a section is full, 1.5% dropped sensor messages, four dead sensors, 2% missed plates, 0.2% malformed messages. Publishes `parking.gate_events` and `parking.sensor_events` |
| 2 | `02_stream_etl/` | Validates every event, quarantines the bad ones with a reason, folds per-space transitions into parking sessions, recovers the plate from the gate read |
| 3 | `03_streaming_windows/` | 15 minute and hourly aggregates per section: occupied space minutes, capacity, occupancy rate, stays started and ended |
| 4 | `04_parking_insights/` | The operator questions: free vs occupied spaces, busiest hours, least used section, typical stay per section, entries and exits per hour |
| 5 | `05_anomaly_detection/` | Spaces stuck in the occupied state past the maximum stay, overstays, capacity breaches, hours where gate reads and sensor starts disagree |
| 6 | `06_dashboard/` | Loads everything into the SQLite warehouse, draws five charts, writes the static dashboard |

`common/` holds the topic bus and the paths, shared by every stage.

## What the trace shows

Facility: 180 spaces, section A 40, B 60, C 45, D 35. Trace: 7 days from
Tuesday 2026-12-01 00:00 UTC to Monday 2026-12-07 23:59 UTC.

| | |
|---|---|
| events accepted | 34,413 of 34,481 raw (17,346 gate, 17,067 sensor) |
| events quarantined | 68 (25 bad timestamps, 18 unknown sections, 16 bad states, 9 unknown spaces) |
| parking sessions | 8,409, of which 23 still open when the trace ends |
| plate recovered from the gate | 8,171 sessions |
| average occupancy | 37.4%, about 67 of the 180 spaces occupied, 113 free |
| peak occupancy | 99.5% in section A at 2026-12-07 18:45 |
| busiest hours | 18:00 (66.1%), 19:00 (66.0%), 10:00 (64.6%) |
| quietest hours | 03:00 (4.8%) |
| entries and exits | 8,386 each over the week; busiest hour of day 09:00 with 717 entries |

How much each section is used over the week, and the peak it reaches:

| section | spaces | utilisation | peak occupancy |
|---|---|---|---|
| A | 40 | 43.2% | 99.5% |
| B | 60 | 42.8% | 98.3% |
| C | 45 | 40.6% | 98.5% |
| D | 35 | 22.9% | 94.3% |

Section D is the one drivers rarely use: half the utilisation of A and B. It is
the section to point signage at.

Typical stay, from the 8,386 closed sessions:

| section | median | mean | 90th percentile |
|---|---|---|---|
| A | 45 min | 53 min | 87 min |
| B | 75 min | 86 min | 142 min |
| C | 92 min | 108 min | 184 min |
| D | 124 min | 155 min | 232 min |

## What the anomaly checks find

| check | rule | found |
|---|---|---|
| stale occupancy | a space reports occupied and then nothing for longer than the 4 hour maximum stay, in a section whose mean occupancy is above 20% | 120 |
| overstay | a closed stay longer than 240 minutes | 150 (1.78% of sessions) |
| capacity breach | a 15 minute window with more occupied spaces than the section has | 0 |
| gate mismatch | an hour where gate entries and sensor starts differ by more than 20% (at least 5 gate reads) | 4 hours |

The 120 stale spaces are the interesting number and it is worth being precise
about it. They are not 120 dead sensors: replaying the generator with a record of
every car's real arrival and departure splits them into 94 spaces that really were
occupied for longer than four hours, 23 where a dropped "free" message (the
generator drops 1.5% of sensor events) left the stay open, and 3 of the four
deliberately dead sensors, the fourth having gone quiet for less than the
threshold. From the feed alone the first two look identical, which is exactly why
the check exists: a space that has been "occupied" for longer than the maximum stay
cannot be trusted until it reports again.

The 20% in that rule is `MIN_SECTION_OCCUPANCY` in
`05_anomaly_detection/anomalies.py`. A space in a section that is nearly empty all
week can sit "occupied" for hours because the next event is simply far away, and
that is not a fault. Every section in this trace averages above 20% (D, the lowest,
is 22.9%), so the filter drops none of the 120 gaps; `output/anomalies.json`
reports the count before and after it either way.

The 150 overstays split the same way: 91 are stays that really ran past 240
minutes, and 59 are two stays on one space that the ETL folded into one because the
"free" message between them was dropped.

Capacity breaches are zero, and on this data model they always will be: the ETL
folds each occupied event into the next free event for that space, so one space's
stays never overlap and a section can never hold more occupied minutes than it has
spaces. The check is in the pipeline because a deployment that measures occupancy
from sensor state instead of folded stays can breach; here it is a structural zero,
not a finding.

## Kafka, NiFi and Spark

The course brief asks for Kafka, NiFi and Spark, and the pipeline is written
against that shape: two raw topics, an ETL stage that publishes `parking.processed`,
a windowed aggregation stage, and a database at the end. `infra/` holds the pieces
for the real stack: a `docker-compose.yml` with Kafka (KRaft), NiFi and Spark, a
script that starts a single Kafka broker without Docker, the NiFi processors to
build the ETL flow, and a PySpark Structured Streaming job for the windows.

**None of the files in `infra/` were executed for this repository.** The machine
this was built on has Java but no Docker, no Kafka and no Spark, so the run that
produced every number above is the Python pipeline. The Spark plan itself is
checked without a cluster by `infra/spark/check_plan.py`. `infra/README.md` says the
same thing and explains the switch: install `requirements-optional.txt`, set
`KAFKA_BOOTSTRAP_SERVERS` and `common/bus.py` uses Kafka instead of the local file
bus. Setting that variable without the client installed now stops with a clear
message instead of an ImportError from inside a stage.

## Limits

- The data is generated, so the results describe the generator, not a car park.
  The generator is in `01_simulate_sensors/simulate.py` and every assumption
  (arrival curve, section weights, stay distributions, drop rates) is a named
  constant there and repeated in `data/reference/sim_config.json` after a run.
- Occupancy comes from the sensor state, not from counting cars: a dropped
  message shows up as a stale space, not as a corrected count.
- Sessions are built per space from two events, so a sensor that misses the
  "free" event keeps a stay open until the next event; those stays are excluded
  from the window aggregates and appear in the stale occupancy check instead.
- The bus is a local append-only file log, not a broker: no partitions, no
  consumer groups, no retention. Kafka is the deployment target, not what ran here.
- The gate plate match uses the closest entry read in the same section within
  120 seconds; two cars entering the same section in the same minute can be
  swapped, and 2% of plates are missing in the feed by design.

## Layout

```
main.py                          # runs the six stages in order
01_simulate_sensors/simulate.py  # the feed generator (simulated data)
02_stream_etl/etl.py             # validate, quarantine, sessions
03_streaming_windows/windows.py  # 15 minute and hourly aggregates
04_parking_insights/insights.py  # peak hours, section usage, stay lengths
05_anomaly_detection/anomalies.py# stale occupancy, overstays, breaches, mismatches
06_dashboard/warehouse.py        # SQLite warehouse
06_dashboard/dashboard.py        # charts and output/dashboard.html
common/bus.py                    # topic bus: local file log, or Kafka when configured
common/paths.py                  # paths resolved from the repo root
data/reference/                  # spaces.csv, sim_config.json
data/raw/                        # the two raw topics, one JSON object per line
data/processed/sessions.csv      # sessions after the ETL stage
data/quarantine/rejected.csv     # rejected events and why
output/windows_15m.csv, hourly.csv, insights.json, anomalies.json, summary.json
output/warehouse.db              # SQLite: sessions, windows, hourly, anomalies, stats
output/charts/*.png              # five charts
output/dashboard.html            # the page to open
tests/test_pipeline.py           # plain asserts, no pytest needed
infra/                           # Kafka, NiFi and Spark pieces (not run here)
```

## Event schema

```json
{"event_id": "evt-0001234", "event_type": "space_transition",
 "ts": "2026-12-01T10:15:00Z", "space_id": "A-07", "section": "A",
 "state": "occupied", "source": "sensor"}

{"event_id": "evt-0001235", "event_type": "gate_entry",
 "ts": "2026-12-01T10:15:00Z", "gate_id": "G3", "section": "A",
 "space_id": "A-07", "plate": "KLM4821", "source": "camera"}
```

To change the facility, edit `SECTIONS` in `01_simulate_sensors/simulate.py` and
the matching `CAPACITY` map in `infra/spark/streaming_job.py`, then rerun
`python main.py` and update the numbers in this README.
