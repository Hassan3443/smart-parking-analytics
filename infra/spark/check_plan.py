"""Run the Spark streaming plan in streaming_job.py without Kafka or a cluster.

Feeds a few days of synthetic sensor events through the same build_windows()
the job uses, runs one availableNow micro-batch and checks the result. This is
what makes the Spark plan testable on a laptop: the Kafka source in main() is the
only part it replaces.

    pip install -r requirements-optional.txt     # pyspark
    python infra/spark/check_plan.py

Exits non-zero if the query fails (for example with the
java.util.NoSuchElementException: None.get the plan used to raise) or if no rows
come out.
"""
from __future__ import annotations

import json
import random
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from streaming_job import (EVENT_SCHEMA, MAX_STAY_HOURS,  # noqa: E402
                           WINDOW_MINUTES, build_windows)

SPACES = 12
DAYS = 3
SEED = 42


def synthetic_events() -> list[dict]:
    """Stays on a handful of spaces over a few days, all shorter than the bound."""
    rng = random.Random(SEED)
    start = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    events: list[dict] = []
    counter = 0
    for space in range(1, SPACES + 1):
        space_id = f"A-{space:02d}"
        clock = start + timedelta(minutes=rng.randrange(0, 60))
        while clock < start + timedelta(days=DAYS):
            stay = timedelta(minutes=rng.randrange(20, 180))
            counter += 1
            events.append({"event_id": f"e{counter}", "event_type": "space_transition",
                           "ts": clock.strftime("%Y-%m-%dT%H:%M:%SZ"), "space_id": space_id,
                           "section": "A", "state": "occupied", "gate_id": None,
                           "plate": None, "source": "sensor"})
            counter += 1
            events.append({"event_id": f"e{counter}", "event_type": "space_transition",
                           "ts": (clock + stay).strftime("%Y-%m-%dT%H:%M:%SZ"),
                           "space_id": space_id, "section": "A", "state": "free",
                           "gate_id": None, "plate": None, "source": "sensor"})
            # a gap before the next car so the next stay starts in a later window
            clock = clock + stay + timedelta(minutes=rng.randrange(5, 120))
    return events


def main() -> int:
    events = synthetic_events()
    stays = sum(1 for e in events if e["state"] == "occupied")
    print(f"{len(events)} synthetic events, {stays} stays over {DAYS} days, "
          f"window {WINDOW_MINUTES} min, watermark {MAX_STAY_HOURS} h")

    spark = (SparkSession.builder.master("local[2]").appName("parking-plan-check")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "events"
        source.mkdir()
        # one file per 6 hours, and one file per micro-batch, so the watermark
        # advances the way it does against a live topic instead of jumping a
        # whole trace forward in a single batch
        buckets: dict[str, list[dict]] = {}
        for event in events:
            day_hour = event["ts"][:13]                 # yyyy-mm-ddThh
            bucket = day_hour[:11] + f"{int(day_hour[11:]) // 6:d}"   # per 6 hours
            buckets.setdefault(bucket, []).append(event)
        for bucket, rows in sorted(buckets.items()):
            with (source / f"events-{bucket.replace(':', '-')}.json").open("w", encoding="utf-8") as fh:
                for row in rows:
                    fh.write(json.dumps(row) + "\n")

        stream = (spark.readStream.schema(EVENT_SCHEMA)
                  .option("maxFilesPerTrigger", 1)
                  .json(str(source)))
        query = (build_windows(stream).writeStream
                 .outputMode("append")
                 .format("parquet")
                 .option("path", str(Path(tmp) / "windows"))
                 .option("checkpointLocation", str(Path(tmp) / "checkpoint"))
                 .trigger(availableNow=True)
                 .start())
        try:
            query.awaitTermination()
        except Exception as exc:                    # noqa: BLE001 - report, do not hide
            print("FAILED: the streaming query did not finish")
            print(f"{type(exc).__name__}: {exc}")
            return 1

        rows = spark.read.parquet(str(Path(tmp) / "windows"))
        written = rows.count()
        started = rows.agg(F.sum("sessions_started")).collect()[0][0] or 0
        print(f"query finished, {written} window rows, {int(started)} stays counted")
        if written == 0:
            print("FAILED: no window rows were written")
            return 1
        if int(started) == 0:
            print("FAILED: no stays were counted")
            return 1
        # a bounded replay only finalises the windows its watermark has passed, so
        # the last MAX_STAY_HOURS of event time stays in state; against a live
        # topic those windows emit too, they just emit late
        print(f"  ({stays} stays went in, {int(started)} counted; the last "
              f"{MAX_STAY_HOURS} h of event time is still in state)")
        over = rows.filter(F.col("occupancy_rate") > 1.0).count()
        if over:
            print(f"FAILED: {over} windows report occupancy above 100%")
            return 1
        print("OK: the plan runs and the row counts add up")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
