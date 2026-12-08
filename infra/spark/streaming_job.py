"""Spark Structured Streaming job: the cluster version of stage 3.

Not executed for this repository against Kafka (see infra/README.md): the build
machine has no Spark install and no broker. Run it against the topics created by
infra/kafka/start_local_kafka.sh:

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        infra/spark/streaming_job.py

The plan itself is checked without Kafka or a cluster by
infra/spark/check_plan.py, which feeds synthetic events through build_windows()
from a file source and fails if the query does not produce rows.

It reads parking.processed and produces, per section per 15 minute window, the
number of stays that started and the occupied minutes.

Two differences from 03_streaming_windows/windows.py, written down because they
matter:

1. pandas splits a stay that spans two windows across both, Spark here
   attributes the whole stay to the window it started in. For a 15 minute window
   and stays of 45 minutes and up that changes the per-window occupancy number, so
   the Spark output is not expected to match the pandas table window by window.
2. A stay is paired with a free event at most MAX_STAY_HOURS later. A stay longer
   than that is dropped here, where the pandas job leaves it open and the stale
   occupancy check in stage 5 picks it up. Raise MAX_STAY_HOURS if your feed has
   longer stays; the watermark has to grow with it.

Watermarks, and the bug this file used to have: the first version called
withWatermark after the groupBy that builds a stay, and then grouped again by
window. Spark's StateStoreSaveExec looks for the event-time watermark attribute
in the output of that aggregation, does not find it, and the query dies on the
first micro-batch with java.util.NoSuchElementException: None.get
(statefulOperators.scala:525). Both sides of the stream-stream join now carry the
watermark, the join has the event-time constraint Spark requires to bound its
state, and the window aggregation groups on the watermarked occupied_at column.
"""
from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("ts", T.TimestampType()),
    T.StructField("section", T.StringType()),
    T.StructField("space_id", T.StringType()),
    T.StructField("state", T.StringType()),
    T.StructField("gate_id", T.StringType()),
    T.StructField("plate", T.StringType()),
    T.StructField("source", T.StringType()),
])

CAPACITY = {"A": 40, "B": 60, "C": 45, "D": 35}
WINDOW_MINUTES = 15
# the longest stay the join will pair with a free event; also the watermark, so
# the two always agree
MAX_STAY_HOURS = 4
WATERMARK = f"{MAX_STAY_HOURS} hours"


def build_windows(events: DataFrame) -> DataFrame:
    """The windowed aggregation, from a streaming DataFrame of events.

    Kept separate from main() so infra/spark/check_plan.py can run the same plan
    against any source.
    """
    transitions = events.filter(F.col("event_type") == "space_transition")

    occupied = (transitions.filter(F.col("state") == "occupied")
                .select("space_id", "section", F.col("ts").alias("occupied_at"))
                .withWatermark("occupied_at", WATERMARK)
                .alias("occupied"))
    freed = (transitions.filter(F.col("state") == "free")
             .select("space_id", F.col("ts").alias("free_at"))
             .withWatermark("free_at", WATERMARK)
             .alias("freed"))

    # one stay per space: the first free event after an occupied event, within
    # the event-time bound the watermark allows Spark to keep state for
    join_condition = ("occupied.space_id = freed.space_id "
                      "AND freed.free_at >= occupied.occupied_at "
                      f"AND freed.free_at <= occupied.occupied_at + interval {MAX_STAY_HOURS} hours")
    stays = (occupied.join(freed, F.expr(join_condition))
             .select(F.col("occupied.space_id").alias("space_id"),
                     F.col("occupied.section").alias("section"),
                     F.col("occupied.occupied_at").alias("occupied_at"),
                     F.col("freed.free_at").alias("free_at"))
             .groupBy("space_id", "section", "occupied_at")
             .agg(F.min("free_at").alias("free_at"))
             .withColumn("stay_minutes",
                         (F.unix_timestamp("free_at") - F.unix_timestamp("occupied_at")) / 60.0))

    windows = (stays.groupBy(F.window("occupied_at", f"{WINDOW_MINUTES} minutes"), "section")
               .agg(F.count(F.lit(1)).alias("sessions_started"),
                    F.round(F.sum("stay_minutes"), 1).alias("occupied_space_minutes")))

    capacity_map = F.create_map(*[F.lit(x) for pair in CAPACITY.items() for x in pair])
    return (windows.withColumn("spaces", capacity_map[F.col("section")])
            .withColumn("capacity_space_minutes", F.col("spaces") * WINDOW_MINUTES)
            .withColumn("occupancy_rate",
                        F.round(F.least(F.col("occupied_space_minutes")
                                        / F.col("capacity_space_minutes"), F.lit(1.0)), 4)))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="parking.processed")
    parser.add_argument("--checkpoint", default="/tmp/parking-spark-checkpoint")
    parser.add_argument("--output", default="/tmp/parking-windows")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("smart-parking-windows").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "earliest")
           .load())

    events = (raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
                 .select("e.*"))

    query = (build_windows(events).writeStream
             .outputMode("append")
             .format("parquet")
             .option("path", args.output)
             .option("checkpointLocation", args.checkpoint)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
