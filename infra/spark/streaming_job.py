"""Spark Structured Streaming job: the cluster version of stage 3.

Not executed for this repository (see infra/README.md): the build machine has no
Spark install. Run it against the topics created by
infra/kafka/start_local_kafka.sh:

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        infra/spark/streaming_job.py

It reads parking.processed and produces, per section per 15 minute window, the
number of stays that started, the number that ended and the occupied minutes.

One difference from 03_streaming_windows/windows.py, written down because it
matters: pandas splits a stay that spans two windows across both, Spark here
attributes the whole stay to the window it started in. For a 15 minute window
and stays of 45 minutes and up that changes the per-window occupancy number, so
the Spark output is not expected to match the pandas table window by window.
"""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, functions as F, types as T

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

    transitions = events.filter(F.col("event_type") == "space_transition")

    occupied = (transitions.filter(F.col("state") == "occupied")
                            .select("space_id", "section", F.col("ts").alias("occupied_at")))
    freed = (transitions.filter(F.col("state") == "free")
                         .select("space_id", F.col("ts").alias("free_at")))

    # one stay per space: the next free event after an occupied event
    stays = (occupied.join(freed, "space_id")
                     .filter(F.col("free_at") > F.col("occupied_at"))
                     .groupBy("space_id", "section", "occupied_at")
                     .agg(F.min("free_at").alias("free_at"))
                     .withColumn("stay_minutes",
                                 (F.unix_timestamp("free_at") - F.unix_timestamp("occupied_at")) / 60.0))

    windows = (stays.withWatermark("occupied_at", "30 minutes")
                    .groupBy(F.window("occupied_at", f"{WINDOW_MINUTES} minutes"), "section")
                    .agg(F.count(F.lit(1)).alias("sessions_started"),
                         F.round(F.sum("stay_minutes"), 1).alias("occupied_space_minutes")))

    capacity_map = F.create_map(*[F.lit(x) for pair in CAPACITY.items() for x in pair])
    windows = (windows.withColumn("spaces", capacity_map[F.col("section")])
                      .withColumn("capacity_space_minutes", F.col("spaces") * WINDOW_MINUTES)
                      .withColumn("occupancy_rate",
                                  F.round(F.least(F.col("occupied_space_minutes")
                                                  / F.col("capacity_space_minutes"), F.lit(1.0)), 4)))

    query = (windows.writeStream
             .outputMode("append")
             .format("parquet")
             .option("path", args.output)
             .option("checkpointLocation", args.checkpoint)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
