# The Kafka / NiFi / Spark path

The course brief asks for Kafka, NiFi and Spark. The pipeline in the six numbered
folders runs without them, on the local file bus, so anyone can run it on a laptop
with Python only. This folder holds the pieces for the full stack.

**Nothing in this folder was executed for this repository.** The machine this was
built on has Java but no Docker and no Kafka or Spark install, so the files below
are written from the documented interfaces and are not verified end to end. The
run that the README numbers come from is the Python pipeline (`python main.py`).
Treat this folder as the deployment recipe, not as proof.

## Target architecture

```
sensors + gate cameras
        |
        v
  Kafka topic parking.gate_events / parking.sensor_events     (01_simulate_sensors publishes)
        |
        v
  NiFi: ConsumeKafka -> ValidateRecord -> UpdateRecord -> PublishKafka
        |                                                   (this is 02_stream_etl)
        v
  Kafka topic parking.processed
        |
        v
  Spark Structured Streaming: 15 minute windows per section   (this is 03_streaming_windows)
        |
        v
  parquet sink (--output, /tmp/parking-windows by default)    (infra/spark/streaming_job.py)
        |
        v
  SQLite warehouse + charts + dashboard                       (this is 06_dashboard,
                                                               fed by the CSV files)
```

The Spark job writes parquet, not SQLite, and nothing in this repository loads
that parquet into the warehouse: `06_dashboard/warehouse.py` reads the CSV files
the Python stages write. Wiring the parquet sink into the warehouse is one small
read step that this repository does not have, so do not read the diagram as
saying the Spark path ends in the database.

The Python stages use the same topic names, the same event schema and the same
window size, so swapping the bus for Kafka and the pandas step for the Spark job
changes the runtime, not the data contract.

## Files

- `docker-compose.yml` - Kafka (KRaft, no ZooKeeper), NiFi and a Spark master with
  one worker, on one network.
- `kafka/start_local_kafka.sh` - download and start a single broker without Docker,
  and create the three topics.
- `nifi/FLOW.md` - the processors, properties and record schema for the ETL flow.
- `spark/streaming_job.py` - the Structured Streaming job that replaces
  `03_streaming_windows/windows.py`.
- `spark/check_plan.py` - runs that job's plan against a file source, with no
  Kafka and no cluster, and fails if it does not produce rows. This is how the
  Spark side is verified here: `python infra/spark/check_plan.py`.

## Switching the Python pipeline to Kafka

Install the optional client, set the broker, run the pipeline:

```bash
pip install -r requirements-optional.txt
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python main.py
```

`common/bus.py` picks the Kafka bus when that variable is set; without the client
installed it stops with a message telling you to install
`requirements-optional.txt`. What the Kafka bus does, so the behaviour is not a
surprise:

- `reset(topic)` deletes the topic and creates it again, the broker equivalent of
  truncating the local file. Stages 1 and 2 call it, so a run starts from an empty
  log. That needs `delete.topic.enable=true` on the broker, which is the Kafka
  default.
- `consume(topic)` replays the topic from the beginning: every call uses a fresh
  consumer group and commits no offsets, the same contract as the file bus.
- The producer asks for `acks="all"`, the guarantee `nifi/FLOW.md` documents.

None of this has been run against a live broker for this repository: the client
calls are written from the kafka-python 3.0 interface.
