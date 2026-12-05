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
  SQLite warehouse + charts + dashboard                       (this is 06_dashboard)
```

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

## Switching the Python pipeline to Kafka

Set the broker and install the client:

```bash
pip install kafka-python
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python main.py
```

`common/bus.py` picks the Kafka bus when that variable is set. The ETL stage then
reads the two raw topics and writes `parking.processed` instead of local files.
