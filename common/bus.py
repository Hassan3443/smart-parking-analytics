"""Topic bus used between the stages.

The pipeline is written against a topic interface, so the same stage code can
run on the local file bus (default) or on Kafka when a broker is available.

FileBus writes one JSON object per line under data/raw/<topic>.jsonl. It is a
plain append-only log, which is enough to replay a stream deterministically on
one machine. It is not a broker: no partitions, no consumer groups, no
retention.

KafkaBus is used when KAFKA_BOOTSTRAP_SERVERS is set. It needs the optional
kafka-python client (pip install -r requirements-optional.txt) and a running
broker; see infra/README.md. Setting the variable without the client installed
raises a clear error rather than failing somewhere inside a stage.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path
from typing import Iterable, Iterator

from common.paths import RAW_DIR, ensure_dirs

RESET_TIMEOUT_S = 30

KAFKA_CLIENT_HINT = (
    "KAFKA_BOOTSTRAP_SERVERS is set but the kafka-python client is not "
    "installed. Run `pip install -r requirements-optional.txt`, or unset "
    "KAFKA_BOOTSTRAP_SERVERS to use the local file bus."
)


class FileBus:
    """Append-only JSONL topic log on disk."""

    name = "file"

    def __init__(self, base_dir: Path | None = None) -> None:
        ensure_dirs()
        self.base_dir = Path(base_dir) if base_dir else RAW_DIR
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _path(self, topic: str) -> Path:
        return self.base_dir / f"{topic}.jsonl"

    def publish(self, topic: str, events: Iterable[dict]) -> int:
        path = self._path(topic)
        n = 0
        with path.open("a", encoding="utf-8") as fh:
            for event in events:
                fh.write(json.dumps(event, sort_keys=True) + "\n")
                n += 1
        return n

    def consume(self, topic: str) -> Iterator[dict]:
        path = self._path(topic)
        if not path.exists():
            return iter(())
        def _iter() -> Iterator[dict]:
            with path.open(encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if line:
                        yield json.loads(line)
        return _iter()

    def reset(self, topic: str) -> None:
        self._path(topic).unlink(missing_ok=True)


class KafkaBus:
    """Kafka-backed bus, used only when KAFKA_BOOTSTRAP_SERVERS is set.

    Not exercised against a live broker for this repository (the build machine
    has no Kafka; see infra/README.md). The producer asks for acks="all" so the
    delivery guarantee in infra/nifi/FLOW.md holds for this client too.

    consume() replays the whole topic: every call uses a fresh consumer group
    with no offset commits, which is the same contract as FileBus.consume (read
    the log from the start). reset() deletes and recreates the topic, the Kafka
    equivalent of truncating the file, so a run starts from an empty log.
    """

    name = "kafka"

    def __init__(self, bootstrap: str | None = None) -> None:
        try:
            from kafka import KafkaProducer  # optional dependency
        except ImportError as exc:
            raise RuntimeError(KAFKA_CLIENT_HINT) from exc
        self.bootstrap = bootstrap or os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        self._producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            acks="all",
            value_serializer=lambda v: json.dumps(v, sort_keys=True).encode(),
        )

    def publish(self, topic: str, events: Iterable[dict]) -> int:
        n = 0
        for event in events:
            self._producer.send(topic, event)
            n += 1
        self._producer.flush()
        return n

    def consume(self, topic: str, timeout_ms: int = 5000) -> Iterator[dict]:
        try:
            from kafka import KafkaConsumer  # optional dependency
        except ImportError as exc:
            raise RuntimeError(KAFKA_CLIENT_HINT) from exc
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap,
            group_id=f"parking-{uuid.uuid4().hex[:8]}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=timeout_ms,
            value_deserializer=lambda b: json.loads(b.decode()),
        )
        try:
            for message in consumer:
                yield message.value
        finally:
            consumer.close()

    def reset(self, topic: str) -> None:
        """Delete the topic and create it again, so the log starts empty.

        FileBus.reset truncates a file; the broker equivalent is a delete plus a
        create. Deletion is asynchronous, so a create that races it is retried
        for up to RESET_TIMEOUT_S. The broker must allow topic deletion
        (delete.topic.enable=true, the Kafka default).
        """
        try:
            from kafka.admin import KafkaAdminClient, NewTopic
            from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError
        except ImportError as exc:
            raise RuntimeError(KAFKA_CLIENT_HINT) from exc

        admin = KafkaAdminClient(bootstrap_servers=self.bootstrap,
                                 client_id="parking-pipeline")
        try:
            try:
                admin.delete_topics([topic], timeout_ms=10_000)
            except UnknownTopicOrPartitionError:
                pass          # nothing to delete on the first run
            deadline = time.time() + RESET_TIMEOUT_S
            while True:
                try:
                    admin.create_topics(
                        [NewTopic(topic, num_partitions=1, replication_factor=1)],
                        timeout_ms=10_000,
                    )
                    return
                except TopicAlreadyExistsError as exc:
                    # the delete is still in flight; wait for the broker to finish
                    if time.time() > deadline:
                        raise RuntimeError(
                            f"deleted Kafka topic {topic!r} but could not create it "
                            f"again within {RESET_TIMEOUT_S} s: {exc}"
                        ) from exc
                    time.sleep(1)
        finally:
            admin.close()


def get_bus():
    """Return KafkaBus when a broker is configured, else the local FileBus."""
    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        return KafkaBus()
    return FileBus()
