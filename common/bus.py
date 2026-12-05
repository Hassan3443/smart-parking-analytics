"""Topic bus used between the stages.

The pipeline is written against a topic interface, so the same stage code can
run on the local file bus (default) or on Kafka when a broker is available.

FileBus writes one JSON object per line under data/raw/<topic>.jsonl. It is a
plain append-only log, which is enough to replay a stream deterministically on
one machine. It is not a broker: no partitions, no consumer groups, no
retention. Set KAFKA_BOOTSTRAP_SERVERS to use KafkaBus instead (needs the
optional kafka-python package and a running broker; see infra/).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Iterable, Iterator

from common.paths import RAW_DIR, ensure_dirs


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

    Not exercised by the default run: the local environment has no broker.
    See infra/README.md for the broker and the docker-compose alternative.
    """

    name = "kafka"

    def __init__(self, bootstrap: str | None = None) -> None:
        from kafka import KafkaConsumer, KafkaProducer  # optional dependency
        self.bootstrap = bootstrap or os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        self._producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            value_serializer=lambda v: json.dumps(v, sort_keys=True).encode(),
        )
        self._consumer_cls = KafkaConsumer

    def publish(self, topic: str, events: Iterable[dict]) -> int:
        n = 0
        for event in events:
            self._producer.send(topic, event)
            n += 1
        self._producer.flush()
        return n

    def consume(self, topic: str, timeout_ms: int = 5000) -> Iterator[dict]:
        consumer = self._consumer_cls(
            topic, bootstrap_servers=self.bootstrap,
            auto_offset_reset="earliest", consumer_timeout_ms=timeout_ms,
            value_deserializer=lambda b: json.loads(b.decode()),
        )
        for message in consumer:
            yield message.value


def get_bus():
    """Return KafkaBus when a broker is configured, else the local FileBus."""
    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        return KafkaBus()
    return FileBus()
