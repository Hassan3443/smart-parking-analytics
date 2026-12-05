#!/usr/bin/env bash
# Start a single Kafka broker in KRaft mode and create the three topics.
# Not executed for this repository (see infra/README.md). Needs Java 11+ and curl.
set -euo pipefail

VERSION=3.7.1
SCALA=2.13
DIR="${KAFKA_DIR:-$HOME/kafka_${SCALA}-${VERSION}}"
ARCHIVE="kafka_${SCALA}-${VERSION}.tgz"

if [ ! -d "$DIR" ]; then
  curl -fsSL "https://archive.apache.org/dist/kafka/${VERSION}/${ARCHIVE}" -o "/tmp/${ARCHIVE}"
  tar -xzf "/tmp/${ARCHIVE}" -C "$(dirname "$DIR")"
fi

CONFIG=/tmp/parking-kraft.properties
cat > "$CONFIG" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/tmp/parking-kafka-logs
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
EOF

"$DIR/bin/kafka-storage.sh" random-uuid > /tmp/parking-kafka-cluster-id
"$DIR/bin/kafka-storage.sh" format -t "$(cat /tmp/parking-kafka-cluster-id)" -c "$CONFIG"
"$DIR/bin/kafka-server-start.sh" -daemon "$CONFIG"
sleep 5

for topic in parking.gate_events parking.sensor_events parking.processed; do
  "$DIR/bin/kafka-topics.sh" --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done

echo "Kafka is up on localhost:9092 with topics:"
"$DIR/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --list
