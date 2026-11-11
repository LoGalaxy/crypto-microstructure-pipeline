#!/usr/bin/env bash
# Supprime puis recrée un topic Kafka, pour repartir d'un topic vide.
# Usage : ./infra/reset_topic.sh trades 4
set -euo pipefail

TOPIC="${1:-trades}"
PARTITIONS="${2:-4}"
KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

echo "Suppression du topic ${TOPIC}..."
docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP \
  --delete --if-exists --topic "$TOPIC"

for _ in $(seq 1 30); do
  if ! docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP --list \
       | grep -qx "$TOPIC"; then
    break
  fi
  sleep 1
done

echo "Création du topic ${TOPIC} (${PARTITIONS} partitions)..."
docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP \
  --create --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1

docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP \
  --describe --topic "$TOPIC"