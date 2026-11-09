#!/usr/bin/env bash
set -euo pipefail

KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP \
  --create --if-not-exists --topic trades --partitions 4 --replication-factor 1

docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP \
  --create --if-not-exists --topic smoke-test --partitions 1 --replication-factor 1

docker exec kafka $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP --list