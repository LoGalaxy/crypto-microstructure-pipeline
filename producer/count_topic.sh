#!/usr/bin/env bash
# Affiche le nombre de messages par partition, le total, et les 3 premiers messages d'un topic.
# Usage : ./producer/count_topic.sh trades
set -euo pipefail

TOPIC="${1:-trades}"
KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

echo "== Messages par partition (topic:partition:offset de fin) =="
OFFSETS=$(docker exec kafka $KAFKA_BIN/kafka-get-offsets.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --time -1)
echo "$OFFSETS"
echo "Total : $(echo "$OFFSETS" | awk -F':' '{ total += $3 } END { print total }')"

echo
echo "== 3 premiers messages (clé | partition | valeur) =="
docker exec kafka $KAFKA_BIN/kafka-console-consumer.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --from-beginning --max-messages 3 \
  --property print.key=true --property print.partition=true \
  --property key.separator=" | " 2>/dev/null