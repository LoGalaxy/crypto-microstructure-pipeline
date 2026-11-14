#!/usr/bin/env bash
# Affiche le nombre de messages par partition, le total, et les 3 premiers messages d'un topic.
# Usage : ./producer/count_topic.sh trades
set -euo pipefail

TOPIC="${1:-trades}"
KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

echo "== Messages par partition (topic:partition:offset de fin) =="
EARLIEST=$(docker exec kafka $KAFKA_BIN/kafka-get-offsets.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --time -2)
LATEST=$(docker exec kafka $KAFKA_BIN/kafka-get-offsets.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --time -1)
paste -d':' <(echo "$EARLIEST") <(echo "$LATEST") | awk -F':' '
  { n = $6 - $3; total += n
    printf "partition %s : début %s, fin %s, disponibles %d\n", $2, $3, $6, n }
  END { print "Total disponible : " total }'
echo

echo "== 3 premiers messages (clé | partition | valeur) =="
docker exec kafka $KAFKA_BIN/kafka-console-consumer.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --from-beginning --max-messages 3 \
  --property print.key=true --property print.partition=true \
  --property key.separator=" | " 2>/dev/null