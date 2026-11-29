#!/usr/bin/env bash
# Print the number of messages per partition, the total, and the first 3 messages of a topic.
# Usage: ./producer/count_topic.sh trades
set -euo pipefail

TOPIC="${1:-trades}"
KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

echo "== Messages per partition (topic:partition:end offset) =="
EARLIEST=$(docker exec kafka $KAFKA_BIN/kafka-get-offsets.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --time -2)
LATEST=$(docker exec kafka $KAFKA_BIN/kafka-get-offsets.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --time -1)
paste -d':' <(echo "$EARLIEST") <(echo "$LATEST") | awk -F':' '
  { n = $6 - $3; total += n
    printf "partition %s: start %s, end %s, available %d\n", $2, $3, $6, n }
  END { print "Total available: " total }'
echo

echo "== First 3 messages (key | partition | value) =="
docker exec kafka $KAFKA_BIN/kafka-console-consumer.sh \
  --bootstrap-server $BOOTSTRAP --topic "$TOPIC" --from-beginning --max-messages 3 \
  --property print.key=true --property print.partition=true \
  --property key.separator=" | " 2>/dev/null