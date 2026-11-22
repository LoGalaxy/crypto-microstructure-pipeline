#!/usr/bin/env bash
# Empty the bar tables (bars_1s, bars_1m) and batch_metrics, and delete the job's checkpoints, for a full
# recomputation. Run it with the job stopped, after reset_topic.sh or after a query change.
# Usage: ./streaming/reset_bars.sh [checkpoint_root]
set -euo pipefail

CHECKPOINT_ROOT="${1:-checkpoints}"
TABLES=(bars_1s bars_1m)
METRIC_TABLES=(batch_metrics)

for table in "${TABLES[@]}"; do
  rm -rf "${CHECKPOINT_ROOT}/${table}"
  echo "Checkpoint deleted: ${CHECKPOINT_ROOT}/${table}"
done

docker exec timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 \
  -c "TRUNCATE $(IFS=,; echo "${TABLES[*]} ${METRIC_TABLES[*]}" | tr ' ' ',');"
echo "Tables emptied: ${TABLES[*]} ${METRIC_TABLES[*]}"
