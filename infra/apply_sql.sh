#!/usr/bin/env bash
# Apply every SQL file of infra/sql/, in order, to the TimescaleDB database.
set -euo pipefail

for file in infra/sql/*.sql; do
  echo "== ${file} =="
  docker exec -i timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 < "$file"
done