#!/usr/bin/env bash
# Applique, dans l'ordre, tous les fichiers SQL de infra/sql/ à la base TimescaleDB.
set -euo pipefail

for file in infra/sql/*.sql; do
  echo "== ${file} =="
  docker exec -i timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 < "$file"
done