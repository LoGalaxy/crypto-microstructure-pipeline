#!/usr/bin/env bash
set -euo pipefail

echo "== Kafka =="
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

echo "== TimescaleDB =="
docker exec timescaledb pg_isready -U pipeline -d market
docker exec timescaledb psql -U pipeline -d market -tAc \
  "SELECT 'timescaledb ' || extversion FROM pg_extension WHERE extname = 'timescaledb';"

echo "== Grafana =="
curl -fsS http://localhost:3000/api/health
echo
echo "All services OK"