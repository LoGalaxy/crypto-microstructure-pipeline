# Crypto Market Microstructure Pipeline

Real-time order-flow features from Binance trades with Kafka,
Spark Structured Streaming, TimescaleDB and Grafana.

COMP4651 course project (HKUST, 2026). Work in progress.

- Getting-started guide (FR): docs/GUIDE.md
- Task plan: docs/TASKS.md

## Quick start (in progress)

    docker compose -f infra/docker-compose.yml up -d
    ./infra/create_topics.sh
    python infra/kafka_smoke_test.py
    ./infra/check_services.sh
    ./streaming/run_local.sh streaming/kafka_console.py --topic smoke-test

Grafana: http://localhost:3000 (admin / admin)
Dashboard: http://localhost:3000 -> Dashboards -> Pipeline -> Market pipeline (admin / admin)

Streaming job settings: `config/pipeline.toml` (command-line options override it,
`PG_DSN` overrides the database DSN, see `.env.example`).

Stop everything: `docker compose -f infra/docker-compose.yml down`