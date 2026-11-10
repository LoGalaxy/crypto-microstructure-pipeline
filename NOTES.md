# Project log

Shared log for the whole group. Add an entry at the end of every work session
(Done / Blocked / Next / Time spent). Record anything that affects later work
under "Decisions and findings".

## Decisions and findings

- 2026-11-07: Python 3.11 chosen for compatibility with PySpark 3.5.x. Installed alongside the system Python (via uv), used only through the project's `.venv`.
- 2026-11-07: Repository kept private until the deadline (1 Dec 2026); to be made public afterwards.
- 2026-11-07: Raw and Parquet data are never committed (`data/` is in `.gitignore`); they are re-downloaded with the ingest script.
- 2026-11-08: Kafka listeners: host clients use `localhost:9092`, containers (Spark) use `kafka:19092`.
- 2026-11-08: Topic `trades` has 4 partitions, key = symbol; auto topic creation disabled.
- 2026-11-09: Spark runs locally from the venv for development (Java 17, PySpark 3.5); Kafka connector version must equal the Spark version (handled by streaming/run_local.sh).
- 2026-11-09: TimescaleDB credentials pipeline/pipeline, database `market`, port 5432 (local only; move to .env before cloud).
- 2026-11-10: Binance spot aggTrades format (checked on BTCUSDT 2026-11-01):
  - Columns: agg_trade_id, price, quantity, first_trade_id, f, timestamp, is_buyer_maker, is_best_match
  - Header row: <yes / no>
  - Timestamp unit: <microseconds / milliseconds> (<16 / 13> digits); first trade <...> UTC, last trade <...> UTC
  - is_buyer_maker values: <true/false>; split <x>% true / <y>% false
  - Size: <x> MB CSV, <n> rows; on average <z> individual trades per aggTrade
  - Development day: BTCUSDT 2026-11-01
- 2026-11-10: BTCUSDT 2026-11-01: CSV 34 MB -> Parquet 5.5 MB (ratio ~6.2, zstd); 408,526 rows in both; 0 trade-id gaps; share of is_buyer_maker 0.4877 matches the CSV.
- 2026-11-10: Tools display timestamps in the local time zone (UTC+8). Data is stored in UTC; force UTC in DuckDB (SET TimeZone) and Spark (spark.sql.session.timeZone).

## Sessions

### 2026-11-09 --- T04 (Louis)
Done: T03
Blocked: /
Next: T04
Time spent: <x>2.5h

## Quick start (in progress)

    docker compose -f infra/docker-compose.yml up -d
    ./infra/create_topics.sh
    python infra/kafka_smoke_test.py
    ./infra/check_services.sh
    ./streaming/run_local.sh streaming/kafka_console.py --topic smoke-test

Grafana: http://localhost:3000 (admin / admin)

Stop everything: `docker compose -f infra/docker-compose.yml down`