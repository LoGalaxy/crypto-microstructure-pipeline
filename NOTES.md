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
- 2026-11-11: Kafka message format: JSON {symbol, agg_trade_id, price, quantity, first_trade_id, last_trade_id, time_us, is_buyer_maker}; key = symbol; event_time recomputed by Spark from time_us.
- 2026-11-11: With key = symbol, one symbol uses a single partition (ordering preserved). E2 (partition scaling) needs several symbols.
- 2026-11-11: Producer settings: linger.ms=5, batch.size=1 MB, compression lz4. Replay of BTCUSDT 2026-11-01 (408,526 msgs) at max speed: 1.20 s, 340'022 msg/s on a MacBook.
- 2026-11-11: Feature logic lives in streaming/features.py (pure DataFrame functions), shared by streaming and future batch jobs.
- 2026-11-11: open/close use min_by/max_by on struct(time_us, agg_trade_id): deterministic even when two trades share a microsecond.
- 2026-11-11: Spark session time zone forced to UTC. maxOffsetsPerTrigger=50000 so the backlog is processed in regular micro-batches.
- 2026-11-11: In append mode with a watermark, the last window(s) of a replay are never emitted (watermark stops advancing when data stops). Expected; explains a small streaming-vs-batch difference at T19.
- 2026-11-11: Spark bars for BTCUSDT 2026-11-01 00:00-00:04 identical to DuckDB reference (open/high/low/close/counts; volume equal up to float rounding).
- 2026-11-12: Bars written to TimescaleDB hypertable bars_1m (1-day chunks), primary key (symbol, window_start).
- 2026-11-12: Sink = foreachBatch + psycopg2 upsert (INSERT ... ON CONFLICT DO UPDATE), not Spark JDBC: JDBC cannot upsert, and bars are small (< a few hundred rows per micro-batch). Checkpoint (at-least-once replay) + idempotent upsert = effectively exactly-once.
- 2026-11-12: Pitfall: PySpark collect() converts timestamps to naive datetimes in the machine's local zone (UTC+8), not the Spark session zone. Timestamps are transferred as unix_micros and rebuilt as UTC-aware datetimes.
- 2026-11-12: Checkpoint must be deleted together with the table after a topic reset or a query change (streaming/reset_bars.sh).
- 2026-11-12: Full day BTCUSDT 2026-11-01: <n> bars (00:00-23:58 UTC), 0 duplicates; stop/restart test gives the same total.
- 2026-11-12: Kafka retention (24 h) silently deleted the replayed day: end offset stayed at 408,526 but the log start offset moved to the end, so "earliest" pointed past all data. Retention raised to 168 h; count_topic.sh now reports available messages (end - start).
- 2026-11-12: Grafana fully provisioned from the repo (data source uid "timescaledb", dashboards from infra/grafana/dashboards). Grafana reaches the DB at timescaledb:5432 (container network), not localhost.
- 2026-11-12: Dashboard "Market pipeline": candlestick OHLC, trades per minute, pipeline stats. Time zone UTC and absolute range 2026-11-01 saved with the dashboard (data is historical).
- 2026-11-12: End-to-end demo: full day replayed and processed in ~<x> s; dashboard fills live (5 s refresh).
- 2026-11-13: Unit tests (pytest, tests/test_features.py) on hand-written trades: types and µs time unit, malformed messages dropped, producer/Spark JSON contract, open/close by event time with shuffled rows, same-microsecond tie-break, window boundaries, counts and volume, symbol separation, signed quantity.
- 2026-11-13: Mutation check: inverting the is_buyer_maker sign makes test_signed_quantity fail.

## Sessions

### 2026-11-09 --- T10 (Louis)
Done: T10
Blocked: /
Next: T11
Time spent: <x> /

## Quick start (in progress)

    docker compose -f infra/docker-compose.yml up -d
    ./infra/create_topics.sh
    python infra/kafka_smoke_test.py
    ./infra/check_services.sh
    ./streaming/run_local.sh streaming/kafka_console.py --topic smoke-test

Grafana: http://localhost:3000 (admin / admin)

Stop everything: `docker compose -f infra/docker-compose.yml down`