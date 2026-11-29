# Reused vs developed components

COMP4651 project, Group 13. What the project takes from existing open-source software and
public data, and what the group wrote.

## Reused

| Component | Version | Role in the project |
|---|---|---|
| Binance public data (data.binance.vision) | spot `aggTrades`, daily files | Historical trades (BTCUSDT, ETHUSDT and six more symbols), with SHA-256 checksums |
| Apache Kafka (KRaft, image `apache/kafka`) | 3.9.0 | Message broker: topic `trades`, key = symbol |
| Apache Spark (PySpark) | 3.5.9 | Structured Streaming job (micro-batches, watermark, checkpoints) and batch job |
| Spark Kafka connector `spark-sql-kafka-0-10` | same as Spark | Kafka source of the streaming job |
| TimescaleDB (image `timescale/timescaledb`, PostgreSQL 16) | 2.17.2 | Storage of the bars (hypertables), latency and volatility views |
| Grafana | 11.3.0 | Live dashboard |
| DuckDB | 2.0.0 | Single-machine baseline for the batch computation (E4) and reference checks |
| PyArrow | 26.0.1 | Parquet reading and writing, typed conversion of the CSV files |
| confluent-kafka (librdkafka) | 2.16.1 | Kafka producer of the replay; end offsets for the consumer lag |
| psycopg2-binary | 2.9.13 | Upserts into TimescaleDB, metrics queries |
| pandas, NumPy, SciPy | 3.1.1, 2.4.6, 1.17.1 | Signal dataset, Spearman IC, deciles |
| Matplotlib | 3.11.2 | Figures |
| psutil | 7.2.2 | CPU and memory of the job and producer processes |
| requests | 2.34.2 | Downloads |
| pytest | 9.2.0 | Tests |
| Docker Compose, OpenJDK 17, uv, Python | Python 3.11.18 | Local stack and environment |

## Developed by the group

| Path | What it does |
|---|---|
| `infra/docker-compose.yml` | Kafka, TimescaleDB and Grafana stack (ports on 127.0.0.1) |
| `infra/create_topics.sh`, `infra/reset_topic.sh`, `infra/check_services.sh`, `infra/apply_sql.sh`, `infra/kafka_smoke_test.py` | Topic creation and reset, service checks, schema migrations, Kafka smoke test |
| `infra/sql/001_bars.sql` … `004_realized_vol.sql` | Hypertables `bars_1m` and `bars_1s`, `batch_metrics`, views `bar_latency` and `realized_vol_5m` |
| `infra/grafana/` | Provisioned data source and "Market pipeline" dashboard |
| `infra/cloud/README.md`, `infra/cloud/bootstrap.sh` | VM deployment guide and idempotent Ubuntu set-up |
| `ingest/download.py` | Download of daily files with checksum verification |
| `ingest/to_parquet.py` | CSV to typed, validated Parquet partitioned by symbol and date |
| `ingest/build_dataset.py` | Resumable multi-symbol, multi-day dataset builder with manifest and raw clean-up |
| `ingest/inspect_csv.sh`, `ingest/check_parquet.sh` | Inspection of a raw file and of the Parquet output |
| `producer/replay.py` | Replay of historical trades into Kafka at a chosen speed, multi-symbol interleaving, summary JSON |
| `producer/disorder.py` | Optional disorder injection (simulated network jitter) for E3 |
| `producer/count_topic.sh` | Messages per partition of a topic |
| `streaming/features.py` | Shared bar logic: OHLCV, VWAP, buy/sell volume, signed volume, order-flow imbalance |
| `streaming/bars_job.py` | Streaming job: Kafka to 1-second and 1-minute bars in TimescaleDB, idempotent upserts, progress log, clean stop |
| `streaming/pipeline_config.py`, `config/pipeline.toml` | Configuration with file, environment and command-line precedence |
| `streaming/run_local.sh`, `streaming/reset_bars.sh` | Job launcher with the Kafka connector, clean state |
| `streaming/restart_test.sh` | Kill-and-restart test (checkpoint recovery, no duplicates) |
| `streaming/check_db.sh`, `streaming/check_bars.sh`, `streaming/latency_report.sh`, `streaming/check_rv.py`, `streaming/kafka_console.py` | Checks of the stored bars against DuckDB, latency report, volatility check, console consumer |
| `batch/bars_batch.py` | Spark batch job computing the same bars from Parquet |
| `batch/bars_duckdb.py` | DuckDB baseline computing the same bars |
| `batch/consistency.py` | Consistency test: streaming vs Spark batch vs DuckDB |
| `bench/run.py`, `bench/metrics.py`, `bench/offsets.py`, `bench/sampler.py` | Benchmark harness: clean repetitions, end detection, throughput, latency, CPU, memory, consumer lag |
| `bench/batch_run.py` | Spark batch vs DuckDB benchmark on growing volumes |
| `bench/experiments.sh` | Exact commands of every experiment |
| `analysis/signal_dataset.py` | Minute-level signal dataset (OFI, contemporaneous and forward returns, no look-ahead) |
| `analysis/signal_study.py`, `analysis/signal_oos.py` | Daily IC, deciles, walk-forward test with costs |
| `analysis/plot_experiments.py` | All figures from the summary CSVs |
| `tests/` | Unit and integration tests (pytest) |
