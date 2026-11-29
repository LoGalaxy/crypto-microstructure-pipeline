# Crypto Market Microstructure Pipeline

A streaming pipeline that turns historical Binance trades into live order-flow features.
A replay producer sends every trade to **Kafka** at a chosen speed. A **Spark Structured
Streaming** job computes 1-second and 1-minute bars (OHLCV, VWAP, buy/sell volume,
order-flow imbalance) with event-time windows and a watermark, and upserts them into
**TimescaleDB**. **Grafana** shows them live. The same feature code also runs as a Spark
batch job, and a **DuckDB** baseline checks it independently.

On this pipeline we measure:
- where a single machine saturates;
- how it scales with cores and topic partitions;
- the freshness-versus-completeness trade-off of the watermark;
- when Spark batch is worth it against DuckDB.

Finally, we test whether the minute order-flow imbalance predicts the next return.

COMP4651 course project (HKUST, 2026), Group 13. Background, finance primer and task plan:
[docs/PROJECT_BRIEF.md](docs/PROJECT_BRIEF.md). Log of every decision and measured number:
[NOTES.md](NOTES.md). Reused versus developed components:
[docs/REUSED_VS_DEVELOPED.md](docs/REUSED_VS_DEVELOPED.md).

## Architecture

```mermaid
flowchart LR
    B["Binance public data<br/>daily aggTrades ZIP + SHA-256"] -->|ingest/build_dataset.py| P[("Parquet<br/>symbol= / date=")]
    P -->|producer/replay.py<br/>speed x1 ... max, key = symbol| K[["Kafka topic trades<br/>(KRaft, 4 partitions)"]]
    K -->|Structured Streaming<br/>event-time windows, watermark| S["streaming/bars_job.py<br/>1 s and 1 min queries"]
    S -->|foreachBatch upsert| T[("TimescaleDB<br/>bars_1s, bars_1m,<br/>batch_metrics, views")]
    T --> G["Grafana<br/>Market pipeline dashboard"]
    P -->|batch/bars_batch.py| SB["Spark batch bars"]
    P -->|batch/bars_duckdb.py| D["DuckDB bars"]
    SB --> C{"batch/consistency.py"}
    D --> C
    T --> C
    SB --> A["analysis/<br/>signal study"]
```

The bar logic lives in one module, `streaming/features.py`, used by both the streaming
and the batch jobs. Spark checkpoints combined with idempotent upserts (primary key
`(symbol, window_start)`) give effectively exactly-once bars after a crash.
`streaming/restart_test.sh` checks this.

## Technologies

| Component | Version | Role |
|---|---|---|
| Apache Kafka (KRaft) | 3.9.0 | Durable, partitioned log of trades; replay target |
| Apache Spark / PySpark | 3.5.9 | Structured Streaming job (micro-batches, watermark, checkpoints) and batch job |
| TimescaleDB (PostgreSQL 16) | 2.17.2 | Hypertables of bars, latency and realized-volatility views |
| Grafana | 11.3.0 | Live dashboard, provisioned from the repository |
| DuckDB | 2.0.0 | Single-machine baseline (E4) and reference checks |
| PyArrow, pandas, SciPy, Matplotlib | see `requirements.txt` | Parquet, analysis, figures |
| Docker Compose, Java 17, Python 3.11 | | Local stack and runtime |

Exact versions of the Python packages are pinned in `requirements.txt`.

## Data

The data is Binance spot **aggTrades** from [data.binance.vision](https://data.binance.vision):
one row per aggregated trade, with a microsecond timestamp. Each daily file is verified
against its published SHA-256, converted to typed Parquet partitioned by symbol and date,
and validated (contiguous trade ids, ordered times, rows inside the day). The raw files are
then deleted.

| Set | Days | Trades (aggTrades) | Parquet |
|---|---|---|---|
| BTCUSDT + ETHUSDT | 2026-08-01 to 2026-11-01 (93 days) | 138,632,798 | 1.66 GB |
| 6 more symbols (SOL, BNB, XRP, DOGE, ADA, LINK) | 2026-11-01 | 504,837 | |

2026-11-01 is a quiet Sunday (650,656 BTCUSDT + ETHUSDT trades). 2026-08-21 is the busiest
day of the period (4,621,372 trades). Data is never committed; the commands below rebuild it.

## Quick start

Requirements: Docker (with Compose), Java 17, Python 3.11, about 2.5 GB of free disk.

```bash
# 1. Environment
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Stack: Kafka, TimescaleDB, Grafana (ports bound to 127.0.0.1)
docker compose -f infra/docker-compose.yml up -d
./infra/check_services.sh          # prints "All services OK"; if not, wait a few seconds and run it again
./infra/create_topics.sh           # topic trades, 4 partitions
./infra/apply_sql.sh               # tables, hypertables and views

# 3. Data: one day of BTCUSDT + ETHUSDT (about 10 MB of Parquet)
python ingest/build_dataset.py --symbols BTCUSDT ETHUSDT --start 2026-11-01 --end 2026-11-01 --delete-raw

# 4. Streaming job (terminal 1; defaults from config/pipeline.toml)
./streaming/run_local.sh streaming/bars_job.py

# 5. Replay 10 minutes of market at x10 (terminal 2), then check the bars
python producer/replay.py --symbols BTCUSDT ETHUSDT --start 2026-11-01 --end 2026-11-01 --minutes 10 --speed 10
./streaming/check_db.sh BTCUSDT 2026-11-01
```

Dashboard: <http://localhost:3000> (admin / admin), then Dashboards, Pipeline, Market
pipeline. The saved time range is 2026-11-01 UTC.

To start again from a clean state, run `./streaming/reset_bars.sh` and `./infra/reset_topic.sh trades 4`.
To stop everything, run `docker compose -f infra/docker-compose.yml down`.

Settings of the streaming job are in `config/pipeline.toml`. Command-line options override
the file, and `PG_DSN` overrides the database DSN (see `.env.example`).

## Reproducing the experiments

The experiments need the full dataset:

```bash
python ingest/build_dataset.py --symbols BTCUSDT ETHUSDT --start 2026-08-01 --end 2026-11-01 --delete-raw
python ingest/build_dataset.py --symbols SOLUSDT BNBUSDT XRPUSDT DOGEUSDT ADAUSDT LINKUSDT \
    --start 2026-11-01 --end 2026-11-01 --delete-raw
```

The harness (`bench/run.py`) runs each configuration from a clean state, three times by
default:
1. Reset the topic, checkpoint and tables.
2. Start the job, then the producer.
3. Detect the end of the run and stop the job cleanly.
4. Append one row per repetition to `results/<experiment>.csv`, with throughput, latency
   percentiles, consumer lag, CPU and memory, completeness, the git commit and the machine.

Raw logs and time series go to `results/raw/` (not committed). The exact grid of every
experiment is in `bench/experiments.sh`:

```bash
./bench/experiments.sh e1     # E1 saturation: 2 days x 6 speeds + original cap (stack up, job stopped)
./bench/experiments.sh e2     # E2 scaling with Spark cores 1/2/4/8 (8 symbols)
./bench/experiments.sh e2b    # E2b scaling with topic partitions 1/2/4/8
./bench/experiments.sh e3     # E3 watermark x trigger with 10 % of the trades up to 20 s late
./bench/experiments.sh e4     # E4 Spark batch vs DuckDB on 1/7/31/93 days (stack not needed)
```

Signal study (E5) and figures:

```bash
python batch/bars_batch.py --symbols BTCUSDT ETHUSDT --start 2026-08-01 --end 2026-11-01 \
    --windows 1m --cores 8 --driver-memory 4g --out data/derived/bars_batch
python analysis/signal_dataset.py     # minute dataset + look-ahead check -> data/derived/signal
python analysis/signal_study.py       # daily IC, deciles -> results/signal/
python analysis/signal_oos.py         # walk-forward test with 20 bp per round trip -> results/signal/oos.csv
python analysis/plot_experiments.py   # every figure -> results/figures/ (PNG and PDF)
```

Correctness checks:
- `batch/consistency.py` compares streaming, Spark batch and DuckDB bars.
- `streaming/restart_test.sh` kills the job and restarts it.
- `streaming/check_bars.sh` and `streaming/check_rv.py` compare the stored bars and the
  realized-volatility view with DuckDB and pandas.

## Key results

All runs were on one laptop: Apple M3 (4 performance and 4 efficiency cores), 8 GB of RAM,
with Docker in its VM. Values are means of 3 repetitions unless stated; every number is in
`results/` and explained in `NOTES.md`.

### Streaming

| Experiment | Result |
|---|---|
| **E1 saturation** (BTCUSDT + ETHUSDT, trigger 1 s, cap 500k offsets) | Latency stays at **about 2 s** (p50 1.8–2.0 s) up to 15,139 rows/s on the quiet day (x2000) and 26,795 rows/s on the busy day (x500). The quiet day at x5000 (38,181 rows/s) reaches p50 2.4 s; the busy day at x1000 (53,474 msg/s offered) is saturated (median p50 9.5 s, from 3.1 to 48.5 s across repetitions). Under a backlog the job drains about 100,000 rows/s (1 s query) and 110,000–122,000 rows/s (1 min query). |
| **E1, original cap** (50,000 offsets per 5 s trigger) | The rate is pinned at **10,000 rows/s**: p50 32 s (quiet day) and 210 s (busy day). On the busy day **42.5 % of the trades are lost**: the global watermark is advanced by the partition that runs ahead inside a capped micro-batch. With the cap lifted, no E1 run lost a trade. |
| **E2 cores** (8 symbols, max speed) | 1 → 4 cores: speed-up **1.38x** (1 s query, 38,733 → 53,286 rows/s) and **2.33x** (1 min query); no gain from 4 to 8 cores. |
| **E2b partitions** (1 / 2 / 4 / 8, 8 cores) | No effect beyond run-to-run spread (54,900–63,500 rows/s). With key = symbol, only 5 of 8 partitions receive data. |
| **E3 watermark** (10 % of trades up to 20 s late, x10) | Trigger 1 s: the 1-second bars lose **2.51 %** (watermark 0 s), **1.48 %** (2 s) and **0** from 10 s, with p50 latency rising from 1.39 to 4.19 s (30 s). Trigger 5 s: no loss at any watermark, p50 7.1–10.1 s. Spark filters late rows against the *previous* batch's watermark, so the tolerance is the watermark plus one batch of event time. |

![E1 throughput](results/figures/e1_throughput.png)
![E1 latency](results/figures/e1_latency.png)
![E3 watermark](results/figures/e3_watermark.png)

### Batch: Spark vs DuckDB (E4)

Same bars (12,642,864 one-second and 267,840 one-minute bars for 93 days) from both
engines, 8 cores / 8 threads:

| Volume (BTCUSDT + ETHUSDT) | Trades | Spark local[8], total | DuckDB, total | Ratio |
|---|---|---|---|---|
| 1 day | 0.65 M | 8.72 s | 0.47 s | 18.6x |
| 7 days | 10.6 M | 16.66 s | 1.38 s | 12.1x |
| 31 days | 43.9 M | 41.11 s | 3.32 s | 12.4x |
| 93 days | 138.6 M | 118.92 s | 13.68 s | 8.7x |

DuckDB stays faster up to three months on one machine (about 10 M trades/s against 1.2 M
for Spark). The gap narrows as Spark's fixed costs are amortised. Spark's real advantage,
scaling out to several machines, is not tested here.

![E4](results/figures/e4_batch.png)

### Signal study (E5, 93 days)

Order-flow imbalance (OFI) is mostly **contemporaneous**: the daily Spearman IC with the
same-minute return is 0.62 (BTCUSDT) and 0.51 (ETHUSDT). For the **next minute**, the IC is
0.039 for BTCUSDT (t = 7.9, positive on 81 % of days) and zero for ETHUSDT.

In a monthly walk-forward test (long the top decile, short the bottom decile, held one
minute), BTCUSDT earns **0.21 bp gross per trade** (16,022 trades). With an assumed cost of
20 bp per round trip, that is **−19.8 bp net**. The effect is statistically real but about
100 times too small to trade as a taker.

![E5 deciles](results/figures/e5_deciles.png)

Other figures: `results/figures/` (E1 lag, E2, E2b, IC decay).

## Tests

```bash
python -m pytest        # 94 tests, about 15 s; Spark tests use a local session, no stack needed
```

They cover:
- **Features:** event time from microseconds, same-microsecond tie-break, window
  boundaries, VWAP, OFI.
- **Jobs:** streaming/batch/DuckDB equality on hand-made trades, the upsert SQL and the
  configuration precedence.
- **Watermark:** a real Spark run showing the previous-batch rule.
- **Tooling:** the benchmark metrics and end detection, the sampler, disorder injection,
  the dataset builder, the shell scripts, the signal dataset (no look-ahead), IC, the
  walk-forward split and the figures (byte-identical when redrawn).

## Repository structure

```
infra/        docker-compose.yml, topic and schema scripts, sql/ migrations, grafana/ provisioning, cloud/ VM guide
ingest/       download, checksum, CSV -> Parquet, validation, dataset builder
producer/     replay.py (paced replay into Kafka), disorder.py (late-trade injection)
streaming/    features.py (shared bar logic), bars_job.py (streaming job), checks and reports
batch/        bars_batch.py (Spark batch), bars_duckdb.py (DuckDB), consistency.py
bench/        run.py (harness), metrics.py, sampler.py, offsets.py, batch_run.py (E4), experiments.sh
analysis/     signal_dataset.py, signal_study.py, signal_oos.py, plot_experiments.py
config/       pipeline.toml (streaming job defaults)
results/      one CSV per experiment, consistency/, signal/, figures/
tests/        pytest suite
docs/         PROJECT_BRIEF.md, REUSED_VS_DEVELOPED.md, TASKS.md
NOTES.md      decisions, measured numbers, problems and fixes
```

## Limitations

- **One machine.** Kafka, TimescaleDB (inside the Docker VM), the producer and Spark share
  8 heterogeneous cores and 8 GB of RAM. Absolute numbers are specific to this laptop. E2
  shows that the speed-up stops at 4 cores but does not separate the causes (efficiency
  cores, shared CPU, the single-connection sink, symbol skew). No cloud or multi-node run
  was made; `infra/cloud/` describes how to repeat the experiments on a VM.
- **Replay, not a live feed.** Event-time pacing reproduces the market's timing, but not
  network effects. Disorder is injected synthetically (E3).
- **Trades only.** aggTrades have no order book, so OFI here is a trade-sign imbalance
  (aggressive buy minus sell volume), not the order-book OFI of Cont et al.
- **Append mode.** The last windows of a replay are never emitted, because the watermark
  stops when the data stops. Completeness is therefore measured on the trades older than
  the last minute.
- **Capped micro-batches with a global watermark can drop data** on a backlog (E1, original
  cap). Correctness runs and E1–E3 therefore lift the cap.
- **Cost assumption.** The signal test uses an assumed 20 bp per round trip, not measured
  fees and spreads, over three months of two symbols.
