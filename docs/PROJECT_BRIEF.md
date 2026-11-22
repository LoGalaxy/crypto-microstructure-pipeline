# Project Brief: Crypto Market Microstructure Pipeline

> COMP4651 Cloud Computing and Big Data Systems, 2026 course project (*Wide* route)
> Repository: `crypto-microstructure-pipeline` (private until the deadline)
> This document is the single entry point for every group member.

---

## Contents

1. [Key dates and grading](#1-key-dates-and-grading)
2. [What we are building](#2-what-we-are-building)
3. [Finance in five minutes](#3-finance-in-five-minutes)
4. [Architecture and technologies](#4-architecture-and-technologies)
5. [What we evaluate](#5-what-we-evaluate)
6. [Repository layout](#6-repository-layout)
7. [How we work: tasks, NOTES.md, Git](#7-how-we-work-tasks-notesmd-git)
8. [Getting set up](#8-getting-set-up)
9. [The full task list](#9-the-full-task-list)
10. [Pitfalls to avoid](#10-pitfalls-to-avoid)
11. [Glossary](#11-glossary)

---

## 1. Key dates and grading

| Milestone | Date | Notes |
|---|---|---|
| Presentation slides | **8 Nov 2026, 23:59** | Submitted on Canvas |
| Oral presentation | **17 Nov 2026** (check our session) | 10–12 min + 3 min Q&A, **everyone speaks equally** |
| Report + source code | **1 Dec 2026, 23:59** | PDF report + ZIP of the code on Canvas |

Late submissions lose 10% of the item's grade per day (maximum 3 days).

The project is **20% of the course grade**:

| Deliverable | Weight | What matters |
|---|---|---|
| Report | 10% | ≤ 5,000 words, single column, ≥ 10 pt font. Motivation, design, implementation, experiments, conclusions, limitations |
| Source code | 5% | Working, non-trivial code; clearly state which parts are reused and which we developed; reproducible setup |
| Presentation | 5% | 80% **individual** (clarity), 20% group (Q&A) |

**Wide route requirements (from the official guidelines):** at least three technologies with meaningful roles working together in a functioning service; public data; performance analysed across multiple workloads or scenarios (throughput, latency, resource use); explain the effect of design choices and the limitations.

> Because the presentation is graded individually and anyone can be asked about any part, **every member must understand the whole system**, not only their own tasks.

---

## 2. What we are building

**Problem.** Crypto exchanges such as Binance record millions of trades per day. Quantitative traders turn this raw stream into short-term indicators (*features*) in real time. This is a big-data systems problem: high volume, low latency, and correctness requirements (results must not depend on the order in which messages happen to arrive).

**Our system.** We replay historical Binance trades through a streaming pipeline that computes market features in real time, stores them, and displays them on a live dashboard. A batch path computes the same features on the full history, both to verify correctness and to compare engines.

**Our questions.**

1. How much load can the pipeline sustain, and where does it saturate?
2. How does it scale with Kafka partitions and Spark cores?
3. What is the trade-off between result freshness and completeness (Spark trigger and watermark)?
4. At what data volume does distributed Spark beat a single-node engine (DuckDB)?
5. *(Bonus)* Does the order-flow imbalance feature predict next-minute returns, and does it survive transaction costs?

---

## 3. Finance in five minutes

You only need these ideas. A longer French guide exists in `docs/GUIDE.md`.

- **Pair**: `BTCUSDT` means Bitcoin priced in USDT (a token worth about 1 US dollar). A price of 65,000 means 1 BTC costs 65,000 USDT.
- **Return**: the relative price change, usually as a log-return `ln(P_t / P_{t-1})`. We study returns, not prices.
- **Basis point (bp)**: 0.01%. Short-term price moves are a few bp; trading fees are about 10 bp per side.
- **Order book**: the list of waiting orders. *Bids* are buyers waiting, *asks* are sellers waiting.
- **Maker vs taker**: in every trade, one side was **waiting** in the book (the **maker**) and the other side **arrived and accepted** the price (the **taker**, or **aggressor**). Either one can be the buyer or the seller.
- **Why it matters**: the taker is in a hurry, so the taker's side reveals pressure. Many aggressive buyers push the price up.
- **Binance encoding**: each trade has `is_buyer_maker`.
  - `true` → the buyer was waiting, so the **seller was the aggressor** → aggressive sell → signed volume `−qty`
  - `false` → the **buyer was the aggressor** → aggressive buy → signed volume `+qty`
- **Order Flow Imbalance (OFI)** over a time window:
  `OFI = (aggressive buy volume − aggressive sell volume) / total volume`, between −1 and +1.
- **OHLCV bar**: Open, High, Low, Close, Volume of all trades in a window. Open and close are the first and last trade **by event time**.
- **VWAP**: volume-weighted average price, `sum(price × qty) / sum(qty)`.
- **Realized volatility**: `sqrt(sum of squared returns)` over a window; measures how much the price moves.
- **Information Coefficient (IC)**: rank (Spearman) correlation between a signal and the future return. In finance, an IC of a few hundredths is already meaningful.
- **Decile analysis**: sort all minutes by OFI, split them into 10 equal groups, compute the average next-minute return of each group. A rising staircase from group 1 to group 10 means the signal carries information.
- **Look-ahead bias**: accidentally using information that was not yet available at decision time. The target return must start **strictly after** the signal window ends.
- **Transaction costs**: a round trip (buy then sell) costs about 20 bp. A signal that predicts a 2 bp move is real but not profitable. Showing this honestly is a good result.

---

## 4. Architecture and technologies

```
Binance files ─► Parquet ─► Replay producer ─► Kafka ─► Spark Structured Streaming ─► TimescaleDB ─► Grafana
(historical)    (storage)   (speed ×1…max)     (log)    (windowed features)            (time series)   (dashboards)
                   │
                   └─► Spark batch + DuckDB baseline (same features, full history) ─► consistency check, signal study
```

| Component | Role in the project |
|---|---|
| **Binance public data** (`data.binance.vision`) | Free historical `aggTrades` files (CSV in ZIP), one per pair per day |
| **Parquet** | Columnar, compressed storage of the raw trades, partitioned by `symbol=…/date=…/` |
| **Replay producer** (Python) | Reads Parquet in event-time order and sends trades to Kafka at a chosen speed. It is our **load generator** |
| **Apache Kafka** | Durable message log between producer and Spark. Topic `trades`, message key = symbol (keeps per-symbol ordering) |
| **Spark Structured Streaming** | Computes features in event-time windows (1 s, 1 min) with a watermark for late data; writes each micro-batch to the database |
| **TimescaleDB** | PostgreSQL extension for time series (hypertables, `time_bucket`); stores bars, features and latency measurements |
| **Grafana** | Live dashboards on top of TimescaleDB |
| **Spark batch + DuckDB** | Same features on the full Parquet history: correctness check and single-node baseline |
| **Docker Compose** | Starts the whole stack with one command; a cloud VM is used for scaling experiments |

### Streaming concepts you must know

- **Event time vs processing time**: we always aggregate on the time the trade happened, never on the time Spark received it.
- **Tumbling window**: fixed, non-overlapping windows (e.g. each minute). Used for bars.
- **Sliding window**: overlapping windows (e.g. 5 minutes, advancing every minute). Used for volatility.
- **Watermark**: how long Spark waits for late data before finalising a window. Longer = more complete but higher latency and more memory.
- **Trigger**: how often a micro-batch runs. Shorter = fresher results, more overhead.
- **Output mode `append`**: a window is emitted once, after the watermark passes.
- **Checkpoint**: Spark saves its Kafka offsets and state, so it restarts without losing or duplicating data.
- **`foreachBatch`**: lets us write each micro-batch to TimescaleDB as a normal batch DataFrame.

### Measuring latency during replay

Event times are historical, so `now − event_time` is meaningless. We add our own timestamps: `t_produce` (producer), `t_spark` (start of micro-batch), `t_write` (after the database write). End-to-end latency = `t_write − t_produce`, measured from the last message of each window.

---

## 5. What we evaluate

| # | Question | Variable | Metrics |
|---|---|---|---|
| E1 | Maximum sustainable load | Replay speed | Throughput, end-to-end latency (p50/p95/p99), consumer lag |
| E2 | Scaling | Spark cores; Kafka partitions | Throughput, speedup |
| E3 | Freshness vs completeness | Trigger interval, watermark | Latency vs % of late data dropped |
| E4 | When does Spark pay off? | Data volume (1 day → months) | Runtime: Spark batch vs DuckDB |
| E5 | Is the signal useful? | Horizon, fees | IC per day, decile returns, out-of-sample, net of costs |

**Method rules:** change one variable at a time; exclude the warm-up period; 3 to 5 repetitions per configuration with error bars; report percentiles, not just averages; record CPU and memory; record the exact configuration of each run; generate all figures from scripts.

---

## 6. Repository layout

| Folder / file | Contents |
|---|---|
| `ingest/` | Binance download script and CSV → Parquet conversion |
| `producer/` | Kafka replay producer |
| `streaming/` | Spark Structured Streaming job |
| `batch/` | Spark batch job and DuckDB baseline |
| `bench/` | Benchmark harness (runs experiments, collects metrics) |
| `analysis/` | Signal study and plotting scripts |
| `infra/` | `docker-compose.yml`, TimescaleDB SQL, Grafana dashboards |
| `tests/` | Unit and consistency tests (`pytest`) |
| `docs/` | This brief, the French guide, the task plan |
| `results/` | Experiment CSVs and figures (committed) |
| `data/` | Local raw and Parquet data (**never committed**, see `.gitignore`) |
| `NOTES.md` | Shared project log (see below) |
| `requirements.txt` | Python dependencies (committed). The `.venv/` folder is not committed |

---

## 7. How we work: tasks, NOTES.md, Git

### 7.1 Why the work is split into 2–4 hour tasks

The whole project (about 85 to 105 hours) is cut into small tasks of **2 to 4 hours** each. Every task has:

- an **ID** (T01, T02…) used in commits and notes;
- an **estimated duration**;
- a **priority**: **P1** = required for the grade, **P2** = bonus;
- **dependencies** (column "After"): never start a task before its dependencies are done;
- a **done criterion** that can be checked objectively ("rows appear in the table"), not a vague goal ("streaming works").

This means **anyone can pick up a task occasionally**, in a single evening, without understanding everything first, and without blocking the others. One member (the code lead) does most of the coding; others are welcome to take tasks whenever they have time.

### 7.2 How to take a task

1. Open the task list in [section 9](#9-the-full-task-list) (also kept in `docs/TASKS.md`).
2. Pick a task whose dependencies are all ticked.
3. **Claim it** before starting: post in the group chat ("I'm taking T18") and write your name in the task row of `docs/TASKS.md`. This prevents two people doing the same work.
4. Create a branch named after the task: `git checkout -b T18-duckdb-baseline`.
5. Do the work until the **done criterion** is met. If you exceed the estimate by more than 50%, stop and tell the group: the task may need re-cutting.
6. Commit with the task ID in the message: `T18: DuckDB baseline for 1-min bars`.
7. Open a Pull Request to `main`; the code lead reviews and merges.
8. Tick the box in `docs/TASKS.md` and add an entry to `NOTES.md`.

If you cannot finish a claimed task, say so and push your partial work on the branch with a note: someone else can continue.

### 7.3 What `NOTES.md` is and why it matters

`NOTES.md` (at the repository root, in English) is the **shared project log**. Everyone writes a short entry at the end of every work session. It has three purposes:

1. **Resume quickly**: anyone can see where the project stands and what comes next.
2. **Coordinate**: members see progress without asking.
3. **Write the report**: decisions, problems and their solutions are exactly what the *implementation* and *limitations* sections need. Without notes, these details are forgotten by December.

It has two parts:

```markdown
# Project log

## Decisions and findings
<!-- Facts that affect later work. Keep this list short and current. -->
- 2026-11-07: Python 3.11 chosen for compatibility with PySpark 3.5.
- 2026-11-10: Binance aggTrades `time` field is in <ms or µs>; verified on BTCUSDT 2026-xx-xx.

## Sessions

### 2026-11-07 — T01 (name)
Done: repository created, folder structure, .gitignore, Python 3.11 environment.
Blocked: first venv used the wrong Python version; recreated with uv.
Next: T02 (Kafka in Docker Compose).
Time spent: 1h30 (estimated 2h).
```

Four lines per session: **Done**, **Blocked** (and how it was solved: the most valuable line), **Next**, **Time spent** vs estimate. Five minutes is enough; style does not matter.

### 7.4 Git conventions

- `main` must always run. Work on a branch per task, merge through a Pull Request.
- Commit messages start with the task ID: `T13: add VWAP and OFI to streaming job`.
- Never commit data, `.venv/`, checkpoints or secrets (`.env`).
- Pull before you start: `git pull origin main`.

---

## 8. Getting set up

1. **Tools**: Git, **Python 3.11**, Docker Desktop. On Windows, use **WSL2 (Ubuntu)** and work in its terminal. PySpark also needs **Java 17**.
2. **Clone** the repository and enter it: `git clone <repo-url> && cd crypto-microstructure-pipeline`
3. **Python environment** (easiest with `uv`, which installs Python 3.11 alongside your system Python without replacing it):
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh     # then reopen the terminal
   uv python install 3.11
   uv venv --python 3.11
   source .venv/bin/activate                           # every new terminal
   uv pip install -r requirements.txt
   python -c "import pyspark, duckdb, confluent_kafka; print('ok')"
   ```
4. **Infrastructure** (once T02–T03 are done): `docker compose -f infra/docker-compose.yml up -d`
5. Read `NOTES.md` to see the current state.

All commands are run **from the repository root** unless stated otherwise.

---

## 9. The full task list

Tick `[x]` and write your name when done. Totals: about **83 h for P1**, **104 h including P2**. If behind schedule, drop P2 tasks in this order: T32, T27, T14, T21, T26b.

### Phase 0: slides (8 Nov)

| ✓ | ID | Task | Owner | Done when |
|---|---|---|---|---|
| [ ] | T00 | Complete the PowerPoint (group number, names, status slide) and submit on Canvas | group | Submitted before 23:59 |
| [ ] | T00b | Ask the TA whether slides can be updated for the oral | any | Answer recorded in `NOTES.md` |

### Phase 1: minimal end-to-end pipeline (9 → 16 Nov)

**Goal:** one trade read from a Binance file appears, aggregated, in a Grafana chart. Ugly is fine.

| ✓ | ID | Task | Hours | Prio | After | Done when |
|---|---|---|---|---|---|---|
| [ ] | T01 | GitHub repo, folder structure, `.gitignore`, Python 3.11 env, `requirements.txt`, `NOTES.md` | 2 | P1 | — | Repo online, members invited, imports work |
| [ ] | T02 | `infra/docker-compose.yml` with Kafka (KRaft mode, no ZooKeeper); create topic `trades` | 3 | P1 | T01 | A message sent with the Kafka CLI is read back by a consumer |
| [ ] | T03 | Add TimescaleDB and Grafana to Compose; minimal PySpark job reading Kafka (`spark-sql-kafka` package) | 3–4 | P1 | T02 | `docker compose up` starts everything; Spark prints a Kafka message to the console |
| [ ] | T04 | Download script for Binance `aggTrades` (1 day, BTCUSDT); inspect header, `time` unit (ms or µs), types | 2–3 | P1 | T01 | Re-runnable script; schema and time unit written in `NOTES.md` |
| [ ] | T05 | CSV → Parquet conversion, typed schema, partitioned `symbol=…/date=…/` | 2–3 | P1 | T04 | DuckDB reads the Parquet; row count equals the CSV |
| [ ] | T06 | Replay producer v1: read Parquet sorted by time, send JSON to Kafka with key = symbol, max speed | 3 | P1 | T02, T05 | Messages in topic = rows in file |
| [ ] | T07 | Streaming v1: read Kafka, parse JSON, build `event_time`, 1-min OHLCV with `min_by`/`max_by`, console sink | 3–4 | P1 | T03, T06 | Plausible bars printed (prices, dates) |
| [ ] | T08 | TimescaleDB hypertable `bars_1m` + `foreachBatch` JDBC write + checkpoint | 3–4 | P1 | T07 | `SELECT count(*)` > 0 |
| [ ] | T09 | Grafana data source + price/volume dashboard; screenshot for the oral | 2 | P1 | T08 | Chart updates during a replay |
| [ ] | T10 | Unit tests on a hand-written mini dataset: `is_buyer_maker` sign, open/close by event time, VWAP, OFI | 2–3 | P2 | T07 | `pytest` passes; flipping the sign makes a test fail |
| [ ] | T11 | Oral preparation: update status slide, timed rehearsal (≤ 12 min), likely questions | 2–3 | P1 | T09 | Full rehearsal under 12 min, ~3 min per person |

### Phase 2: complete system (17 → 23 Nov)

**Goal:** all features, batch path, baseline, latency measurement, cloud deployment. At the end, an experiment can be launched.

| ✓ | ID | Task | Hours | Prio | After | Done when |
|---|---|---|---|---|---|---|
| [ ] | T12 | Producer v2: speed factor (×1, ×10, ×100, max), multiple symbols, `t_produce` field, CLI arguments | 3 | P1 | T06 | At ×10, one hour of data replays in about 6 minutes |
| [ ] | T13 | All window features: VWAP, signed volume, normalised OFI, trade count; 1 s and 1 min windows | 3 | P1 | T08 | Columns present in the database for both window sizes |
| [ ] | T14 | Realized volatility over a 5-min sliding window (if too complex in streaming, a TimescaleDB view over 1 s bars) | 2–3 | P2 | T13 | Positive, plausible values; choice documented |
| [ ] | T15 | Latency instrumentation: `t_spark`, `t_write`; `latency` table | 3 | P1 | T12, T13 | `t_write − t_produce` computable in SQL for every window |
| [ ] | T16 | Trigger, watermark and output mode in a config file; restart-from-checkpoint test | 3 | P1 | T13 | After stop and restart: no gaps, no duplicates |
| [ ] | T17 | Move feature logic into a shared module; Spark **batch** job computing the same features from Parquet | 3–4 | P1 | T13 | Table `bars_1m_batch` produced |
| [ ] | T18 | DuckDB baseline: same features in SQL on the same Parquet | 3 | P1 | T05 | Same schema as the batch output, for 1 day |
| [ ] | T19 | Consistency test: streaming = Spark batch = DuckDB, window by window (float tolerance) | 3 | P1 | T16, T17, T18 | Script reports 0 differences, or differences explained by the watermark |
| [ ] | T20 | Download and convert the large dataset: 2–4 symbols, several weeks to months (runs in background) | 2–3 | P1 | T05 | Total size and row count written in `NOTES.md` |
| [ ] | T21 | Full Grafana dashboard: OFI, latency p50/p95, consumer lag | 2 | P2 | T15 | Dashboard JSON exported to `infra/` |
| [ ] | T22 | Cloud: VM (or managed Spark), **budget alert**, Docker, deploy the stack | 3–4 | P1 | T16 | Pipeline runs on the VM; steps in the README |
| [ ] | T23 | Benchmark harness: run a configuration N times from parameters, wait for completion, write metrics to CSV | 4 | P1 | T15 | `python bench/run.py --speed max --partitions 4 --reps 3` writes a CSV |
| [ ] | T24 | Resource and lag collection during runs: CPU/memory (`docker stats`), Kafka consumer lag | 2–3 | P1 | T23 | CPU, memory and lag columns in the harness CSV |

### Phase 3: experiments and signal study (24 → 28 Nov)

**Shut down the cloud VM after every session.**

| ✓ | ID | Task | Hours | Prio | After | Done when |
|---|---|---|---|---|---|---|
| [ ] | T25 | **E1** saturation: increase replay speed until lag explodes | 3 | P1 | T22, T24 | CSV + maximum sustainable throughput |
| [ ] | T26 | **E2** scaling: Spark cores 1, 2, 4, 8 with fixed partitions | 3 | P1 | T25 | CSV + speedup |
| [ ] | T26b | E2b: Kafka partitions 1, 2, 4, 8 | 2 | P2 | T26 | CSV |
| [ ] | T27 | **E3** trigger and watermark: latency vs % of late data dropped | 3 | P2 | T19, T24 | CSV + trade-off in 3 sentences |
| [ ] | T28 | **E4** Spark batch vs DuckDB by volume (1 day, 1 week, 1 month, all) | 3 | P1 | T17, T18, T20 | CSV + crossover point (or its absence, explained) |
| [ ] | T29 | Plotting script: one clean figure per experiment with error bars, into `results/figures/` | 3 | P1 | T25, T26, T28 | Figures regenerated automatically from the CSVs |
| [ ] | T30 | Signal dataset: OFI of minute `t` joined with the return of `t+1`; **look-ahead test** | 3 | P1 | T17 | Table ready + a test that fails if the join is shifted the wrong way |
| [ ] | T31 | Spearman IC per day + decile analysis + chart | 3 | P1 | T30 | Mean IC, share of positive days, decile chart |
| [ ] | T32 | In-sample / out-of-sample (walk-forward) split + returns net of ~20 bp round-trip costs | 3 | P2 | T31 | Gross vs net table; honest conclusion |
| [ ] | T33 | Save all CSVs to the repo, **delete the VM**, check the bill | 1–2 | P1 | T25–T32 | No cloud resources left running |

### Phase 4: finalisation (28 Nov → 1 Dec)

| ✓ | ID | Task | Hours | Prio | After | Done when |
|---|---|---|---|---|---|---|
| [ ] | T34 | Final README: architecture diagram, one-command setup, how to reproduce experiments, key figures | 3 | P1 | T29 | A teammate follows it without help |
| [ ] | T35 | Code clean-up + table "reused components vs developed by the group" | 2–3 | P1 | T33 | Table handed to the report writers |
| [ ] | T36 | Reproduce from a fresh clone, build the Canvas ZIP, tag `v1.0` | 2 | P1 | T34, T35 | ZIP tested; tag on GitHub |

### Report tasks (in parallel)

The report is **≤ 5,000 words** (excluding references), single column, ≥ 10 pt. Write it progressively; do not wait for the last weekend. Do not reuse content from last year's sample report (format reference only).

| ✓ | ID | Task | When | After | Done when |
|---|---|---|---|---|---|
| [ ] | R1 | Motivation, background and related work (stream processing, market microstructure, OFI) | from 17 Nov | — | Draft section with references |
| [ ] | R2 | Design: architecture, technology choices and why | 18–23 Nov | T13, T16 | Draft section with diagram |
| [ ] | R3 | Implementation: components, reused vs developed table | 23–28 Nov | T35 | Draft section |
| [ ] | R4 | Experimental setup: protocol, environment, configurations | 24–28 Nov | T23 | Draft section |
| [ ] | R5 | Results and analysis: figures, interpretation, effect of design choices | 28–30 Nov | T29, T31 | Draft section |
| [ ] | R6 | Limitations, conclusion, references | 29–30 Nov | R5 | Draft section |
| [ ] | R7 | Full cross-review, word count, PDF export | 30 Nov | R1–R6 | Final PDF |

**Knowledge sharing:** the code lead gives a 30-minute demo to the group after T09 and after T19, so everyone can answer questions at the oral.

---

## 10. Pitfalls to avoid

| Pitfall | Consequence | Prevention |
|---|---|---|
| Wrong sign for `is_buyer_maker` | OFI inverted, wrong conclusions | Unit test on a known example (T10) |
| Timestamp unit (ms vs µs) | Absurd dates, empty windows | Check a few rows first (T04) |
| `first`/`last` in streaming aggregations | Open/close depend on arrival order | Use `min_by`/`max_by` on `event_time` |
| Target overlapping the signal window | Look-ahead bias, results too good | Target starts after the window; dedicated test (T30) |
| Random train/test split | Future leaks into the past | Split by time only |
| Ignoring fees | "Profitable" signal that loses money | Always report net results |
| One run per configuration | Unreliable numbers | 3–5 repetitions with error bars |
| Unfair Spark vs DuckDB comparison | Biased conclusion | Same data, same machine, verified identical outputs |
| Too much data too early | Slow iteration, cloud costs | Develop on one day; scale up later |
| Cloud VM left running | Unexpected bill | Budget alert; delete after each session |
| Committing `data/` or `.venv/` | Huge repository | Check `git status` before every commit |

---

## 11. Glossary

| Term | Meaning |
|---|---|
| Aggressor / taker | The side that arrived and accepted a waiting price, triggering the trade |
| Maker | The side whose order was waiting in the order book |
| Ask / bid | Price at which someone waits to sell / to buy |
| Spread | Best ask minus best bid |
| bp (basis point) | 0.01% |
| OHLCV | Open, High, Low, Close, Volume of a window |
| VWAP | Volume-weighted average price |
| OFI | Order flow imbalance: (aggressive buy − aggressive sell volume) / total volume |
| IC | Information coefficient: rank correlation between signal and future return |
| Decile | One tenth of a sorted dataset |
| Look-ahead bias | Using information not yet available at decision time |
| Walk-forward | Repeated train-on-past, test-on-next-period evaluation |
| Event time | When the trade happened |
| Watermark | Maximum lateness tolerated before a window is finalised |
| Trigger | How often Spark runs a micro-batch |
| Micro-batch | Small batch of new data processed at each trigger |
| Checkpoint | Saved streaming progress (offsets and state) |
| Topic / partition / offset | Kafka: named stream / unit of parallelism and ordering / position of a message |
| Consumer lag | Messages in Kafka not yet read by the consumer |
| Hypertable | TimescaleDB table automatically partitioned by time |
| p50 / p95 / p99 | Percentiles of a distribution (median, tail) |
| Throughput | Amount processed per unit of time |
| Speedup | Time on 1 core / time on N cores |
| Replay | Sending historical data as if it were arriving live |
