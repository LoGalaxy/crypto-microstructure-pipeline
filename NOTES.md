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
  - Header row: no (the first line is already a trade)
  - Timestamp unit: microseconds (16 digits); first trade 2026-11-01 00:00:00.447 UTC, last trade 2026-11-01 23:59:58.999 UTC
  - is_buyer_maker values: True / False (capitalised); split 48.77% True (199,227) / 51.23% False (209,299)
  - Size: 35.3 MB CSV (35,342,537 bytes), 408,526 rows; on average 2.81 individual trades per aggTrade (1,147,208 trades, max 435)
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
- 2026-11-12: Full day BTCUSDT 2026-11-01: 1,439 bars (00:00-23:58 UTC), 0 duplicates; stop/restart test gives the same total. (Values re-measured on 2026-11-23 with the current job and default config: restart_test.sh BTCUSDT, kill -9 after 4 committed batches, identical fingerprint, 0 duplicates.)
- 2026-11-12: Kafka retention (24 h) silently deleted the replayed day: end offset stayed at 408,526 but the log start offset moved to the end, so "earliest" pointed past all data. Retention raised to 168 h; count_topic.sh now reports available messages (end - start).
- 2026-11-12: Grafana fully provisioned from the repo (data source uid "timescaledb", dashboards from infra/grafana/dashboards). (Wrong for the dashboard: corrected on 2026-11-29 below.) Grafana reaches the DB at timescaledb:5432 (container network), not localhost.
- 2026-11-12: Dashboard "Market pipeline": candlestick OHLC, trades per minute, pipeline stats. Time zone UTC and absolute range 2026-11-01 saved with the dashboard (data is historical).
- 2026-11-12: End-to-end demo: full day replayed and processed in ~48 s; dashboard fills live (5 s refresh). (Re-measured on 2026-11-23: BTCUSDT 2026-11-01 at max speed, job already running with the default config (50,000 offsets, 5 s trigger, 1 s + 1 min queries); replay 1.3 s, last bar written 48.1 s after the replay started, 9 non-empty batches per query.)
- 2026-11-13: Unit tests (pytest, tests/test_features.py) on hand-written trades: types and µs time unit, malformed messages dropped, producer/Spark JSON contract, open/close by event time with shuffled rows, same-microsecond tie-break, window boundaries, counts and volume, symbol separation, signed quantity.
- 2026-11-13: Mutation check: inverting the is_buyer_maker sign makes test_signed_quantity fail.
- 2026-11-14: Producer v2: replay clock (due = wall_start + (event - first_event) / speed), waits with producer.poll (serves callbacks), only for gaps > 1 ms; measures max lateness to detect when the producer itself is the bottleneck.
- 2026-11-14: Producer v2: replay clock (due = wall_start + (event - first_event) / speed); waits with producer.poll (serves delivery callbacks) only for gaps > 1 ms; reports effective speed-up and max lateness, to detect when the producer itself is the bottleneck.
- 2026-11-14: Messages now carry t_produce (epoch µs, wall clock at send time); TRADE_SCHEMA extended. perf_counter for durations, time.time_ns for timestamps.
- 2026-11-14: Multi-symbol replay interleaved by (time_us, symbol, agg_trade_id). ETHUSDT 2026-11-01: 242,130 aggTrades.
- 2026-11-14: Pacing accuracy: 10 min of BTCUSDT (2,656 msgs) at x10 -> 60.0 s wall time, effective speed-up 10.0x, max lateness 12.1 ms.
- 2026-11-14: Producer ceiling (max speed, MacBook, local Kafka): BTCUSDT + ETHUSDT full day, 650,656 msgs in 2.1 s -> ~308k msg/s, effective speed-up ~40,900x. Upper bound of the load generator for E1.
- 2026-11-14: Partitioning with key = symbol: ETHUSDT -> partition 0, BTCUSDT -> partition 3; partitions 1 and 2 unused. With few keys, partition usage depends on the key hash; E2 needs enough symbols to use all partitions.
- 2026-11-14: Pitfall: topic not reset between tests -> the 10-minute x10 test messages stayed in the topic and would be counted twice by Spark. Always reset topic + checkpoint + table before an end-to-end run.
- 2026-11-23: Repository moved out of the iCloud-synced Desktop to a local folder: "Optimize Mac Storage" evicted .venv files and made every import hang (it would also have distorted the benchmarks). The venv was recreated with uv and the same package versions.
- 2026-11-23: Baseline end-to-end on a pre-filled topic (BTCUSDT + ETHUSDT 2026-11-01, 650,656 msgs, job started after the replay, defaults 50,000 offsets / 5 s trigger / 10 s watermark): BTCUSDT 1,439 bars, 0 duplicates, counts equal DuckDB. ETHUSDT only 1,433 bars: besides 23:59 (expected), 11:26-11:31 were missing and 11:25 was partial, 605 trades dropped.
- 2026-11-23: Cause of the ETHUSDT loss (checked by mapping the offsets in the checkpoint to Parquet event times): maxOffsetsPerTrigger splits each micro-batch by message count across partitions, not by event time. On a backlog, BTCUSDT (partition 3) ran up to ~1.5 h of event time ahead of ETHUSDT (partition 0) within a batch. The watermark is global (max event time over all symbols - 10 s), so after batch 6 it stood at BTCUSDT 11:32:39 - 10 s and the lagging ETHUSDT rows of batch 7 (from 11:25:17) were dropped as late. Only batch 7 was affected.
- 2026-11-23: Decision: keep the design (global watermark, rate cap) and treat the backlog case as a measured finding for the report and E3. Every run records numRowsDroppedByWatermark (T15 progress log). Correctness runs (T13 check, T19) start the job before the producer with the cap lifted (--max-offsets 1000000), so micro-batches cut all partitions at about the same event time.
- 2026-11-23: T13 features in ohlcv_bars (still one function shared by streaming and batch): quote_volume = sum(price * quantity), vwap = quote_volume / volume, buy_volume / sell_volume (aggressor side from is_buyer_maker), signed_volume = buy - sell, ofi = signed_volume / volume, max_t_produce = max(t_produce) (null in batch input, which has no t_produce). Column order in features.BAR_COLUMNS.
- 2026-11-23: One Spark application, one streaming query per window size (bars_1s, bars_1m), each with its own Kafka source, checkpoint (checkpoints/bars_1s, checkpoints/bars_1m) and table; spark.streams.awaitAnyTermination(). Each query reads the topic independently (two Kafka consumers): simple and isolated, at the cost of reading and parsing every message twice. Upsert SQL built from the column list and table name.
- 2026-11-23: bars_1s is a hypertable with 1-hour chunks (up to 86,400 rows per symbol and day); the new columns on bars_1m are nullable (rows written before migration 002 have none).
- 2026-11-23: End-to-end T13 (live run, cap lifted, 10 s watermark): bars_1m 1,439 bars per symbol (00:00-23:58) for both BTCUSDT and ETHUSDT, so no ETHUSDT loss in this mode; bars_1s 77,469 BTCUSDT and 50,388 ETHUSDT bars (00:00:00-23:59:48), against 77,478 and 50,395 non-empty seconds in the Parquet: the last 9 / 7 seconds are withheld by the watermark (last event 23:59:59.52, watermark 23:59:49.52). 0 duplicates in both tables.
- 2026-11-23: BTCUSDT 1-minute bars 03:17, 12:00 and 21:45: open, high, low, close, counts, VWAP (6 decimals), buy/sell volume (8 decimals) and OFI (6 decimals) identical to the DuckDB recomputation (streaming/check_bars.sh, now also computing these features and accepting a window size).
- 2026-11-23: Bar latency (view bar_latency) = written_at - max_t_produce, in ms, per bar of bars_1s and bars_1m: time from the producer sending the last trade of the window to the bar row being written. It includes by design the wait for the watermark to pass the window end and the trigger interval. written_at is now() of the upsert transaction (DB clock in the Docker VM), t_produce the host wall clock (same machine). The view column is named bar_table ("table" is a reserved word).
- 2026-11-23: batch_metrics: one row per micro-batch and query (n_rows = bars upserted, started_at when foreachBatch starts, finished_at after the bar commit, duration_ms), written by the sink in a second short transaction after the commit; empty batches are recorded with n_rows = 0. Key (query_name, batch_id): a batch re-executed after a restart overwrites its row. reset_bars.sh also truncates it.
- 2026-11-23: Spark progress is logged with a StreamingQueryListener (--progress-log file.jsonl): one JSON line per event (started / progress / idle / terminated); progress lines are Spark's full progress JSON (batchId, numInputRows, rates, durationMs, eventTime.watermark, stateOperators, source offsets) plus logged_at_us.
- 2026-11-23: Watermark semantics in Spark 3.5 (verified with a unit test): late input is filtered against the watermark of the previous micro-batch, while state eviction uses the current one. A trade is dropped only if it is older than the watermark computed two batches earlier; a trade that is merely behind the current watermark can still be aggregated. Consequence: a finished window is emitted one trigger after the watermark passes its end.
- 2026-11-23: numRowsDroppedByWatermark counts dropped rows of the stateful operator, i.e. partially aggregated rows (about one per window and partition), not input trades. Trades lost must be measured from counts (trades sent minus trades in the bars, excluding the last windows withheld by the watermark).
- 2026-11-23: Latency, x10 (BTCUSDT + ETHUSDT, first 30 min of 2026-11-01, 13,435 msgs in 180.0 s, defaults 50,000 / 5 s / 10 s, job started before the producer): bars_1m 58 bars p50 8,445 ms, p95 10,867 ms, p99 11,373 ms, max 11,398 ms; bars_1s 3,230 bars p50 8,873 ms, p95 11,145 ms, p99 11,338 ms, max 11,825 ms. 39 micro-batches per query, mean duration 233 ms (1m) / 247 ms (1s). 0 rows dropped by the watermark. At x10 the 10 s watermark costs 1 s of wall time; the rest is the trigger (5 s) plus the one-batch delay above.
- 2026-11-23: Latency, max speed (full day, 650,656 msgs produced in 2.1 s, same defaults, job started before the producer, so the job sees a backlog): bars_1m 2,872 bars p50 38,492 ms, p95 63,272 ms, p99 67,753 ms, max 72,158 ms; bars_1s 127,624 bars p50 33,812 ms, p95 63,282 ms, p99 67,780 ms, max 72,158 ms. 16 micro-batches per query (cap 50,000 offsets / 5 s), mean duration 565 ms (1m) / 908 ms (1s): latency is the backlog drained at the configured cap, not processing time.
- 2026-11-23: The same max-speed run reproduces the backlog watermark loss: ETHUSDT 1,433 one-minute bars and 241,396 trades in bars_1m (605 fewer than the live run with the cap lifted), 50,155 one-second bars (233 fewer). Spark reports numRowsDroppedByWatermark = 7 (bars_1m) and 233 (bars_1s); BTCUSDT is unaffected.
- 2026-11-23: Tunables of the streaming job in config/pipeline.toml (read with tomllib by streaming/pipeline_config.py): Kafka bootstrap, topic, starting offsets, max_offsets_per_trigger, trigger, watermark, window labels, checkpoint root, DSN. Precedence: built-in defaults < file (or --config path) < PG_DSN < command line. Unknown keys in the file are an error (catches typos); a test keeps the committed file equal to the built-in defaults. .env.example documents PG_DSN. The producer keeps its own command-line options (its settings are per-run experiment parameters).
- 2026-11-23: Restart test (streaming/restart_test.sh, BTCUSDT + ETHUSDT 2026-11-01, defaults): the topic is filled once; run A uninterrupted; run B killed with SIGKILL after 5 committed bars_1m batches (bars_1s had 4: its batch 4 was in progress), then restarted. Run B resumed at batch 5 (bars_1m) and re-executed batch 4 (bars_1s) from the offset log; input rows 249,995 + 400,661 and 199,996 + 450,660 = 650,656 for each query. Result identical to run A: bars_1m 2,872 bars / 649,819 trades, bars_1s 127,624 bars / 649,891 trades, same md5 of (symbol, window_start, OHLC, counts), 0 duplicates. PASSED.
- 2026-11-23: The restart reference run is a backlog run with the default cap, so it includes the deterministic ETHUSDT watermark loss: the batch plan (offsets per batch) is written to the offset log before processing and replayed identically after a restart, so the loss is reproduced exactly and does not break the comparison.
- 2026-11-23: Spark batch job batch/bars_batch.py: reads data/parquet/aggTrades with basePath (symbol and date as partition columns), filters symbols and dates, then features.trades_from_parquet keeps the trade columns and re-derives event_time = timestamp_micros(time_us) with the same function as parse_trades (features.with_event_time; the stored event_time column is ignored), and calls the same ohlcv_bars, without a watermark. Run with the venv Python (no Kafka package needed); features.py is found through the streaming folder and also shipped with addPyFile.
- 2026-11-23: Batch output: data/derived/bars_batch/window=<1s|1m>/symbol=<S>/*.parquet, overwrite with dynamic partition overwrite (rewriting one symbol keeps the others; a symbol's partition holds the last requested date range). Timestamps written as INT64 microseconds (spark.sql.parquet.outputTimestampType = TIMESTAMP_MICROS) instead of Spark's default INT96, so DuckDB and pyarrow read them without conversion. max_t_produce is kept (always null) so the schema equals the streaming tables. Shuffle partitions left at the Spark default (200) with adaptive query execution coalescing them; driver memory 2 GB (--driver-memory). Each window size re-reads the Parquet (no cache), like separate queries.
- 2026-11-23: Batch timings: total wall time from script start (includes Python imports and JVM start-up), start-up up to the SparkSession being ready, compute = first read to end of the last write. Printed and emitted as one "TIMINGS {json}" line (and --timings-json) for E4.
- 2026-11-23: Batch run, BTCUSDT + ETHUSDT 2026-11-01, both windows, local[8]: 127,873 one-second bars (= 77,478 + 50,395 non-empty seconds in the Parquet) and 2,880 one-minute bars (1,440 per symbol, including 23:59, which streaming never emits); total 6.20 s, start-up 1.19 s, compute 5.01 s (a first run with local[*] gave 6.30 / 1.23 / 5.07 s). BTCUSDT minutes 03:17, 12:00, 21:45 identical to the DuckDB reference (OHLC, counts, VWAP, buy/sell volume, OFI).
- 2026-11-23: DuckDB baseline batch/bars_duckdb.py: the same features in one SQL query per window size over read_parquet(..., hive_partitioning = true), written with COPY ... PARTITION_BY (symbol) to data/derived/bars_duckdb/window=<1s|1m>/symbol=<S>/; the requested symbols' folders are deleted first (same overwrite behaviour as the Spark job). Output schema identical to the Spark files (checked with pyarrow: same column names, order and types; symbol only in the folder name).
- 2026-11-23: DuckDB window start by integer division of time_us (window_us = time_us // width * width, aligned on the epoch like Spark's window()), converted with make_timestamp, so no time-zone dependent bucketing is involved; TimeZone set to UTC anyway. open/close = arg_min / arg_max over the struct {t: time_us, id: agg_trade_id}: DuckDB compares structs field by field (verified by a test with a same-microsecond tie). n_trades cast to BIGINT (DuckDB's sum of BIGINT is HUGEINT). Buy/sell volume use CASE ... ELSE 0.0, like Spark's otherwise(0.0).
- 2026-11-23: DuckDB run, BTCUSDT + ETHUSDT 2026-11-01, both windows, 8 threads: 127,873 one-second and 2,880 one-minute bars (same counts as Spark); total 0.26 s, start-up 0.11 s, compute 0.15 s (Spark local[8]: 6.20 s total, 5.01 s compute). One day is far below the size where Spark could pay off; E4 measures larger volumes.
- 2026-11-23: Consistency test batch/consistency.py: keyed by (symbol, window_start), for 1 s and 1 min, two pairs: streaming (TimescaleDB) vs Spark batch (same feature code: isolates the streaming semantics) and DuckDB vs Spark batch (independent engine and SQL). Exact equality for window_end, OHLC, n_agg_trades, n_trades; relative tolerance 1e-9 for volume, quote_volume, vwap, buy/sell volume. signed_volume and ofi can be ~0 by cancellation (buy ~ sell), where a relative tolerance is meaningless, so their tolerance is relative to the bar scale: |diff| <= 1e-9 * volume for signed_volume, |diff| <= 1e-9 for ofi.
- 2026-11-23: Expected missing streaming windows are computed, not hard-coded: final watermark = floor(last trade time over the replayed symbols, ms) - watermark delay (Spark keeps watermarks in ms); windows with window_end > final watermark are never emitted in append mode. Any other missing window, any extra and any differing window is unexpected (exit 1). Summary CSV per pair, window and symbol in results/consistency/, plus an examples CSV when something is unexpected.
- 2026-11-23: Consistency, live run (job started before the producer, --max-offsets 1000000, 10 s watermark, 4 micro-batches per query, 0 rows dropped): 0 unexpected differences for BTCUSDT and ETHUSDT 2026-11-01 (results/consistency/consistency_BTCUSDT_ETHUSDT_2026-11-01_2026-11-01.csv). Streaming vs Spark batch: 1 s 77,469 / 50,388 windows matched, 1 min 1,439 / 1,439 matched; the only missing windows are after the final watermark (23:59:49.521): 9 BTCUSDT and 7 ETHUSDT seconds and the 23:59 minute of each symbol. DuckDB vs Spark batch: all 77,478 + 50,395 seconds and 2 x 1,440 minutes matched. Largest relative difference on the float columns 4.7e-16 (summation order).
- 2026-11-23: Consistency on the backlog run with the default cap (restart test run B, so identical to an uninterrupted backlog run): exit 1 with 240 unexpected windows, all ETHUSDT: 233 missing seconds from 11:25:18 and, at 1 min, 6 missing minutes (11:26-11:31) and 11:25 differing (partial). BTCUSDT and DuckDB vs Spark unaffected. Kept as report material: results/consistency/consistency_backlog_default_cap_2026-11-01.csv and its _examples.csv.
- 2026-11-23: Dataset size estimated before downloading from the published ZIP sizes (HTTP HEAD on every file of the plan, no download), scaled by the ratios of BTCUSDT 2026-11-01 (CSV / ZIP 5.6, Parquet / ZIP 0.87): 2.07 GB of ZIP, ~11.6 GB of CSV, ~1.8 GB of Parquet, all 190 files available. Keeping the raw files would need ~15.5 GB, so the build deletes ZIP and CSV once a day is converted and validated (raw files can be re-downloaded and re-verified with the published SHA-256): peak disk use ~2 GB, 20 GiB free.
- 2026-11-23: ingest/build_dataset.py: for every symbol and day, download, verify the checksum, extract, convert and validate (to_parquet.convert_day), check the Parquet row count, optionally delete the raw files (--delete-raw), and append a row to data/manifest_aggTrades.csv (rows, ZIP / CSV / Parquet bytes, seconds). Resumable: days whose Parquet file exists and is readable are skipped; a CSV left by an interrupted run is always re-extracted from the verified ZIP (it could be truncated). Daily files were fast enough (~3-4 s per day, some ETHUSDT days up to 19 s), so monthly files were not needed.
- 2026-11-23: Dataset (all validated: contiguous agg_trade_id, non-decreasing time, rows inside the UTC day; 0 errors and 0 trade-id gap warnings): BTCUSDT 93 days 2026-08-01 to 2026-11-01, 76,788,293 aggTrades (per day 185,782 to 2,519,856), 884 MB Parquet; ETHUSDT 93 days, 61,844,505 aggTrades (per day 105,300 to 2,124,286), 702 MB Parquet. For Aug-Oct only (92 days, from the manifest): BTCUSDT 76,379,767 rows, ZIP 1,131 MB, CSV 6,608 MB, Parquet 921 MB; ETHUSDT 61,602,375 rows, ZIP 931 MB, CSV 5,268 MB, Parquet 733 MB. Build time 7.0 + 6.6 min.
- 2026-11-23: Eight symbols on 2026-11-01 (E2): BTCUSDT 408,526, BNBUSDT 248,388, ETHUSDT 242,130, SOLUSDT 81,343, LINKUSDT 66,587, XRPUSDT 59,621, DOGEUSDT 36,739, ADAUSDT 12,159 aggTrades (1,155,493 in total). The load is very uneven across symbols (BTCUSDT 35%, ADAUSDT 1%): with key = symbol, partition and task load follow this skew, to be taken into account in E2.
- 2026-11-23: 2026-11-01 (a Sunday) is a quiet day: BTCUSDT had 408,526 aggTrades against up to 2.5 M on other days of the period, so the one-day E1 workload is at the low end of the daily range.
- 2026-11-23: E4 volume subsets (BTCUSDT + ETHUSDT, each ending on 2026-11-01, confirmed by Louis): 1 day = 2026-11-01; 1 week = 2026-10-26 to 2026-11-01 (7 days); 1 month = 2026-10-02 to 2026-11-01 (31 days); 3 months = 2026-08-01 to 2026-11-01 (93 days, the whole dataset).
- 2026-11-23: E1 gets a second, busy workload (confirmed by Louis): 2026-11-01 is a quiet Sunday (650,656 BTCUSDT + ETHUSDT trades). The busiest day in the dataset is 2026-08-21 (Friday): 2,497,086 BTCUSDT + 2,124,286 ETHUSDT = 4,621,372 trades, about 7.1x 2026-11-01 (median day over 2026-08-01 to 2026-10-31: 1.42 M). Counts from data/manifest_aggTrades.csv.
- 2026-11-23: Raw CSV and ZIP of BTCUSDT and ETHUSDT 2026-11-01 deleted (approved by Louis, 63 MB); data/raw is now empty and every day exists only as validated Parquet (re-download with ingest/build_dataset.py).
- 2026-11-23: Cloud (T22): Louis has VMs; nothing is created from here. infra/cloud/README.md gives the machine size (16 vCPU = 8 physical cores, 32 GB, 50 GB SSD, Ubuntu 22.04/24.04), the budget alert, the stop/delete commands; infra/cloud/bootstrap.sh installs Docker, Java 17, uv, Python 3.11, clones over SSH with agent forwarding, creates the venv, starts the stack, applies the schema and runs the tests. Data is copied from the laptop with rsync (identical Parquet bytes) rather than downloaded again.
- 2026-11-23: Compose ports bound to 127.0.0.1 (Kafka 9092, TimescaleDB 5432, Grafana 3000). On Linux, Docker-published ports bypass ufw, and the stack uses default passwords; Grafana on the VM is reached with an SSH tunnel. Takes effect on the laptop at the next `docker compose up -d` (containers recreated, topic to be re-created).
- 2026-11-23: ingest/inspect_csv.sh skipped the first trade (it assumed a header, Binance files have none) and used BSD `date -r`; it now counts rows whose first column is numeric and falls back from GNU `date -d` to BSD `date -r`. NOTES values of 2026-11-10 were computed directly on all 408,526 rows.
- 2026-11-23: Benchmark harness (T23) definitions. End of a repetition: every query's last end offsets equal the Kafka end offsets read after the producer exits, and no batch with input has finished for --idle-s (default 15 s), so the watermark-only batches have emitted their bars. Processing rate per query = input rows of the non-empty batches / (end of the last non-empty batch - start of the first one), batch start = trigger timestamp, end = start + triggerExecution. --warmup-s (default 0) removes the batches that start less than warmup_s after the first input, from the rate and from the latency (bars of batches >= the first measured batch id). Latency = bar_latency (written_at - max t_produce of the bar).
- 2026-11-23: bars_job gets --cores (local[N], default local[*]) and --shuffle-partitions (default 4, unchanged). With 4 shuffle partitions the stateful stage runs at most 4 tasks whatever the core count, so E2 must set --shuffle-partitions with the cores (to be decided at T26 and stated in the results). The harness passes every setting explicitly and records it in each row; checkpoints under checkpoints/bench, reset at each repetition.
- 2026-11-23: Graceful job stop: SIGINT to a PySpark driver runs PySpark's own handler, which calls the JVM while the main thread is blocked in awaitAnyTermination: 'reentrant call' and Py4JError tracebacks, queries not stopped cleanly. bars_job now turns SIGINT/SIGTERM into a flag and polls awaitAnyTermination(1 s); the harness sends SIGTERM to the Python driver only (SIGKILL of the process group after 60 s). Job logs of the harness runs end without any traceback.
- 2026-11-23: Harness checked on 4 smoke repetitions (logs/bench_smoke, not results): BTCUSDT 60 min and BTCUSDT + ETHUSDT 120 min of 2026-11-01 at max speed, default config; all status ok, 48,458 messages sent = input rows of each query, 11,238 one-second and 238 one-minute bars every time, wall time 14-17 s per repetition after the job start.
- 2026-11-23: Resource sampling (T24): one row per second in resources.csv of the run folder (job and producer CPU and RSS with psutil over the process tree, the spark-submit JVM plus its Python driver; kafka and timescaledb CPU and memory; Kafka end offsets and lag per query). CPU 100 % = one core. docker stats --no-stream takes 2.0 s per call here (it waits for two samples), so one long-running `docker stats --format '{{json .}}'` stream is read instead: the daemon refreshes once a second (the CLI prints each value twice, every 0.5 s) and the sampler keeps the latest value. On macOS the container figures are relative to the Docker VM (5.8 GiB memory limit).
- 2026-11-23: Lag = Kafka end offsets - end offsets of the query's last completed batch, summed over partitions. Means and peaks in the summary row are taken over the active part of a run (producer start to the end of the last batch with input), not the idle wait at the end.
- 2026-11-23: Sampler check (logs/bench_smoke, not results; default config 50,000 / 5 s): BTCUSDT + ETHUSDT 30 min at x60: max lag 2,607, job CPU mean 54 %; BTCUSDT full day at max speed: max lag 408,526 (the producer finishes in about 1.3 s, before the first batch ends), lag back to 0 at the end, job CPU mean 68 % (peak 302 %), JVM + driver RSS peak 739 MiB, kafka peak 37 % CPU / 1,156 MiB, timescaledb peak 42 % CPU. Low CPU at max speed is the configuration cap (50,000 offsets per 5 s trigger), which E1 lifts.
- 2026-11-29: realized_vol_5m view (migration 004, T14): log return of each 1-second bar to the previous bar of the same symbol (forward-fill semantics: a second without trade contributes nothing, the next return spans the gap), RV = sqrt(sum of squared returns over the window (t - 300 s, t]), as a SQL window RANGE '299 seconds' PRECEDING; n_returns and RV in basis points also exposed. streaming/check_rv.py recomputes it with pandas on one hour: hour 2026-11-01 02:00: BTCUSDT 3,132 seconds, ETHUSDT 1,662 seconds, max |db - pandas| 1.08e-18, same return counts; median RV 3.08 bp (BTCUSDT) and 6.02 bp (ETHUSDT).
- 2026-11-12 (corrected 2026-11-29): the dashboard was not provisioned from the repository: Grafana reads dashboard providers from provisioning/dashboards, the repository had provisioning/dashboard, so only the data source was provisioned and the dashboard seen in Grafana had been imported by hand. The folder is renamed; Grafana now loads infra/grafana/dashboards/market_pipeline.json at start-up (checked through the Grafana API: every panel returns data).
- 2026-11-29: Dashboard extended (T21) to 9 panels: OHLC, trades per minute, pipeline stats, VWAP, OFI, 1-second activity, 5-minute realized volatility, bar latency p50/p95, micro-batch duration (last hour); symbol variable; 2 s refresh option.

## Sessions

### 2026-11-14 — T12 (Louis)
Done: replay producer v2 (speed factor, multi-symbol, t_produce, --minutes); ETHUSDT downloaded and converted; pacing verified at x10; max-speed ceiling measured.
Blocked: infinite wait loop (remaining time not recomputed); 'max' mode returned the clock value as lateness; CLI option name mismatch (--symbol vs --symbols). All fixed.
Next: T13 (all window features: VWAP, signed volume, OFI, 1 s and 1 min windows).
Time spent: 3h.

### 2026-11-23 — T13
Done: VWAP, buy/sell volume, signed volume, OFI and max_t_produce in the shared bar function; 1-second and 1-minute queries in one streaming application (tables bars_1s, bars_1m); migration 002; reset_bars.sh, check_db.sh and check_bars.sh cover both tables and the new features; 8 new unit tests (17 in total). Investigated the ETHUSDT watermark loss of the baseline run.
Blocked: nothing.
Next: T15 (latency instrumentation, progress log).

### 2026-11-23 — T15
Done: batch_metrics table and bar_latency view (migration 003), metrics written by the sink, StreamingQueryListener progress log (--progress-log), streaming/latency_report.sh (p50/p95/p99/max per table, batch durations per query); unit test of the progress log with a real watermark drop (18 tests). Latency measured at x10 and at max speed.
Blocked: nothing. Found that Spark 3.5 filters late rows against the previous batch's watermark and that numRowsDroppedByWatermark counts aggregated rows, not trades.
Next: T16 (config file, restart test).

### 2026-11-23 — T16
Done: config/pipeline.toml with tomllib loader and command-line overrides, .env.example, 7 config tests (25 in total); streaming/restart_test.sh (SIGKILL mid-replay, restart, compare with an uninterrupted run): passed.
Blocked: nothing.
Next: T17 (Spark batch job on Parquet).

### 2026-11-23 — T17
Done: batch/bars_batch.py (same feature function as streaming, no watermark, Parquet output per window and symbol, timings with and without start-up); shared event-time derivation in features.py; 2 tests (Parquet filter and re-derived event time; batch bars equal streaming bars on the same trades, 1 s and 1 min). 27 tests pass.
Blocked: nothing.
Next: T18 (DuckDB baseline).

### 2026-11-23 — T18
Done: batch/bars_duckdb.py (same features, schema and layout as the Spark batch, --threads, same timings); 4 tests (struct ordering, same-microsecond tie, equality with Spark bars at 1 s and 1 min, output layout and overwrite); Parquet test helpers moved to conftest. 31 tests pass.
Blocked: nothing.
Next: T19 (consistency test streaming vs Spark batch vs DuckDB).

### 2026-11-23 — T19
Done: batch/consistency.py (streaming vs Spark batch, DuckDB vs Spark batch, both window sizes, computed expected missing windows, summary and examples CSVs, non-zero exit); 6 unit tests (37 in total). Live run: 0 unexpected differences; backlog run with the default cap: the ETHUSDT loss is detected.
Blocked: nothing.
Next: T20 (larger dataset).

### 2026-11-23 — T20
Done: ingest/build_dataset.py (resumable download, verify, convert, validate, delete raw, manifest) with 2 offline tests (39 in total); BTCUSDT and ETHUSDT 2026-08-01 to 2026-10-31 and six more symbols on 2026-11-01 downloaded and converted (1.6 GB Parquet).
Blocked: nothing.
Next: T23 (benchmark harness), T24 (resource and lag collection); T22 (cloud) needs a decision from Louis.

### 2026-11-23 — T22
Done: infra/cloud/README.md (machine, firewall, budget alert, setup, data copy, tunnel, stop/delete) and infra/cloud/bootstrap.sh (idempotent Ubuntu setup); Compose ports on loopback; inspect_csv.sh fixed (first row, Linux date); tests on every shell script, the Compose ports and inspect_csv (56 tests pass). NOTES placeholders of 10 and 12 Nov filled from fresh runs; E4 subsets and the busy E1 day (2026-08-21) defined; last raw files deleted.
Blocked: running bootstrap.sh on a VM is for Louis (not run from here, so not yet tested on Linux).
Next: T23 (benchmark harness), T24 (resource and lag collection).

### 2026-11-23 — T23
Done: bench/run.py (one configuration N times: clean state, job with progress log, producer, end detection, graceful stop, metrics, one CSV row per repetition, raw files in results/raw/<experiment>/<run_id>/), bench/metrics.py (pure functions), bench/offsets.py (Kafka end offsets); replay.py --summary-json; bars_job --cores, --shuffle-partitions and a clean SIGTERM stop; 11 tests (67 in total).
Blocked: nothing.
Next: T24 (CPU, memory and consumer lag sampling in the harness).

### 2026-11-23 — T24
Done: bench/sampler.py (process-tree CPU and memory with psutil, docker stats stream, consumer lag from Kafka watermark offsets and the progress log, CSV time series, summary over the active window) wired into bench/run.py; psutil added to requirements.txt; 7 tests (74 in total).
Blocked: nothing.
Next: T25 (E1 saturation, with 2026-11-01 and the busy day 2026-08-21), T26 (E2 cores), T28 (E4).

### 2026-11-29 — T14
Done: realized_vol_5m view (migration 004) and its pandas check (streaming/check_rv.py), equal to 1e-18 on one hour of both symbols.
Blocked: nothing.
Next: shown on the dashboard (T21).

### 2026-11-29 — T21
Done: dashboard extended to 9 panels and actually provisioned from the repository (provisioning folder renamed); the 2026-11-12 entry is corrected.
Blocked: nothing.
Next: nothing on the dashboard.

## Quick start (in progress)

    docker compose -f infra/docker-compose.yml up -d
    ./infra/create_topics.sh
    python infra/kafka_smoke_test.py
    ./infra/check_services.sh
    ./streaming/run_local.sh streaming/kafka_console.py --topic smoke-test

Grafana: http://localhost:3000 (admin / admin)

Stop everything: `docker compose -f infra/docker-compose.yml down`