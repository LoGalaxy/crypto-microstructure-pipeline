"""Streaming job: Kafka trades -> bars (1 second and/or 1 minute) -> TimescaleDB or console.

One Spark application starts one streaming query per window size. Each query has its
own checkpoint (<checkpoint-root>/bars_<w>) and its own target table (bars_<w>)."""
import argparse
import functools
import json
import os
import threading
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener

from features import BAR_COLUMNS, ohlcv_bars, parse_trades

DEFAULT_DSN = "host=localhost port=5432 dbname=market user=pipeline password=pipeline"

# Window label -> Spark window duration. The label names the table and the checkpoint.
WINDOWS: dict[str, str] = {"1s": "1 second", "1m": "1 minute"}

TIMESTAMP_COLUMNS: frozenset[str] = frozenset({"window_start", "window_end"})
KEY_COLUMNS: tuple[str, ...] = ("symbol", "window_start")
TABLE_COLUMNS: list[str] = BAR_COLUMNS + ["batch_id"]

METRICS_SQL = """
INSERT INTO batch_metrics (query_name, batch_id, n_rows, started_at, finished_at, duration_ms)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (query_name, batch_id) DO UPDATE SET
    n_rows      = EXCLUDED.n_rows,
    started_at  = EXCLUDED.started_at,
    finished_at = EXCLUDED.finished_at,
    duration_ms = EXCLUDED.duration_ms
"""


def build_upsert_sql(table: str, columns: list[str],
                     key: tuple[str, ...] = KEY_COLUMNS) -> str:
    """INSERT ... VALUES %s ON CONFLICT (key) DO UPDATE for every non-key column,
    refreshing written_at. Used with psycopg2 execute_values."""
    updates = [f"{c} = EXCLUDED.{c}" for c in columns if c not in key]
    updates.append("written_at = now()")
    return (f"INSERT INTO {table} ({', '.join(columns)})\nVALUES %s\n"
            f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET\n    "
            + ",\n    ".join(updates))


def parse_args() -> argparse.Namespace:
    """Options: --bootstrap (localhost:9092), --topic (trades), --windows (1s 1m),
    --watermark ("10 seconds"), --trigger ("5 seconds"), --starting-offsets (earliest),
    --max-offsets (50000), --sink (db|console), --checkpoint-root (checkpoints),
    --dsn (env PG_DSN or the local default), --progress-log (JSON-lines file, optional)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--windows", nargs="+", choices=sorted(WINDOWS), default=["1s", "1m"])
    parser.add_argument("--watermark", default="10 seconds")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--max-offsets", default=50000, type=int)
    parser.add_argument("--sink", choices=["console", "db"], default="db")
    parser.add_argument("--checkpoint-root", default="checkpoints")
    parser.add_argument("--dsn", default=os.environ.get("PG_DSN", DEFAULT_DSN))
    parser.add_argument("--progress-log", default=None,
                        help="append every query progress event as one JSON line to this file")
    return parser.parse_args()


def build_spark(app_name: str) -> SparkSession:
    """Local SparkSession: as in T03, plus the session time zone forced to UTC."""
    spark = (SparkSession.builder
                 .appName(app_name)
                 .master("local[*]")
                 .config("spark.sql.shuffle.partitions", "4")
                 .config("spark.sql.session.timeZone", "UTC")
                 .getOrCreate()
                )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka_stream(spark: SparkSession, bootstrap: str, topic: str,
                      starting_offsets: str, max_offsets: int) -> DataFrame:
    """Raw Kafka stream, with at most max_offsets records per micro-batch."""
    q = (spark.readStream.format("kafka")
                             .option("kafka.bootstrap.servers", bootstrap)
                             .option("subscribe", topic)
                             .option("startingOffsets", starting_offsets)
                             .option("maxOffsetsPerTrigger", max_offsets)
                             )
    return q.load()


def start_console_query(bars: DataFrame, name: str, trigger: str) -> StreamingQuery:
    """Print finalised bars to the console (append mode), up to 1000 rows per batch."""
    return (bars
     .writeStream
     .queryName(name)
     .format("console")
     .outputMode("append")
     .option("truncate", False)
     .option("numRows", 1000)
     .trigger(processingTime=trigger)
     .start()
    )


def collect_rows(batch: DataFrame, batch_id: int) -> list[tuple]:
    """Bring the batch's bars to the driver as tuples in TABLE_COLUMNS order,
    with timezone-aware UTC datetimes, followed by batch_id."""
    selected = [F.unix_micros(c).alias(c) if c in TIMESTAMP_COLUMNS else F.col(c)
                for c in BAR_COLUMNS]
    ts_positions = [i for i, c in enumerate(BAR_COLUMNS) if c in TIMESTAMP_COLUMNS]
    rows = []
    for row in batch.select(*selected).collect():
        values = list(row)
        for i in ts_positions:
            values[i] = datetime.fromtimestamp(values[i] / 1_000_000, tz=timezone.utc)
        values.append(batch_id)
        rows.append(tuple(values))
    return rows


def write_bars(batch: DataFrame, batch_id: int, dsn: str, table: str, query_name: str) -> None:
    """foreachBatch function: upsert the batch's bars into the table (idempotent), then
    record the batch in batch_metrics (started_at when the function starts, finished_at
    after the bar commit). Empty batches are recorded too, with n_rows = 0."""
    started_at = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    rows = collect_rows(batch, batch_id)
    conn = psycopg2.connect(dsn)
    try:
        if rows:
            with conn:
                with conn.cursor() as cur:
                    execute_values(cur, build_upsert_sql(table, TABLE_COLUMNS), rows,
                                   page_size=1000)
        duration_ms = (time.perf_counter() - t0) * 1000
        finished_at = datetime.now(timezone.utc)
        with conn:
            with conn.cursor() as cur:
                cur.execute(METRICS_SQL, (query_name, batch_id, len(rows), started_at,
                                          finished_at, duration_ms))
    finally:
        conn.close()
    if rows:
        print(f"{table} batch {batch_id}: {len(rows)} bars upserted in {duration_ms:.0f} ms")


class ProgressLogger(StreamingQueryListener):
    """Append every streaming progress event (Spark's full progress JSON, with batchId,
    numInputRows, rates, durationMs, eventTime.watermark, stateOperators with
    numRowsDroppedByWatermark, source offsets) to a JSON-lines file, one line per event."""

    def __init__(self, path: str) -> None:
        """Open the file in append mode (creating its folder)."""
        super().__init__()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._file = open(path, "a", encoding="utf-8")
        self._lock = threading.Lock()

    def _write(self, record: dict) -> None:
        """Write one JSON line and flush, so readers see it immediately."""
        record["logged_at_us"] = time.time_ns() // 1000
        with self._lock:
            self._file.write(json.dumps(record, separators=(",", ":")) + "\n")
            self._file.flush()

    def onQueryStarted(self, event) -> None:
        """Record the query start (name, ids)."""
        self._write({"event": "started", "name": event.name, "id": str(event.id),
                     "runId": str(event.runId), "timestamp": event.timestamp})

    def onQueryProgress(self, event) -> None:
        """Record the full progress of a finished micro-batch; warn on dropped rows."""
        progress = json.loads(event.progress.json)
        dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                      for op in progress.get("stateOperators", []))
        if dropped:
            print(f"{progress.get('name')} batch {progress.get('batchId')}: "
                  f"{dropped} rows dropped by the watermark")
        self._write({"event": "progress", **progress})

    def onQueryIdle(self, event) -> None:
        """Record that the query is waiting for new data."""
        self._write({"event": "idle", "id": str(event.id), "runId": str(event.runId),
                     "timestamp": event.timestamp})

    def onQueryTerminated(self, event) -> None:
        """Record the query end (and its exception, if any)."""
        self._write({"event": "terminated", "id": str(event.id), "runId": str(event.runId),
                     "exception": event.exception})


def start_db_query(bars: DataFrame, name: str, table: str, trigger: str,
                   checkpoint: str, dsn: str) -> StreamingQuery:
    """Start the streaming query writing to TimescaleDB, with a checkpoint."""
    return (bars
         .writeStream
         .queryName(name)
         .foreachBatch(functools.partial(write_bars, dsn=dsn, table=table, query_name=name))
         .outputMode("append")
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=trigger)
         .start()
        )


def main() -> None:
    """Read -> parse -> watermark -> one bar query per window size; stop on Ctrl+C."""
    args = parse_args()
    spark = build_spark("bars-job")
    if args.progress_log:
        spark.streams.addListener(ProgressLogger(args.progress_log))
    queries = []
    for label in args.windows:
        # One Kafka source per query: each query tracks its own offsets in its checkpoint.
        raw = read_kafka_stream(spark, args.bootstrap, args.topic,
                                args.starting_offsets, args.max_offsets)
        trades = parse_trades(raw).withWatermark("event_time", args.watermark)
        bars = ohlcv_bars(trades, WINDOWS[label])
        name, table = f"bars_{label}", f"bars_{label}"
        if args.sink == "db":
            checkpoint = os.path.join(args.checkpoint_root, name)
            queries.append(start_db_query(bars, name, table, args.trigger, checkpoint, args.dsn))
        else:
            queries.append(start_console_query(bars, name, args.trigger))
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
