"""Streaming job: Kafka trades -> bars (1 second and/or 1 minute) -> TimescaleDB or console.

One Spark application starts one streaming query per window size. Each query has its
own checkpoint (<checkpoint-root>/bars_<w>) and its own target table (bars_<w>)."""
import argparse
import functools
import os
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from features import BAR_COLUMNS, ohlcv_bars, parse_trades

DEFAULT_DSN = "host=localhost port=5432 dbname=market user=pipeline password=pipeline"

# Window label -> Spark window duration. The label names the table and the checkpoint.
WINDOWS: dict[str, str] = {"1s": "1 second", "1m": "1 minute"}

TIMESTAMP_COLUMNS: frozenset[str] = frozenset({"window_start", "window_end"})
KEY_COLUMNS: tuple[str, ...] = ("symbol", "window_start")
TABLE_COLUMNS: list[str] = BAR_COLUMNS + ["batch_id"]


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
    --dsn (env PG_DSN or the local default)."""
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


def write_bars(batch: DataFrame, batch_id: int, dsn: str, table: str) -> None:
    """foreachBatch function: upsert the batch's bars into the table (idempotent)."""
    rows = collect_rows(batch, batch_id)
    if not rows:
        return
    conn = psycopg2.connect(dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                execute_values(cur, build_upsert_sql(table, TABLE_COLUMNS), rows,
                               page_size=1000)
    finally:
        conn.close()
    print(f"{table} batch {batch_id}: {len(rows)} bars upserted")


def start_db_query(bars: DataFrame, name: str, table: str, trigger: str,
                   checkpoint: str, dsn: str) -> StreamingQuery:
    """Start the streaming query writing to TimescaleDB, with a checkpoint."""
    return (bars
         .writeStream
         .queryName(name)
         .foreachBatch(functools.partial(write_bars, dsn=dsn, table=table))
         .outputMode("append")
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=trigger)
         .start()
        )


def main() -> None:
    """Read -> parse -> watermark -> one bar query per window size; stop on Ctrl+C."""
    args = parse_args()
    spark = build_spark("bars-job")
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
