"""Streaming job: Kafka trades -> 1-minute OHLCV bars (console sink for now)."""
import argparse
import os
import psycopg2
import functools

from datetime import datetime, timezone

from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from features import ohlcv_bars, parse_trades

DEFAULT_DSN = "host=localhost port=5432 dbname=market user=pipeline password=pipeline"

BAR_COLUMNS: list[str] = ["window_start", "window_end", "symbol", "open", "high", "low",
                          "close", "volume", "n_agg_trades", "n_trades"]

UPSERT_SQL = """
INSERT INTO bars_1m (window_start, window_end, symbol, open, high, low, close,
                     volume, n_agg_trades, n_trades, batch_id)
VALUES %s
ON CONFLICT (symbol, window_start) DO UPDATE SET
    window_end   = EXCLUDED.window_end,
    open         = EXCLUDED.open,
    high         = EXCLUDED.high,
    low          = EXCLUDED.low,
    close        = EXCLUDED.close,
    volume       = EXCLUDED.volume,
    n_agg_trades = EXCLUDED.n_agg_trades,
    n_trades     = EXCLUDED.n_trades,
    batch_id     = EXCLUDED.batch_id,
    written_at   = now()
"""


def parse_args() -> argparse.Namespace:
    """Options: --bootstrap (localhost:9092), --topic (trades), --window ("1 minute"),
    --watermark ("10 seconds"), --trigger ("5 seconds"),
    --starting-offsets ("earliest"), --max-offsets (int, default 50000)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--window", default="1 minute")
    parser.add_argument("--watermark", default="10 seconds")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--max-offsets", default=50000, type=int)
    parser.add_argument("--sink",choices=["console", "db"], default="db")
    parser.add_argument("--checkpoint", default="checkpoints/bars_1m")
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
                             .option("startingOffsets",starting_offsets)
                             .option("maxOffsetsPerTrigger", max_offsets)
                             )
    return q.load()

def start_console_query(bars: DataFrame, trigger: str) -> StreamingQuery:
    """Print finalised bars to the console (append mode), up to 1000 rows per batch."""
    return (bars
     .writeStream
     .format("console")
     .outputMode("append")
     .option("truncate", False)
     .option("numRows", 1000)
     .trigger(processingTime=trigger)
     .start()
    )

def collect_rows(batch: DataFrame, batch_id: int) -> list[tuple]:
    """Bring the batch's bars to the driver as tuples in table column order,
    with timezone-aware UTC datetimes, followed by batch_id."""
    list_row = batch.select(
        F.unix_micros("window_start").alias("window_start"), 
        F.unix_micros("window_end").alias("window_end"),
        "symbol", "open", "high", "low", "close", "volume", "n_agg_trades", "n_trades"
    ).collect()
    ret_list = []
    for row in list_row:
        r_tuple = (
            datetime.fromtimestamp(row.window_start / 1_000_000, tz=timezone.utc),
            datetime.fromtimestamp(row.window_end / 1_000_000, tz=timezone.utc),
            row.symbol,
            row.open,
            row.high,
            row.low,
            row.close,
            row.volume,
            row.n_agg_trades,
            row.n_trades,
            batch_id
        )
        ret_list.append(r_tuple)
    return ret_list

    


def write_bars(batch: DataFrame, batch_id: int, dsn: str) -> None:
    """foreachBatch function: upsert the batch's bars into bars_1m (idempotent)."""
    rows = collect_rows(batch, batch_id)
    if len(rows) == 0:
        print("Batched is empy")
        return
    conn = psycopg2.connect(dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                execute_values(cur, UPSERT_SQL, rows)
    finally: 
        conn.close()

    print(f"batch {batch_id}: {len(rows)} bars upserted")


def start_db_query(bars: DataFrame, trigger: str, checkpoint: str, dsn: str) -> StreamingQuery:
    """Start the streaming query writing to TimescaleDB, with a checkpoint."""
    return (bars
         .writeStream
         .foreachBatch(functools.partial(write_bars, dsn=dsn))
         .outputMode("append")
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=trigger)
         .start()
        )

def main() -> None:
    """Read -> parse -> watermark -> bars -> console; stop cleanly on Ctrl+C."""
    args = parse_args()
    spark = build_spark("bars-job")
    raw = read_kafka_stream(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets)
    trades = parse_trades(raw)
    trades = trades.withWatermark("event_time", args.watermark)
    bars = ohlcv_bars(trades, args.window)
    if args.sink == "db":
        query = start_db_query(bars, args.trigger, args.checkpoint, args.dsn)
    else:
        query = start_console_query(bars, args.trigger)
    try: 
        query.awaitTermination()
    except KeyboardInterrupt: 
        query.stop()
    spark.stop()

if __name__ == "__main__":
    main()