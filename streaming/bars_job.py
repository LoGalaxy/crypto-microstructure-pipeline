"""Streaming job: Kafka trades -> 1-minute OHLCV bars (console sink for now)."""
import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from features import ohlcv_bars, parse_trades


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

def main() -> None:
    """Read -> parse -> watermark -> bars -> console; stop cleanly on Ctrl+C."""
    spark = build_spark("kafka-console")
    args = parse_args()
    raw = read_kafka_stream(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets)
    trades = parse_trades(raw)
    trades = trades.withWatermark("event_time", args.watermark)
    bars = ohlcv_bars(trades, args.window)
    query = start_console_query(bars, args.trigger)
    try: 
        query.awaitTermination()
    except KeyboardInterrupt: 
        query.stop()
    spark.stop()

if __name__ == "__main__":
    main()