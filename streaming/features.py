"""Shared feature logic: trade schema, JSON parsing and bar aggregation.
Pure DataFrame -> DataFrame functions, used by both streaming and batch jobs."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType)

TRADE_SCHEMA: StructType = StructType([
    StructField("symbol", StringType()),
    StructField("agg_trade_id", LongType()),
    StructField("first_trade_id", LongType()),
    StructField("last_trade_id", LongType()),
    StructField("time_us", LongType()),
    StructField("price", DoubleType()),
    StructField("quantity", DoubleType()),
    StructField("is_buyer_maker", BooleanType()),
    StructField("t_produce", LongType()),
    ]) 


def parse_trades(raw: DataFrame) -> DataFrame:
    """From raw Kafka records, return one row per valid trade with typed columns
    and an event_time column (timestamp). Malformed messages are dropped."""
    return (
        raw.select
        (F.from_json(F.col("value").cast("string"), TRADE_SCHEMA).alias("t"))
        .select("t.*")
        .where(F.col("time_us").isNotNull())
        .withColumn("event_time", F.timestamp_micros("time_us")))

def ohlcv_bars(trades: DataFrame, window: str) -> DataFrame:
    """Aggregate trades into tumbling-window bars per symbol:
    window_start, window_end, symbol, open, high, low, close, volume, n_agg_trades, n_trades."""
    order_key = F.struct("time_us", "agg_trade_id")
    return (trades.groupBy(F.window("event_time", window), "symbol")
     .agg(
         F.min_by("price", order_key).alias("open"),
         F.max("price").alias("high"),
         F.min("price").alias("low"),
         F.max_by("price", order_key).alias("close"),
         F.sum("quantity").alias("volume"),
         F.count(F.lit(1)).alias("n_agg_trades"),
         F.sum(F.col("last_trade_id") - F.col("first_trade_id") + 1).alias("n_trades")
     )
     .select(
         F.col("window.start").alias("window_start"),
         F.col("window.end").alias("window_end"),
           "symbol", "open", "high", "low", "close", "volume", "n_agg_trades", "n_trades"
         )
    )

def add_signed_quantity(trades: DataFrame) -> DataFrame:
    """Add signed_quantity: -quantity for aggressive sells (is_buyer_maker true),
    +quantity for aggressive buys."""
    return trades.withColumn(
        "signed_quantity",
        F.when(F.col("is_buyer_maker"), -F.col("quantity")).otherwise(F.col("quantity")),
    )