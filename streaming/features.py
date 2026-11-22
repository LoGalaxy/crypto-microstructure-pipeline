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


TRADE_COLUMNS: list[str] = [f.name for f in TRADE_SCHEMA.fields if f.name != "t_produce"]


def with_event_time(trades: DataFrame) -> DataFrame:
    """Add (or replace) event_time = timestamp_micros(time_us). Shared by the streaming
    path (parse_trades) and the batch path, so both derive event time identically."""
    return trades.withColumn("event_time", F.timestamp_micros("time_us"))


def parse_trades(raw: DataFrame) -> DataFrame:
    """From raw Kafka records, return one row per valid trade with typed columns
    and an event_time column (timestamp). Malformed messages are dropped."""
    return with_event_time(
        raw.select
        (F.from_json(F.col("value").cast("string"), TRADE_SCHEMA).alias("t"))
        .select("t.*")
        .where(F.col("time_us").isNotNull()))


def trades_from_parquet(stored: DataFrame) -> DataFrame:
    """From the stored Parquet trades (with symbol and date partition columns), keep the
    trade columns of TRADE_SCHEMA (no t_produce) and re-derive event_time from time_us
    exactly like the streaming path (the stored event_time column is not used)."""
    return with_event_time(
        stored.select(*[F.col(f.name).cast(f.dataType) for f in TRADE_SCHEMA.fields
                        if f.name in TRADE_COLUMNS]))


# Output columns of ohlcv_bars, in table order (shared by the streaming sink and the batch jobs).
BAR_COLUMNS: list[str] = [
    "window_start", "window_end", "symbol",
    "open", "high", "low", "close", "volume", "n_agg_trades", "n_trades",
    "quote_volume", "vwap", "buy_volume", "sell_volume", "signed_volume", "ofi",
    "max_t_produce",
]


def ohlcv_bars(trades: DataFrame, window: str) -> DataFrame:
    """Aggregate trades into tumbling-window bars per symbol.

    Columns (BAR_COLUMNS): window_start, window_end, symbol, open, high, low, close,
    volume, n_agg_trades, n_trades, quote_volume = sum(price * quantity),
    vwap = quote_volume / volume, buy_volume / sell_volume (aggressive buys / sells),
    signed_volume = buy_volume - sell_volume, ofi = signed_volume / volume (in [-1, 1]),
    max_t_produce = latest producer timestamp in the window (null without t_produce,
    as in batch input). No watermark here: the streaming job applies it."""
    order_key = F.struct("time_us", "agg_trade_id")
    # is_buyer_maker true: the seller was the aggressor (aggressive sell)
    is_sell = F.col("is_buyer_maker")
    t_produce = (F.col("t_produce") if "t_produce" in trades.columns
                 else F.lit(None).cast(LongType()))
    return (trades.groupBy(F.window("event_time", window), "symbol")
     .agg(
         F.min_by("price", order_key).alias("open"),
         F.max("price").alias("high"),
         F.min("price").alias("low"),
         F.max_by("price", order_key).alias("close"),
         F.sum("quantity").alias("volume"),
         F.count(F.lit(1)).alias("n_agg_trades"),
         F.sum(F.col("last_trade_id") - F.col("first_trade_id") + 1).alias("n_trades"),
         F.sum(F.col("price") * F.col("quantity")).alias("quote_volume"),
         F.sum(F.when(~is_sell, F.col("quantity")).otherwise(0.0)).alias("buy_volume"),
         F.sum(F.when(is_sell, F.col("quantity")).otherwise(0.0)).alias("sell_volume"),
         F.max(t_produce).alias("max_t_produce"),
     )
     .withColumn("vwap", F.col("quote_volume") / F.col("volume"))
     .withColumn("signed_volume", F.col("buy_volume") - F.col("sell_volume"))
     .withColumn("ofi", F.col("signed_volume") / F.col("volume"))
     .select(
         F.col("window.start").alias("window_start"),
         F.col("window.end").alias("window_end"),
         *BAR_COLUMNS[2:],
     )
    )

def add_signed_quantity(trades: DataFrame) -> DataFrame:
    """Add signed_quantity: -quantity for aggressive sells (is_buyer_maker true),
    +quantity for aggressive buys."""
    return trades.withColumn(
        "signed_quantity",
        F.when(F.col("is_buyer_maker"), -F.col("quantity")).otherwise(F.col("quantity")),
    )