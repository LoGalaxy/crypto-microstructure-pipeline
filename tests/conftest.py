"""Shared pytest fixtures and helpers for the feature tests."""
import json
import os
import sys

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

T0_US = 1_793_491_200_000_000      # 2026-11-01 00:00:00 UTC, in microseconds
SECOND_US = 1_000_000

# Spark workers must use the same Python as the tests, even without an activated venv.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """One small local SparkSession shared by all tests, stopped at the end."""
    session = (SparkSession.builder
               .appName("feature-tests")
               .master("local[1]")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_message(price: float, time_us: int, agg_id: int, quantity: float = 1.0,
                 is_buyer_maker: bool = False, symbol: str = "BTCUSDT",
                 n_trades: int = 1, t_produce: int | None = None) -> str:
    """Return one trade as the JSON string the replay producer would send."""
    first_id = agg_id * 1000
    trade = {
        "symbol": symbol,
        "agg_trade_id": agg_id,
        "price": price,
        "quantity": quantity,
        "first_trade_id": first_id,
        "last_trade_id": first_id + n_trades - 1,
        "time_us": time_us,
        "is_buyer_maker": is_buyer_maker,
    }
    if t_produce is not None:
        trade["t_produce"] = t_produce
    return json.dumps(trade)


def raw_df(spark: SparkSession, messages: list[str]) -> DataFrame:
    """Build a DataFrame shaped like the Kafka source: a single 'value' column."""
    return spark.createDataFrame([(m,) for m in messages], "value string")


def collect_bars(bars: DataFrame) -> list[dict]:
    """Collect bars as dicts sorted by (symbol, window_start),
    with window_start / window_end as integer microseconds (no time-zone ambiguity)."""
    rows = (bars
            .withColumn("window_start", F.unix_micros("window_start"))
            .withColumn("window_end", F.unix_micros("window_end"))
            .orderBy("symbol", "window_start")
            .collect())
    return [row.asDict() for row in rows]