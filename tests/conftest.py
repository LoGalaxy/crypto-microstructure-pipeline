"""Shared pytest fixtures and helpers for the feature tests."""
import json
import os
import sys
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

T0_US = 1_793_491_200_000_000      # 2026-11-01 00:00:00 UTC, in microseconds
SECOND_US = 1_000_000
DAY_US = 86_400 * SECOND_US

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


def write_day(root, symbol: str, day: str, trades: list[dict]) -> None:
    """Write trades as the ingest step does: symbol=<S>/date=<D>/part-0.parquet.
    event_time is stored deliberately wrong (1 hour off) to prove it is re-derived."""
    folder = root / f"symbol={symbol}" / f"date={day}"
    folder.mkdir(parents=True)
    table = pa.table({
        "agg_trade_id": pa.array([t["agg_trade_id"] for t in trades], pa.int64()),
        "price": pa.array([t["price"] for t in trades], pa.float64()),
        "quantity": pa.array([t["quantity"] for t in trades], pa.float64()),
        "first_trade_id": pa.array([t["first_trade_id"] for t in trades], pa.int64()),
        "last_trade_id": pa.array([t["last_trade_id"] for t in trades], pa.int64()),
        "time_us": pa.array([t["time_us"] for t in trades], pa.int64()),
        "is_buyer_maker": pa.array([t["is_buyer_maker"] for t in trades], pa.bool_()),
        "event_time": pa.array([datetime.fromtimestamp(t["time_us"] / 1e6 + 3600, tz=timezone.utc)
                                for t in trades], pa.timestamp("us", tz="UTC")),
    })
    pq.write_table(table, folder / "part-0.parquet")


def trade(price, time_us, agg_id, quantity=1.0, is_buyer_maker=False, n_trades=1) -> dict:
    """One stored trade row (same fields as the producer message, without symbol)."""
    first = agg_id * 1000
    return {"agg_trade_id": agg_id, "price": price, "quantity": quantity,
            "first_trade_id": first, "last_trade_id": first + n_trades - 1,
            "time_us": time_us, "is_buyer_maker": is_buyer_maker}
