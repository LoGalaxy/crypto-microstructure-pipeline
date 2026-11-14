"""Unit tests for streaming/features.py on small hand-written datasets."""
import pytest
from pyspark.sql import functions as F

from conftest import SECOND_US, T0_US, collect_bars, make_message, raw_df
from features import add_signed_quantity, ohlcv_bars, parse_trades
from replay import to_message


# ---------------------------------------------------------------------------
# Local helper: parse -> 1-minute bars -> sorted dicts
# ---------------------------------------------------------------------------

def bars_for(spark, messages: list[str]) -> list[dict]:
    """Parse the messages, aggregate 1-minute bars, return them as sorted dicts."""
    trades = parse_trades(raw_df(spark, messages))
    return collect_bars(ohlcv_bars(trades, "1 minute"))


# ---------------------------------------------------------------------------
# 1. Message parsing
# ---------------------------------------------------------------------------

def test_parse_trades_types_and_time(spark):
    time_us = T0_US + 447_286                       # 00:00:00.447286 UTC
    trades = parse_trades(raw_df(spark, [make_message(price=77582.02, time_us=time_us, agg_id=1)]))

    assert trades.count() == 1
    row = trades.select("price", F.unix_micros("event_time").alias("event_us")).collect()[0]
    assert isinstance(row["price"], float)
    assert row["price"] == 77582.02
    # event_time must be built from microseconds, not milliseconds or seconds
    assert row["event_us"] == time_us


def test_parse_trades_drops_malformed(spark):
    messages = [
        "not json",
        '{"symbol": "BTCUSDT"}',                    # valid JSON but no time_us
        make_message(price=100.0, time_us=T0_US, agg_id=1),
    ]
    trades = parse_trades(raw_df(spark, messages))

    assert trades.count() == 1


def test_contract_with_replay_producer(spark):
    trade = {
        "agg_trade_id": 4103800764,
        "price": 77582.02,
        "quantity": 0.00105,
        "first_trade_id": 6809266910,
        "last_trade_id": 6809266912,
        "time_us": 1793491200447286,
        "is_buyer_maker": True,
    }
    expected = dict(trade)                          # to_message adds "symbol" to its argument
    _key, value = to_message(trade, "BTCUSDT")

    row = parse_trades(raw_df(spark, [value.decode("utf-8")])).collect()[0]

    assert row["symbol"] == "BTCUSDT"
    for field, val in expected.items():
        assert row[field] == val, f"field {field!r} changed between producer and Spark"


# ---------------------------------------------------------------------------
# 2. OHLCV bars
# ---------------------------------------------------------------------------

def test_open_close_follow_event_time(spark):
    # Four trades in the same minute, deliberately written out of time order
    messages = [
        make_message(price=101.0, time_us=T0_US + 50 * SECOND_US, agg_id=4),
        make_message(price=95.0,  time_us=T0_US + 30 * SECOND_US, agg_id=3),
        make_message(price=100.0, time_us=T0_US + 10 * SECOND_US, agg_id=1),
        make_message(price=105.0, time_us=T0_US + 20 * SECOND_US, agg_id=2),
    ]
    bars = bars_for(spark, messages)

    assert len(bars) == 1
    bar = bars[0]
    assert bar["window_start"] == T0_US
    assert bar["window_end"] == T0_US + 60 * SECOND_US
    assert bar["open"] == 100.0      # trade at 10 s: first in time
    assert bar["high"] == 105.0
    assert bar["low"] == 95.0
    assert bar["close"] == 101.0     # trade at 50 s: last in time


def test_same_microsecond_tie_break(spark):
    same_time = T0_US + 5 * SECOND_US
    messages = [
        make_message(price=200.0, time_us=same_time, agg_id=2),
        make_message(price=100.0, time_us=same_time, agg_id=1),
    ]
    bars = bars_for(spark, messages)

    assert len(bars) == 1
    # Equal times: the exchange order (agg_trade_id) decides
    assert bars[0]["open"] == 100.0
    assert bars[0]["close"] == 200.0


def test_window_boundaries(spark):
    messages = [
        make_message(price=100.0, time_us=T0_US + 60 * SECOND_US - 1, agg_id=1),  # 00:00:59.999999
        make_message(price=101.0, time_us=T0_US + 60 * SECOND_US, agg_id=2),      # 00:01:00.000000
    ]
    bars = bars_for(spark, messages)

    # A window [start, end) includes its start and excludes its end
    assert len(bars) == 2
    assert bars[0]["window_start"] == T0_US
    assert bars[1]["window_start"] == T0_US + 60 * SECOND_US
    assert bars[0]["close"] == 100.0
    assert bars[1]["open"] == 101.0


def test_volume_and_counts(spark):
    messages = [
        make_message(price=100.0, time_us=T0_US + 1 * SECOND_US, agg_id=1, quantity=0.1, n_trades=1),
        make_message(price=100.0, time_us=T0_US + 2 * SECOND_US, agg_id=2, quantity=0.2, n_trades=3),
        make_message(price=100.0, time_us=T0_US + 3 * SECOND_US, agg_id=3, quantity=0.3, n_trades=5),
    ]
    bars = bars_for(spark, messages)

    assert len(bars) == 1
    assert bars[0]["volume"] == pytest.approx(0.6)   # float sums are not exact
    assert bars[0]["n_agg_trades"] == 3
    assert bars[0]["n_trades"] == 9                  # 1 + 3 + 5 individual trades


def test_symbols_are_separated(spark):
    messages = [
        make_message(price=77000.0, time_us=T0_US + 1 * SECOND_US, agg_id=1, symbol="BTCUSDT"),
        make_message(price=3000.0,  time_us=T0_US + 2 * SECOND_US, agg_id=1, symbol="ETHUSDT"),
    ]
    bars = bars_for(spark, messages)

    assert [bar["symbol"] for bar in bars] == ["BTCUSDT", "ETHUSDT"]
    assert bars[0]["open"] == 77000.0
    assert bars[1]["open"] == 3000.0


# ---------------------------------------------------------------------------
# 3. Signed quantity (aggressor side)
# ---------------------------------------------------------------------------

def test_signed_quantity(spark):
    messages = [
        make_message(price=100.0, time_us=T0_US, agg_id=1, quantity=2.0, is_buyer_maker=True),   # aggressive sell
        make_message(price=100.0, time_us=T0_US, agg_id=2, quantity=2.0, is_buyer_maker=False),  # aggressive buy
    ]
    rows = (add_signed_quantity(parse_trades(raw_df(spark, messages)))
            .orderBy("agg_trade_id")
            .collect())

    assert rows[0]["signed_quantity"] == -2.0
    assert rows[1]["signed_quantity"] == 2.0