"""Unit tests for streaming/features.py on small hand-written datasets."""
import pytest
from pyspark.sql import functions as F

from conftest import SECOND_US, T0_US, collect_bars, make_message, raw_df
from features import BAR_COLUMNS, add_signed_quantity, ohlcv_bars, parse_trades
from replay import to_message


# ---------------------------------------------------------------------------
# Local helper: parse -> 1-minute bars -> sorted dicts
# ---------------------------------------------------------------------------

def bars_for(spark, messages: list[str], window: str = "1 minute") -> list[dict]:
    """Parse the messages, aggregate bars (1 minute by default), return them as sorted dicts."""
    trades = parse_trades(raw_df(spark, messages))
    return collect_bars(ohlcv_bars(trades, window))


# ---------------------------------------------------------------------------
# 1. Message parsing
# ---------------------------------------------------------------------------

def test_parse_trades_types_and_time(spark):
    """Parsed price is a float and event_time comes from microseconds."""
    time_us = T0_US + 447_286                       # 00:00:00.447286 UTC
    trades = parse_trades(raw_df(spark, [make_message(price=77582.02, time_us=time_us, agg_id=1)]))

    assert trades.count() == 1
    row = trades.select("price", F.unix_micros("event_time").alias("event_us")).collect()[0]
    assert isinstance(row["price"], float)
    assert row["price"] == 77582.02
    # event_time must be built from microseconds, not milliseconds or seconds
    assert row["event_us"] == time_us


def test_parse_trades_drops_malformed(spark):
    """Non-JSON messages and messages without time_us are dropped."""
    messages = [
        "not json",
        '{"symbol": "BTCUSDT"}',                    # valid JSON but no time_us
        make_message(price=100.0, time_us=T0_US, agg_id=1),
    ]
    trades = parse_trades(raw_df(spark, messages))

    assert trades.count() == 1


def test_contract_with_replay_producer(spark):
    """A message built by the replay producer is parsed into the same values."""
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
    """Open and close follow event time, not arrival order."""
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
    """Trades in the same microsecond: open and close follow agg_trade_id."""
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
    """A 1-minute window includes its start and excludes its end."""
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
    """Volume, aggTrade count and individual trade count of a bar."""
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
    """Each symbol gets its own bar for the same minute."""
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
    """Seller-initiated trades (buyer is maker) count negative, buyer-initiated positive."""
    messages = [
        make_message(price=100.0, time_us=T0_US, agg_id=1, quantity=2.0, is_buyer_maker=True),   # aggressive sell
        make_message(price=100.0, time_us=T0_US, agg_id=2, quantity=2.0, is_buyer_maker=False),  # aggressive buy
    ]
    rows = (add_signed_quantity(parse_trades(raw_df(spark, messages)))
            .orderBy("agg_trade_id")
            .collect())

    assert rows[0]["signed_quantity"] == -2.0
    assert rows[1]["signed_quantity"] == 2.0


# ---------------------------------------------------------------------------
# 4. Order-flow features (T13): VWAP, buy/sell volume, OFI, 1-second bars
# ---------------------------------------------------------------------------

def test_bar_columns_order(spark):
    """ohlcv_bars returns exactly BAR_COLUMNS, in that order."""
    trades = parse_trades(raw_df(spark, [make_message(price=100.0, time_us=T0_US, agg_id=1)]))

    assert ohlcv_bars(trades, "1 minute").columns == BAR_COLUMNS


def test_vwap_and_quote_volume(spark):
    """VWAP is quote volume over volume, not the plain mean price."""
    messages = [
        make_message(price=100.0, time_us=T0_US + 1 * SECOND_US, agg_id=1, quantity=1.0),
        make_message(price=110.0, time_us=T0_US + 2 * SECOND_US, agg_id=2, quantity=3.0),
    ]
    bar = bars_for(spark, messages)[0]

    assert bar["quote_volume"] == pytest.approx(430.0)       # 100 * 1 + 110 * 3
    assert bar["vwap"] == pytest.approx(107.5)               # 430 / 4, not the plain mean 105


def test_buy_sell_volume_and_ofi(spark):
    """Buy and sell volume by aggressor side, and OFI = (buy - sell) / volume."""
    messages = [
        make_message(price=100.0, time_us=T0_US + 1 * SECOND_US, agg_id=1, quantity=0.5,
                     is_buyer_maker=False),                  # aggressive buy
        make_message(price=100.0, time_us=T0_US + 2 * SECOND_US, agg_id=2, quantity=0.2,
                     is_buyer_maker=True),                   # aggressive sell
        make_message(price=100.0, time_us=T0_US + 3 * SECOND_US, agg_id=3, quantity=0.3,
                     is_buyer_maker=False),                  # aggressive buy
    ]
    bar = bars_for(spark, messages)[0]

    assert bar["buy_volume"] == pytest.approx(0.8)
    assert bar["sell_volume"] == pytest.approx(0.2)
    assert bar["signed_volume"] == pytest.approx(0.6)
    assert bar["ofi"] == pytest.approx(0.6)                  # (0.8 - 0.2) / 1.0


def test_ofi_bounds(spark):
    """OFI is -1 for only sells, +1 for only buys, and within [-1, 1] otherwise."""
    only_sells = [make_message(price=100.0, time_us=T0_US + i * SECOND_US, agg_id=i,
                               quantity=0.1 * i, is_buyer_maker=True) for i in range(1, 4)]
    only_buys = [make_message(price=100.0, time_us=T0_US + 60 * SECOND_US + i * SECOND_US,
                              agg_id=10 + i, quantity=0.1 * i) for i in range(1, 4)]
    mixed = [make_message(price=100.0, time_us=T0_US + 120 * SECOND_US + i * SECOND_US,
                          agg_id=20 + i, quantity=0.37 * i, is_buyer_maker=(i % 3 == 0))
             for i in range(1, 20)]
    bars = bars_for(spark, only_sells + only_buys + mixed)

    assert [round(b["ofi"], 12) for b in bars[:2]] == [-1.0, 1.0]
    assert all(-1.0 <= b["ofi"] <= 1.0 for b in bars)
    assert -1.0 < bars[2]["ofi"] < 1.0


def test_one_second_boundaries(spark):
    """1-second windows split exactly on the second."""
    messages = [
        make_message(price=100.0, time_us=T0_US + SECOND_US - 1, agg_id=1),   # 00:00:00.999999
        make_message(price=101.0, time_us=T0_US + SECOND_US, agg_id=2),       # 00:00:01.000000
        make_message(price=102.0, time_us=T0_US + SECOND_US + 1, agg_id=3),   # 00:00:01.000001
    ]
    bars = bars_for(spark, messages, window="1 second")

    assert [b["window_start"] for b in bars] == [T0_US, T0_US + SECOND_US]
    assert [b["window_end"] - b["window_start"] for b in bars] == [SECOND_US, SECOND_US]
    assert [b["n_agg_trades"] for b in bars] == [1, 2]
    assert (bars[1]["open"], bars[1]["close"]) == (101.0, 102.0)


def test_max_t_produce(spark):
    """max_t_produce is the latest producer timestamp of the bar, null when absent."""
    with_produce = [
        make_message(price=100.0, time_us=T0_US + 1 * SECOND_US, agg_id=1, t_produce=5_000),
        make_message(price=100.0, time_us=T0_US + 2 * SECOND_US, agg_id=2, t_produce=9_000),
        make_message(price=100.0, time_us=T0_US + 3 * SECOND_US, agg_id=3, t_produce=7_000),
    ]
    assert bars_for(spark, with_produce)[0]["max_t_produce"] == 9_000

    # Producer timestamp absent from the message: null, not an error
    assert bars_for(spark, [make_message(price=100.0, time_us=T0_US, agg_id=1)])[0]["max_t_produce"] is None

    # Batch input (Parquet) has no t_produce column at all
    trades = parse_trades(raw_df(spark, [make_message(price=100.0, time_us=T0_US, agg_id=1)]))
    bars = collect_bars(ohlcv_bars(trades.drop("t_produce"), "1 minute"))
    assert bars[0]["max_t_produce"] is None
