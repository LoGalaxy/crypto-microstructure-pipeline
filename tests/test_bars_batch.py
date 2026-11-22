"""Tests for the Spark batch path: Parquet trades -> the same bars as the streaming path."""
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from bars_batch import read_trades
from conftest import SECOND_US, T0_US, collect_bars, make_message, raw_df
from features import ohlcv_bars, parse_trades

DAY_US = 86_400 * SECOND_US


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


def test_read_trades_filters_and_rederives_event_time(spark, tmp_path):
    write_day(tmp_path, "BTCUSDT", "2026-11-01", [trade(100.0, T0_US + 5 * SECOND_US, 1)])
    write_day(tmp_path, "BTCUSDT", "2026-11-02", [trade(101.0, T0_US + DAY_US, 2)])
    write_day(tmp_path, "ETHUSDT", "2026-11-01", [trade(3000.0, T0_US + 7 * SECOND_US, 1)])

    trades = read_trades(spark, str(tmp_path), ["BTCUSDT"], date(2026, 11, 1), date(2026, 11, 1))
    rows = trades.selectExpr("symbol", "agg_trade_id", "unix_micros(event_time) AS event_us").collect()

    assert [(r.symbol, r.agg_trade_id) for r in rows] == [("BTCUSDT", 1)]
    assert rows[0].event_us == T0_US + 5 * SECOND_US          # from time_us, not the stored column
    assert "date" not in trades.columns and "t_produce" not in trades.columns


def test_batch_bars_equal_streaming_bars(spark, tmp_path):
    trades = [
        trade(100.0, T0_US + 1 * SECOND_US, 1, quantity=0.5),
        trade(102.0, T0_US + 1 * SECOND_US, 2, quantity=0.2, is_buyer_maker=True),   # same µs
        trade(99.0, T0_US + 30 * SECOND_US, 3, quantity=0.3, n_trades=4),
        trade(98.0, T0_US + 61 * SECOND_US, 4, quantity=1.5, is_buyer_maker=True),
    ]
    write_day(tmp_path, "BTCUSDT", "2026-11-01", trades)

    batch = read_trades(spark, str(tmp_path), ["BTCUSDT"], date(2026, 11, 1), date(2026, 11, 1))
    messages = [make_message(symbol="BTCUSDT", agg_id=t["agg_trade_id"], price=t["price"],
                             time_us=t["time_us"], quantity=t["quantity"],
                             is_buyer_maker=t["is_buyer_maker"],
                             n_trades=t["last_trade_id"] - t["first_trade_id"] + 1)
                for t in trades]
    streaming = parse_trades(raw_df(spark, messages))

    for window in ("1 second", "1 minute"):
        assert collect_bars(ohlcv_bars(batch, window)) == collect_bars(ohlcv_bars(streaming, window))
