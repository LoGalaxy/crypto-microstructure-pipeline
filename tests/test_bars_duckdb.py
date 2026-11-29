"""Tests for the DuckDB baseline: struct ordering of open/close and equality with Spark."""
import math
from datetime import date

import pyarrow.parquet as pq

from bars_batch import read_trades
from bars_duckdb import bars_query, connect, write_bars
from conftest import SECOND_US, T0_US, collect_bars, trade, write_day
from features import BAR_COLUMNS, ohlcv_bars


def duckdb_bars(con, root, symbols, label) -> list[dict]:
    """Run the baseline query and return dicts like conftest.collect_bars
    (timestamps as epoch microseconds, sorted by symbol and window_start)."""
    query = bars_query(str(root), symbols, date(2026, 11, 1), date(2026, 11, 1), label)
    columns = ", ".join(f"epoch_us({c}) AS {c}" if c in ("window_start", "window_end") else c
                        for c in BAR_COLUMNS)
    rel = con.sql(f"SELECT {columns} FROM ({query}) ORDER BY symbol, window_start")
    return [dict(zip(rel.columns, row)) for row in rel.fetchall()]


def test_duckdb_struct_key_orders_by_time_then_id():
    """DuckDB compares the {t, id} struct by time first, then by trade id."""
    # Same microsecond: agg_trade_id decides. Earlier time wins even with a larger id.
    con = connect(threads=1)
    row = con.execute("""
        SELECT arg_min(price, {'t': t, 'id': id}), arg_max(price, {'t': t, 'id': id})
        FROM (VALUES (5, 2, 200.0), (5, 1, 100.0), (4, 9, 50.0), (6, 0, 70.0),
                     (6, 3, 80.0)) v(t, id, price)""").fetchone()
    assert row == (50.0, 80.0)


def test_same_microsecond_tie_break(tmp_path):
    """Trades in the same microsecond: open and close follow agg_trade_id."""
    same = T0_US + 5 * SECOND_US
    write_day(tmp_path, "BTCUSDT", "2026-11-01",
              [trade(200.0, same, 2), trade(100.0, same, 1), trade(150.0, same, 3)])
    bar = duckdb_bars(connect(threads=1), tmp_path, ["BTCUSDT"], "1m")[0]

    assert (bar["open"], bar["close"]) == (100.0, 150.0)


def test_duckdb_bars_equal_spark_bars(spark, tmp_path):
    """DuckDB and Spark batch bars are equal (1 s and 1 min, two symbols)."""
    trades = [
        trade(100.0, T0_US + 1 * SECOND_US, 1, quantity=0.5),
        trade(102.0, T0_US + 1 * SECOND_US, 2, quantity=0.2, is_buyer_maker=True),
        trade(99.0, T0_US + 1 * SECOND_US + 999_999, 3, quantity=0.3, n_trades=4),
        trade(98.0, T0_US + 61 * SECOND_US, 4, quantity=1.5, is_buyer_maker=True),
        trade(97.5, T0_US + 61 * SECOND_US + 5, 5, quantity=0.25),
    ]
    write_day(tmp_path, "BTCUSDT", "2026-11-01", trades)
    write_day(tmp_path, "ETHUSDT", "2026-11-01", [trade(3000.0, T0_US + 2 * SECOND_US, 1)])
    con = connect(threads=2)
    spark_trades = read_trades(spark, str(tmp_path), ["BTCUSDT", "ETHUSDT"],
                               date(2026, 11, 1), date(2026, 11, 1))

    for label, window in (("1s", "1 second"), ("1m", "1 minute")):
        expected = collect_bars(ohlcv_bars(spark_trades, window))
        got = duckdb_bars(con, tmp_path, ["BTCUSDT", "ETHUSDT"], label)
        assert len(got) == len(expected)
        for g, e in zip(got, expected):
            assert set(g) == set(e)
            for column in BAR_COLUMNS:
                if isinstance(e[column], float):
                    assert math.isclose(g[column], e[column], rel_tol=1e-12), column
                else:
                    assert g[column] == e[column], column


def test_write_bars_layout_and_overwrite(tmp_path):
    """Output is window=/symbol= folders; the written symbol is replaced, others are kept."""
    source = tmp_path / "trades"
    write_day(source, "BTCUSDT", "2026-11-01", [trade(100.0, T0_US, 1)])
    out = tmp_path / "out" / "window=1m"
    stale = out / "symbol=BTCUSDT" / "old.parquet"
    stale.parent.mkdir(parents=True)
    stale.write_text("stale")
    kept = out / "symbol=ETHUSDT" / "data_0.parquet"
    kept.parent.mkdir(parents=True)
    kept.write_text("other symbol")

    con = connect(threads=1)
    write_bars(con, bars_query(str(source), ["BTCUSDT"], date(2026, 11, 1), date(2026, 11, 1), "1m"),
               out, ["BTCUSDT"])

    assert not stale.exists()                       # requested symbol replaced
    assert kept.exists()                            # other symbols untouched
    files = list((out / "symbol=BTCUSDT").glob("*.parquet"))
    assert len(files) == 1
    # The symbol lives in the folder name only, as with Spark's partitionBy
    assert pq.read_schema(files[0]).names == [c for c in BAR_COLUMNS if c != "symbol"]
