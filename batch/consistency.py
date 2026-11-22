"""Consistency test: streaming bars (TimescaleDB) vs Spark batch bars vs DuckDB bars.

Compares window by window, keyed by (symbol, window_start), for each window size:
  - streaming vs Spark batch (same feature code, so it isolates the streaming semantics);
  - DuckDB vs Spark batch (independent engine and SQL implementation).
Exact equality for window_end, open, high, low, close, n_agg_trades, n_trades; relative
tolerance (default 1e-9) for volume, quote_volume, vwap, buy_volume, sell_volume; for
signed_volume and ofi, which can be close to zero by cancellation, the tolerance is
relative to the scale of the bar (|diff| <= tol * volume, and |diff| <= tol for ofi).

Windows missing in streaming are expected only at the end of the replay: in append mode
a window is emitted once the watermark (max event time over all symbols - delay) passes
its end, so windows with window_end > last event time - delay are never emitted. Any other
missing window, any extra window and any differing window is unexpected.

Writes results/consistency/<tag>.csv (one row per pair, window size and symbol) and
<tag>_examples.csv (differing or unexpected windows, if any); exits 1 on any unexpected
difference.

Usage: python batch/consistency.py --symbols BTCUSDT ETHUSDT --start 2026-11-01 --end 2026-11-01
"""
import argparse
import re
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "streaming"))
from pipeline_config import load_config  # noqa: E402

KEY = ["symbol", "window_start"]
EXACT_COLUMNS = ["window_end", "open", "high", "low", "close", "n_agg_trades", "n_trades"]
RELATIVE_COLUMNS = ["volume", "quote_volume", "vwap", "buy_volume", "sell_volume"]
SCALED_COLUMNS = {"signed_volume": "volume", "ofi": None}     # column -> scale (None = 1)
VALUE_COLUMNS = EXACT_COLUMNS + RELATIVE_COLUMNS + list(SCALED_COLUMNS)
WINDOW_US = {"1s": 1_000_000, "1m": 60_000_000}
UNIT_US = {"millisecond": 1_000, "second": 1_000_000, "minute": 60_000_000, "hour": 3_600_000_000}


def parse_duration_us(text: str) -> int:
    """'10 seconds' -> 10_000_000 (units: millisecond, second, minute, hour; plural ok)."""
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*(millisecond|second|minute|hour)s?\s*", text)
    if not match:
        raise ValueError(f"cannot parse duration {text!r}")
    return int(float(match.group(1)) * UNIT_US[match.group(2)])


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Options: --symbols, --start, --end, --windows (1s 1m), --watermark (default from the
    config file), --batch-dir, --duckdb-dir, --parquet, --dsn, --rel-tol, --out-dir, --tag."""
    config = load_config()
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--windows", nargs="+", choices=sorted(WINDOW_US), default=["1s", "1m"])
    parser.add_argument("--watermark", default=config["watermark"],
                        help="watermark delay used by the streaming run")
    parser.add_argument("--batch-dir", default="data/derived/bars_batch")
    parser.add_argument("--duckdb-dir", default="data/derived/bars_duckdb")
    parser.add_argument("--parquet", default="data/parquet/aggTrades")
    parser.add_argument("--dsn", default=config["dsn"])
    parser.add_argument("--rel-tol", type=float, default=1e-9)
    parser.add_argument("--out-dir", default="results/consistency")
    parser.add_argument("--tag", default=None, help="output file name (default from the inputs)")
    return parser.parse_args(argv)


def read_parquet_bars(root: str, label: str, symbols: list[str], start: date, end: date) -> pd.DataFrame:
    """Bars of one window size from a <root>/window=<label>/symbol=<S>/ folder, timestamps
    as epoch microseconds, restricted to window starts within [start, end + 1 day)."""
    pattern = Path(root) / f"window={label}" / "*" / "*.parquet"
    lo, hi = _day_bounds_us(start, end)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    query = f"""
        SELECT symbol, epoch_us(window_start) AS window_start, epoch_us(window_end) AS window_end,
               {', '.join(c for c in VALUE_COLUMNS if c != 'window_end')}
        FROM read_parquet('{pattern}', hive_partitioning = true)
        WHERE symbol IN ({', '.join(repr(s) for s in symbols)})
          AND epoch_us(window_start) >= {lo} AND epoch_us(window_start) < {hi}"""
    return con.execute(query).df()


def read_db_bars(dsn: str, label: str, symbols: list[str], start: date, end: date) -> pd.DataFrame:
    """Streaming bars of one window size from TimescaleDB (table bars_<label>), timestamps
    converted exactly to epoch microseconds."""
    lo, hi = _day_bounds_us(start, end)
    to_us = "(extract(epoch FROM {c}) * 1000000)::bigint"
    query = f"""
        SELECT symbol, {to_us.format(c='window_start')} AS window_start,
               {to_us.format(c='window_end')} AS window_end,
               {', '.join(c for c in VALUE_COLUMNS if c != 'window_end')}
        FROM bars_{label}
        WHERE symbol = ANY(%s)
          AND window_start >= to_timestamp(%s / 1e6) AND window_start < to_timestamp(%s / 1e6)"""
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(query, (symbols, lo, hi))
        columns = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)


def last_event_us(parquet: str, symbols: list[str], start: date, end: date) -> int:
    """Latest trade time (time_us) over the symbols and days: drives the final watermark."""
    pattern = Path(parquet) / "*" / "*" / "*.parquet"
    return duckdb.execute(f"""
        SELECT max(time_us) FROM read_parquet('{pattern}', hive_partitioning = true)
        WHERE symbol IN ({', '.join(repr(s) for s in symbols)})
          AND date BETWEEN DATE '{start}' AND DATE '{end}'""").fetchone()[0]


def _day_bounds_us(start: date, end: date) -> tuple[int, int]:
    """[start 00:00 UTC, end + 1 day 00:00 UTC) as epoch microseconds."""
    epoch = date(1970, 1, 1)
    return ((start - epoch).days * 86_400_000_000,
            (end + timedelta(days=1) - epoch).days * 86_400_000_000)


def values_equal(a: pd.DataFrame, b: pd.DataFrame, rel_tol: float) -> pd.DataFrame:
    """Per-column boolean frame: True where the bar values of a and b (aligned rows) agree."""
    result = pd.DataFrame(index=a.index)
    for c in EXACT_COLUMNS:
        result[c] = a[c].to_numpy() == b[c].to_numpy()
    for c in RELATIVE_COLUMNS:
        x, y = a[c].astype(float).to_numpy(), b[c].astype(float).to_numpy()
        result[c] = abs(x - y) <= rel_tol * pd.concat([abs(a[c]), abs(b[c])], axis=1).max(axis=1).to_numpy()
    for c, scale in SCALED_COLUMNS.items():
        x, y = a[c].astype(float).to_numpy(), b[c].astype(float).to_numpy()
        bound = rel_tol * (b[scale].astype(float).to_numpy() if scale else 1.0)
        result[c] = abs(x - y) <= bound
    return result


def compare(test: pd.DataFrame, reference: pd.DataFrame, rel_tol: float,
            expected_missing_after_us: int | None) -> tuple[dict, pd.DataFrame]:
    """Compare test bars with reference bars of one symbol and window size.

    expected_missing_after_us: windows of the reference with window_end greater than this
    value may be missing from test (streaming); None means no window may be missing.
    Return (counts, examples) where examples lists every differing or unexpected window."""
    merged = reference.merge(test, on=KEY, how="outer", suffixes=("_ref", "_test"), indicator=True)
    both = merged[merged["_merge"] == "both"].reset_index(drop=True)
    ref_only = merged[merged["_merge"] == "left_only"]
    test_only = merged[merged["_merge"] == "right_only"]

    ref_vals = both[[f"{c}_ref" for c in VALUE_COLUMNS]].set_axis(VALUE_COLUMNS, axis=1)
    test_vals = both[[f"{c}_test" for c in VALUE_COLUMNS]].set_axis(VALUE_COLUMNS, axis=1)
    equal = values_equal(test_vals, ref_vals, rel_tol)
    differs = ~equal.all(axis=1)

    if expected_missing_after_us is None:
        expected = pd.Series(False, index=ref_only.index)
    else:
        expected = ref_only["window_end_ref"] > expected_missing_after_us

    rel_diffs = [(abs(test_vals[c] - ref_vals[c]) / ref_vals[c].abs().where(ref_vals[c] != 0, 1.0)).max()
                 for c in RELATIVE_COLUMNS] if len(both) else [0.0]
    counts = {
        "reference_windows": len(reference),
        "test_windows": len(test),
        "matched": int((~differs).sum()),
        "differing": int(differs.sum()),
        "missing_expected": int(expected.sum()),
        "missing_unexpected": int((~expected).sum()),
        "extra": len(test_only),
        "max_rel_diff": float(max(rel_diffs)) if rel_diffs else 0.0,
    }

    examples = []
    for i in both.index[differs]:
        bad = [c for c in VALUE_COLUMNS if not equal.loc[i, c]]
        examples.append({"kind": "differing", "symbol": both.loc[i, "symbol"],
                         "window_start_us": int(both.loc[i, "window_start"]),
                         "columns": " ".join(bad),
                         "reference": " ".join(str(both.loc[i, f"{c}_ref"]) for c in bad),
                         "test": " ".join(str(both.loc[i, f"{c}_test"]) for c in bad)})
    for _, row in ref_only[~expected].iterrows():
        examples.append({"kind": "missing", "symbol": row["symbol"],
                         "window_start_us": int(row["window_start"]), "columns": "",
                         "reference": f"n_agg_trades={row['n_agg_trades_ref']}", "test": ""})
    for _, row in test_only.iterrows():
        examples.append({"kind": "extra", "symbol": row["symbol"],
                         "window_start_us": int(row["window_start"]), "columns": "",
                         "reference": "", "test": f"n_agg_trades={row['n_agg_trades_test']}"})
    return counts, pd.DataFrame(examples)


def main() -> None:
    """Load the three sources, compare them per window size and symbol, write the CSVs."""
    args = parse_args()
    watermark_us = parse_duration_us(args.watermark)
    last_us = last_event_us(args.parquet, args.symbols, args.start, args.end)
    # Spark keeps the watermark in milliseconds: floor(last event ms) - delay.
    final_watermark_us = (last_us // 1000) * 1000 - watermark_us

    summary, examples = [], []
    for label in args.windows:
        spark = read_parquet_bars(args.batch_dir, label, args.symbols, args.start, args.end)
        sources = {
            "streaming": (read_db_bars(args.dsn, label, args.symbols, args.start, args.end),
                          final_watermark_us),
            "duckdb": (read_parquet_bars(args.duckdb_dir, label, args.symbols, args.start, args.end),
                       None),
        }
        for name, (bars, missing_after) in sources.items():
            for symbol in args.symbols:
                counts, ex = compare(bars[bars["symbol"] == symbol],
                                     spark[spark["symbol"] == symbol], args.rel_tol, missing_after)
                summary.append({"pair": f"{name}_vs_spark_batch", "window": label,
                                "symbol": symbol, **counts})
                if len(ex):
                    examples.append(ex.assign(pair=f"{name}_vs_spark_batch", window=label))

    table = pd.DataFrame(summary)
    tag = args.tag or f"consistency_{'_'.join(args.symbols)}_{args.start}_{args.end}"
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    table.to_csv(out_dir / f"{tag}.csv", index=False)
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(table.to_string(index=False))
    print(f"last event {pd.Timestamp(last_us, unit='us', tz='UTC')}, final watermark "
          f"{pd.Timestamp(final_watermark_us, unit='us', tz='UTC')} ({args.watermark})")

    unexpected = int(table[["differing", "missing_unexpected", "extra"]].sum().sum())
    examples_path = out_dir / f"{tag}_examples.csv"
    if examples:
        all_examples = pd.concat(examples, ignore_index=True)
        all_examples.insert(0, "window_start", pd.to_datetime(all_examples["window_start_us"],
                                                              unit="us", utc=True))
        all_examples.to_csv(examples_path, index=False)
        print(f"{len(all_examples)} unexpected windows, examples in {examples_path}:")
        print(all_examples.head(10).to_string(index=False))
    elif examples_path.exists():
        examples_path.unlink()
    print(f"written {out_dir / f'{tag}.csv'}")
    if unexpected:
        print(f"CONSISTENCY FAILED: {unexpected} unexpected differences")
        sys.exit(1)
    print("CONSISTENCY OK: no unexpected difference")


if __name__ == "__main__":
    main()
