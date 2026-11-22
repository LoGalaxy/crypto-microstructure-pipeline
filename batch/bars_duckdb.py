"""DuckDB baseline: Parquet aggTrades history -> bars (1 second and/or 1 minute) -> Parquet.

Same features, schema and layout as the Spark batch job (batch/bars_batch.py):
<out>/window=<1s|1m>/symbol=<S>/*.parquet, overwritten per requested symbol.

Usage: python batch/bars_duckdb.py --symbols BTCUSDT ETHUSDT --start 2026-11-01 --end 2026-11-01
       [--windows 1s 1m] [--threads 8] [--out data/derived/bars_duckdb] [--timings-json f.json]
Prints the same timings as the Spark job: total wall time (from script start), start-up
(connection and settings) and compute time (first read to end of the last write)."""
import time

SCRIPT_START = time.perf_counter()

import argparse                          # noqa: E402
import json                              # noqa: E402
import re                                # noqa: E402
import shutil                            # noqa: E402
from datetime import date                # noqa: E402
from pathlib import Path                 # noqa: E402

import duckdb                            # noqa: E402

# Window label -> width in microseconds (windows aligned on the epoch, like Spark).
WINDOW_US: dict[str, int] = {"1s": 1_000_000, "1m": 60_000_000}
SYMBOL_PATTERN = re.compile(r"^[A-Z0-9]+$")

# Bar columns in the order of features.BAR_COLUMNS (symbol becomes the partition folder).
BARS_SQL = """
SELECT CAST(make_timestamp(window_us) AS TIMESTAMPTZ)                 AS window_start,
       CAST(make_timestamp(window_us + {width}) AS TIMESTAMPTZ)       AS window_end,
       symbol,
       open, high, low, close, volume, n_agg_trades, n_trades,
       quote_volume,
       quote_volume / volume                                         AS vwap,
       buy_volume, sell_volume,
       buy_volume - sell_volume                                      AS signed_volume,
       (buy_volume - sell_volume) / volume                           AS ofi,
       CAST(NULL AS BIGINT)                                          AS max_t_produce
FROM (
    SELECT (time_us // {width}) * {width}                                    AS window_us,
           symbol,
           arg_min(price, {{'t': time_us, 'id': agg_trade_id}})               AS open,
           max(price)                                                        AS high,
           min(price)                                                        AS low,
           arg_max(price, {{'t': time_us, 'id': agg_trade_id}})               AS close,
           sum(quantity)                                                     AS volume,
           CAST(count(*) AS BIGINT)                                          AS n_agg_trades,
           CAST(sum(last_trade_id - first_trade_id + 1) AS BIGINT)           AS n_trades,
           sum(price * quantity)                                             AS quote_volume,
           sum(CASE WHEN NOT is_buyer_maker THEN quantity ELSE 0.0 END)      AS buy_volume,
           sum(CASE WHEN is_buyer_maker THEN quantity ELSE 0.0 END)          AS sell_volume
    FROM read_parquet('{source}', hive_partitioning = true)
    WHERE symbol IN ({symbols}) AND date BETWEEN DATE '{start}' AND DATE '{end}'
    GROUP BY window_us, symbol
)
"""


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Options: --symbols, --start, --end (inclusive dates), --windows (1s 1m), --threads N
    (default: DuckDB's default, all cores), --parquet (input root), --out (output root),
    --timings-json (optional file for the timings)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--windows", nargs="+", choices=sorted(WINDOW_US), default=["1s", "1m"])
    parser.add_argument("--threads", type=int, default=None)
    parser.add_argument("--parquet", default="data/parquet/aggTrades")
    parser.add_argument("--out", default="data/derived/bars_duckdb")
    parser.add_argument("--timings-json", default=None)
    args = parser.parse_args(argv)
    bad = [s for s in args.symbols if not SYMBOL_PATTERN.match(s)]
    if bad:
        parser.error(f"invalid symbol(s): {bad}")
    return args


def connect(threads: int | None) -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB connection in UTC, with the requested number of threads."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    if threads:
        con.execute(f"SET threads = {int(threads)}")
    return con


def bars_query(parquet: str, symbols: list[str], start: date, end: date, label: str) -> str:
    """SQL computing the bars of one window size from the partitioned trades."""
    for symbol in symbols:
        if not SYMBOL_PATTERN.match(symbol):
            raise ValueError(f"invalid symbol {symbol!r}")
    source = str(Path(parquet) / "*" / "*" / "*.parquet")
    return BARS_SQL.format(width=WINDOW_US[label], source=source,
                           symbols=", ".join(f"'{s}'" for s in symbols),
                           start=start.isoformat(), end=end.isoformat())


def write_bars(con: duckdb.DuckDBPyConnection, query: str, out_dir: Path,
               symbols: list[str]) -> None:
    """Replace the requested symbols' folders under out_dir with the query result,
    partitioned by symbol (one folder per symbol, like Spark's partitionBy)."""
    for symbol in symbols:
        shutil.rmtree(out_dir / f"symbol={symbol}", ignore_errors=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({query}) TO '{out_dir}' "
                "(FORMAT parquet, PARTITION_BY (symbol), OVERWRITE_OR_IGNORE)")


def main() -> None:
    """Compute and write every requested window size, then print timings."""
    args = parse_args()
    con = connect(args.threads)
    ready = time.perf_counter()
    for label in args.windows:
        query = bars_query(args.parquet, args.symbols, args.start, args.end, label)
        write_bars(con, query, Path(args.out) / f"window={label}", args.symbols)
    compute_end = time.perf_counter()

    bar_counts = {}
    for label in args.windows:
        pattern = Path(args.out) / f"window={label}" / "*" / "*.parquet"
        bar_counts[label] = con.execute(
            f"SELECT count(*) FROM read_parquet('{pattern}', hive_partitioning = true) "
            f"WHERE symbol IN ({', '.join(repr(s) for s in args.symbols)})").fetchone()[0]
    con.close()
    timings = {
        "engine": "duckdb", "symbols": args.symbols, "start": str(args.start),
        "end": str(args.end), "windows": args.windows, "threads": args.threads,
        "startup_s": round(ready - SCRIPT_START, 3),
        "compute_s": round(compute_end - ready, 3),
        "total_s": round(compute_end - SCRIPT_START, 3),
        "bars": bar_counts,
    }
    print(f"bars: {bar_counts}")
    print(f"total wall time {timings['total_s']:.2f} s (start-up {timings['startup_s']:.2f} s), "
          f"compute time {timings['compute_s']:.2f} s")
    print("TIMINGS " + json.dumps(timings))
    if args.timings_json:
        Path(args.timings_json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.timings_json).write_text(json.dumps(timings) + "\n")


if __name__ == "__main__":
    main()
