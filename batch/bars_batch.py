"""Spark batch job: Parquet aggTrades history -> bars (1 second and/or 1 minute) -> Parquet.

Uses the same feature function as the streaming job (streaming/features.py), without a
watermark. Output: <out>/window=<1s|1m>/symbol=<S>/part-*.parquet (overwrite per symbol).

Usage: python batch/bars_batch.py --symbols BTCUSDT ETHUSDT --start 2026-11-01 --end 2026-11-01
       [--windows 1s 1m] [--cores 8] [--out data/derived/bars_batch] [--timings-json f.json]
Prints the total wall time (including JVM start-up) and the compute time (first read to
end of the last write)."""
import time

SCRIPT_START = time.perf_counter()      # before importing pyspark: total includes JVM start

import argparse                          # noqa: E402
import json                              # noqa: E402
import sys                               # noqa: E402
from datetime import date                # noqa: E402
from pathlib import Path                 # noqa: E402

STREAMING_DIR = Path(__file__).resolve().parent.parent / "streaming"
sys.path.insert(0, str(STREAMING_DIR))

from pyspark.sql import SparkSession     # noqa: E402
from pyspark.sql import functions as F   # noqa: E402

from features import ohlcv_bars, trades_from_parquet  # noqa: E402

WINDOWS: dict[str, str] = {"1s": "1 second", "1m": "1 minute"}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Options: --symbols, --start, --end (inclusive dates), --windows (1s 1m), --cores N
    (local[N]), --parquet (input root), --out (output root), --driver-memory,
    --timings-json (optional file for the timings)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--windows", nargs="+", choices=sorted(WINDOWS), default=["1s", "1m"])
    parser.add_argument("--cores", type=int, default=None, help="local[N]; default local[*]")
    parser.add_argument("--parquet", default="data/parquet/aggTrades")
    parser.add_argument("--out", default="data/derived/bars_batch")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--timings-json", default=None)
    return parser.parse_args(argv)


def build_spark(cores: int | None, driver_memory: str) -> SparkSession:
    """Local SparkSession in UTC; Parquet timestamps written as INT64 microseconds (readable
    by DuckDB and pyarrow); dynamic partition overwrite, so rewriting one symbol keeps the
    others."""
    master = f"local[{cores}]" if cores else "local[*]"
    spark = (SparkSession.builder
             .appName("bars-batch")
             .master(master)
             .config("spark.driver.memory", driver_memory)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addPyFile(str(STREAMING_DIR / "features.py"))
    return spark


def read_trades(spark: SparkSession, parquet: str, symbols: list[str], start: date, end: date):
    """Stored trades of the symbols between start and end (inclusive), with symbol and date
    as partition columns (basePath), as typed trade rows with event_time."""
    stored = (spark.read.option("basePath", parquet).parquet(parquet)
              .where(F.col("symbol").isin(symbols)
                     & (F.col("date") >= F.lit(start)) & (F.col("date") <= F.lit(end))))
    return trades_from_parquet(stored)


def main() -> None:
    """Read, aggregate every requested window size, write, print timings."""
    args = parse_args()
    spark = build_spark(args.cores, args.driver_memory)
    spark_ready = time.perf_counter()

    trades = read_trades(spark, args.parquet, args.symbols, args.start, args.end)
    for label in args.windows:
        bars = ohlcv_bars(trades, WINDOWS[label])
        (bars.write.mode("overwrite").partitionBy("symbol")
             .parquet(str(Path(args.out) / f"window={label}")))
    compute_end = time.perf_counter()

    bar_counts = {label: spark.read.parquet(str(Path(args.out) / f"window={label}"))
                  .where(F.col("symbol").isin(args.symbols)).count()
                  for label in args.windows}
    spark.stop()
    timings = {
        "engine": "spark", "symbols": args.symbols, "start": str(args.start),
        "end": str(args.end), "windows": args.windows, "cores": args.cores,
        "startup_s": round(spark_ready - SCRIPT_START, 3),
        "compute_s": round(compute_end - spark_ready, 3),
        "total_s": round(compute_end - SCRIPT_START, 3),
        "bars": bar_counts,
    }
    print(f"bars: {bar_counts}")
    print(f"total wall time {timings['total_s']:.2f} s (JVM start-up {timings['startup_s']:.2f} s), "
          f"compute time {timings['compute_s']:.2f} s")
    print("TIMINGS " + json.dumps(timings))
    if args.timings_json:
        Path(args.timings_json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.timings_json).write_text(json.dumps(timings) + "\n")


if __name__ == "__main__":
    main()
