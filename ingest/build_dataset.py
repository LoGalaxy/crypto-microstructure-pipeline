"""Build the Parquet dataset for many symbols and days: download, verify, convert, validate,
and optionally delete the raw ZIP and CSV once the Parquet day is validated.

Resumable: a day whose Parquet file already exists (and is readable) is skipped, so the
command can be interrupted and run again. Each processed day is appended to a manifest CSV
(symbol, date, rows, ZIP / CSV / Parquet bytes), used to report the dataset size.

Usage: python ingest/build_dataset.py --symbols BTCUSDT ETHUSDT --start 2026-08-01 \
           --end 2026-10-31 [--delete-raw] [--manifest data/manifest_aggTrades.csv]
"""
import argparse
import csv
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import requests

from download import daily_url, download_file, extract_csv, verify_checksum
from to_parquet import convert_day, date_range, partition_path

MANIFEST_FIELDS = ["symbol", "date", "rows", "zip_bytes", "csv_bytes", "parquet_bytes",
                   "seconds", "status", "recorded_at"]


def parse_args() -> argparse.Namespace:
    """Options: --symbols, --start, --end (inclusive), --raw, --out, --manifest,
    --delete-raw (delete ZIP and CSV after a validated conversion)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--raw", default="data/raw/aggTrades", type=Path)
    parser.add_argument("--out", default="data/parquet/aggTrades", type=Path)
    parser.add_argument("--manifest", default="data/manifest_aggTrades.csv", type=Path)
    parser.add_argument("--delete-raw", action="store_true")
    return parser.parse_args()


def parquet_rows(path: Path) -> int | None:
    """Row count of an existing, readable Parquet file, else None."""
    try:
        return pq.ParquetFile(path).metadata.num_rows
    except (OSError, ValueError):
        return None


def build_day(symbol: str, day: date, raw_dir: Path, out_dir: Path, delete_raw: bool,
              session: requests.Session) -> dict:
    """Download, verify, extract, convert and validate one day; return a manifest row."""
    t0 = time.perf_counter()
    dest = partition_path(out_dir, symbol, day)
    rows = parquet_rows(dest) if dest.exists() else None
    if rows:
        return {"symbol": symbol, "date": day.isoformat(), "rows": rows, "zip_bytes": "",
                "csv_bytes": "", "parquet_bytes": dest.stat().st_size, "seconds": 0,
                "status": "existing"}

    url = daily_url(symbol, day)
    zip_path = raw_dir / symbol / url.rsplit("/", 1)[-1]
    csv_path = zip_path.with_suffix(".csv")
    download_file(url, zip_path, session)
    verify_checksum(zip_path, url + ".CHECKSUM", session)
    # A CSV left by an interrupted run may be truncated: always re-extract from the
    # checksum-verified ZIP before converting.
    csv_path.unlink(missing_ok=True)
    extract_csv(zip_path, zip_path.parent)
    zip_bytes, csv_bytes = zip_path.stat().st_size, csv_path.stat().st_size

    _, rows = convert_day(symbol, day, raw_dir, out_dir, force=True)   # validates the day
    written = parquet_rows(dest)
    if written != rows:
        raise ValueError(f"{symbol} {day}: Parquet has {written} rows, expected {rows}")
    if delete_raw:
        csv_path.unlink()
        zip_path.unlink()
    return {"symbol": symbol, "date": day.isoformat(), "rows": rows, "zip_bytes": zip_bytes,
            "csv_bytes": csv_bytes, "parquet_bytes": dest.stat().st_size,
            "seconds": round(time.perf_counter() - t0, 2),
            "status": "converted, raw deleted" if delete_raw else "converted"}


def append_manifest(path: Path, row: dict) -> None:
    """Append one row to the manifest CSV (header written on creation)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_FIELDS)
        if new:
            writer.writeheader()
        writer.writerow({**row, "recorded_at": datetime.now(timezone.utc).isoformat()})


def main() -> None:
    """Process every symbol and day; one line per day; stop at the first error."""
    args = parse_args()
    session = requests.Session()
    for symbol in args.symbols:
        for day in date_range(args.start, args.end):
            row = build_day(symbol, day, args.raw, args.out, args.delete_raw, session)
            if row["status"] != "existing":
                append_manifest(args.manifest, row)
            print(f"{day} {symbol} {row['status']}: {row['rows']:,} rows, "
                  f"parquet {int(row['parquet_bytes']) / 1e6:.1f} MB, {row['seconds']} s",
                  flush=True)


if __name__ == "__main__":
    main()
