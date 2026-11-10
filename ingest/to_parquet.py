"""Convert Binance aggTrades daily CSVs to validated, typed, partitioned Parquet."""
import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pv
import pyarrow.parquet as pq

RAW_COLUMNS: list[str] = ["agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id","time_us", "is_buyer_maker", "is_best_match"]
COLUMN_TYPES: dict[str, pa.DataType] = {"agg_trade_id":pa.int64(), "price":pa.float64(), "quantity":pa.float64(), "first_trade_id":pa.int64(), "last_trade_id":pa.int64(),"time_us":pa.int64(), "is_buyer_maker":pa.bool_(), "is_best_match":pa.bool_()}
KEEP_COLUMNS: list[str] = ["agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id","time_us", "is_buyer_maker"]


def parse_args() -> argparse.Namespace:
    """Options: --symbol, --start, --end (required), --raw (default data/raw/aggTrades),
    --out (default data/parquet/aggTrades), --force (flag: overwrite existing output)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--raw", default="data/raw/aggTrades", type=Path)
    parser.add_argument("--out", default="data/parquet/aggTrades", type=Path)
    parser.add_argument("--force",action="store_true", default=False)
    return parser.parse_args()


def date_range(start: date, end: date) -> Iterator[date]:
    """Yield every day from start to end, both included."""
    delta = timedelta(days=1)
    while start <= end:
        yield start
        start += delta


def read_aggtrades_csv(csv_path: Path) -> pa.Table:
    """Read a header-less aggTrades CSV with explicit names and types."""
    return pv.read_csv(csv_path, 
                read_options=pv.ReadOptions(column_names=RAW_COLUMNS), 
                convert_options=pv.ConvertOptions(column_types=COLUMN_TYPES, true_values=["True"], false_values=["False"]))



def add_event_time(table: pa.Table) -> pa.Table:
    """Keep KEEP_COLUMNS and append event_time (timestamp[us, UTC]) computed from time_us."""
    table = table.select(KEEP_COLUMNS)
    h = pc.cast(table["time_us"], pa.timestamp("us", tz="UTC"))
    return table.append_column("event_time", h)


def validate(table: pa.Table, day: date) -> None:
    """Raise ValueError if the data is inconsistent; print a warning for trade-id gaps."""

    agg_ids = table["agg_trade_id"].to_numpy()
    time_us = table["time_us"].to_numpy()
    first_ids = table["first_trade_id"].to_numpy()
    last_ids = table["last_trade_id"].to_numpy()

    for col in RAW_COLUMNS:
        if not table[col].null_count == 0:
            raise ValueError(f"{day}, Null element found in the binance record")
    
    if table.num_rows == 0:
        raise ValueError("The table is empty")

            

    if not np.all(np.diff(agg_ids) == 1):
        raise ValueError(f"{day}, Rows are duplicated or missing rows.")
    if not np.all(np.diff(time_us) >= 0):
        raise ValueError(f"{day}, Not increasing time in trades")

    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    if not (int(start.timestamp()) * 1_000_000<=time_us[0] and time_us[-1]<int(end.timestamp()) * 1_000_000):
        raise ValueError(f"{day}, Records are not contained in the given day")

    gaps = np.count_nonzero(first_ids[1:] != last_ids[:-1] + 1)
    if gaps:
        print(f"WARNING {day}: {gaps} gap(s) in trade-id ranges")



def partition_path(out_dir: Path, symbol: str, day: date) -> Path:
    """Return out_dir/symbol=<SYMBOL>/date=<YYYY-MM-DD>/part-0.parquet."""
    return out_dir / f"symbol={symbol}" / f"date={day.isoformat()}" / "part-0.parquet"


def write_parquet(table: pa.Table, dest: Path) -> None:
    """Write the table atomically (temporary .part file, then rename), zstd-compressed."""
    dest.parent.mkdir(parents=True, exist_ok=True)

    tmp = dest.with_suffix(".parquet.part")

    with open(tmp, "wb") as file:
        pq.write_table(table, file, compression="zstd")
    tmp.rename(dest)


def convert_day(symbol: str, day: date, raw_dir: Path, out_dir: Path,
                force: bool) -> tuple[Path, int]:
    """Read, transform, validate and write one day. Return (parquet path, row count)."""
    csv_path = raw_dir / symbol / f"{symbol}-aggTrades-{day.isoformat()}.csv"
    if not csv_path.exists():
        raise FileNotFoundError(f"{csv_path} not found: run ingest/download.py first")
    dest = partition_path(out_dir, symbol, day)
    if dest.exists() and not force:
        return (dest, pq.ParquetFile(dest).metadata.num_rows)
    table = read_aggtrades_csv(csv_path)
    validate(table, day)
    table = add_event_time(table)
    write_parquet(table, dest)
    return (dest, table.num_rows)
                               

def main() -> None:
    """Loop over the dates and print one summary line per day."""
    args = parse_args()
    for day in date_range(args.start, args.end):
        p, d = convert_day(args.symbol, day, args.raw, args.out, args.force)
        print(f"{day.isoformat()} {args.symbol} OK, {d} rows {p}")



if __name__ == "__main__":
    main()