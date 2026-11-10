"""Download Binance spot aggTrades daily files, verify checksums, extract CSVs."""
import argparse
import hashlib
import zipfile
from datetime import date, timedelta
from pathlib import Path
from typing import Iterator

import requests

BASE_URL = "https://data.binance.vision/data/spot/daily/aggTrades"


def parse_args() -> argparse.Namespace:
    """Options: --symbol (default BTCUSDT), --start and --end (YYYY-MM-DD, inclusive),
    --out (default data/raw/aggTrades)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--out", default="data/raw/aggTrades", type=Path)
    return parser.parse_args()


def date_range(start: date, end: date) -> Iterator[date]:
    """Yield every day from start to end, both included."""
    delta = timedelta(days=1)
    while start <= end:
        yield start
        start += delta

def daily_url(symbol: str, day: date) -> str:
    """Return the URL of the daily aggTrades zip for this symbol and day."""
    return f"{BASE_URL}/{symbol}/{symbol}-aggTrades-{day.isoformat()}.zip"


def download_file(url: str, dest: Path, session: requests.Session) -> Path:
    """Download url to dest (streamed, via a temporary .part file). Skip if dest exists."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        return dest
    with session.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        it = response.iter_content(chunk_size=1024 * 1024)

        tmp = dest.with_suffix(dest.suffix + ".part")

        with open(tmp, "wb") as file:
            for cont in it:
                file.write(cont)

        tmp.replace(dest)
        return dest

def sha256_of(path: Path) -> str:
    """Return the SHA-256 hex digest of a file, read in chunks."""
    h = hashlib.sha256()
    with open(path, "rb") as file:
        block_size = 1024 * 1024
        while True:
            block = file.read(block_size)
            h.update(block)
            if not block:
                break
    return h.hexdigest()


def verify_checksum(zip_path: Path, checksum_url: str, session: requests.Session) -> None:
    """Raise ValueError if the zip's SHA-256 differs from the published .CHECKSUM."""
    response = session.get(checksum_url, timeout=60)
    response.raise_for_status()
    expected = response.text.split()[0]
    if expected != sha256_of(zip_path):
        zip_path.unlink()
        raise ValueError("Read checksum and computed checksum differ")



def extract_csv(zip_path: Path, out_dir: Path) -> Path:
    """Extract the single CSV contained in the zip into out_dir and return its path."""
    if zip_path.with_suffix(".csv").exists():
        return zip_path.with_suffix(".csv")
    with zipfile.ZipFile(zip_path) as files:
        names = files.namelist()
        if len(names) != 1:
            raise ValueError(f"Expected 1 file in {zip_path}, found {len(names)}")
        return Path(files.extract(names[0], out_dir))



def download_day(symbol: str, day: date, out_dir: Path, session: requests.Session) -> Path:
    """Full pipeline for one day: download, verify, extract. Return the CSV path."""
    day_url = daily_url(symbol, day)
    zip_path = out_dir / symbol / day_url.rsplit("/", 1)[-1]
    down_file = download_file(day_url, zip_path, session)
    verify_checksum(down_file, day_url + ".CHECKSUM",session)
    return extract_csv(down_file, zip_path.parent)


def main() -> None:
    """Parse args, loop over the dates, print a one-line summary per day."""
    args = parse_args()
    session = requests.Session()
    for d in date_range(args.start, args.end):
        p = download_day(args.symbol,d, args.out, session)
        print(f"{d.isoformat()}  {args.symbol}  OK  {p}")
if __name__ == "__main__":
    main()