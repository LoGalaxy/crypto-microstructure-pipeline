"""Offline test of ingest/build_dataset.py: convert, validate, delete raw, resume."""
import csv
import zipfile
from datetime import date

import pyarrow.parquet as pq

import build_dataset
from conftest import SECOND_US, T0_US

ROWS = [  # agg_id, price, qty, first, last, time_us, is_buyer_maker, is_best_match
    (10, "100.5", "0.1", 100, 100, T0_US + 1 * SECOND_US, "True", "True"),
    (11, "100.6", "0.2", 101, 103, T0_US + 2 * SECOND_US, "False", "True"),
    (12, "100.4", "0.3", 104, 104, T0_US + 3 * SECOND_US, "True", "True"),
]


def make_zip(raw_dir, symbol="BTCUSDT", day="2026-11-01"):
    """Write the daily ZIP the way Binance publishes it (one header-less CSV inside)."""
    folder = raw_dir / symbol
    folder.mkdir(parents=True)
    name = f"{symbol}-aggTrades-{day}.csv"
    with open(folder / name, "w", newline="") as f:
        csv.writer(f).writerows(ROWS)
    with zipfile.ZipFile(folder / name.replace(".csv", ".zip"), "w") as z:
        z.write(folder / name, name)
    (folder / name).write_text("truncated by an interrupted run\n")     # must be re-extracted
    return folder


def test_build_day_converts_deletes_raw_and_resumes(tmp_path, monkeypatch):
    """A day is converted, its raw files deleted, and skipped when run again."""
    raw, out = tmp_path / "raw", tmp_path / "parquet"
    folder = make_zip(raw)
    monkeypatch.setattr(build_dataset, "download_file", lambda url, dest, session: dest)
    monkeypatch.setattr(build_dataset, "verify_checksum", lambda path, url, session: None)

    row = build_dataset.build_day("BTCUSDT", date(2026, 11, 1), raw, out, True, session=None)

    assert row["rows"] == 3 and row["status"] == "converted, raw deleted"
    assert list(folder.iterdir()) == []                                   # ZIP and CSV deleted
    table = pq.read_table(out / "symbol=BTCUSDT" / "date=2026-11-01" / "part-0.parquet")
    assert table["agg_trade_id"].to_pylist() == [10, 11, 12]
    assert table["is_buyer_maker"].to_pylist() == [True, False, True]

    again = build_dataset.build_day("BTCUSDT", date(2026, 11, 1), raw, out, True, session=None)
    assert again["status"] == "existing" and again["rows"] == 3


def test_manifest_appends_with_header(tmp_path):
    """The manifest gets its header once and one row per day."""
    path = tmp_path / "manifest.csv"
    for day in ("2026-11-01", "2026-11-02"):
        build_dataset.append_manifest(path, {"symbol": "BTCUSDT", "date": day, "rows": 1,
                                             "zip_bytes": 1, "csv_bytes": 2, "parquet_bytes": 3,
                                             "seconds": 0.1, "status": "converted"})
    lines = path.read_text().splitlines()
    assert lines[0].startswith("symbol,date,rows")
    assert len(lines) == 3
