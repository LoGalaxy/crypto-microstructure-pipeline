"""E4 harness (bench/batch_run.py): inputs, commands and summary rows."""
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import batch_run


def write_day(root, symbol, day, n):
    """One Parquet file of n rows in the hive layout of the dataset."""
    path = root / f"symbol={symbol}" / f"date={day}" / "part-0.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(pa.table({"time_us": list(range(n))}), path)


def test_input_files_and_size(tmp_path):
    """Every day of every symbol is required; rows come from the Parquet metadata."""
    for day, n in (("2026-10-31", 3), ("2026-11-01", 5)):
        write_day(tmp_path, "BTCUSDT", day, n)
    files = batch_run.input_files(tmp_path, ["BTCUSDT"], date(2026, 10, 31), date(2026, 11, 1))
    assert len(files) == 2 and batch_run.input_size(files)[0] == 8
    with pytest.raises(FileNotFoundError):
        batch_run.input_files(tmp_path, ["BTCUSDT"], date(2026, 10, 30), date(2026, 11, 1))


def test_engine_commands_use_the_same_cores_and_inputs(tmp_path):
    """Spark gets local[N] and its memory, DuckDB the same N threads; same symbols, days,
    windows and input folder, separate output folders."""
    args = batch_run.parse_args(["--experiment", "e4", "--symbols", "BTCUSDT", "ETHUSDT",
                                 "--end", "2026-11-01", "--days", "1", "7", "--cores", "4",
                                 "--out-root", str(tmp_path)])
    spark = batch_run.engine_command(args, "spark", date(2026, 10, 26), tmp_path / "t.json")
    duck = batch_run.engine_command(args, "duckdb", date(2026, 10, 26), tmp_path / "t.json")
    assert spark[1] == "batch/bars_batch.py" and duck[1] == "batch/bars_duckdb.py"
    assert spark[spark.index("--cores") + 1] == "4" and duck[duck.index("--threads") + 1] == "4"
    assert spark[spark.index("--driver-memory") + 1] == "4g"
    for flag in ("--start", "--end", "--parquet"):
        assert spark[spark.index(flag) + 1] == duck[duck.index(flag) + 1]
    assert spark[spark.index("--out") + 1] == str(tmp_path / "spark")
    assert duck[duck.index("--out") + 1] == str(tmp_path / "duckdb")


def test_row_from_timings():
    """Timings, bar counts per window and peak memory are flattened into the row."""
    row = batch_run.row_from_timings({"engine": "spark"}, {"startup_s": 3.0, "compute_s": 5.0,
                                     "total_s": 8.0, "bars": {"1s": 10, "1m": 2}}, 512.0)
    assert row == {"engine": "spark", "startup_s": 3.0, "compute_s": 5.0, "total_s": 8.0,
                   "peak_rss_mib": 512.0, "bars_1s": 10, "bars_1m": 2}
