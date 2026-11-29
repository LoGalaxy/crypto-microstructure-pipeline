"""E4 harness: Spark batch vs DuckDB on growing data volumes, one row per run in
results/<experiment>.csv.

For every repetition and every volume (N days ending on --end), each engine runs as its own
process (batch/bars_batch.py with local[cores], batch/bars_duckdb.py with the same number of
threads) and reports its timings: total wall time (process start to end of write) and
compute time (first read to end of write, i.e. without the JVM / module start-up). The peak
resident memory of the engine's process tree is sampled every 0.2 s. Before the first
repetition every input file is read once, so both engines start from a warm OS cache.

Usage: python bench/batch_run.py --experiment e4_batch --symbols BTCUSDT ETHUSDT \
           --end 2026-11-01 --days 1 7 31 93 --cores 8 --repetitions 3
"""
import argparse
import json
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from metrics import append_csv  # noqa: E402
from run import git_state, machine_description  # noqa: E402
from sampler import ProcessTree  # noqa: E402

ENGINES = ("spark", "duckdb")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Options: --experiment, --symbols, --end, --days (volumes), --cores (Spark local[N]
    and DuckDB threads), --engines, --windows, --repetitions, --driver-memory (Spark),
    --parquet, --out-root, --results-dir, --raw-dir."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--days", nargs="+", type=int, required=True)
    parser.add_argument("--cores", type=int, required=True)
    parser.add_argument("--engines", nargs="+", choices=ENGINES, default=list(ENGINES))
    parser.add_argument("--windows", nargs="+", choices=["1s", "1m"], default=["1s", "1m"])
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--parquet", type=Path, default=ROOT / "data" / "parquet" / "aggTrades")
    parser.add_argument("--out-root", type=Path, default=ROOT / "data" / "derived" / "e4")
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--raw-dir", type=Path, default=ROOT / "results" / "raw")
    return parser.parse_args(argv)


def input_files(parquet: Path, symbols: list[str], start: date, end: date) -> list[Path]:
    """Parquet files of the symbols between start and end (inclusive); every day must exist."""
    files = []
    for symbol in symbols:
        day = start
        while day <= end:
            path = parquet / f"symbol={symbol}" / f"date={day.isoformat()}" / "part-0.parquet"
            if not path.exists():
                raise FileNotFoundError(f"missing input {path}")
            files.append(path)
            day += timedelta(days=1)
    return files


def input_size(files: list[Path]) -> tuple[int, int]:
    """(rows, bytes) of the input files, from the Parquet metadata."""
    return (sum(pq.ParquetFile(f).metadata.num_rows for f in files),
            sum(f.stat().st_size for f in files))


def warm_cache(files: list[Path]) -> None:
    """Read every file once so that no engine pays for a cold OS cache."""
    for path in files:
        with open(path, "rb") as f:
            while f.read(1 << 24):
                pass


def engine_command(args: argparse.Namespace, engine: str, start: date,
                   timings_json: Path) -> list[str]:
    """Command line of one engine run."""
    common = ["--symbols", *args.symbols, "--start", start.isoformat(),
              "--end", args.end.isoformat(), "--windows", *args.windows,
              "--parquet", str(args.parquet), "--out", str(args.out_root / engine),
              "--timings-json", str(timings_json)]
    if engine == "spark":
        return [sys.executable, "batch/bars_batch.py", *common, "--cores", str(args.cores),
                "--driver-memory", args.driver_memory]
    return [sys.executable, "batch/bars_duckdb.py", *common, "--threads", str(args.cores)]


def run_measured(command: list[str], log: Path) -> tuple[int, float | None]:
    """Run a command (output to log) while sampling its process tree; return (exit code,
    peak RSS in MiB)."""
    peak = {"rss": None}
    with open(log, "w") as out:
        process = subprocess.Popen(command, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        tree = ProcessTree(process.pid)
        done = threading.Event()

        def sample():
            """Record the peak RSS of the process tree every 0.2 s until done is set."""
            while not done.is_set():
                _, rss, _ = tree.sample()
                if rss is not None:
                    peak["rss"] = max(peak["rss"] or 0.0, rss)
                done.wait(0.2)

        thread = threading.Thread(target=sample, daemon=True)
        thread.start()
        code = process.wait()
        done.set()
        thread.join()
    return code, peak["rss"]


def row_from_timings(base: dict, timings: dict, peak_rss: float | None) -> dict:
    """Summary row: base fields, the engine's timings and bar counts, peak memory."""
    row = dict(base)
    row.update(startup_s=timings["startup_s"], compute_s=timings["compute_s"],
               total_s=timings["total_s"], peak_rss_mib=peak_rss)
    for label, count in timings["bars"].items():
        row[f"bars_{label}"] = count
    return row


def main() -> None:
    """Warm the cache, then run every repetition x volume x engine."""
    args = parse_args()
    commit, dirty = git_state()
    machine = machine_description()
    volumes = {}
    for n_days in args.days:
        start = args.end - timedelta(days=n_days - 1)
        files = input_files(args.parquet, args.symbols, start, args.end)
        volumes[n_days] = (start, *input_size(files))
        warm_cache(files)
        print(f"{n_days} day(s) from {start}: {volumes[n_days][1]:,} trades, "
              f"{volumes[n_days][2] / 1e6:,.0f} MB Parquet", flush=True)
    csv_path = args.results_dir / f"{args.experiment}.csv"
    failures = 0
    for rep in range(1, args.repetitions + 1):
        for n_days in args.days:
            start, rows, size = volumes[n_days]
            for engine in args.engines:
                now = datetime.now(timezone.utc)
                run_id = f"{now:%Y%m%dT%H%M%SZ}_{engine}_{n_days}d_r{rep:02d}"
                run_dir = args.raw_dir / args.experiment / run_id
                run_dir.mkdir(parents=True)
                base = {"run_id": run_id, "experiment": args.experiment, "repetition": rep,
                        "timestamp_utc": now.isoformat(timespec="seconds"), "engine": engine,
                        "days": n_days, "start": start.isoformat(), "end": args.end.isoformat(),
                        "symbols": " ".join(args.symbols), "windows": " ".join(args.windows),
                        "cores": args.cores, "input_rows": rows, "input_bytes": size,
                        "driver_memory": args.driver_memory if engine == "spark" else "",
                        "git_commit": commit, "git_dirty": dirty, "machine": machine}
                command = engine_command(args, engine, start, run_dir / "timings.json")
                code, peak = run_measured(command, run_dir / "run.log")
                if code != 0 or not (run_dir / "timings.json").exists():
                    failures += 1
                    row = {**base, "status": f"exit {code}"}
                else:
                    timings = json.loads((run_dir / "timings.json").read_text())
                    row = {**row_from_timings(base, timings, peak), "status": "ok"}
                append_csv(csv_path, row)
                print(f"{run_id}: {row['status']} total {row.get('total_s')} s, compute "
                      f"{row.get('compute_s')} s, peak {peak or 0:,.0f} MiB", flush=True)
    if failures:
        sys.exit(f"{failures} run(s) failed")


if __name__ == "__main__":
    main()
