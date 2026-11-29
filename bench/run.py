"""Benchmark harness: run one streaming configuration N times and append one summary row
per repetition to results/<experiment>.csv.

One repetition:
  1. clean state: topic re-created with the requested partitions, checkpoints deleted,
     bar tables and batch_metrics emptied;
  2. the streaming job is started in the background with --progress-log, and the harness
     waits until every query has started;
  3. the producer replays the data (--summary-json);
  4. the harness waits until every query has processed every message in Kafka and no
     batch with input has finished for --idle-s seconds (or until --timeout-s);
  5. the job is stopped (SIGINT, then SIGKILL after 60 s) and the metrics are collected:
     producer summary, input rows, processing rate (warm-up excluded), latency
     percentiles from bar_latency, rows dropped by the watermark, bars, configuration,
     run id, git commit and machine;
  6. during the run a sampler (bench/sampler.py) records every second the CPU and memory
     of the job and the producer, of the kafka and timescaledb containers, and the
     consumer lag of each query (resources.csv); means and peaks go into the row.

Raw files go to results/raw/<experiment>/<run_id>/ (git-ignored).
Usage: python bench/run.py --experiment e1_x100 --symbols BTCUSDT ETHUSDT \
           --start 2026-11-01 --speed 100 --repetitions 3 [--cores 4] [--partitions 4] ...
Run from the repository root with the stack up and the venv active.
"""
import argparse
import json
import os
import platform
import re
import signal
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "streaming"))
from pipeline_config import load_config  # noqa: E402

from metrics import append_csv, is_done, query_stats, read_progress  # noqa: E402
from offsets import KafkaEndOffsets  # noqa: E402
from sampler import Sampler, summarize  # noqa: E402

WINDOW_LABELS = ("1s", "1m")
EXPERIMENT_PATTERN = re.compile(r"[a-z0-9][a-z0-9_]*")
START_TIMEOUT_S = 240          # JVM start, Kafka connector download on a first run
STOP_TIMEOUT_S = 60
SUSPENDED_GAP_S = 10           # a longer gap between two resource samples = machine asleep

LATENCY_SQL = """
SELECT count(*),
       percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
       percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms),
       max(latency_ms)
FROM bar_latency
WHERE bar_table = %s AND batch_id >= %s
"""


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Options. Trigger, watermark, max offsets, windows, bootstrap, topic and DSN default
    to config/pipeline.toml, like the job itself; every value is passed to the job."""
    defaults = load_config()
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--experiment", required=True,
                        help="name of the summary CSV (results/<experiment>.csv)")
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat, default=None,
                        help="last day, inclusive (default: --start)")
    parser.add_argument("--minutes", type=float, default=None,
                        help="replay only the first N minutes of market time")
    parser.add_argument("--speed", default="max", help="replay speed factor, or 'max'")
    parser.add_argument("--disorder-fraction", type=float, default=0.0,
                        help="share of trades sent late (simulated network jitter)")
    parser.add_argument("--disorder-max-ms", type=float, default=0.0,
                        help="maximum delay of a late trade, in ms of event time")
    parser.add_argument("--partitions", type=int, default=4, help="topic partitions")
    parser.add_argument("--cores", type=int, default=None,
                        help="Spark local[N] (default: every core, local[*])")
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--trigger", default=defaults["trigger"])
    parser.add_argument("--watermark", default=defaults["watermark"])
    parser.add_argument("--max-offsets", type=int, default=defaults["max_offsets"])
    parser.add_argument("--windows", nargs="+", choices=WINDOW_LABELS,
                        default=defaults["windows"])
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument("--retries", type=int, default=1,
                        help="extra attempts for a repetition that did not finish normally "
                             "(the failed attempt stays in the CSV with its status)")
    parser.add_argument("--warmup-s", type=float, default=0.0,
                        help="seconds after the first non-empty batch excluded from the "
                             "processing rate and the latency")
    parser.add_argument("--idle-s", type=float, default=15.0,
                        help="end of run: all offsets processed and no input for this long")
    parser.add_argument("--timeout-s", type=float, default=1800.0,
                        help="per repetition, from the producer start")
    parser.add_argument("--sample-interval-s", type=float, default=1.0,
                        help="resource and lag sampling period")
    parser.add_argument("--results-dir", type=Path, default=ROOT / "results")
    parser.add_argument("--raw-dir", type=Path, default=ROOT / "results" / "raw")
    parser.add_argument("--checkpoint-root", default=str(ROOT / "checkpoints" / "bench"))
    parser.add_argument("--bootstrap", default=defaults["bootstrap"])
    parser.add_argument("--topic", default=defaults["topic"])
    parser.add_argument("--dsn", default=defaults["dsn"])
    parser.add_argument("--notes", default="", help="free text stored in every row")
    args = parser.parse_args(argv)
    if not EXPERIMENT_PATTERN.fullmatch(args.experiment):
        parser.error("--experiment: lower-case letters, digits and '_' only")
    if args.speed != "max" and float(args.speed) <= 0:
        parser.error("--speed must be 'max' or a positive number")
    args.end = args.end or args.start
    return args


def job_command(args: argparse.Namespace, progress_log: Path) -> list[str]:
    """Command line of the streaming job, with every benchmark setting explicit."""
    command = ["./streaming/run_local.sh", "streaming/bars_job.py", "--sink", "db",
               "--progress-log", str(progress_log),
               "--bootstrap", args.bootstrap, "--topic", args.topic,
               "--starting-offsets", "earliest",
               "--trigger", args.trigger, "--watermark", args.watermark,
               "--max-offsets", str(args.max_offsets), "--windows", *args.windows,
               "--checkpoint-root", args.checkpoint_root, "--dsn", args.dsn,
               "--shuffle-partitions", str(args.shuffle_partitions)]
    if args.cores:
        command += ["--cores", str(args.cores)]
    return command


def producer_command(args: argparse.Namespace, summary_json: Path) -> list[str]:
    """Command line of the replay producer."""
    command = [sys.executable, "producer/replay.py", "--symbols", *args.symbols,
               "--start", args.start.isoformat(), "--end", args.end.isoformat(),
               "--speed", str(args.speed), "--bootstrap", args.bootstrap,
               "--topic", args.topic, "--summary-json", str(summary_json)]
    if args.minutes:
        command += ["--minutes", str(args.minutes)]
    if args.disorder_fraction:
        command += ["--disorder-fraction", str(args.disorder_fraction),
                    "--disorder-max-ms", str(args.disorder_max_ms)]
    return command


def config_values(args: argparse.Namespace) -> dict:
    """Every configuration value of a repetition, as flat CSV-friendly fields."""
    return {"symbols": " ".join(args.symbols), "start": args.start.isoformat(),
            "end": args.end.isoformat(), "minutes": args.minutes, "speed": args.speed,
            "disorder_fraction": args.disorder_fraction, "disorder_max_ms": args.disorder_max_ms,
            "partitions": args.partitions, "cores": args.cores or "all",
            "shuffle_partitions": args.shuffle_partitions, "trigger": args.trigger,
            "watermark": args.watermark, "max_offsets": args.max_offsets,
            "windows": " ".join(args.windows), "warmup_s": args.warmup_s,
            "idle_s": args.idle_s, "timeout_s": args.timeout_s,
            "sample_interval_s": args.sample_interval_s, "notes": args.notes}


def _run_text(command: list[str]) -> str:
    """Output of a short command, or '' if it fails."""
    try:
        return subprocess.run(command, capture_output=True, text=True, check=True,
                              timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def git_state() -> tuple[str, bool]:
    """(short commit hash, True if tracked files have uncommitted changes)."""
    commit = _run_text(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"])
    dirty = bool(_run_text(["git", "-C", str(ROOT), "status", "--porcelain",
                            "--untracked-files=no"]))
    return commit, dirty


def machine_description() -> str:
    """OS, CPU model, physical cores / logical CPUs and RAM of this machine."""
    system = platform.system()
    model, physical = platform.processor(), ""
    if system == "Darwin":
        model = _run_text(["sysctl", "-n", "machdep.cpu.brand_string"]) or model
        physical = _run_text(["sysctl", "-n", "hw.physicalcpu"])
        perf = _run_text(["sysctl", "-n", "hw.perflevel0.physicalcpu"])
        if perf and perf != physical:
            physical = f"{physical} ({perf} performance)"
    elif system == "Linux":
        cores = set()
        info = Path("/proc/cpuinfo").read_text() if Path("/proc/cpuinfo").exists() else ""
        for block in info.split("\n\n"):
            fields = dict(line.split(":", 1) for line in block.splitlines() if ":" in line)
            fields = {k.strip(): v.strip() for k, v in fields.items()}
            model = fields.get("model name", model)
            if "core id" in fields:
                cores.add((fields.get("physical id"), fields["core id"]))
        physical = str(len(cores)) if cores else ""
    ram_gb = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    return (f"{system} {platform.release()} {platform.machine()}; {model}; "
            f"{physical or '?'} physical cores / {os.cpu_count()} logical CPUs; "
            f"{ram_gb:.0f} GB RAM")


def run_step(command: list[str], log: Path) -> None:
    """Run a preparation script from the repository root, output appended to log."""
    with open(log, "a") as f:
        subprocess.run(command, cwd=ROOT, stdout=f, stderr=subprocess.STDOUT, check=True)


def stop_job(process: subprocess.Popen) -> None:
    """Graceful stop: SIGTERM to the Python driver only (a child of the spark-submit JVM),
    which stops the queries and then Spark (see bars_job.main). SIGKILL to the whole
    process group after STOP_TIMEOUT_S if the job is still running."""
    if process.poll() is not None:
        return
    try:
        drivers = [int(pid) for pid in _run_text(["pgrep", "-P", str(process.pid)]).split()]
        for pid in drivers or [process.pid]:
            os.kill(pid, signal.SIGTERM)
        process.wait(timeout=STOP_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    except ProcessLookupError:
        pass


def wait_started(job: subprocess.Popen, progress_log: Path, n_queries: int) -> bool:
    """Wait until the progress log shows every query started; False if the job exits or
    START_TIMEOUT_S passes."""
    deadline = time.time() + START_TIMEOUT_S
    while time.time() < deadline:
        if job.poll() is not None:
            return False
        try:
            started = sum(json.loads(line).get("event") == "started"
                          for line in open(progress_log, encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            started = 0
        if started >= n_queries:
            return True
        time.sleep(1)
    return False


def db_metrics(dsn: str, label: str, first_batch_id: int | None,
               cutoff_us: int | None = None) -> dict:
    """Bars, trades in bars, trades in the bars ending at or before cutoff_us (to compare
    with the trades sent before it: the difference is what the watermark dropped) and
    latency percentiles (bars of batches >= first_batch_id, i.e. warm-up excluded)."""
    table = f"bars_{label}"
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*), coalesce(sum(n_agg_trades), 0), "
                    f"coalesce(sum(n_agg_trades) FILTER (WHERE window_end <= to_timestamp(%s / 1e6)), 0) "
                    f"FROM {table}", (cutoff_us if cutoff_us is not None else 0,))
        bars, trades, complete = cur.fetchone()
        cur.execute(LATENCY_SQL, (table, first_batch_id if first_batch_id is not None else 0))
        n, *latencies = cur.fetchone()
    conn.close()
    p50, p95, p99, worst = (float(v) if v is not None else None for v in latencies)
    return {"bars": int(bars), "trades_in_bars": int(trades),
            "trades_before_cutoff": int(complete) if cutoff_us is not None else None,
            "lat_n": int(n),
            "lat_p50_ms": p50, "lat_p95_ms": p95, "lat_p99_ms": p99, "lat_max_ms": worst}


def run_repetition(args: argparse.Namespace, rep: int, offsets: KafkaEndOffsets,
                   attempt: int = 1) -> dict:
    """One clean repetition; returns its summary row (also written to summary.json)."""
    started_at = datetime.now(timezone.utc)
    run_id = f"{started_at:%Y%m%dT%H%M%SZ}_r{rep:02d}"
    run_dir = args.raw_dir / args.experiment / run_id
    run_dir.mkdir(parents=True)
    progress_log, prep_log = run_dir / "progress.jsonl", run_dir / "prepare.log"
    names = [f"bars_{label}" for label in args.windows]
    commit, dirty = git_state()
    row = {"run_id": run_id, "experiment": args.experiment, "repetition": rep,
           "attempt": attempt,
           "timestamp_utc": started_at.isoformat(timespec="seconds"), "status": "ok",
           "git_commit": commit, "git_dirty": dirty, "machine": machine_description(),
           **config_values(args)}
    (run_dir / "config.json").write_text(json.dumps(row, indent=2) + "\n")
    print(f"== {run_id}: {row['symbols']} {row['start']}..{row['end']} speed {args.speed}",
          flush=True)

    run_step(["./infra/reset_topic.sh", args.topic, str(args.partitions)], prep_log)
    run_step(["./streaming/reset_bars.sh", args.checkpoint_root], prep_log)

    env = {**os.environ, "SPARK_LOCAL_IP": os.environ.get("SPARK_LOCAL_IP", "127.0.0.1")}
    with open(run_dir / "job.log", "w") as job_out:
        job = subprocess.Popen(job_command(args, progress_log), cwd=ROOT, env=env,
                               stdout=job_out, stderr=subprocess.STDOUT,
                               start_new_session=True)
    producer = sampler = None
    sampler_offsets = KafkaEndOffsets(args.bootstrap, args.topic)   # one consumer per thread
    wall_start = time.time()
    try:
        if not wait_started(job, progress_log, len(names)):
            row["status"] = "job_failed_to_start"
            return finish(row, run_dir)
        sampler = Sampler(run_dir / "resources.csv", job.pid, progress_log,
                          dict(zip(args.windows, names)), sampler_offsets,
                          interval_s=args.sample_interval_s)
        sampler.start()
        wall_start = time.time()
        with open(run_dir / "producer.log", "w") as producer_out:
            producer = subprocess.Popen(producer_command(args, run_dir / "producer.json"),
                                        cwd=ROOT, stdout=producer_out,
                                        stderr=subprocess.STDOUT)
        sampler.set_producer_pid(producer.pid)
        kafka_end = None
        while True:
            time.sleep(1)
            if time.time() - wall_start > args.timeout_s:
                row["status"] = "timeout"
                break
            if job.poll() is not None:
                row["status"] = "job_exited"
                break
            if kafka_end is None and producer.poll() is not None:
                if producer.returncode != 0:
                    row["status"] = "producer_failed"
                    break
                kafka_end = offsets()
                row["kafka_partitions_with_data"] = sum(1 for v in kafka_end.values() if v > 0)
                row["kafka_end_offsets"] = " ".join(f"{p}:{v}" for p, v in sorted(kafka_end.items()))
            if kafka_end is not None and is_done(read_progress(progress_log), names,
                                                 kafka_end, args.idle_s,
                                                 time.time_ns() // 1000):
                break
        row["wall_s"] = round(time.time() - wall_start, 3)
    finally:
        samples = sampler.stop() if sampler is not None else []
        sampler_offsets.close()
        if producer is not None and producer.poll() is None:
            producer.kill()
        stop_job(job)

    summary_path = run_dir / "producer.json"
    producer_summary = json.loads(summary_path.read_text()) if summary_path.exists() else {}
    for key in ("sent", "delivered", "failed", "load_s", "produce_s", "msg_per_s",
                "market_s", "effective_speedup", "max_lateness_ms", "trades_before_cutoff"):
        if key in producer_summary:
            row[f"producer_{key}"] = producer_summary[key]
    cutoff_us = producer_summary.get("cutoff_us")
    records = read_progress(progress_log)
    last_input_end_us = None
    for label, name in zip(args.windows, names):
        stats = query_stats(records, name, args.warmup_s)
        if stats["last_input_end_us"]:
            last_input_end_us = max(last_input_end_us or 0, stats["last_input_end_us"])
        for key in ("batches", "nonempty_batches", "input_rows", "measured_rows",
                    "measured_s", "rate_rows_s", "mean_batch_ms", "max_batch_ms",
                    "dropped_by_watermark"):
            row[f"{label}_{key}"] = stats[key]
        for key, value in db_metrics(args.dsn, label, stats["first_measured_batch_id"],
                                     cutoff_us).items():
            row[f"{label}_{key}"] = value
        if cutoff_us is not None and producer_summary.get("trades_before_cutoff"):
            sent = producer_summary["trades_before_cutoff"]
            row[f"{label}_lost_share"] = 1 - row[f"{label}_trades_before_cutoff"] / sent
    # Resource means and peaks over the active part of the run: producer start to the end
    # of the last batch with input (the idle wait at the end is left out).
    row.update(summarize(samples, args.windows, since_us=int(wall_start * 1e6),
                         until_us=last_input_end_us))
    if row["status"] == "ok" and row["max_sample_gap_s"] > SUSPENDED_GAP_S:
        row["status"] = "suspended"          # the measurements span a machine sleep
    return finish(row, run_dir)


def finish(row: dict, run_dir: Path) -> dict:
    """Write the row to the run folder and print a one-line result."""
    (run_dir / "summary.json").write_text(json.dumps(row, indent=2, default=str) + "\n")
    rates = ", ".join(f"{k[:-len('_rate_rows_s')]} {v:,.0f} rows/s" for k, v in row.items()
                      if k.endswith("_rate_rows_s") and v)
    lat = ", ".join(f"{k[:-len('_lat_p50_ms')]} p50 {v:,.0f} ms" for k, v in row.items()
                    if k.endswith("_lat_p50_ms") and v is not None)
    cpu = row.get("job_cpu_mean_pct")
    lags = ", ".join(f"{k[:-len('_max_lag')]} max lag {v:,}" for k, v in row.items()
                     if k.endswith("_max_lag") and v is not None)
    print(f"   {row['status']}: wall {row.get('wall_s', '?')} s; {rates}; {lat}; "
          f"job CPU mean {cpu:.0f} %; {lags}" if cpu is not None else
          f"   {row['status']}: wall {row.get('wall_s', '?')} s; {rates}; {lat}", flush=True)
    return row


def main() -> None:
    """Run the repetitions and append each summary row to results/<experiment>.csv."""
    args = parse_args()
    if _run_text(["pgrep", "-f", "streaming/bars_job.py"]):
        sys.exit("a bars_job is already running: stop it first")
    offsets = KafkaEndOffsets(args.bootstrap, args.topic)
    csv_path = args.results_dir / f"{args.experiment}.csv"
    failed = 0
    try:
        for rep in range(1, args.repetitions + 1):
            for attempt in range(1, args.retries + 2):
                row = run_repetition(args, rep, offsets, attempt)
                append_csv(csv_path, row)
                if row["status"] == "ok":
                    break
            failed += row["status"] != "ok"
    finally:
        offsets.close()
    print(f"{args.repetitions} repetition(s) appended to {csv_path}")
    if failed:
        sys.exit(f"{failed} repetition(s) did not finish normally")


if __name__ == "__main__":
    main()
