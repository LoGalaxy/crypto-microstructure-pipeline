"""Resource and consumer-lag sampling for the benchmark harness.

Every interval (1 s), one row with:
  - CPU (100 % = one core) and resident memory of the Spark job's process tree (the
    spark-submit JVM and its Python driver) and of the producer, with psutil;
  - CPU and memory of the kafka and timescaledb containers, from one long-running
    `docker stats --format '{{json .}}'` stream (the daemon refreshes once a second; a
    `--no-stream` call takes about 2 s, too slow for a 1 s period);
  - consumer lag of each query = Kafka end offsets (confluent_kafka watermark offsets)
    minus the end offsets of the query's latest completed batch in the progress log.
The rows go to resources.csv in the run folder; summarize() gives means and peaks."""
import csv
import json
import re
import subprocess
import threading
import time
from pathlib import Path
from typing import Callable

import psutil

from metrics import end_offsets, lag, mean_max, parse_progress_lines

ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
SIZE_UNITS: dict[str, float] = {"B": 1, "kB": 1e3, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
                                "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}
CONTAINERS = ("kafka", "timescaledb")


def parse_size_mib(text: str) -> float:
    """Docker size ('1.082GiB', '125.2MiB', '512kB', '0B') -> MiB."""
    match = re.fullmatch(r"\s*([\d.]+)\s*([A-Za-z]+)\s*", text)
    if not match or match.group(2) not in SIZE_UNITS:
        raise ValueError(f"unknown size {text!r}")
    return float(match.group(1)) * SIZE_UNITS[match.group(2)] / 2**20


def parse_docker_line(line: str) -> dict | None:
    """One line of `docker stats --format '{{json .}}'` (terminal escape codes removed)
    -> {"name", "cpu_pct", "mem_mib"}; None for a line without a record."""
    text = ANSI_ESCAPE.sub("", line).strip()
    if not text.startswith("{"):
        return None
    record = json.loads(text)
    cpu = record.get("CPUPerc", "").rstrip("%")
    try:
        mem = parse_size_mib(record.get("MemUsage", "").split("/")[0])
    except ValueError:
        mem = None
    return {"name": record["Name"], "cpu_pct": float(cpu) if cpu not in ("", "--") else None,
            "mem_mib": mem}


class DockerStatsStream:
    """Background `docker stats` stream keeping the latest record of each container."""

    def __init__(self, containers=CONTAINERS) -> None:
        """Nothing runs until start()."""
        self.containers = tuple(containers)
        self.latest: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._process: subprocess.Popen | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """Start the stream and the reader thread (no-op if docker is missing)."""
        try:
            self._process = subprocess.Popen(
                ["docker", "stats", "--format", "{{json .}}", *self.containers],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        except OSError:
            return
        self._thread = threading.Thread(target=self._read, daemon=True)
        self._thread.start()

    def _read(self) -> None:
        """Parse every line and keep the latest record per container."""
        for line in self._process.stdout:
            try:
                record = parse_docker_line(line)
            except (json.JSONDecodeError, KeyError, ValueError):
                continue
            if record:
                with self._lock:
                    self.latest[record["name"]] = record

    def get(self, name: str) -> dict:
        """Latest record of a container ({} before the first one)."""
        with self._lock:
            return dict(self.latest.get(name, {}))

    def stop(self) -> None:
        """Stop the stream."""
        if self._process and self._process.poll() is None:
            self._process.terminate()
            try:
                self._process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._process.kill()


class ProcessTree:
    """CPU and resident memory of a process and all its descendants. psutil measures CPU
    between two calls on the same Process object, so objects are kept between samples and
    a process contributes from its second sample on."""

    def __init__(self, pid: int) -> None:
        """Track the tree rooted at pid."""
        self.pid = pid
        self._known: dict[int, psutil.Process] = {}

    def sample(self) -> tuple[float | None, float | None, int]:
        """(CPU % summed over the tree, RSS MiB summed, number of processes); (None, None,
        0) once the root has exited."""
        try:
            root = psutil.Process(self.pid)
            current = [root] + root.children(recursive=True)
        except psutil.Error:
            return None, None, 0
        cpu = rss = 0.0
        alive = {}
        for proc in current:
            known = self._known.get(proc.pid, proc)
            try:
                if proc.pid in self._known:
                    cpu += known.cpu_percent(None)
                else:
                    known.cpu_percent(None)          # first call: starts the measurement
                rss += known.memory_info().rss / 2**20
                alive[proc.pid] = known
            except psutil.Error:
                continue
        self._known = alive
        return cpu, rss, len(alive)


class ProgressTail:
    """Incremental reader of the job's progress log: latest end offsets of each query."""

    def __init__(self, path: Path) -> None:
        """Start at the beginning of the file."""
        self.path = path
        self._position = 0
        self._partial = ""
        self.latest_end: dict[str, dict[int, int]] = {}

    def poll(self) -> None:
        """Read the lines appended since the last call (an incomplete last line is kept
        for the next call) and update latest_end."""
        try:
            with open(self.path, encoding="utf-8") as f:
                f.seek(self._position)
                chunk = f.read()
                self._position = f.tell()
        except FileNotFoundError:
            return
        lines = (self._partial + chunk).split("\n")
        self._partial = lines.pop()
        for record in parse_progress_lines(lines):
            offsets = end_offsets(record)
            if offsets:
                self.latest_end[record.get("name")] = offsets


class Sampler(threading.Thread):
    """Samples every interval_s until stop(); rows are kept in .rows and written to
    out_csv as they are taken."""

    def __init__(self, out_csv: Path, job_pid: int, progress_log: Path,
                 queries: dict[str, str], kafka_end: Callable[[], dict[int, int]],
                 interval_s: float = 1.0, containers=CONTAINERS,
                 docker: DockerStatsStream | None = None) -> None:
        """queries: window label -> query name (e.g. {"1s": "bars_1s"})."""
        super().__init__(daemon=True)
        self.out_csv, self.interval_s = out_csv, interval_s
        self.queries, self.kafka_end, self.containers = queries, kafka_end, tuple(containers)
        self.job = ProcessTree(job_pid)
        self.producer: ProcessTree | None = None
        self.progress = ProgressTail(progress_log)
        self.docker = docker if docker is not None else DockerStatsStream(self.containers)
        self.rows: list[dict] = []
        self._stop_event = threading.Event()
        self.fields = (["t_us", "job_cpu_pct", "job_rss_mib", "job_procs", "producer_cpu_pct",
                        "producer_rss_mib", "kafka_end"]
                       + [f"lag_{label}" for label in queries]
                       + [f"{c}_{m}" for c in self.containers for m in ("cpu_pct", "mem_mib")])

    def set_producer_pid(self, pid: int) -> None:
        """Start measuring the producer process as well."""
        self.producer = ProcessTree(pid)

    def sample(self) -> dict:
        """Take one row."""
        row: dict = {"t_us": time.time_ns() // 1000}
        row["job_cpu_pct"], row["job_rss_mib"], row["job_procs"] = self.job.sample()
        if self.producer is not None:
            row["producer_cpu_pct"], row["producer_rss_mib"], _ = self.producer.sample()
        try:
            kafka_end = self.kafka_end()
        except Exception:                      # broker busy or topic being re-created
            kafka_end = None
        self.progress.poll()
        if kafka_end is not None:
            row["kafka_end"] = sum(kafka_end.values())
            for label, name in self.queries.items():
                row[f"lag_{label}"] = lag(kafka_end, self.progress.latest_end.get(name, {}))
        for container in self.containers:
            record = self.docker.get(container)
            row[f"{container}_cpu_pct"] = record.get("cpu_pct")
            row[f"{container}_mem_mib"] = record.get("mem_mib")
        return row

    def run(self) -> None:
        """Sample until stop(), writing each row to the CSV."""
        self.docker.start()
        with open(self.out_csv, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=self.fields)
            writer.writeheader()
            while not self._stop_event.is_set():
                started = time.monotonic()
                row = self.sample()
                self.rows.append(row)
                writer.writerow(row)
                f.flush()
                self._stop_event.wait(max(0.0, self.interval_s - (time.monotonic() - started)))

    def stop(self) -> list[dict]:
        """Stop sampling and the docker stream; return the rows."""
        self._stop_event.set()
        if self.is_alive():
            self.join(timeout=10)
        self.docker.stop()
        return self.rows


def summarize(rows: list[dict], labels, containers=CONTAINERS,
              since_us: int | None = None, until_us: int | None = None) -> dict:
    """Means and peaks over the rows taken between since_us and until_us (the active part
    of the run: producer start to the end of the last batch with input)."""
    kept = [r for r in rows if (since_us is None or r["t_us"] >= since_us)
            and (until_us is None or r["t_us"] <= until_us)]
    out: dict = {"samples": len(kept)}
    # Largest interval between two consecutive samples of the whole run: far above the
    # sampling period, it means the machine was suspended (sleep) during the run.
    times = [r["t_us"] for r in rows]
    out["max_sample_gap_s"] = max((b - a for a, b in zip(times, times[1:])), default=0) / 1e6

    def column(key):
        """Values of one field over the kept samples (None where missing)."""
        return [r.get(key) for r in kept]

    for prefix in ("job", "producer"):
        out[f"{prefix}_cpu_mean_pct"], out[f"{prefix}_cpu_max_pct"] = mean_max(column(f"{prefix}_cpu_pct"))
        out[f"{prefix}_rss_max_mib"] = mean_max(column(f"{prefix}_rss_mib"))[1]
    for container in containers:
        out[f"{container}_cpu_mean_pct"], out[f"{container}_cpu_max_pct"] = mean_max(column(f"{container}_cpu_pct"))
        out[f"{container}_mem_max_mib"] = mean_max(column(f"{container}_mem_mib"))[1]
    for label in labels:
        out[f"{label}_max_lag"] = mean_max(column(f"lag_{label}"))[1]
    return out
