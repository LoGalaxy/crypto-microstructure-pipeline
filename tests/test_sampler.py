"""Resource and lag sampler (bench/sampler.py): docker stats parsing, process-tree CPU and
memory, incremental progress reading, lag per query and the summary over a time window."""
import csv
import os
import json
import subprocess
import sys
import time

import pytest

import sampler
from test_bench import batch

BUSY_TREE = ("import subprocess, sys, time\n"
             "child = subprocess.Popen([sys.executable, '-c', "
             "'import time\\nend = time.time() + 3\\nwhile time.time() < end: pass'])\n"
             "end = time.time() + 3\n"
             "while time.time() < end: pass\n"
             "child.wait()\n")


class FakeDocker:
    """Stands in for DockerStatsStream: fixed latest records."""

    def __init__(self, latest):
        """Keep the canned docker stats values."""
        self.latest = latest

    def start(self):
        """Nothing to start."""
        pass

    def stop(self):
        """Nothing to stop."""
        pass

    def get(self, name):
        """Latest values for one container, as the real stream returns them."""
        return dict(self.latest.get(name, {}))


def test_parse_size_mib_units():
    """Binary and decimal units of docker stats, converted to MiB."""
    assert sampler.parse_size_mib("1.5GiB") == pytest.approx(1536)
    assert sampler.parse_size_mib("125.2MiB") == pytest.approx(125.2)
    assert sampler.parse_size_mib("512kB") == pytest.approx(512e3 / 2**20)
    assert sampler.parse_size_mib("0B") == 0
    with pytest.raises(ValueError):
        sampler.parse_size_mib("12 parsecs")


def test_parse_docker_line_strips_terminal_codes():
    """The stream wraps records in cursor escape codes; lines without a record give None;
    an unavailable CPU value ('--') gives None."""
    line = ('\x1b[H{"CPUPerc":"12.50%","MemUsage":"1.082GiB / 5.784GiB","Name":"kafka"}'
            '\x1b[K\n')
    assert sampler.parse_docker_line(line) == {"name": "kafka", "cpu_pct": 12.5,
                                               "mem_mib": pytest.approx(1.082 * 1024)}
    assert sampler.parse_docker_line("\x1b[J\n") is None
    record = sampler.parse_docker_line('{"CPUPerc":"--","MemUsage":"-- / --","Name":"db"}')
    assert record == {"name": "db", "cpu_pct": None, "mem_mib": None}


def test_process_tree_sums_cpu_and_memory_of_children():
    """A busy parent with a busy child: both are counted, CPU above one core in total
    once both have been seen twice; nothing once the root has exited."""
    proc = subprocess.Popen([sys.executable, "-c", BUSY_TREE])
    try:
        tree = sampler.ProcessTree(proc.pid)
        deadline = time.time() + 2
        while tree.sample()[2] < 2 and time.time() < deadline:   # wait for the child
            time.sleep(0.05)
        time.sleep(0.5)
        cpu, rss, procs = tree.sample()
        assert procs == 2
        assert cpu > 100          # two busy processes, 100 % = one core
        assert rss > 1
    finally:
        proc.kill()
        proc.wait()
    time.sleep(0.2)
    assert tree.sample() == (None, None, 0)


def test_progress_tail_reads_incrementally_and_waits_for_complete_lines(tmp_path):
    """Only new, complete lines are read; the latest end offsets are kept per query."""
    path = tmp_path / "progress.jsonl"
    tail = sampler.ProgressTail(path)
    tail.poll()                                      # file does not exist yet
    assert tail.latest_end == {}
    first = json.dumps(batch("bars_1s", 0, 0, 10, 5, end={0: 5}))
    second = json.dumps(batch("bars_1s", 1, 1, 10, 5, end={0: 10}))
    path.write_text(first + "\n" + second[:20])
    tail.poll()
    assert tail.latest_end == {"bars_1s": {0: 5}}
    with open(path, "a") as f:
        f.write(second[20:] + "\n" + json.dumps(batch("bars_1m", 0, 0, 10, 5, end={0: 3}))
                + "\n")
    tail.poll()
    assert tail.latest_end == {"bars_1s": {0: 10}, "bars_1m": {0: 3}}


def test_sampler_rows_lag_and_csv(tmp_path):
    """Each row has the job's resources, the lag of every query (Kafka end - Spark end)
    and the container values; the thread writes the same rows to the CSV."""
    progress = tmp_path / "progress.jsonl"
    progress.write_text(json.dumps(batch("bars_1s", 0, 0, 10, 70, end={0: 60, 1: 10})) + "\n")
    docker = FakeDocker({"kafka": {"cpu_pct": 5.0, "mem_mib": 1000.0}})
    out = tmp_path / "resources.csv"
    s = sampler.Sampler(out, job_pid=os.getpid(), progress_log=progress,
                        queries={"1s": "bars_1s", "1m": "bars_1m"},
                        kafka_end=lambda: {0: 100, 1: 10}, interval_s=0.1, docker=docker)
    row = s.sample()
    assert row["kafka_end"] == 110
    assert row["lag_1s"] == 40 and row["lag_1m"] == 110      # bars_1m has no batch yet
    assert row["kafka_cpu_pct"] == 5.0 and row["timescaledb_cpu_pct"] is None
    assert row["job_rss_mib"] > 1 and row["job_procs"] >= 1

    s.start()
    time.sleep(0.5)
    rows = s.stop()
    assert len(rows) >= 3
    with open(out, newline="") as f:
        written = list(csv.DictReader(f))
    assert len(written) == len(rows) and list(written[0]) == s.fields
    assert written[0]["lag_1s"] == "40"


def test_sampler_survives_kafka_errors(tmp_path):
    """If the offsets cannot be read (topic being re-created), the row has no lag."""
    def failing():
        """Simulate a Kafka error while reading end offsets."""
        raise RuntimeError("broker unavailable")
    s = sampler.Sampler(tmp_path / "r.csv", os.getpid(), tmp_path / "none.jsonl",
                        {"1s": "bars_1s"}, failing, docker=FakeDocker({}))
    row = s.sample()
    assert "lag_1s" not in row and "kafka_end" not in row


def test_summarize_uses_only_the_active_window():
    """Means and peaks come from the rows between since_us and until_us; missing values
    (no sample yet) are ignored; peak lag per label."""
    rows = [{"t_us": 0, "job_cpu_pct": 900.0, "lag_1s": 999},           # before the start
            {"t_us": 10, "job_cpu_pct": 100.0, "job_rss_mib": 500.0, "lag_1s": 50,
             "kafka_cpu_pct": None},
            {"t_us": 20, "job_cpu_pct": 300.0, "job_rss_mib": 700.0, "lag_1s": 80,
             "kafka_cpu_pct": 4.0, "kafka_mem_mib": 1000.0},
            {"t_us": 30, "job_cpu_pct": 0.0, "lag_1s": 0}]                 # idle tail
    out = sampler.summarize(rows, ["1s"], since_us=10, until_us=20)
    assert out["samples"] == 2
    assert out["job_cpu_mean_pct"] == 200 and out["job_cpu_max_pct"] == 300
    assert out["job_rss_max_mib"] == 700 and out["1s_max_lag"] == 80
    assert out["kafka_cpu_mean_pct"] == 4.0 and out["kafka_mem_max_mib"] == 1000.0
    assert out["producer_cpu_mean_pct"] is None and out["timescaledb_mem_max_mib"] is None


def test_summarize_reports_the_largest_gap_between_samples():
    """A gap far above the sampling period (machine asleep) is visible in the summary,
    over the whole run, not only the active window."""
    rows = [{"t_us": t} for t in (0, 1_000_000, 2_000_000, 700_000_000, 701_000_000)]
    out = sampler.summarize(rows, [], since_us=0, until_us=1_500_000)
    assert out["max_sample_gap_s"] == pytest.approx(698.0)
    assert sampler.summarize([], [])["max_sample_gap_s"] == 0
