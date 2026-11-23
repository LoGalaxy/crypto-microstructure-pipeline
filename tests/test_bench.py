"""Benchmark harness (bench/): progress-log metrics, end-of-run detection, summary CSV and
the command lines given to the job and the producer."""
import csv
import json

import pytest

import metrics
import run
from bars_job import parse_args as job_parse_args
from replay import write_summary

T0 = "2026-11-23T02:00:00.000Z"
T0_US = 1795399200_000_000


def ts(offset_s: float) -> str:
    """Spark-style timestamp offset_s seconds after T0."""
    ms = int(round(offset_s * 1000))
    return f"2026-11-23T02:00:{ms // 1000:02d}.{ms % 1000:03d}Z"


def batch(name, batch_id, start_s, duration_ms, rows, end=None, dropped=0, logged_s=None):
    """One progress record as written by the job's ProgressLogger."""
    return {"event": "progress", "name": name, "batchId": batch_id, "timestamp": ts(start_s),
            "numInputRows": rows, "durationMs": {"triggerExecution": duration_ms},
            "stateOperators": [{"numRowsDroppedByWatermark": dropped}],
            "sources": [{"endOffset": {"trades": {str(p): o for p, o in (end or {}).items()}}
                         if end is not None else None}],
            "logged_at_us": T0_US + int(((logged_s if logged_s is not None
                                          else start_s + duration_ms / 1000)) * 1e6)}


def test_parse_ts_us_is_exact():
    """Millisecond Spark timestamps convert to exact epoch microseconds (UTC)."""
    assert metrics.parse_ts_us(T0) == T0_US
    assert metrics.parse_ts_us("2026-11-23T02:00:01.656Z") == T0_US + 1_656_000
    assert metrics.batch_bounds_us(batch("q", 0, 1.5, 250, 0)) == (T0_US + 1_500_000,
                                                                     T0_US + 1_750_000)


def test_parse_progress_lines_keeps_progress_and_skips_truncated_line():
    """Only progress events are kept; a half-written last line is ignored."""
    lines = [json.dumps({"event": "started", "name": "q"}),
             json.dumps(batch("q", 0, 0, 10, 5)), '{"event": "progress", "na']
    records = metrics.parse_progress_lines(lines)
    assert [r["batchId"] for r in records] == [0]


def test_query_stats_rate_and_warmup():
    """Rate = rows of the measured non-empty batches / (last end - first start); the
    warm-up removes the batches starting less than warmup_s after the first input."""
    records = [batch("q", 0, 0, 100, 0, end={0: 0}),
               batch("q", 1, 5, 2000, 1000, end={0: 1000}, dropped=2),
               batch("q", 2, 10, 1000, 3000, end={0: 4000}, dropped=1),
               batch("q", 3, 15, 100, 0, end={0: 4000}),
               batch("other", 0, 5, 9000, 777)]
    stats = metrics.query_stats(records, "q")
    assert stats["batches"] == 4 and stats["nonempty_batches"] == 2
    assert stats["input_rows"] == 4000 and stats["dropped_by_watermark"] == 3
    assert stats["measured_s"] == pytest.approx(6.0)               # 5 s -> 11 s
    assert stats["rate_rows_s"] == pytest.approx(4000 / 6)
    assert stats["first_measured_batch_id"] == 1
    assert stats["mean_batch_ms"] == 1500 and stats["max_batch_ms"] == 2000
    assert stats["last_input_end_us"] == T0_US + 11_000_000

    warm = metrics.query_stats(records, "q", warmup_s=3)
    assert warm["measured_rows"] == 3000 and warm["first_measured_batch_id"] == 2
    assert warm["rate_rows_s"] == pytest.approx(3000.0)

    assert metrics.query_stats(records, "missing")["rate_rows_s"] is None


def test_lag_counts_unprocessed_messages_per_partition():
    """Partitions not yet seen by Spark count fully; Spark ahead never gives negative lag."""
    assert metrics.lag({0: 10, 1: 5, 2: 0}, {0: 4}) == 6 + 5
    assert metrics.lag({0: 10}, {0: 12}) == 0


def test_is_done_needs_all_offsets_and_idle_time():
    """Done only when every query reached the Kafka end offsets and no input batch
    finished during the last idle_s seconds."""
    kafka_end = {0: 100, 1: 50}
    records = [batch("a", 1, 0, 1000, 150, end={0: 100, 1: 50}),
               batch("b", 1, 0, 1000, 100, end={0: 100, 1: 0})]
    now = T0_US + 30_000_000
    assert not metrics.is_done(records, ["a", "b"], kafka_end, 10, now)   # b lags on 1
    assert metrics.is_done(records, ["a"], kafka_end, 10, now)
    assert not metrics.is_done(records, ["a"], kafka_end, 10, T0_US + 5_000_000)  # not idle
    records.append(batch("b", 2, 20, 1000, 50, end={0: 100, 1: 50}))
    assert not metrics.is_done(records, ["a", "b"], kafka_end, 10, now)   # input at 21 s
    assert metrics.is_done(records, ["a", "b"], kafka_end, 10, T0_US + 32_000_000)
    assert not metrics.is_done(records, ["a"], {0: 0}, 10, now)           # nothing produced


def test_latest_end_offsets_skips_batches_without_offsets():
    """A record without endOffset (first trigger) does not hide the previous offsets."""
    records = [batch("q", 0, 0, 10, 5, end={0: 5}), batch("q", 1, 1, 10, 0, end=None)]
    assert metrics.latest_end_offsets(records, "q") == {0: 5}
    assert metrics.latest_end_offsets(records, "other") == {}


def test_append_csv_extends_the_header_when_columns_are_added(tmp_path):
    """Rows with the same columns are appended; a new column rewrites the file with the
    union of the columns, earlier rows keeping an empty value."""
    path = tmp_path / "e.csv"
    metrics.append_csv(path, {"run_id": "r1", "x": 1})
    metrics.append_csv(path, {"run_id": "r2", "x": 2})
    metrics.append_csv(path, {"run_id": "r3", "x": 3, "y": 9})
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0]) == ["run_id", "x", "y"]
    assert [(r["run_id"], r["x"], r["y"]) for r in rows] == [("r1", "1", ""), ("r2", "2", ""),
                                                             ("r3", "3", "9")]


def test_mean_max_ignores_missing_values():
    """None values (no sample) are left out of the mean and the max."""
    assert metrics.mean_max([1, None, 3]) == (2, 3)
    assert metrics.mean_max([None]) == (None, None)


def test_harness_passes_every_setting_to_the_job_and_the_producer(tmp_path):
    """The job gets every benchmark setting explicitly (no hidden config-file value), and
    the job's own parser accepts the command."""
    args = run.parse_args(["--experiment", "e2_cores", "--symbols", "BTCUSDT", "ETHUSDT",
                           "--start", "2026-11-01", "--minutes", "30", "--speed", "100",
                           "--cores", "2", "--shuffle-partitions", "8", "--trigger", "1 second",
                           "--watermark", "2 seconds", "--max-offsets", "500000",
                           "--windows", "1m"])
    assert args.end == args.start
    command = run.job_command(args, tmp_path / "p.jsonl")
    assert command[:2] == ["./streaming/run_local.sh", "streaming/bars_job.py"]
    job = job_parse_args(command[2:])
    assert (job.cores, job.shuffle_partitions, job.trigger, job.watermark, job.max_offsets,
            job.windows, job.starting_offsets) == (2, 8, "1 second", "2 seconds", 500000,
                                                    ["1m"], "earliest")
    assert job.progress_log == str(tmp_path / "p.jsonl")

    producer = run.producer_command(args, tmp_path / "s.json")
    assert producer[1] == "producer/replay.py"
    joined = " ".join(producer)
    assert "--symbols BTCUSDT ETHUSDT" in joined and "--speed 100" in joined
    assert "--minutes 30.0" in joined and f"--summary-json {tmp_path / 's.json'}" in joined

    values = run.config_values(args)
    assert values["cores"] == 2 and values["windows"] == "1m" and values["speed"] == "100"


def test_harness_defaults_and_validation():
    """Without --cores the job uses every core (local[*]); bad names and speeds fail."""
    args = run.parse_args(["--experiment", "e1", "--symbols", "BTCUSDT",
                           "--start", "2026-11-01"])
    assert "--cores" not in run.job_command(args, "p")
    assert run.config_values(args)["cores"] == "all"
    assert job_parse_args([]).cores is None and job_parse_args([]).shuffle_partitions == 4
    for bad in (["--experiment", "E1 run"], ["--experiment", "e1", "--speed", "0"]):
        with pytest.raises(SystemExit):
            run.parse_args(bad + ["--symbols", "BTCUSDT", "--start", "2026-11-01"])


def test_replay_summary_json(tmp_path):
    """The producer summary is written as JSON, creating the folder."""
    path = tmp_path / "raw" / "producer.json"
    write_summary(path, {"sent": 3, "speed": None})
    assert json.loads(path.read_text()) == {"sent": 3, "speed": None}
