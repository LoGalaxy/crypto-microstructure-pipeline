"""Pure functions of the benchmark harness: Spark progress records, end-of-run detection,
per-query throughput, consumer lag, summary statistics and the summary CSV.

A progress record is one line of the job's --progress-log (Spark's progress JSON plus
"event" and "logged_at_us"). A micro-batch starts at its "timestamp" (trigger start) and
ends durationMs.triggerExecution later."""
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


def parse_ts_us(text: str) -> int:
    """Spark progress timestamp ('2026-11-23T02:38:01.656Z') -> epoch microseconds."""
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (moment - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1)


def batch_bounds_us(record: dict) -> tuple[int, int]:
    """(start, end) of a micro-batch in epoch microseconds."""
    start = parse_ts_us(record["timestamp"])
    return start, start + int(record.get("durationMs", {}).get("triggerExecution", 0)) * 1000


def parse_progress_lines(lines) -> list[dict]:
    """Progress records ("event" == "progress") from JSON lines; a truncated or malformed
    line (the file is read while the job writes it) is skipped."""
    records = []
    for line in lines:
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if record.get("event") == "progress":
            records.append(record)
    return records


def read_progress(path: Path) -> list[dict]:
    """Every progress record of a progress log (empty list if the file does not exist)."""
    try:
        with open(path, encoding="utf-8") as f:
            return parse_progress_lines(f)
    except FileNotFoundError:
        return []


def end_offsets(record: dict) -> dict[int, int]:
    """Kafka end offsets reached by this batch, {partition: offset} (one topic)."""
    offsets: dict[int, int] = {}
    for source in record.get("sources", []):
        for partitions in (source.get("endOffset") or {}).values():
            offsets.update({int(p): int(o) for p, o in partitions.items()})
    return offsets


def latest_end_offsets(records: list[dict], name: str) -> dict[int, int]:
    """End offsets of the last batch of query `name` that has some ({} if none)."""
    for record in reversed(records):
        if record.get("name") == name:
            offsets = end_offsets(record)
            if offsets:
                return offsets
    return {}


def lag(kafka_end: dict[int, int], spark_end: dict[int, int]) -> int:
    """Consumer lag: messages in Kafka not yet processed by a completed micro-batch."""
    return sum(max(0, end - spark_end.get(p, 0)) for p, end in kafka_end.items())


def is_done(records: list[dict], names: list[str], kafka_end: dict[int, int], idle_s: float,
            now_us: int) -> bool:
    """True when every query has processed every message in Kafka (its last end offsets
    reach kafka_end) and no batch with input has finished for idle_s seconds, so the
    watermark-driven batches without data have had time to emit the last bars."""
    if not kafka_end or sum(kafka_end.values()) == 0:
        return False
    if any(lag(kafka_end, latest_end_offsets(records, n)) > 0 for n in names):
        return False
    last_input = [r["logged_at_us"] for r in records
                  if r.get("name") in names and r.get("numInputRows", 0) > 0]
    return bool(last_input) and now_us - max(last_input) >= idle_s * 1_000_000


def query_stats(records: list[dict], name: str, warmup_s: float = 0.0) -> dict:
    """Per-query statistics. The processing rate is measured from the start of the first
    non-empty batch that begins at least warmup_s after the first non-empty batch, to the
    end of the last non-empty batch: rate = input rows of those batches / that time."""
    batches = [r for r in records if r.get("name") == name]
    nonempty = [r for r in batches if r.get("numInputRows", 0) > 0]
    stats = {
        "batches": len(batches),
        "nonempty_batches": len(nonempty),
        "input_rows": sum(r.get("numInputRows", 0) for r in batches),
        "dropped_by_watermark": sum(op.get("numRowsDroppedByWatermark", 0)
                                    for r in batches for op in r.get("stateOperators", [])),
        "mean_batch_ms": None, "max_batch_ms": None,
        "measured_rows": 0, "measured_s": None, "rate_rows_s": None,
        "first_measured_batch_id": None, "last_input_end_us": None,
    }
    if not nonempty:
        return stats
    durations = [r["durationMs"]["triggerExecution"] for r in nonempty]
    stats["mean_batch_ms"] = sum(durations) / len(durations)
    stats["max_batch_ms"] = max(durations)
    stats["last_input_end_us"] = batch_bounds_us(nonempty[-1])[1]
    measure_from = batch_bounds_us(nonempty[0])[0] + warmup_s * 1_000_000
    measured = [r for r in nonempty if batch_bounds_us(r)[0] >= measure_from]
    if measured:
        span_s = (batch_bounds_us(measured[-1])[1] - batch_bounds_us(measured[0])[0]) / 1e6
        rows = sum(r["numInputRows"] for r in measured)
        stats.update(measured_rows=rows, measured_s=span_s,
                     rate_rows_s=rows / span_s if span_s > 0 else None,
                     first_measured_batch_id=measured[0]["batchId"])
    return stats


def mean_max(values) -> tuple[float | None, float | None]:
    """(mean, max) of the values that are not None; (None, None) if there are none."""
    kept = [v for v in values if v is not None]
    if not kept:
        return None, None
    return sum(kept) / len(kept), max(kept)


def append_csv(path: Path, row: dict) -> None:
    """Append a row to a summary CSV. If the row has columns the file does not have, the
    file is rewritten with the union of the columns (existing columns first)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows, fields = [], []
    if path.exists():
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            fields = list(reader.fieldnames or [])
            rows = list(reader)
    new_fields = fields + [k for k in row if k not in fields]
    if new_fields == fields and fields:
        with open(path, "a", newline="") as f:
            csv.DictWriter(f, fieldnames=fields).writerow(row)
        return
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=new_fields)
        writer.writeheader()
        writer.writerows(rows + [row])
