"""Replay historical aggTrades from Parquet into Kafka, paced on event time at a chosen speed."""
import argparse
import json
import time
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
from confluent_kafka import KafkaError, Message, Producer

from disorder import with_disorder

MESSAGE_COLUMNS: list[str] = ["agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id", "time_us", "is_buyer_maker"]
WAIT_THRESHOLD_S = 0.001
# Completeness is measured on the trades before this margin from the last event: the
# windows of the last seconds are never closed by the watermark once data stops.
COMPLETENESS_MARGIN_S = 60

def parse_speed(text: str) -> float | None:
    """'max' -> None (no pacing); otherwise a positive float such as '10'."""
    if text == "max":
        return None
    else: 
        return float(text)

def parse_args() -> argparse.Namespace:
    """Options: --symbols (one or more), --start, --end (required), --speed (default 'max'),
    --minutes (optional float), --parquet (default data/parquet/aggTrades),
    --bootstrap (default localhost:9092), --topic (default trades),
    --limit (optional int: send only the first N trades, for quick tests),
    --summary-json (optional path: also write the summary as JSON, for the benchmark),
    --disorder-fraction, --disorder-max-ms, --disorder-seed (simulated network jitter:
    a fraction of the trades is sent up to max-ms of event time late, see disorder.py)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", required=True,nargs="+")
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--speed", default="max",type=parse_speed)
    parser.add_argument("--minutes", required=False, type=float)
    parser.add_argument("--parquet", default="data/parquet/aggTrades", type=Path)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--summary-json", type=Path, default=None)
    parser.add_argument("--disorder-fraction", type=float, default=0.0)
    parser.add_argument("--disorder-max-ms", type=float, default=0.0)
    parser.add_argument("--disorder-seed", type=int, default=42)
    return parser.parse_args()


def load_trades(parquet_dir: Path, symbol: str, start: date, end: date) -> pa.Table:
    """Read the symbol's trades between start and end (inclusive), sorted by time."""
    partitioning = ds.partitioning(pa.schema([("symbol", pa.string()), ("date", pa.date32())]), flavor="hive")
    data_set = ds.dataset(parquet_dir, format="parquet", partitioning=partitioning)

    expr = (ds.field("symbol").isin(symbol)) & (ds.field("date") >= start) & (ds.field("date") <= end)
    table =  data_set.to_table(columns=MESSAGE_COLUMNS + ["symbol"], filter=expr)

    if table.num_rows == 0:
        raise ValueError(f"No data for {symbol} between {start} and {end}: run ingest/to_parquet.py first")

    return table.sort_by([("time_us", "ascending"), ("symbol", "ascending"), ("agg_trade_id", "ascending")])

def restrict_minutes(table: pa.Table, minutes: float | None) -> pa.Table:
    """Keep only the trades in the first `minutes` of event time (all rows if None)."""
    if not minutes:
        return table
    ft = table["time_us"][0].as_py()
    limit = ft + int(minutes * 60 * 1_000_000)
    return table.filter(pc.less(table["time_us"], limit))

def to_message(row: dict, symbol: str, t_produce_us=None) -> tuple[str, bytes]:
    """Return (key, value): key = symbol, value = the trade as UTF-8 JSON bytes."""
    row["t_produce"] = t_produce_us if t_produce_us is not None else time.time_ns() // 1000
    row["symbol"] = symbol
    return (symbol, json.dumps(row, separators=(",", ":")).encode())


def make_producer(bootstrap: str) -> Producer:
    """Create a Kafka producer configured for throughput."""
    configuration = {
        "bootstrap.servers": bootstrap,
        "linger.ms":5,
        "batch.size":1048576,
        "compression.type":"lz4"
    }
    return Producer(configuration)

class ReplayClock:
    """Maps event time to wall-clock time for a given speed factor."""

    def __init__(self, speed: float | None, first_event_us: int) -> None:
        """Store the speed, the first event time and the wall-clock start (perf_counter)."""
        self.speed = speed
        self.first_event_us = first_event_us
        self.wall_start = time.perf_counter()

    def due_time(self, event_us: int) -> float:
        """perf_counter time at which a trade with this event time should be sent."""
        if self.speed is None:
            return 0.0
        return self.wall_start + (event_us - self.first_event_us) / 1_000_000 / self.speed

    def wait_until_due(self, event_us: int, producer: Producer) -> float:
        """Wait (serving delivery callbacks) until the trade is due.
        Return how late it is in seconds (0.0 if on time or if speed is 'max')."""
        if self.speed is None:
            return 0.0
        due = self.due_time(event_us)
        while (remaining := due - time.perf_counter()) > WAIT_THRESHOLD_S:
            producer.poll(min(remaining, 0.1))
        return max(0.0, time.perf_counter() - due)


class DeliveryReport:
    """Delivery callback that counts successful and failed messages."""

    def __init__(self) -> None:
        """Start both counters at zero."""
        self.delivered = 0
        self.failed = 0
        self.first_error = None

    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        """Called by the producer for each message once Kafka has answered."""
        if err is not None:
            self.failed += 1
            if not self.first_error:
                self.first_error = err
        else:
            self.delivered += 1


def iter_rows(table: pa.Table):
    """Rows of the table as dicts, 50,000 at a time."""
    for batch in table.to_batches(max_chunksize=50_000):
        yield from batch.to_pylist()


def send_all(producer: Producer, topic: str, table: pa.Table,
             report: DeliveryReport, limit: int | None, clock: ReplayClock,
             disorder_fraction: float = 0.0, disorder_max_ms: float = 0.0,
             disorder_seed: int = 42) -> tuple[int, float]:
    """Produce every row of the table to Kafka, paced on the event time at which each row
    is sent (later than its own time for a row delayed by the disorder injection).
    Return (messages produced, max lateness of the producer in seconds)."""
    sent = 0
    max_lateness = 0.0
    for send_us, line in with_disorder(iter_rows(table), disorder_fraction, disorder_max_ms,
                                       disorder_seed):
        lateness = clock.wait_until_due(send_us, producer)
        max_lateness = max(max_lateness, lateness)
        key, mes = to_message(line, line["symbol"])
        while True:
            try:
                producer.produce(topic, key=key, value=mes, on_delivery=report)
                sent += 1
                break
            except BufferError:
                producer.poll(0.5)
        if sent % 10000 == 0:
            producer.poll(0)
        if limit and limit == sent:
            return (sent, max_lateness)
    return (sent, max_lateness)


def completeness_cutoff(table: pa.Table) -> tuple[int, int]:
    """(cutoff_us, trades before it): the cutoff is COMPLETENESS_MARGIN_S before the last
    event, rounded down to a whole minute (so 1 s and 1 min windows both align on it)."""
    last = table["time_us"][-1].as_py()
    cutoff = (last - COMPLETENESS_MARGIN_S * 1_000_000) // 60_000_000 * 60_000_000
    return cutoff, pc.sum(pc.less(table["time_us"], cutoff)).as_py() or 0



def write_summary(path: Path, summary: dict) -> None:
    """Write the replay summary as one JSON object (creating the folder)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2) + "\n")


def main() -> None:
    """Load, send, flush, then print a summary: sent, delivered, failed, duration, msg/s."""
    args = parse_args()
    producer = make_producer(args.bootstrap)
    report = DeliveryReport()
    t0 = time.perf_counter()
    table = load_trades(args.parquet,args.symbols,args.start, args.end)
    table = restrict_minutes(table, args.minutes)
    t1 = time.perf_counter()
    clock = ReplayClock(args.speed, table["time_us"][0].as_py())
    (sent,mlate) = send_all(producer, 
             args.topic, 
             table, 
             report, 
             args.limit,
             clock,
             args.disorder_fraction, args.disorder_max_ms, args.disorder_seed)
    producer.flush()
    t2 = time.perf_counter()

    replay_duration = t2-t1
    market_s = (table["time_us"][-1].as_py() - table["time_us"][0].as_py()) / 1_000_000
    effective_speedup = market_s / replay_duration


    print(f"{args.symbols}: {sent} sent - {report.delivered} delivered - {report.failed} failed - {t1-t0:.2f} s load time - {t2-t1:.2f} s produce time - {report.delivered/(t2-t1):,.0f} msg/s throughput")
    print(f"{replay_duration:.1f} s replay - {market_s:.1f} s of the market  - {effective_speedup:.1f}x effective acceleration")
    print(f"{mlate * 1000:.1f} ms max lateness")
    if args.summary_json:
        cutoff_us, before_cutoff = completeness_cutoff(table)
        write_summary(args.summary_json, {
            "disorder_fraction": args.disorder_fraction, "disorder_max_ms": args.disorder_max_ms,
            "disorder_seed": args.disorder_seed, "cutoff_us": cutoff_us,
            "trades_before_cutoff": before_cutoff if not args.limit else None,
            "symbols": args.symbols, "start": args.start.isoformat(), "end": args.end.isoformat(),
            "speed": args.speed, "minutes": args.minutes, "limit": args.limit, "topic": args.topic,
            "sent": sent, "delivered": report.delivered, "failed": report.failed,
            "load_s": t1 - t0, "produce_s": replay_duration,
            "msg_per_s": report.delivered / replay_duration, "market_s": market_s,
            "effective_speedup": effective_speedup, "max_lateness_ms": mlate * 1000,
            "first_event_us": table["time_us"][0].as_py(), "last_event_us": table["time_us"][-1].as_py(),
            "first_error": str(report.first_error) if report.first_error else None})
    if report.failed >= 1:
        print(f"First error: {report.first_error}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()