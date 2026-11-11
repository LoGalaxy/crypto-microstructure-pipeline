"""Replay historical aggTrades from Parquet into Kafka (v1: maximum speed)."""
import argparse
import json
import time
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
from confluent_kafka import KafkaError, Message, Producer

MESSAGE_COLUMNS: list[str] = ["agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id", "time_us", "is_buyer_maker"]


def parse_args() -> argparse.Namespace:
    """Options: --symbol, --start, --end (required), --parquet (default data/parquet/aggTrades),
    --bootstrap (default localhost:9092), --topic (default trades),
    --limit (optional int: send only the first N trades, for quick tests)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--parquet", default="data/parquet/aggTrades", type=Path)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="trades")
    parser.add_argument("--limit", type=int, default=None)
    return parser.parse_args()


def load_trades(parquet_dir: Path, symbol: str, start: date, end: date) -> pa.Table:
    """Read the symbol's trades between start and end (inclusive), sorted by time."""
    partitioning = ds.partitioning(pa.schema([("symbol", pa.string()), ("date", pa.date32())]), flavor="hive")
    data_set = ds.dataset(parquet_dir, format="parquet", partitioning=partitioning)

    expr = (ds.field("symbol") == symbol) & (ds.field("date") >= start) & (ds.field("date") <= end)
    table =  data_set.to_table(columns=MESSAGE_COLUMNS, filter=expr)

    if table.num_rows == 0:
        raise ValueError(f"No data for {symbol} between {start} and {end}: run ingest/to_parquet.py first")

    return table.sort_by([("time_us", "ascending"), ("agg_trade_id", "ascending")])

def to_message(row: dict, symbol: str) -> tuple[str, bytes]:
    """Return (key, value): key = symbol, value = the trade as UTF-8 JSON bytes."""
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


def send_all(producer: Producer, topic: str, table: pa.Table, symbol: str,
             report: DeliveryReport, limit: int | None) -> int:
    """Produce every row of the table to Kafka. Return the number of messages produced."""
    batches = table.to_batches(max_chunksize=50_000)
    sent = 0
    for batch in batches:
        for line in batch.to_pylist():
            key, mes = to_message(line,symbol)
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
                return sent

    return sent



def main() -> None:
    """Load, send, flush, then print a summary: sent, delivered, failed, duration, msg/s."""
    args = parse_args()
    producer = make_producer(args.bootstrap)
    report = DeliveryReport()
    t0 = time.perf_counter()
    table = load_trades(args.parquet,args.symbol,args.start, args.end)
    t1 = time.perf_counter()
    sent = send_all(producer, 
             args.topic, 
             table, 
             args.symbol, 
             report, 
             args.limit)
    producer.flush()
    t2 = time.perf_counter()

    print(f"{args.symbol}: {sent} sent - {report.delivered} delivered - {report.failed} failed - {t1-t0:.2f} s load time - {t2-t1:.2f} s produce time - {report.delivered/(t2-t1):,.0f} msg/s throughput")
    if report.failed >= 1:
        print(f"First error: {report.first_error}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()