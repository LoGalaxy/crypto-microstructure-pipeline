"""Unit tests for the streaming job helpers that do not need Kafka or a database."""
from bars_job import TABLE_COLUMNS, WINDOWS, build_upsert_sql
from features import BAR_COLUMNS


def test_table_columns_follow_bar_columns():
    """Table columns are the bar columns plus batch_id; both window sizes exist."""
    assert TABLE_COLUMNS == BAR_COLUMNS + ["batch_id"]
    assert set(WINDOWS) == {"1s", "1m"}


def test_build_upsert_sql():
    """The upsert updates every non-key column and written_at, never the key."""
    sql = build_upsert_sql("bars_1s", ["window_start", "symbol", "open", "batch_id"])

    assert sql.startswith("INSERT INTO bars_1s (window_start, symbol, open, batch_id)")
    assert "VALUES %s" in sql
    assert "ON CONFLICT (symbol, window_start) DO UPDATE SET" in sql
    assert "open = EXCLUDED.open" in sql
    assert "batch_id = EXCLUDED.batch_id" in sql
    assert "written_at = now()" in sql
    # Key columns are never updated
    assert "symbol = EXCLUDED.symbol" not in sql
    assert "window_start = EXCLUDED.window_start" not in sql


def test_progress_log_records_watermark_drops(spark, tmp_path):
    """A trade older than the watermark is dropped, and the progress log reports it in
    stateOperators.numRowsDroppedByWatermark.

    Spark 3.5 filters late input against the watermark of the previous micro-batch
    (eviction uses the current one), so the late trade must arrive two batches after
    the trade that moved the watermark: batch 0 sets it to 00:01:30, batch 1 keeps it,
    batch 2 drops the trade at 00:00:05."""
    import json
    import os
    import time

    from bars_job import ProgressLogger
    from conftest import SECOND_US, T0_US, make_message
    from features import ohlcv_bars, parse_trades

    source = tmp_path / "in"
    source.mkdir()
    # One file per micro-batch (maxFilesPerTrigger = 1), ordered by modification time.
    for i, seconds in enumerate([100, 150, 5]):
        path = source / f"{i}.txt"
        path.write_text(make_message(price=100.0, time_us=T0_US + seconds * SECOND_US, agg_id=i))
        os.utime(path, (1_700_000_000 + i, 1_700_000_000 + i))

    log_path = tmp_path / "progress.jsonl"
    listener = ProgressLogger(str(log_path))
    spark.streams.addListener(listener)
    try:
        raw = spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(source))
        bars = ohlcv_bars(parse_trades(raw).withWatermark("event_time", "10 seconds"), "1 minute")
        query = (bars.writeStream.format("memory").queryName("progress_test")
                 .outputMode("append")
                 .option("checkpointLocation", str(tmp_path / "ckpt"))
                 .trigger(availableNow=True).start())
        query.awaitTermination(60)

        records = []
        for _ in range(50):                              # listener events are asynchronous
            records = [json.loads(line) for line in log_path.read_text().splitlines()]
            if any(r["event"] == "terminated" for r in records):
                break
            time.sleep(0.2)
    finally:
        spark.streams.removeListener(listener)

    progress = [r for r in records if r["event"] == "progress"]
    assert {r["name"] for r in progress} == {"progress_test"}
    assert sum(r["numInputRows"] for r in progress) == 3
    dropped = [sum(op["numRowsDroppedByWatermark"] for op in r["stateOperators"])
               for r in sorted(progress, key=lambda r: r["batchId"])]
    assert dropped[:3] == [0, 0, 1]
    assert all("batchId" in r and "durationMs" in r for r in progress)
