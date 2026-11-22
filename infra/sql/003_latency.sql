-- T15: latency instrumentation.

-- One row per micro-batch of each streaming query, written by the foreachBatch sink.
-- started_at: wall time when foreachBatch starts; finished_at: after the bar upsert commit.
-- A re-executed batch (after a restart) overwrites its row.
CREATE TABLE IF NOT EXISTS batch_metrics (
    query_name   TEXT             NOT NULL,
    batch_id     BIGINT           NOT NULL,
    n_rows       BIGINT           NOT NULL,          -- bars upserted by the batch
    started_at   TIMESTAMPTZ      NOT NULL,
    finished_at  TIMESTAMPTZ      NOT NULL,
    duration_ms  DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (query_name, batch_id)
);

-- Bar latency = written_at - max_t_produce: time from the producer sending the last trade
-- of the window to the bar being written. It includes, by design, the wait for the
-- watermark to pass the window end and the trigger interval.
-- written_at is now() of the upsert transaction (DB clock); max_t_produce is the host
-- wall clock in epoch microseconds (same machine, Docker VM clock).
CREATE OR REPLACE VIEW bar_latency AS
SELECT symbol, window_start, 'bars_1s'::text AS bar_table, batch_id,
       EXTRACT(EPOCH FROM (written_at - to_timestamp(max_t_produce / 1e6))) * 1000 AS latency_ms
FROM bars_1s
WHERE max_t_produce IS NOT NULL
UNION ALL
SELECT symbol, window_start, 'bars_1m'::text AS bar_table, batch_id,
       EXTRACT(EPOCH FROM (written_at - to_timestamp(max_t_produce / 1e6))) * 1000 AS latency_ms
FROM bars_1m
WHERE max_t_produce IS NOT NULL;
