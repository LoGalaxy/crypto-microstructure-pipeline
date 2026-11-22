#!/usr/bin/env bash
# Bar latency percentiles per table (from the bar_latency view) and micro-batch durations
# per query (from batch_metrics).
# Usage: ./streaming/latency_report.sh
set -euo pipefail

docker exec -i timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 << 'EOF2'
SELECT bar_table,
       count(*)                                                              AS bars,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS p95_ms,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms)::numeric, 1) AS p99_ms,
       round(max(latency_ms)::numeric, 1)                                    AS max_ms
FROM bar_latency
GROUP BY bar_table
ORDER BY bar_table;

SELECT query_name,
       count(*)                                                               AS batches,
       sum(n_rows)                                                            AS bars,
       round(avg(duration_ms)::numeric, 1)                                    AS mean_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)::numeric, 1) AS p95_ms,
       round(max(duration_ms)::numeric, 1)                                    AS max_ms
FROM batch_metrics
GROUP BY query_name
ORDER BY query_name;
EOF2
