#!/usr/bin/env bash
# Compute reference bars with DuckDB directly from the Parquet files (independent of Spark).
# Usage: ./streaming/check_bars.sh BTCUSDT 2026-11-01 "00:00" 5 [window]
#   window: a DuckDB interval such as "1 minute" (default) or "1 second"
set -euo pipefail

SYMBOL="$1"
DAY="$2"
FROM_TIME="${3:-00:00}"
N_BARS="${4:-5}"
WINDOW="${5:-1 minute}"

python - "$SYMBOL" "$DAY" "$FROM_TIME" "$N_BARS" "$WINDOW" << 'EOF2'
import sys
import duckdb

symbol, day, from_time, n_bars, window = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
con = duckdb.connect()
con.sql("SET TimeZone = 'UTC'")

con.sql(f"""
    SELECT time_bucket(INTERVAL '{window}', event_time)               AS window_start,
           arg_min(price, {{'t': time_us, 'id': agg_trade_id}})       AS open,
           max(price)                                                 AS high,
           min(price)                                                 AS low,
           arg_max(price, {{'t': time_us, 'id': agg_trade_id}})       AS close,
           round(sum(quantity), 8)                                    AS volume,
           count(*)                                                   AS n_agg_trades,
           sum(last_trade_id - first_trade_id + 1)                    AS n_trades,
           round(sum(price * quantity) / sum(quantity), 6)            AS vwap,
           round(sum(quantity) FILTER (WHERE NOT is_buyer_maker), 8)  AS buy_vol,
           round(sum(quantity) FILTER (WHERE is_buyer_maker), 8)      AS sell_vol,
           round((coalesce(sum(quantity) FILTER (WHERE NOT is_buyer_maker), 0)
                  - coalesce(sum(quantity) FILTER (WHERE is_buyer_maker), 0))
                 / sum(quantity), 6)                                  AS ofi
    FROM read_parquet('data/parquet/aggTrades/**/*.parquet', hive_partitioning = true)
    WHERE symbol = '{symbol}' AND date = '{day}'
      AND event_time >= TIMESTAMPTZ '{day} {from_time}:00+00'
    GROUP BY window_start
    ORDER BY window_start
    LIMIT {n_bars}
""").show(max_width=400)
EOF2
