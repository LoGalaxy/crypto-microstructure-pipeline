#!/usr/bin/env bash
# Calcule avec DuckDB les barres d'une minute de référence, depuis le Parquet.
# Usage : ./streaming/check_bars.sh BTCUSDT 2026-11-01 "00:00" 5
set -euo pipefail

SYMBOL="$1"
DAY="$2"
FROM_TIME="${3:-00:00}"
N_BARS="${4:-5}"

python - "$SYMBOL" "$DAY" "$FROM_TIME" "$N_BARS" << 'EOF'
import sys
import duckdb

symbol, day, from_time, n_bars = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
con = duckdb.connect()
con.sql("SET TimeZone = 'UTC'")

print(con.sql(f"""
    SELECT time_bucket(INTERVAL 1 minute, event_time)            AS window_start,
           arg_min(price, agg_trade_id)                          AS open,
           max(price)                                            AS high,
           min(price)                                            AS low,
           arg_max(price, agg_trade_id)                          AS close,
           round(sum(quantity), 8)                               AS volume,
           count(*)                                              AS n_agg_trades,
           sum(last_trade_id - first_trade_id + 1)               AS n_trades
    FROM read_parquet('data/parquet/aggTrades/**/*.parquet', hive_partitioning = true)
    WHERE symbol = '{symbol}' AND date = '{day}'
      AND event_time >= TIMESTAMPTZ '{day} {from_time}:00+00'
    GROUP BY window_start
    ORDER BY window_start
    LIMIT {n_bars}
"""))
EOF
