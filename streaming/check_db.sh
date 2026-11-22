#!/usr/bin/env bash
# Summarise bars_1s and bars_1m (bars, range, batches, duplicates) and show the first
# bars of a day with their order-flow features.
# Usage: ./streaming/check_db.sh BTCUSDT 2026-11-01 [n_rows]
set -euo pipefail

SYMBOL="${1:-BTCUSDT}"
DAY="${2:-2026-11-01}"
N_ROWS="${3:-5}"

for TABLE in bars_1s bars_1m; do
echo "===== ${TABLE} ====="
docker exec -i timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 << EOF2
SET TimeZone = 'UTC';

SELECT symbol, count(*) AS bars, min(window_start) AS first_bar, max(window_start) AS last_bar,
       count(DISTINCT batch_id) AS batches, sum(n_agg_trades) AS agg_trades
FROM ${TABLE} GROUP BY symbol ORDER BY symbol;

SELECT count(*) AS duplicates
FROM (SELECT symbol, window_start FROM ${TABLE}
      GROUP BY symbol, window_start HAVING count(*) > 1) d;

SELECT window_start, open, high, low, close, round(volume::numeric, 8) AS volume,
       n_agg_trades, n_trades, round(vwap::numeric, 6) AS vwap,
       round(buy_volume::numeric, 8) AS buy_vol, round(sell_volume::numeric, 8) AS sell_vol,
       round(ofi::numeric, 6) AS ofi
FROM ${TABLE}
WHERE symbol = '${SYMBOL}' AND window_start >= '${DAY} 00:00:00+00'
ORDER BY window_start
LIMIT ${N_ROWS};
EOF2
done
