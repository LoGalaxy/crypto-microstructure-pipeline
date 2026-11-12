#!/usr/bin/env bash
# Résume le contenu de bars_1m et affiche les premières barres d'un jour.
# Usage : ./streaming/check_db.sh BTCUSDT 2026-11-01
set -euo pipefail

SYMBOL="${1:-BTCUSDT}"
DAY="${2:-2026-11-01}"

docker exec timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 << EOF
SET TimeZone = 'UTC';

SELECT symbol, count(*) AS bars, min(window_start) AS first_bar, max(window_start) AS last_bar,
       count(DISTINCT batch_id) AS batches
FROM bars_1m GROUP BY symbol;

SELECT count(*) AS duplicates
FROM (SELECT symbol, window_start FROM bars_1m
      GROUP BY symbol, window_start HAVING count(*) > 1) d;

SELECT window_start, open, high, low, close, round(volume::numeric, 8) AS volume,
       n_agg_trades, n_trades
FROM bars_1m
WHERE symbol = '${SYMBOL}' AND window_start >= '${DAY} 00:00:00+00'
ORDER BY window_start
LIMIT 5;
EOF