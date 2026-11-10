#!/usr/bin/env bash
# Vérifie un jour converti : compare le CSV et le Parquet, affiche le schéma et quelques statistiques.
# Usage : ./ingest/check_parquet.sh BTCUSDT 2026-11-01
set -euo pipefail

SYMBOL="$1"
DAY="$2"
CSV="data/raw/aggTrades/${SYMBOL}/${SYMBOL}-aggTrades-${DAY}.csv"
PARQUET_DIR="data/parquet/aggTrades/symbol=${SYMBOL}/date=${DAY}"

echo "== Tailles =="
echo "CSV     : $(du -h "$CSV" | cut -f1)"
echo "Parquet : $(du -h "$PARQUET_DIR" | tail -n 1 | cut -f1)"

echo
echo "== Lignes dans le CSV =="
wc -l < "$CSV" | tr -d ' '

python - "$SYMBOL" "$DAY" << 'EOF'
import sys
import duckdb

symbol, day = sys.argv[1], sys.argv[2]
source = "read_parquet('data/parquet/aggTrades/**/*.parquet', hive_partitioning = true)"
con = duckdb.connect()

print("\n== Schéma lu par DuckDB ==")
print(con.sql(f"DESCRIBE SELECT * FROM {source}"))

print("== Statistiques du jour ==")
print(con.sql(f"""
    SELECT count(*)                         AS rows,
           min(event_time)                  AS first_trade,
           max(event_time)                  AS last_trade,
           round(min(price), 2)             AS min_price,
           round(max(price), 2)             AS max_price,
           round(avg(is_buyer_maker::INT), 4) AS share_buyer_maker
    FROM {source}
    WHERE symbol = '{symbol}' AND date = '{day}'
"""))
EOF