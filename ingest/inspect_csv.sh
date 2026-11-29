#!/usr/bin/env bash
# Inspect a Binance aggTrades CSV: header, size, time unit, buy/sell split.
# Binance files have no header: only rows whose first column is numeric are counted
# (a header, if any, is ignored). Works on macOS and Linux.
# Usage: ./ingest/inspect_csv.sh data/raw/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-11-01.csv
set -euo pipefail

CSV="$1"

utc_date() {   # $1 = epoch seconds -> UTC date (GNU date on Linux, BSD date on macOS)
  date -u -d "@$1" '+%Y-%m-%d %H:%M:%S' 2> /dev/null || date -u -r "$1" '+%Y-%m-%d %H:%M:%S'
}

FIRST_ROW=$(awk -F',' '$1 ~ /^[0-9]+$/ { print; exit }' "$CSV")

echo "== File =="
ls -lh "$CSV" | awk '{print "Size: " $5}'
echo "Lines: $(wc -l < "$CSV" | tr -d ' ')"
echo "Trade rows: $(awk -F',' '$1 ~ /^[0-9]+$/ { n++ } END { print n + 0 }' "$CSV")"
if head -n 1 "$CSV" | awk -F',' '$1 !~ /^[0-9]+$/ { found = 1 } END { exit !found }'; then
  echo "Header: yes"
else
  echo "Header: no"
fi

echo
echo "== First 3 lines =="
head -n 3 "$CSV"

echo
echo "== Last 2 lines =="
tail -n 2 "$CSV"

echo
echo "== Timestamp unit (column 6) =="
TS_DIGITS=$(echo "$FIRST_ROW" | awk -F',' '{print length($6)}')
echo "Digits: $TS_DIGITS"
case "$TS_DIGITS" in
  13) echo "=> milliseconds" ; DIVISOR=1000 ;;
  16) echo "=> microseconds" ; DIVISOR=1000000 ;;
  *)  echo "=> unexpected unit, to check" ; DIVISOR=0 ;;
esac

if [ "$DIVISOR" -ne 0 ]; then
  FIRST_TS=$(echo "$FIRST_ROW" | awk -F',' '{print $6}')
  LAST_TS=$(tail -n 1 "$CSV" | awk -F',' '{print $6}')
  echo "First trade (UTC): $(utc_date $((FIRST_TS / DIVISOR)))"
  echo "Last trade (UTC): $(utc_date $((LAST_TS / DIVISOR)))"
fi

echo
echo "== is_buyer_maker split (column 7) =="
awk -F',' '$1 ~ /^[0-9]+$/ { count[$7]++ } END { for (v in count) print v ": " count[v] }' "$CSV"

echo
echo "== Individual trades per row (columns 4 and 5) =="
awk -F',' '$1 ~ /^[0-9]+$/ { rows++; n = $5 - $4 + 1; total += n; if (n > max) max = n }
           END { printf "Mean: %.2f   Max: %d\n", total / rows, max }' "$CSV"