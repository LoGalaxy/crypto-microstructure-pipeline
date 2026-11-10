#!/usr/bin/env bash
# Inspecte un CSV aggTrades de Binance : en-tête, taille, unité de temps, répartition achat/vente.
# Usage : ./ingest/inspect_csv.sh data/raw/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-11-01.csv
set -euo pipefail

CSV="$1"

echo "== Fichier =="
ls -lh "$CSV" | awk '{print "Taille : " $5}'
echo "Lignes : $(wc -l < "$CSV" | tr -d ' ')"

echo
echo "== 3 premières lignes =="
head -n 3 "$CSV"

echo
echo "== 2 dernières lignes =="
tail -n 2 "$CSV"

echo
echo "== Unité de l'horodatage (colonne 6) =="
TS_DIGITS=$(head -n 2 "$CSV" | tail -n 1 | awk -F',' '{print length($6)}')
echo "Nombre de chiffres : $TS_DIGITS"
case "$TS_DIGITS" in
  13) echo "=> millisecondes" ; DIVISOR=1000 ;;
  16) echo "=> microsecondes" ; DIVISOR=1000000 ;;
  *)  echo "=> unité inattendue, à examiner" ; DIVISOR=0 ;;
esac

if [ "$DIVISOR" -ne 0 ]; then
  FIRST_TS=$(head -n 2 "$CSV" | tail -n 1 | awk -F',' '{print $6}')
  LAST_TS=$(tail -n 1 "$CSV" | awk -F',' '{print $6}')
  echo "Premier trade (UTC) : $(date -u -r $((FIRST_TS / DIVISOR)) '+%Y-%m-%d %H:%M:%S')"
  echo "Dernier trade (UTC) : $(date -u -r $((LAST_TS / DIVISOR)) '+%Y-%m-%d %H:%M:%S')"
fi

echo
echo "== Répartition de is_buyer_maker (colonne 7) =="
awk -F',' 'NR > 1 { count[$7]++ } END { for (v in count) print v ": " count[v] }' "$CSV"

echo
echo "== Trades individuels regroupés par ligne (colonnes 4 et 5) =="
awk -F',' 'NR > 1 { n = $5 - $4 + 1; total += n; if (n > max) max = n }
           END { printf "Moyenne : %.2f   Maximum : %d\n", total / (NR - 1), max }' "$CSV"