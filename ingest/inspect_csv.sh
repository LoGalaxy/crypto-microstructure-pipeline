#!/usr/bin/env bash
# Inspecte un CSV aggTrades de Binance : en-tête, taille, unité de temps, répartition achat/vente.
# Les fichiers Binance n'ont pas d'en-tête : seules les lignes dont la 1re colonne est numérique
# sont comptées (un éventuel en-tête est ignoré). Fonctionne sous macOS et Linux.
# Usage : ./ingest/inspect_csv.sh data/raw/aggTrades/BTCUSDT/BTCUSDT-aggTrades-2026-11-01.csv
set -euo pipefail

CSV="$1"

utc_date() {   # $1 = secondes epoch -> date UTC (GNU date sous Linux, BSD date sous macOS)
  date -u -d "@$1" '+%Y-%m-%d %H:%M:%S' 2> /dev/null || date -u -r "$1" '+%Y-%m-%d %H:%M:%S'
}

FIRST_ROW=$(awk -F',' '$1 ~ /^[0-9]+$/ { print; exit }' "$CSV")

echo "== Fichier =="
ls -lh "$CSV" | awk '{print "Taille : " $5}'
echo "Lignes : $(wc -l < "$CSV" | tr -d ' ')"
echo "Lignes de trades : $(awk -F',' '$1 ~ /^[0-9]+$/ { n++ } END { print n + 0 }' "$CSV")"
if head -n 1 "$CSV" | awk -F',' '$1 !~ /^[0-9]+$/ { found = 1 } END { exit !found }'; then
  echo "En-tête : oui"
else
  echo "En-tête : non"
fi

echo
echo "== 3 premières lignes =="
head -n 3 "$CSV"

echo
echo "== 2 dernières lignes =="
tail -n 2 "$CSV"

echo
echo "== Unité de l'horodatage (colonne 6) =="
TS_DIGITS=$(echo "$FIRST_ROW" | awk -F',' '{print length($6)}')
echo "Nombre de chiffres : $TS_DIGITS"
case "$TS_DIGITS" in
  13) echo "=> millisecondes" ; DIVISOR=1000 ;;
  16) echo "=> microsecondes" ; DIVISOR=1000000 ;;
  *)  echo "=> unité inattendue, à examiner" ; DIVISOR=0 ;;
esac

if [ "$DIVISOR" -ne 0 ]; then
  FIRST_TS=$(echo "$FIRST_ROW" | awk -F',' '{print $6}')
  LAST_TS=$(tail -n 1 "$CSV" | awk -F',' '{print $6}')
  echo "Premier trade (UTC) : $(utc_date $((FIRST_TS / DIVISOR)))"
  echo "Dernier trade (UTC) : $(utc_date $((LAST_TS / DIVISOR)))"
fi

echo
echo "== Répartition de is_buyer_maker (colonne 7) =="
awk -F',' '$1 ~ /^[0-9]+$/ { count[$7]++ } END { for (v in count) print v ": " count[v] }' "$CSV"

echo
echo "== Trades individuels regroupés par ligne (colonnes 4 et 5) =="
awk -F',' '$1 ~ /^[0-9]+$/ { rows++; n = $5 - $4 + 1; total += n; if (n > max) max = n }
           END { printf "Moyenne : %.2f   Maximum : %d\n", total / rows, max }' "$CSV"