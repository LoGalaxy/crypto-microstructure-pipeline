#!/usr/bin/env bash
# Vide la table bars_1m et supprime le checkpoint du job, pour un nouveau calcul complet.
# À lancer job arrêté. À utiliser aussi après reset_topic.sh ou après une modification de la requête.
set -euo pipefail

CHECKPOINT="${1:-checkpoints/bars_1m}"

rm -rf "$CHECKPOINT"
echo "Checkpoint deleted : ${CHECKPOINT}"

docker exec timescaledb psql -U pipeline -d market -v ON_ERROR_STOP=1 \
  -c "TRUNCATE bars_1m;"
echo "Table bars_1m emptyed"