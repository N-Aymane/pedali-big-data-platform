#!/bin/bash
# Démonstration continue : producteur + Bronze/Silver + Gold, en arrière-plan.
cd /opt/pedali
if [ "$1" = stop ]; then
  # [p] et [s] : le motif ne correspond pas à la commande pkill elle-même.
  pkill -TERM -f '[p]roducer.py --mode kafka'
  pkill -TERM -f '[s]treaming_pipeline.py .*--live'
  for i in $(seq 20); do pgrep -f '[s]treaming_pipeline.py .*--live|[p]roducer.py --mode kafka' >/dev/null || break; sleep 1; done
  echo "Flux arrêté. Relancer -Step live reprend aux offsets enregistrés."; exit 0
fi
if pgrep -f '[s]treaming_pipeline.py .*--live' >/dev/null; then echo "Le flux tourne déjà."; exit 0; fi
mkdir -p /tmp/live
pgrep -f '[p]roducer.py --mode kafka' >/dev/null || nohup python src/producer.py --mode kafka --start -1 --n "${N:-200000}" --rate "${RATE:-20}" >/tmp/live/producer.log 2>&1 &
nohup bash scripts/run_streaming.sh --stage source --live --console >/tmp/live/source.log 2>&1 &
if [ ! -d lake/silver/trips_clean ]; then for i in $(seq 60); do ls lake/silver/trips_clean/_spark_metadata >/dev/null 2>&1 && break; sleep 3; done; fi
nohup bash scripts/run_streaming.sh --stage gold --live >/tmp/live/gold.log 2>&1 &
sleep 2
echo "Flux lancé. Tableau de bord : http://localhost:8502"
echo "Console : docker compose exec jupyter tail -f /tmp/live/source.log"
