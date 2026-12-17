#!/usr/bin/env bash
set -euo pipefail
cd /opt/pedali
mkdir -p evidence/eventlogs lake/bronze/history lib
python -m pip install --quiet kafka-python-ng==2.2.3 boto3==1.44.13
if [ ! -f lib/graphframes-0.8.4-spark3.5-s_2.12.jar ]; then
  python -c "import urllib.request; urllib.request.urlretrieve('https://repos.spark-packages.org/graphframes/graphframes/0.8.4-spark3.5-s_2.12/graphframes-0.8.4-spark3.5-s_2.12.jar','lib/graphframes-0.8.4-spark3.5-s_2.12.jar')"
fi
python src/producer.py --mode file --n 50000
cp data/trips_history.jsonl lake/bronze/history/trips_history.jsonl
