#!/bin/bash
set -euo pipefail
cd /opt/pedali
mkdir -p evidence
spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.0.0 src/streaming_pipeline.py "$@"
