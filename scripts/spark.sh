#!/usr/bin/env bash
# Submit spark_kafka_stream.py to the Spark standalone cluster (driver in spark-master, executors in spark-worker).
#   ./scripts/spark.sh --mode filter --threshold 300 --run-seconds 30
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.executor.memory=512m \
  --driver-java-options "-Dlog4j.configurationFile=file:/app/conf/log4j2.properties" \
  /app/spark_kafka_stream.py "$@"
