#!/usr/bin/env bash
# Run a Python script from the local .venv against Kafka on localhost:9092 (Spark runs in local[2] mode).
#   ./scripts/local.sh spark_kafka_stream.py --mode filter --run-seconds 30
#   ./scripts/local.sh kafka/producer.py --delay 0.1
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -d .jdk/Contents/Home ]; then export JAVA_HOME="$PWD/.jdk/Contents/Home"; elif [ -d .jdk/bin ]; then export JAVA_HOME="$PWD/.jdk"; fi
[ -n "${JAVA_HOME:-}" ] && export PATH="$JAVA_HOME/bin:$PATH"
export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
script="$1"; shift
exec .venv/bin/python "$script" "$@"
