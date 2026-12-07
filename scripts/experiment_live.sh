#!/usr/bin/env bash
# Live experiment: start a streaming query (starting at the *latest* offsets), wait until it is running,
# then replay the CSV with the producer while Spark is consuming. Prints the Spark output afterwards.
#   ./scripts/experiment_live.sh <producer-delay-s> <spark args...>
#   ./scripts/experiment_live.sh 0.1 --mode parsed --trigger "5 seconds" --run-seconds 40
set -euo pipefail
cd "$(dirname "$0")/.."
delay="$1"; shift
log=$(mktemp)
./scripts/spark.sh --starting-offsets latest "$@" > "$log" 2>&1 &
spark_pid=$!
for _ in $(seq 1 120); do grep -q "query '.*' started" "$log" && break; sleep 0.5; done
sleep 3   # let the first (empty) micro-batch happen so 'latest' is pinned before we produce
echo ">>> $(date -u +%H:%M:%S) starting producer (200 events, ${delay}s apart)"
./scripts/lab.sh kafka/producer.py --delay "$delay" --quiet 2>&1 | grep -v -E 'Container|Network'
echo ">>> $(date -u +%H:%M:%S) producer done, waiting for Spark to finish"
wait "$spark_pid" || true
grep -v -E '^\s*$|ResolveWriteToStream' "$log"
rm -f "$log"
