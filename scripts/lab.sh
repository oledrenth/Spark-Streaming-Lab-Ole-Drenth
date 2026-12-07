#!/usr/bin/env bash
# Run a Python script (producer/consumer) in a throw-away container on the compose network.
#   ./scripts/lab.sh kafka/producer.py --delay 0.1
set -euo pipefail
cd "$(dirname "$0")/.."
script="$1"; shift
exec docker compose run --rm -T tools python3 "/app/$script" "$@"
