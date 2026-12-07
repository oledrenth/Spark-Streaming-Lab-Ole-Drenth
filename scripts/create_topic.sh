#!/usr/bin/env bash
# (Re)create the lab topic. Usage: ./scripts/create_topic.sh [topic] [partitions]
set -euo pipefail
cd "$(dirname "$0")/.."
topic="${1:-transactions}"; parts="${2:-3}"
./scripts/kafka.sh kafka-topics --delete --topic "$topic" --if-exists >/dev/null 2>&1 || true
sleep 1
./scripts/kafka.sh kafka-topics --create --topic "$topic" --partitions "$parts" --replication-factor 1
./scripts/kafka.sh kafka-topics --describe --topic "$topic"
