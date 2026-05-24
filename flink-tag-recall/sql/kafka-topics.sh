#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${1:-127.0.0.1:9092}"

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic nova_recall_tag \
  --partitions 3 \
  --replication-factor 1
