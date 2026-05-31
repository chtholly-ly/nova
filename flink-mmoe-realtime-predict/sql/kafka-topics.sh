#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${1:-192.168.88.161:9092}"

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic nova_mmoe_predict_requests \
  --partitions 1 \
  --replication-factor 1

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic nova_mmoe_predict_scores \
  --partitions 1 \
  --replication-factor 1
