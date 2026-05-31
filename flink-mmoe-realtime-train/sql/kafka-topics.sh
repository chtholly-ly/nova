#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${1:-192.168.88.161:9092}"

kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic nova_mmoe_train_samples \
  --partitions 1 \
  --replication-factor 1
