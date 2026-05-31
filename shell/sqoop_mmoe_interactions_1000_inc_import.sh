#!/usr/bin/env bash

set -euo pipefail

MYSQL_HOST=${MYSQL_HOST:-192.168.88.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_USER=${MYSQL_USER:-root}
MYSQL_PASSWORD=${MYSQL_PASSWORD:-Kishi...015}
MYSQL_DATABASE=${MYSQL_DATABASE:-flink-video}

HIVE_BIN=${HIVE_BIN:-/export/server/hive/bin/hive}
HIVE_DATABASE=${HIVE_DATABASE:-nova_mmoe}
HIVE_TABLE=${HIVE_TABLE:-mmoe_interactions_1000}

MYSQL_TABLE=${MYSQL_TABLE:-mmoe_interactions_1000}
BASELINE_ID=${BASELINE_ID:-1000}
NUM_MAPPERS=${NUM_MAPPERS:-1}
TARGET_DIR=${TARGET_DIR:-/tmp/sqoop_mmoe_interactions_1000_inc_$(date +%Y%m%d%H%M%S)}

CONNECT_URL="jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DATABASE}?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true&characterEncoding=utf8"

LAST_HIVE_ID=$(
  "${HIVE_BIN}" -S -e "
    SELECT COALESCE(MAX(id), ${BASELINE_ID})
    FROM ${HIVE_DATABASE}.${HIVE_TABLE};
  " 2>/dev/null | tail -n 1 | tr -d '[:space:]'
)

if [[ -z "${LAST_HIVE_ID}" || ! "${LAST_HIVE_ID}" =~ ^[0-9]+$ ]]; then
  LAST_HIVE_ID="${BASELINE_ID}"
fi

MYSQL_MAX_ID=$(
  sqoop eval \
    --connect "${CONNECT_URL}" \
    --driver com.mysql.cj.jdbc.Driver \
    --username "${MYSQL_USER}" \
    --password "${MYSQL_PASSWORD}" \
    --query "SELECT COALESCE(MAX(id), 0) AS max_id FROM ${MYSQL_TABLE}" \
  | awk -F'|' '/^[|]/ && $2 ~ /^[[:space:]]*[0-9]+[[:space:]]*$/ {gsub(/[[:space:]]/, "", $2); value=$2} END {print value}'
)

if [[ -z "${MYSQL_MAX_ID}" || ! "${MYSQL_MAX_ID}" =~ ^[0-9]+$ ]]; then
  echo "Failed to read MySQL max id from ${MYSQL_TABLE}" >&2
  exit 1
fi

echo "Hive ${HIVE_DATABASE}.${HIVE_TABLE} max id: ${LAST_HIVE_ID}"
echo "MySQL ${MYSQL_DATABASE}.${MYSQL_TABLE} max id: ${MYSQL_MAX_ID}"

if (( MYSQL_MAX_ID <= LAST_HIVE_ID )); then
  echo "No new rows to import."
  exit 0
fi

sqoop import \
  --connect "${CONNECT_URL}" \
  --driver com.mysql.cj.jdbc.Driver \
  --username "${MYSQL_USER}" \
  --password "${MYSQL_PASSWORD}" \
  --query "SELECT * FROM ${MYSQL_TABLE} WHERE id > ${LAST_HIVE_ID} AND \$CONDITIONS" \
  --target-dir "${TARGET_DIR}" \
  --hive-import \
  --hive-database "${HIVE_DATABASE}" \
  --hive-table "${HIVE_TABLE}" \
  --fields-terminated-by '\001' \
  --lines-terminated-by '\n' \
  --null-string '\\N' \
  --null-non-string '\\N' \
  --delete-target-dir \
  --split-by id \
  --num-mappers "${NUM_MAPPERS}"

"${HIVE_BIN}" -e "
  SELECT COUNT(*) AS total_rows, MAX(id) AS max_id
  FROM ${HIVE_DATABASE}.${HIVE_TABLE};
"
