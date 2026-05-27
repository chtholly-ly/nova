#!/usr/bin/env bash

set -euo pipefail

DT=$(date -d "yesterday" +%F)
HH=all
OUT=/tmp/behavior_logs_${DT}.csv

MYSQL_HOST=${MYSQL_HOST:-192.168.88.1}
MYSQL_PORT=${MYSQL_PORT:-3306}
MYSQL_USER=${MYSQL_USER:-flink_cdc}
MYSQL_PASSWORD=${MYSQL_PASSWORD:-flink_cdc_123}
MYSQL_DATABASE=${MYSQL_DATABASE:-flink-video}
HIVE_BIN=${HIVE_BIN:-/export/server/hive/bin/hive}
HIVE_DATABASE=${HIVE_DATABASE:-nova}
HIVE_TABLE=${HIVE_TABLE:-ods_behavior_logs_csv}

mysql -N -h "${MYSQL_HOST}" -P "${MYSQL_PORT}" -u"${MYSQL_USER}" -p"${MYSQL_PASSWORD}" \
  --default-character-set=utf8mb4 \
  -D "${MYSQL_DATABASE}" \
  -e "SELECT id,event_id,user_id,user_code,video_id,video_code,author_user_id,author_user_code,behavior_type,event_time,event_date,event_hourmin,event_time_ms,p_date,p_hour,exposed_time,is_click,is_like,is_follow,is_comment,is_forward,is_hate,long_view,play_time_ms,duration_ms,profile_stay_time,comment_stay_time,is_profile_enter,is_rand,tab,watch_time,duration,cvm_like,click,comment,follow,collect,forward,hate,category_id,category_level,parent_id,root_id,tag_name,title,author_fans_count,request_id,scene,source FROM behavior_logs WHERE event_date='${DT}';" \
  | sed 's/\t/,/g' > "${OUT}"

"${HIVE_BIN}" -e "
LOAD DATA LOCAL INPATH '${OUT}'
OVERWRITE INTO TABLE ${HIVE_DATABASE}.${HIVE_TABLE}
PARTITION (dt='${DT}', hour='${HH}');
"

"${HIVE_BIN}" -e "
SELECT COUNT(*) FROM ${HIVE_DATABASE}.${HIVE_TABLE}
WHERE dt='${DT}' AND hour='${HH}';
"
