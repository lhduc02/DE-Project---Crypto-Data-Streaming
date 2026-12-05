#!/usr/bin/env bash
# Submit job PySpark vào cluster (driver chạy trong container spark-master).
#
#   ./spark/submit.sh streaming/bronze_ingest.py [args...]        # chạy foreground, Ctrl+C để dừng
#   ./spark/submit.sh -d streaming/bronze_ingest.py [args...]     # chạy nền, log: ./spark/submit.sh logs bronze_ingest
#   ./spark/submit.sh logs <tên_job>                              # xem log job chạy nền
#   ./spark/submit.sh sql iceberg/01_bronze.sql                   # chạy file SQL bằng spark-sql
#   ./spark/submit.sh shell                                       # pyspark shell (đã có catalog nessie)
#
# Đường dẫn tính từ gốc repo (được mount vào /opt/pipeline).
set -euo pipefail
MASTER=spark://spark-master:7077

case "${1:-}" in
  ""|-h|--help) sed -n '2,9p' "$0"; exit 1 ;;
  logs)  docker exec spark-master tail -n 200 -f "/opt/spark-logs/${2:?cần tên job}.log" ;;
  sql)   docker exec -it spark-master spark-sql --master "$MASTER" -f "/opt/pipeline/${2:?cần file .sql}" ;;
  shell) docker exec -it spark-master pyspark --master "$MASTER" ;;
  -d)    shift; job="$1"; shift; name="$(basename "$job" .py)"
         docker exec -d spark-master bash -c \
           "spark-submit --master $MASTER --name $name /opt/pipeline/$job $* > /opt/spark-logs/$name.log 2>&1"
         echo "đã chạy nền '$name' — log: $0 logs $name  |  UI: http://localhost:8090" ;;
  *)     job="$1"; shift
         docker exec -it spark-master spark-submit --master "$MASTER" --name "$(basename "$job" .py)" "/opt/pipeline/$job" "$@" ;;
esac
