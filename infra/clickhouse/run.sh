#!/usr/bin/env bash
# Chạy ClickHouse (LTS 26.8) bằng docker run, dùng chung network "lakehouse" với MinIO/Nessie/Superset.
#   ./clickhouse/run.sh          # tạo + chạy (xoá container cũ nếu có, data vẫn giữ trong volume)
#                                # rồi tạo database `nessie` đọc Iceberg qua Nessie REST catalog
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; source "$ROOT/.env"; set +a

docker network inspect "$LAKEHOUSE_NETWORK" >/dev/null 2>&1 || docker network create "$LAKEHOUSE_NETWORK"
docker rm -f clickhouse >/dev/null 2>&1 || true

# Port native 9000 của ClickHouse trùng MinIO -> map ra host 9002
docker run -d \
  --name clickhouse \
  --hostname clickhouse \
  --network "$LAKEHOUSE_NETWORK" \
  --restart unless-stopped \
  --ulimit nofile=262144:262144 \
  -p 8123:8123 \
  -p 9002:9000 \
  -e TZ="$TZ" \
  -e CLICKHOUSE_USER="$CLICKHOUSE_USER" \
  -e CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" \
  -e CLICKHOUSE_DB="$CLICKHOUSE_DB" \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  -v clickhouse_data:/var/lib/clickhouse \
  -v clickhouse_logs:/var/log/clickhouse-server \
  -v "$ROOT/clickhouse/users.d/iceberg.xml:/etc/clickhouse-server/users.d/iceberg.xml:ro" \
  "$CLICKHOUSE_IMAGE"

printf 'chờ ClickHouse'
until curl -sf http://localhost:8123/ping >/dev/null; do printf '.'; sleep 2; done
echo " ✔"

echo "tạo database 'nessie' (DataLakeCatalog -> http://nessie:19120/iceberg)"
sed -e "s|__MINIO_ROOT_USER__|${MINIO_ROOT_USER}|g" \
    -e "s|__MINIO_ROOT_PASSWORD__|${MINIO_ROOT_PASSWORD}|g" \
    -e "s|__WAREHOUSE_BUCKET__|${WAREHOUSE_BUCKET}|g" "$ROOT/clickhouse/init.sql" |
  docker exec -i clickhouse clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery \
  || echo "   ✘ chưa tạo được — kiểm tra Nessie đã chạy chưa rồi chạy lại ./clickhouse/run.sh"
echo "HTTP:   http://localhost:8123/play   ($CLICKHOUSE_USER / $CLICKHOUSE_PASSWORD)"
echo "Client: docker exec -it clickhouse clickhouse-client -u $CLICKHOUSE_USER --password $CLICKHOUSE_PASSWORD"
