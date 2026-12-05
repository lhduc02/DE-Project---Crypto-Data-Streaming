#!/usr/bin/env bash
# Điều khiển lakehouse: MinIO (storage) + Nessie (Iceberg REST catalog) + Kafka + ClickHouse (OLAP)
#                    + Spark (xử lý) + Airflow (lập lịch) + Superset (BI)
#
#   ./lakehouse.sh up       # tạo network, chạy toàn bộ stack, tạo bucket warehouse
#   ./lakehouse.sh status   # xem container
#   ./lakehouse.sh logs <minio|nessie|kafka|clickhouse|spark|airflow|superset>
#   ./lakehouse.sh down     # dừng (giữ data)
#   ./lakehouse.sh destroy  # dừng + XOÁ volume (mất data)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$ROOT/.env"
# shellcheck disable=SC1090
set -a; source "$ENV_FILE"; set +a

STACKS=(minio nessie kafka spark airflow superset)   # thứ tự khởi động

compose() {  # compose <folder> <args...>
    local dir="$1"; shift
    docker compose --project-directory "$ROOT/$dir" --env-file "$ENV_FILE" "$@"
}

wait_for() {  # wait_for <mô tả> <số lần thử> <lệnh...>
    local desc="$1" tries="$2"; shift 2
    printf '   chờ %s' "$desc"
    for ((i = 0; i < tries; i++)); do
        if "$@" >/dev/null 2>&1; then echo " ✔"; return 0; fi
        printf '.'; sleep 5
    done
    echo " ✘ (hết thời gian)"; return 1
}

spark_ready() { curl -sf http://localhost:8090/json/ | grep -q '"aliveworkers" *: *[1-9]'; }

healthy() { [[ "$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null)" == "healthy" ]]; }

up() {
    echo "==> network '${LAKEHOUSE_NETWORK}'"
    docker network inspect "$LAKEHOUSE_NETWORK" >/dev/null 2>&1 || docker network create "$LAKEHOUSE_NETWORK"

    echo "==> MinIO"
    compose minio up -d
    wait_for "MinIO healthy" 30 healthy minio
    docker exec minio mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    docker exec minio mc mb --ignore-existing "local/${WAREHOUSE_BUCKET}"

    echo "==> Nessie"
    compose nessie up -d
    wait_for "Nessie API" 30 curl -sf http://localhost:19120/api/v2/config

    echo "==> Kafka"
    compose kafka up -d
    wait_for "Kafka healthy" 30 healthy kafka

    echo "==> ClickHouse"
    local ch_cfg; ch_cfg=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/clickhouse-server/users.d/iceberg.xml"}}{{.Source}}{{end}}{{end}}' clickhouse 2>/dev/null || true)
    if [[ "$(docker inspect -f '{{.Config.Image}}' clickhouse 2>/dev/null)" == "$CLICKHOUSE_IMAGE" && "$ch_cfg" == "$ROOT/clickhouse/users.d/iceberg.xml" ]]; then
        docker start clickhouse >/dev/null     # đã có container đúng image -> chỉ start, không tạo lại
        wait_for "ClickHouse" 30 curl -sf http://localhost:8123/ping
    else
        "$ROOT/clickhouse/run.sh"               # chưa có / khác image / đổi thư mục -> tạo lại bằng docker run
    fi

    echo "==> Spark (lần đầu build image + tải jar, hơi lâu)"
    compose spark up -d --build
    wait_for "Spark master + worker" 30 spark_ready

    echo "==> Airflow (lần đầu build image)"
    compose airflow up -d --build
    wait_for "Airflow" 40 curl -sf http://localhost:8085/api/v2/monitor/health

    echo "==> Superset (lần đầu sẽ build image, hơi lâu)"
    compose superset up -d --build
    wait_for "Superset" 60 curl -sf http://localhost:8088/health

    cat <<INFO

✅ Lakehouse đã chạy
   MinIO console   http://localhost:9001   (${MINIO_ROOT_USER} / ${MINIO_ROOT_PASSWORD})
   Nessie UI/API   http://localhost:19120  (Iceberg REST: http://localhost:19120/iceberg)
   Kafka           kafka:9092 (trong network)  |  localhost:9094 (từ máy host, không phải HTTP)
   Kafka UI        http://localhost:8080
   ClickHouse      http://localhost:8123/play  native: localhost:9002  (${CLICKHOUSE_USER} / ${CLICKHOUSE_PASSWORD})
   Spark           Master UI http://localhost:8090  |  submit: ./spark/submit.sh <file.py>
   Airflow         http://localhost:8085   (${AIRFLOW_ADMIN_USERNAME} / ${AIRFLOW_ADMIN_PASSWORD})
   Superset        http://localhost:8088   (${SUPERSET_ADMIN_USERNAME} / ${SUPERSET_ADMIN_PASSWORD})
INFO
}

down() {  # down [-v]  (-v: xoá luôn volume)
    echo "==> down superset"; compose superset down "$@"
    echo "==> down airflow"; compose airflow down "$@"
    echo "==> down spark"; compose spark down "$@"
    echo "==> down clickhouse"; docker rm -f clickhouse >/dev/null 2>&1 || true
    [[ "${1:-}" == "-v" ]] && docker volume rm clickhouse_data clickhouse_logs >/dev/null 2>&1 || true
    echo "==> down kafka"; compose kafka down "$@"
    echo "==> down nessie"; compose nessie down "$@"
    echo "==> down minio"; compose minio down "$@"
}

case "${1:-}" in
    up)      up ;;
    down)    down ;;
    destroy) read -rp "Xoá TOÀN BỘ volume (data MinIO, Nessie, Kafka, ClickHouse, Spark checkpoint, Airflow, Superset)? [y/N] " a
             [[ "$a" == "y" ]] && down -v ;;
    status)  docker ps --filter "network=${LAKEHOUSE_NETWORK}" --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' ;;
    logs)    if [[ "${2:-}" == "clickhouse" ]]; then docker logs -f --tail=200 clickhouse
             else compose "${2:?cần tên: ${STACKS[*]} clickhouse}" logs -f --tail=200; fi ;;
    *)       sed -n '2,9p' "$0"; exit 1 ;;
esac
