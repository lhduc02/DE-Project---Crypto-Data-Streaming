#!/usr/bin/env bash
# Entrypoint của container Superset: migrate metadata DB, tạo admin, (tuỳ chọn) đăng ký STARROCKS_URI, rồi chạy webserver.
set -euo pipefail

echo "==> superset db upgrade"
superset db upgrade

echo "==> tạo admin user (bỏ qua nếu đã tồn tại)"
superset fab create-admin \
    --username "${ADMIN_USERNAME}" \
    --firstname "${ADMIN_FIRST_NAME:-Superset}" \
    --lastname "${ADMIN_LAST_NAME:-Admin}" \
    --email "${ADMIN_EMAIL}" \
    --password "${ADMIN_PASSWORD}" || true

echo "==> superset init (roles, permissions)"
superset init

if [[ -n "${STARROCKS_URI:-}" ]]; then
    echo "==> đăng ký database 'StarRocks Lakehouse' -> ${STARROCKS_URI}"
    superset set-database-uri -d "StarRocks Lakehouse" -u "${STARROCKS_URI}" \
        || echo "   (bỏ qua: không tạo được connection, có thể tạo tay trong UI)"
fi

echo "==> khởi động Superset trên :8088"
exec gunicorn \
    --bind "0.0.0.0:8088" \
    --workers "${SUPERSET_WORKERS:-4}" \
    --worker-class gthread --threads 4 \
    --timeout 120 \
    --limit-request-line 0 --limit-request-field_size 0 \
    "superset.app:create_app()"
