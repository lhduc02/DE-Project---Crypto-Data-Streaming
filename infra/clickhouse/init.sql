-- Database "nessie" trong ClickHouse = toàn bộ Iceberg catalog của Nessie (branch main).
-- Bảng Iceberg hiện ra dưới dạng nessie.`<namespace>.<table>`.
-- Giá trị __XXX__ được clickhouse/run.sh thay bằng biến trong .env.
CREATE DATABASE IF NOT EXISTS nessie
ENGINE = DataLakeCatalog('http://nessie:19120/iceberg', '__MINIO_ROOT_USER__', '__MINIO_ROOT_PASSWORD__')
SETTINGS
    catalog_type = 'rest',
    warehouse = 'warehouse',
    storage_endpoint = 'http://minio:9000/__WAREHOUSE_BUCKET__';
