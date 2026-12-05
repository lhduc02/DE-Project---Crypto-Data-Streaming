# infra — Lakehouse local bằng Docker

Bộ docker-compose và script để chạy một lakehouse thu nhỏ trên một máy:

| Thành phần | Vai trò | Image |
|---|---|---|
| **MinIO** | Object storage (S3), nơi chứa file dữ liệu Iceberg | `quay.io/minio/minio:latest` |
| **Nessie** | Iceberg REST catalog, quản lý metadata bảng và branch/commit giống git | `ghcr.io/projectnessie/nessie:0.110.1` (+ Postgres 17) |
| **Superset** | BI / dashboard | build từ `apache/superset:6.1.0` (+ Postgres 17) |
| **Kafka** | Message broker (KRaft, 1 node) + Kafka UI | `apache/kafka:4.3.2` |
| **ClickHouse** | OLAP engine, chạy bằng `docker run` (gọi từ `lakehouse.sh`) | `clickhouse/clickhouse-server:26.8` (LTS) |
| **Spark** | Xử lý stream/batch: Kafka → Iceberg (catalog `nessie` cấu hình sẵn) | build từ `apache/spark:4.1.4` + Iceberg 1.12, Kafka connector, Nessie extensions |
| **Airflow** | Lập lịch job batch (gold, compaction, backfill) | build từ `apache/airflow:3.4.0` + docker CLI (+ Postgres 17) |

```
Kafka ──► Spark ──► Nessie (Iceberg REST) ──► metadata (Postgres)
            │
            └────► MinIO  s3://warehouse/  (file Parquet + metadata Iceberg)
Airflow ──(docker exec)──► spark-master: spark-submit job batch
ClickHouse ──► Kafka (luồng nóng) + Nessie (database `nessie`, engine DataLakeCatalog) ──► MinIO
Superset   ──► ClickHouse
```

StarRocks không nằm trong pipeline, nhưng vẫn nối vào được (xem [Kết nối StarRocks chạy riêng](#kết-nối-starrocks-chạy-riêng)).

Tất cả container dùng chung Docker network **`lakehouse`**, nên gọi nhau bằng tên container, ví dụ `minio:9000`, `nessie:19120`.

## Cấu trúc thư mục

```
infra/
├── .env.example                  # Mẫu biến môi trường → copy thành .env (không commit .env)
├── .env                          # Toàn bộ user/password/biến dùng chung. Muốn đổi thì sửa ở đây
├── lakehouse.sh                  # Script điều khiển cả stack (up/down/status/logs/destroy)
├── minio/
│   └── docker-compose.yaml       # MinIO: API :9000, console :9001
├── nessie/
│   └── docker-compose.yml        # Nessie + Postgres (version store); warehouse = s3://warehouse/
├── kafka/
│   └── docker-compose.yml        # Kafka KRaft 1 node: kafka:9092 (trong network), localhost:9094 (host) + Kafka UI :8080
├── superset/
│   ├── docker-compose.yml        # Superset + Postgres (metadata DB)
│   ├── Dockerfile                # Thêm driver: psycopg2, starrocks, mysqlclient, PyMySQL, trino
│   ├── superset-init.sh          # Entrypoint: db upgrade, tạo admin, init, (tuỳ chọn) đăng ký STARROCKS_URI, chạy gunicorn
│   └── superset_config.py        # Config: metadata DB, SECRET_KEY, feature flags
├── spark/
│   ├── Dockerfile                # Spark 4.1.4 + jar Iceberg/Kafka/Nessie tải sẵn + pip requirements của streaming/ và batch/
│   ├── conf/spark-defaults.conf  # Catalog `nessie` (REST) + S3FileIO → MinIO, timezone UTC
│   ├── docker-compose.yml        # spark-master (UI :8090) + spark-worker (UI :8091), mount code vào /opt/pipeline
│   └── submit.sh                 # Submit job / chạy SQL / pyspark shell
├── airflow/
│   ├── Dockerfile                # Airflow 3.4.0 + docker CLI
│   └── docker-compose.yml        # LocalExecutor: api-server (UI :8085), scheduler, dag-processor, triggerer + Postgres
└── clickhouse/
    ├── run.sh                    # docker run ClickHouse (restart unless-stopped) + tạo database `nessie`
    ├── init.sql                  # CREATE DATABASE nessie ENGINE = DataLakeCatalog(... Nessie REST ...)
    └── users.d/iceberg.xml       # Bật allow_database_iceberg cho profile default
```

## Yêu cầu

- Docker + Docker Compose v2 (`docker compose ...`)
- `curl` trên máy host (script dùng để chờ service sẵn sàng)
- RAM: nên có ≥ 12 GB trống (Spark worker mặc định 6 GB, chỉnh `SPARK_WORKER_MEMORY` trong `.env`)

## Cách chạy

### 1. Cấu hình

Lần đầu: `cp .env.example .env` (`.env` bị git ignore). Sau đó sửa `.env` nếu cần, ít nhất là đổi `SUPERSET_SECRET_KEY`:

```bash
openssl rand -base64 42   # dán kết quả vào SUPERSET_SECRET_KEY
```

### 2. Bật toàn bộ stack

```bash
cd infra
./lakehouse.sh up
```

Script chạy theo thứ tự sau, bước nào xong mới sang bước tiếp:
1. Tạo network `lakehouse` (nếu chưa có)
2. MinIO, rồi tạo bucket `warehouse`
3. Nessie (+ Postgres)
4. Kafka + Kafka UI
5. ClickHouse: lần đầu tạo container bằng `clickhouse/run.sh`, những lần sau chỉ `docker start`
6. Spark (lần đầu build image + tải jar)
7. Airflow (lần đầu build image)
8. Superset (lần đầu sẽ build image, mất vài phút)

Muốn tạo lại riêng container ClickHouse (ví dụ sau khi đổi config trong `.env`): `./clickhouse/run.sh`. Data vẫn giữ trong volume.

## Các lệnh của `lakehouse.sh`

| Lệnh | Tác dụng |
|---|---|
| `./lakehouse.sh up` | Bật toàn bộ stack + tạo bucket `warehouse` |
| `./lakehouse.sh status` | Liệt kê container trong network `lakehouse` |
| `./lakehouse.sh logs <minio\|nessie\|kafka\|clickhouse\|spark\|airflow\|superset>` | Xem log một stack |
| `./lakehouse.sh down` | Dừng và xoá container, **giữ data** (volume) |
| `./lakehouse.sh destroy` | Dừng và **xoá cả volume (mất data)**, có hỏi xác nhận |

Vẫn chạy được từng stack riêng, nhưng phải có network `lakehouse` trước:

```bash
docker network create lakehouse
docker compose --project-directory nessie --env-file .env up -d
```

## Địa chỉ truy cập (từ máy host)

| Service | URL / lệnh | Tài khoản (mặc định trong `.env`) |
|---|---|---|
| MinIO console | http://localhost:9001 | `adminuser` / `supersecretpassword` |
| MinIO S3 API | http://localhost:9000 | như trên |
| Nessie UI / API | http://localhost:19120 | không auth |
| Iceberg REST | http://localhost:19120/iceberg | không auth |
| Superset | http://localhost:8088 | `superset` / `superset` |
| Kafka UI | http://localhost:8080 | không auth |
| Kafka (từ host) | `localhost:9094` (giao thức Kafka, **không mở bằng trình duyệt**) | không auth |
| Kafka (trong network) | `kafka:9092` | không auth |
| Spark Master UI | http://localhost:8090 (job đang chạy: :4040–4045) | — |
| Spark Worker UI | http://localhost:8091 | — |
| Airflow | http://localhost:8085 | `airflow` / `airflow` |
| ClickHouse HTTP | http://localhost:8123/play | `admin` / `clickhouse` |
| ClickHouse native | `localhost:9002` | như trên |

> ClickHouse native port trong container là `9000`, nhưng ra host là **9002** vì MinIO đã dùng 9000.
> Các container trong network `lakehouse` vẫn gọi `clickhouse:9000`.

## Dùng thử

**Kafka**:

```bash
K=/opt/kafka/bin
docker exec kafka $K/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic test
echo hello | docker exec -i kafka $K/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic test
docker exec kafka $K/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic test --from-beginning --max-messages 1
```

**Spark** (code trong repo được mount vào `/opt/pipeline`, chạy từ thư mục `infra/`):

```bash
./spark/submit.sh sql iceberg/00_namespaces.sql          # chạy file SQL bằng spark-sql
./spark/submit.sh streaming/bronze_ingest.py             # chạy job, Ctrl+C để dừng
./spark/submit.sh -d streaming/bronze_ingest.py          # chạy nền (job streaming)
./spark/submit.sh logs bronze_ingest                     # xem log job chạy nền
./spark/submit.sh shell                                  # pyspark shell, đã có catalog nessie
```

- Trong code chỉ cần `SparkSession.builder.getOrCreate()`: catalog `nessie` (mặc định), S3 MinIO và timezone UTC đã cấu hình trong `spark/conf/spark-defaults.conf`. Bảng gọi là `nessie.bronze.trades_raw` hoặc `bronze.trades_raw`.
- Kafka trong Spark: `kafka:9092` (biến môi trường `KAFKA_BOOTSTRAP`). Checkpoint ghi vào `/opt/spark-checkpoints/<job>` (volume bền).
- Import giữa các module: `PYTHONPATH=/opt/pipeline` nên `from streaming.common.spark_session import ...` chạy được.
- Thêm thư viện Python: sửa `streaming/requirements.txt` hoặc `batch/requirements.txt`, rồi `docker compose --project-directory spark --env-file .env up -d --build`.
- Nessie branch (WAP) dùng được SQL: `CREATE BRANCH etl_x IN nessie FROM main`, `MERGE BRANCH etl_x INTO main IN nessie`.

**Airflow**: DAG đặt ở `../dags` (tự nạp lại sau khoảng 30 giây). Trong DAG, gọi Spark bằng `BashOperator`:

```python
BashOperator(task_id="ohlcv_1m",
             bash_command="docker exec spark-master spark-submit --master $SPARK_MASTER /opt/pipeline/batch/gold/ohlcv_1m.py")
```

Driver chạy trong container `spark-master`, nên Airflow không cần cài Java hay Spark.

**Superset**: vào *Settings → Database Connections → + Database* để thêm nguồn dữ liệu.
Image đã có sẵn driver StarRocks/MySQL và Trino. Sau đó dùng *SQL Lab* hoặc *Datasets → + Dataset* để làm chart.

**ClickHouse**: database `nessie` được tạo sẵn và trỏ tới toàn bộ Iceberg catalog của Nessie (branch `main`).
Bảng có tên dạng `` nessie.`<namespace>.<table>` ``:

```sql
SHOW TABLES FROM nessie;
SELECT * FROM nessie.`demo.orders` LIMIT 10;
```

Ở đây ClickHouse dùng để **đọc** Iceberg (ghi Iceberg vẫn là tính năng experimental). Bảng nên được tạo và ghi bằng engine khác như Spark, Trino hoặc StarRocks.

## Kết nối StarRocks chạy riêng

StarRocks không nằm trong pipeline, nhưng vẫn nối vào được. Ví dụ với container `starrocks-allin1`:

```bash
# 1. Cho StarRocks vào network lakehouse, gọi được bằng tên "starrocks"
docker network connect --alias starrocks lakehouse starrocks-allin1
```

```sql
-- 2. Trong StarRocks (mysql -h127.0.0.1 -P9030 -uroot): tạo catalog Iceberg qua Nessie
CREATE EXTERNAL CATALOG IF NOT EXISTS iceberg_nessie
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "rest",
    "iceberg.catalog.uri" = "http://nessie:19120/iceberg/main",
    "iceberg.catalog.warehouse" = "warehouse",
    "aws.s3.endpoint" = "http://minio:9000",
    "aws.s3.access_key" = "adminuser",
    "aws.s3.secret_key" = "supersecretpassword",
    "aws.s3.region" = "us-east-1",
    "aws.s3.enable_path_style_access" = "true",
    "aws.s3.enable_ssl" = "false"
);
```

3. Trong Superset, tạo connection với URI `starrocks://root@starrocks:9030/iceberg_nessie.<database>`.
   Hoặc đặt biến `STARROCKS_URI` trong [superset/docker-compose.yml](superset/docker-compose.yml) để connection được tạo tự động khi container khởi động.

## Xử lý sự cố

| Triệu chứng | Kiểm tra |
|---|---|
| `port is already allocated` | Có service khác chiếm port: `docker ps --format '{{.Names}} {{.Ports}}'` |
| Ghi/đọc bảng Iceberg lỗi | `./lakehouse.sh logs nessie`. Hay gặp nhất là Nessie không kết nối được MinIO, hoặc bucket `warehouse` chưa được tạo |
| Superset không lên | `./lakehouse.sh logs superset`, xem bước `db upgrade` có kết nối được `superset-db` không |
| Spark job treo ở `Initial job has not accepted any resources` | Worker chưa nhận, hoặc job xin nhiều core/RAM hơn worker có: xem http://localhost:8090, chỉnh `SPARK_WORKER_CORES/MEMORY` |
| Airflow task lỗi `permission denied ... docker.sock` | `DOCKER_GID` trong `.env` phải bằng `stat -c %g /var/run/docker.sock` |
| Container không gọi được nhau | `docker network inspect lakehouse`, xem container đã nằm trong network chưa |
