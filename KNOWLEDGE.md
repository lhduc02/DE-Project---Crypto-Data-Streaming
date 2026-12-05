# KNOWLEDGE — Những vấn đề hay ho & bug đã gặp

Ghi lại các vấn đề gặp phải khi dựng dự án, nguyên nhân và cách xử lý, để học lại sau này.

---

## Docker & Docker Compose

### 1. Container ở các compose khác nhau không gọi được nhau
- **Nguyên nhân:** Mỗi lần `docker compose up`, Compose tự tạo một network riêng tên `<project>_default`. MinIO nằm ở `minio_default`, Nessie ở `nessie_default`, … Container chỉ thấy được container **cùng network**, nên Nessie không gọi được `minio:9000`.
- **Cách xử lý:** Tạo một network dùng chung `lakehouse` (`docker network create lakehouse`), rồi khai báo trong mọi file compose:
  ```yaml
  networks:
    default:
      name: lakehouse
      external: true   # network có sẵn rồi, đừng tạo network riêng
  ```
  Với `docker run` thì dùng `--network lakehouse`. Trong cùng network, Docker có DNS nội bộ nên các container gọi nhau bằng tên (`minio`, `nessie`, `kafka`…), không phải ghi IP.

### 2. `port is already allocated`: trùng port trên máy host
- **Nguyên nhân:** Hai container cùng publish một port ra host (`-p 8030:8030`). Ở đây container cũ `starrocks-allin1` đang chiếm 8030/8040/9030, nên container `starrocks` mới chỉ được tạo (trạng thái *Created*) mà không chạy được. Hệ quả là lệnh `docker exec starrocks ...` báo `container ... is not running`.
- **Cách xử lý:** Tìm xem ai đang giữ port:
  ```bash
  docker ps --format '{{.Names}}\t{{.Ports}}' | grep 8030
  ss -ltnp | grep 8030
  ```
  Sau đó dừng container cũ (`docker stop`), hoặc đổi port phía host.
  Bài học: lỗi thứ hai (`not running`) chỉ là **hệ quả** của lỗi thứ nhất. Luôn tìm lỗi **đầu tiên**.

### 3. Port trong container và port trên host là hai thứ khác nhau
- **Nguyên nhân:** ClickHouse native và MinIO S3 đều dùng port `9000` **bên trong container**. Hai giá trị này không xung đột, vì mỗi container có IP riêng. Xung đột chỉ xảy ra khi cả hai cùng publish ra **cùng một port trên host**.
- **Cách xử lý:** Đổi port phía host: `-p 9002:9000` cho ClickHouse.
  - Từ máy host thì dùng `localhost:9002`.
  - Từ container khác trong network thì vẫn dùng `clickhouse:9000`.
  - Cú pháp `-p HOST:CONTAINER`: bên trái là host, bên phải là container.

### 4. Mount `./` đè lên `/app` làm hỏng image
- **Nguyên nhân:** Service `superset-init` cũ có `volumes: - ./:/app`. Bind mount **thay toàn bộ** thư mục `/app` trong container bằng thư mục trên host, nên venv của Superset (`/app/.venv`) và code biến mất.
- **Cách xử lý:** Không bao giờ mount đè lên thư mục chứa ứng dụng. Mount script vào một chỗ riêng (`./scripts:/scripts`), hoặc chỉ mount **từng file** cần thiết (`./superset_config.py:/app/pythonpath/superset_config.py`).

### 5. Di chuyển thư mục làm hỏng bind mount của container đang chạy
- **Nguyên nhân:** Khi tạo container, Docker lưu **đường dẫn tuyệt đối** của bind mount (`/home/.../Setup-all/superset/superset_config.py`). Đổi tên hoặc chuyển thư mục thì container vẫn chạy tiếp, nhưng **lần khởi động lại** sẽ không tìm thấy file.
- **Cách xử lý:** Sau khi chuyển thư mục thì tạo lại container: `docker compose up -d` (Compose thấy config đổi nên tự tạo lại), hoặc `docker rm -f` + `docker run` lại.
  Tin tốt: **volume có tên** (named volume) không bị ảnh hưởng. Tên compose project lấy theo tên thư mục chứa file compose (`minio`, `nessie`…), mà tên này không đổi, nên volume `minio_minio_data` vẫn được dùng lại.

### 6. `docker start` không áp dụng thay đổi image/config
- **Nguyên nhân:** `docker start` chỉ bật lại container **đã tạo sẵn**, với đúng image, env và mount lúc tạo. Script ban đầu "có container thì `start`", nên khi đổi image ClickHouse từ 24.8 lên 26.8 hoặc chuyển thư mục, container vẫn chạy bản cũ, đường dẫn cũ.
- **Cách xử lý:** Kiểm tra trước khi start, sai thì tạo lại:
  ```bash
  docker inspect -f '{{.Config.Image}}' clickhouse                       # image đang dùng
  docker inspect -f '{{range .Mounts}}{{.Source}} {{end}}' clickhouse    # mount đang dùng
  ```
  (Compose tự làm việc này: `docker compose up -d` so sánh config và tự tạo lại container khi có thay đổi.)

### 7. Volume có tên và quyền ghi (user không phải root)
- **Nguyên nhân:** Nhiều image chạy bằng user thường (Kafka: `appuser` uid 1000, Nessie: uid 185). Khi mount một volume mới vào **đường dẫn chưa có trong image**, thư mục đó thuộc `root`, nên app báo `Permission denied`.
- **Cách xử lý:** Mount volume vào **đường dẫn đã có sẵn trong image** và đúng chủ sở hữu. Docker sẽ copy cả nội dung lẫn quyền vào volume mới. Kiểm tra trước:
  ```bash
  docker run --rm --entrypoint sh apache/kafka:4.3.2 -c 'id; ls -ld /var/lib/kafka/data'
  ```

---

## Superset

### 8. `COPY superset-init.sh` lỗi khi build
- **Nguyên nhân:** Dockerfile có `COPY superset-init.sh /app/docker-init.sh`, nhưng file này không có trong build context (thư mục chứa Dockerfile).
- **Cách xử lý:** Tạo file `superset-init.sh` cạnh Dockerfile. Bài học: mọi file trong lệnh `COPY` phải nằm **trong build context**.

### 9. Image Superset "lean" không có driver Postgres
- **Nguyên nhân:** Từ Superset 4.1, image `apache/superset` là bản gọn và **không cài sẵn `psycopg2`**. Dùng Postgres làm metadata DB sẽ lỗi `No module named 'psycopg2'`.
- **Cách xử lý:** Cài thêm vào **đúng venv** của Superset:
  ```dockerfile
  RUN uv pip install --python /app/.venv/bin/python psycopg2-binary
  ```

### 10. Có Postgres nhưng Superset vẫn dùng SQLite
- **Nguyên nhân:** Trong `superset_config.py` không có `SQLALCHEMY_DATABASE_URI`, nên Superset dùng mặc định là SQLite trong `superset_home`. Container Postgres chạy nhưng không được dùng tới.
- **Cách xử lý:**
  ```python
  SQLALCHEMY_DATABASE_URI = os.environ["DATABASE_URL"]   # postgresql+psycopg2://user:pass@superset-db:5432/superset
  SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
  ```

---

## Lakehouse: Nessie, Iceberg, ClickHouse

### 11. ClickHouse 24.8 không đọc được Iceberg qua Nessie
- **Nguyên nhân:** Database engine `DataLakeCatalog` (kết nối thẳng tới Iceberg REST catalog như Nessie) chỉ có từ ClickHouse **25.x**. Bản 24.8 chỉ đọc được Iceberg qua hàm `iceberg('s3://đường/dẫn/bảng')`, tức là phải biết đường dẫn vật lý của từng bảng.
- **Cách xử lý:** Nâng lên bản LTS **26.8**, bật setting và tạo database:
  ```xml
  <!-- users.d/iceberg.xml -->
  <allow_database_iceberg>1</allow_database_iceberg>
  ```
  ```sql
  CREATE DATABASE nessie
  ENGINE = DataLakeCatalog('http://nessie:19120/iceberg', '<s3_key>', '<s3_secret>')
  SETTINGS catalog_type = 'rest', warehouse = 'warehouse', storage_endpoint = 'http://minio:9000/warehouse';
  ```
  Bảng hiện ra dạng ``nessie.`namespace.table` ``.
  Mẹo kiểm tra setting có tồn tại ở một phiên bản hay không mà không cần chạy server:
  `docker run --rm --entrypoint clickhouse <image> local -q "SELECT name FROM system.settings WHERE name ILIKE '%iceberg%'"`

### 12. `CREATE DATABASE ... DataLakeCatalog` lỗi `DNS_ERROR: Not found address of host: nessie`
- **Nguyên nhân:** ClickHouse **kết nối tới catalog ngay lúc tạo database**. Nếu Nessie chưa chạy, hoặc ClickHouse không cùng network với Nessie, lệnh sẽ lỗi.
- **Cách xử lý:** Đảm bảo thứ tự khởi động: MinIO → Nessie → ClickHouse. `lakehouse.sh up` đã chạy đúng thứ tự này. Nếu vẫn lỗi thì kiểm tra `docker network inspect lakehouse`.

### 13. Nessie: client đọc S3 bằng key tĩnh
- **Nguyên nhân:** Nessie có thể "vend" (cấp) credentials tạm thời cho client qua STS. MinIO local không dùng cơ chế này, nên client như ClickHouse hay StarRocks cần dùng thẳng access key và secret.
- **Cách xử lý:** Trong Nessie đặt `nessie.catalog.service.s3.default-options.auth-type: STATIC`, rồi truyền key MinIO trực tiếp cho client.

### 14. Iceberg không phải lớp real-time *(thiết kế)*
- **Nguyên nhân:** Dữ liệu Iceberg chỉ hiện ra sau mỗi lần **commit**, mà streaming thường commit mỗi 1–5 phút. Mỗi commit sinh thêm file nhỏ và một commit Nessie. Nếu dashboard "giá live" đọc từ Iceberg thì sẽ vừa chậm vừa tạo rất nhiều file nhỏ.
- **Cách xử lý:** Tách hai luồng:
  - **Luồng nóng (hot path):** Kafka → ClickHouse (Kafka engine + Materialized View), cho dashboard live.
  - **Luồng lịch sử (cold path):** Kafka → Spark → Iceberg, cho lịch sử, phát lại (replay) và ML.

  Thêm job **compaction** định kỳ để gộp file nhỏ.

---

## Kafka

### 15. Không mở được `http://localhost:9094` trên trình duyệt
- **Nguyên nhân:** Kafka **không dùng HTTP**. Port 9094 nói giao thức nhị phân của Kafka, chỉ client Kafka (producer/consumer) mới kết nối được.
- **Cách xử lý:** Muốn xem bằng giao diện thì dùng **Kafka UI** tại http://localhost:8080. Code Python trên máy host thì dùng `bootstrap_servers="localhost:9094"`.

### 16. Vì sao Kafka cần hai cổng kết nối (listener) `kafka:9092` và `localhost:9094`
- **Nguyên nhân:** Client kết nối tới Kafka theo hai bước:
  1. gọi tới bootstrap server;
  2. Kafka trả về **advertised listener**, tức địa chỉ mà client phải dùng cho các lần kết nối sau.

  Nếu chỉ quảng bá `kafka:9092` thì code chạy trên máy host không phân giải được tên `kafka`. Nếu chỉ quảng bá `localhost:9094` thì container khác sẽ gọi vào `localhost` của **chính nó**.
- **Cách xử lý:** Khai báo hai listener:
  ```yaml
  KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:9094
  ```
  Container dùng `kafka:9092`, máy host dùng `localhost:9094`.

### 17. KRaft cần `CLUSTER_ID` cố định
- **Nguyên nhân:** Kafka chế độ KRaft (không dùng ZooKeeper) format thư mục data kèm theo một cluster ID. Nếu mỗi lần chạy sinh ID mới thì ID không khớp với data cũ trong volume, và broker không khởi động được.
- **Cách xử lý:** Đặt `CLUSTER_ID` cố định trong `.env`. Có thể tạo ID mới bằng `docker run --rm apache/kafka:4.3.2 /opt/kafka/bin/kafka-storage.sh random-uuid`.

---

## Dữ liệu crypto *(thiết kế)*

### 18. So sánh giá giữa các sàn: USDT ≠ USD
- **Nguyên nhân:** Binance chủ yếu dùng cặp **BTCUSDT**, còn Coinbase/Kraken dùng **BTC-USD**/**BTC/USD**. USDT là stablecoin và không phải lúc nào cũng đúng bằng 1 USD. Trừ thẳng hai giá với nhau sẽ ra "spread" lẫn cả độ lệch giữa USDT và USD.
- **Cách xử lý:** Chuẩn hoá symbol thành `(base, quote)`, rồi chỉ so sánh cặp có **cùng đồng định giá**, hoặc quy đổi qua tỷ giá USDT/USD.

### 19. Giá và khối lượng không lưu bằng float
- **Nguyên nhân:** Sàn gửi giá dạng chuỗi (`"97321.45000000"`). Float bị sai số làm tròn (`0.1 + 0.2 != 0.3`), nên cộng dồn khối lượng hay tính VWAP sẽ bị lệch.
- **Cách xử lý:** Dùng kiểu `DECIMAL(p, s)` ở silver/gold. Thời gian lưu theo **UTC**, chỉ đổi sang giờ VN khi hiển thị.

---

## Spark & Airflow

### 20. `DROP TABLE ... PURGE` bị chặn: `Cannot purge table: GC is disabled`
- **Nguyên nhân:** Nessie tự đặt `gc.enabled=false` cho bảng Iceberg. Một file dữ liệu có thể đang được **branch khác** tham chiếu: xoá file khi drop bảng trên `main` có thể làm hỏng bảng đó trên branch `etl_x`. Iceberg thuần không biết có branch, còn Nessie thì có.
- **Cách xử lý:** Dùng `DROP TABLE` không có `PURGE`. Bảng biến mất khỏi catalog, file vẫn còn trên MinIO. Việc dọn file mồ côi do **Nessie GC** đảm nhận, vì nó xét được mọi branch. Cũng vì lý do này mà đừng gọi `expire_snapshots`/`remove_orphan_files` một cách mù quáng với bảng do Nessie quản lý.

### 21. Chọn version Spark theo các connector, không theo bản mới nhất
- **Nguyên nhân:** Spark mới nhất là 4.3.0, nhưng `iceberg-spark-runtime` lúc này chỉ có bản cho Spark **4.0 và 4.1**. Jar Iceberg build cho Spark khác version sẽ lỗi ClassNotFound hoặc NoSuchMethod khi chạy. Kafka connector (`spark-sql-kafka-0-10`) cũng phải **đúng version Spark**, và mọi jar phải cùng bản **Scala** (`_2.13`).
- **Cách xử lý:** Chọn bộ khớp nhau: Spark **4.1.4** + `iceberg-spark-runtime-4.1_2.13:1.12.0` + `spark-sql-kafka-0-10_2.13:4.1.4` + `nessie-spark-extensions-4.1_2.13:0.110.1`. Xem version có trên Maven: `https://repo1.maven.org/maven2/<group>/<artifact>/maven-metadata.xml`.

### 22. Tải sẵn jar lúc build image thay vì `--packages` lúc chạy
- **Nguyên nhân:** `--packages` khiến **mỗi lần submit** Spark đều resolve và tải jar từ Maven qua Ivy: chậm, cần internet, và có thể ra version khác nhau giữa các lần.
- **Cách xử lý:** Trong Dockerfile, chạy một `spark-submit --packages ... noop.py` để Ivy tải jar **cùng dependency**, rồi copy vào `/opt/spark/jars`. Image tự chứa đủ jar, job khởi động nhanh và lần nào cũng như nhau.

### 23. Spark driver ở đâu? Executor phải gọi ngược về được driver
- **Nguyên nhân:** Ở client mode, driver chạy ở nơi gọi `spark-submit`, còn executor (trên worker) phải **kết nối ngược về driver**. Nếu driver nằm ở máy host hay một container khác network, hoặc hostname của container là ID ngẫu nhiên, executor sẽ không gọi được, và job treo mãi.
- **Cách xử lý:** Submit **bên trong** container `spark-master` (`docker exec spark-master spark-submit ...`), đặt `hostname: spark-master`, và để mọi container cùng network `lakehouse`. Airflow cũng submit bằng `docker exec`, nên không cần cài Java/Spark vào image Airflow. Cách này còn tránh được lỗi **lệch version Python giữa driver và executor**: PySpark bắt buộc hai bên cùng minor version (Spark image dùng Python 3.10, Airflow image dùng 3.13).

### 24. Airflow gọi `docker` cần quyền vào docker socket
- **Nguyên nhân:** Mount `/var/run/docker.sock` vào container vẫn chưa đủ. File socket thuộc group `docker` (GID 999 trên máy này), còn user `airflow` (uid 50000) không nằm trong group đó, nên báo `permission denied`.
- **Cách xử lý:** `group_add: ["${DOCKER_GID}"]` với `DOCKER_GID=$(stat -c %g /var/run/docker.sock)`. ⚠️ Ai vào được docker socket thì coi như có **quyền root trên host**, nên cách này chỉ dùng cho môi trường local.

### 25. Trùng port giao diện web: nhiều tool cùng mặc định 8080
- **Nguyên nhân:** Kafka UI, Spark Master UI và Airflow api-server **đều mặc định port 8080**.
- **Cách xử lý:** Giữ 8080 bên trong container và chỉ đổi port phía host: Kafka UI `8080`, Spark Master `8090`, Spark Worker `8091`, Airflow `8085`. Xem lại mục 3.

### 26. Tắt/bật máy: cái gì tự chạy lại, cái gì không
- **Nguyên nhân:** Docker service được bật cùng hệ điều hành (`systemctl is-enabled docker` → `enabled`), và container có `restart: unless-stopped` sẽ được Docker tự bật lại. Tuy nhiên:
  - Khi khởi động lại, Docker **không theo thứ tự `depends_on`**. Ví dụ Nessie có thể lên trước Postgres của nó, crash, rồi được restart lại vài lần cho tới khi Postgres sẵn sàng.
  - Job Spark chạy bằng `docker exec` (`./spark/submit.sh -d ...`) chỉ là **một process bên trong container**. Container được restart nhưng job thì **không tự chạy lại**.
  - Container đã `docker stop` (hoặc `lakehouse.sh down`) **sẽ không** tự lên, vì `unless-stopped` tôn trọng việc bạn đã dừng nó.
- **Cách xử lý:** Sau khi bật máy, chờ 1–2 phút rồi kiểm tra bằng `./lakehouse.sh status`. Nếu thiếu container thì chạy `./lakehouse.sh up` (chạy lại nhiều lần cũng không sao). Job streaming phải submit lại; nhờ checkpoint, job sẽ đọc tiếp từ offset cũ, không mất và không trùng dữ liệu. Sau này nên để Airflow hoặc một service riêng tự khởi động job streaming.
