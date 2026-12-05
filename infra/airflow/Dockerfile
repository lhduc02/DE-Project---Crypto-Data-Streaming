# Airflow 3.4.0 + docker CLI: DAG gọi Spark bằng `docker exec spark-master spark-submit ...`
# (driver chạy trong container Spark -> không cần cài Java/Spark vào Airflow, không lệch version Python).
FROM docker:29-cli AS dockercli

FROM apache/airflow:3.4.0
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
# Thư viện thêm cho DAG (nếu cần) — ví dụ: RUN pip install --no-cache-dir requests
