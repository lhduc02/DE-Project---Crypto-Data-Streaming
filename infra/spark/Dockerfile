# Spark 4.1.4 + Iceberg 1.12 + Kafka connector + Nessie SQL extensions.
# Build context = thư mục gốc repo (để cài requirements của streaming/ và batch/).
FROM apache/spark:4.1.4-scala2.13-java21-python3-ubuntu

ARG SPARK_VERSION=4.1.4
ARG ICEBERG_VERSION=1.12.0
ARG NESSIE_VERSION=0.110.1

USER root

# Tải sẵn jar (kèm dependency) lúc build -> chạy job không phải tải lại, không cần --packages
RUN echo "" > /tmp/noop.py \
 && /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION},org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:${ICEBERG_VERSION},org.apache.iceberg:iceberg-aws-bundle:${ICEBERG_VERSION},org.projectnessie.nessie-integrations:nessie-spark-extensions-4.1_2.13:${NESSIE_VERSION}" \
      /tmp/noop.py \
 && cp -n /tmp/ivy/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/ivy /tmp/noop.py

# Thư viện Python cho code pipeline (KHÔNG cài pyspark — image đã có sẵn)
COPY streaming/requirements.txt /tmp/req/streaming.txt
COPY batch/requirements.txt /tmp/req/batch.txt
RUN pip install --no-cache-dir -r /tmp/req/streaming.txt -r /tmp/req/batch.txt && rm -rf /tmp/req

COPY infra/spark/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
RUN mkdir -p /opt/spark-checkpoints /opt/spark-logs /opt/spark/work-dir \
 && chown -R spark:spark /opt/spark-checkpoints /opt/spark-logs /opt/spark/work-dir /opt/spark/conf

ENV PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}" \
    PYTHONPATH="/opt/pipeline" \
    PYSPARK_PYTHON=python3

USER spark
WORKDIR /opt/pipeline
