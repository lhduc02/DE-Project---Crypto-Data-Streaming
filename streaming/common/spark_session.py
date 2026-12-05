# Tạo SparkSession dùng chung cho streaming/ và batch/.
# Catalog "nessie" (Iceberg REST -> http://nessie:19120/iceberg/main), S3FileIO -> MinIO, timezone UTC,
# Iceberg + Nessie SQL extensions ĐÃ được cấu hình sẵn trong infra/spark/conf/spark-defaults.conf
# và jar đã có trong image -> ở đây chỉ cần SparkSession.builder.appName(...).getOrCreate().
# Có thể thêm: hàm get_spark(app_name), set log level, cấu hình riêng cho từng job (shuffle partitions...).
# Dùng chung cho cả streaming/ và batch/.
