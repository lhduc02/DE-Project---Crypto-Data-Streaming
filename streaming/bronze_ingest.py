# Job streaming: Kafka (subscribePattern 'raw\..*') -> Iceberg nessie.bronze.trades_raw / bronze.coingecko_raw
# - Giữ NGUYÊN payload (string) + topic, partition, offset, ingest_ts
# - startingOffsets=earliest lần đầu; sau đó dựa vào checkpoint
# - trigger(processingTime='1 minute'), checkpointLocation trên volume bền / s3a://
# - Checkpoint = exactly-once. Mất checkpoint = đọc lại từ đầu/mất dữ liệu.
