# DAG mỗi 5 phút: chạy batch/gold/* theo thứ tự ohlcv_1m -> (vwap_1h, volatility_1d, cross_exchange_spread_1m)
# bọc trong WAP: tạo branch -> ghi -> quality checks -> merge main.
# Operator: BashOperator chạy "docker exec spark-master spark-submit --master $SPARK_MASTER /opt/pipeline/batch/..." (xem infra/README.md).
