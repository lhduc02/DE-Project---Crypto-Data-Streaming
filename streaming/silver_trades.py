# Job streaming: bronze.trades_raw -> silver.trades
# - Đọc Iceberg bronze dạng stream (incremental), gọi parser theo cột exchange
# - Map symbol -> base/quote, cast DECIMAL, timestamp UTC
# - foreachBatch + MERGE INTO trên khoá (exchange, trade_id) để khử trùng lặp
# - Bản ghi parse lỗi -> silver.trades_rejected (kèm lý do)
