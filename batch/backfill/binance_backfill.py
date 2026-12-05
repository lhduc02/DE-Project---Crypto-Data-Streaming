# Đọc danh sách gap (từ producer gap_detector) -> gọi Binance REST /api/v3/historicalTrades hoặc /api/v3/aggTrades
# theo khoảng trade_id / thời gian -> ghi vào bronze với cờ source='backfill'.
# Silver MERGE theo (exchange, trade_id) nên không lo trùng.
