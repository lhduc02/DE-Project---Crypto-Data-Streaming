# Phát hiện mất dữ liệu theo số thứ tự tăng dần của từng symbol:
# - Binance: trade_id (field 't')  - Coinbase: sequence  - Kraken: trade_id
# Khi thấy nhảy số: log cảnh báo + ghi lại khoảng thiếu (exchange, symbol, from_id, to_id)
# để batch/backfill lấy bù qua REST.
