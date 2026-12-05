# Producer CoinGecko (REST polling) -> topic raw.coingecko.markets
# GET /api/v3/coins/markets?vs_currency=usd&ids=... mỗi 10–15 phút (giới hạn quota gói free).
# Chỉ dùng làm DIMENSION (tên, market cap, supply, rank) — KHÔNG dùng giá từ đây.
# Xử lý HTTP 429 (rate limit) bằng backoff.
