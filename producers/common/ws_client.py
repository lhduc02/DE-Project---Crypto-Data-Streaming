# Vòng đời kết nối WebSocket dùng chung: connect -> subscribe -> đọc message -> reconnect.
# - Exponential backoff + jitter khi mất kết nối
# - Ping/pong, heartbeat timeout (không nhận message quá N giây -> reconnect)
# - Binance tự ngắt mọi kết nối sau 24h -> phải reconnect chủ động
# - Graceful shutdown (SIGINT/SIGTERM)
