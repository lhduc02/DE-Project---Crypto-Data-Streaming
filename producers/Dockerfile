# Image chạy producers (python:3.12-slim + requirements.txt).
# Chạy trong network 'lakehouse' -> dùng KAFKA_BOOTSTRAP=kafka:9092.

FROM python:3.11-slim

# Tắt buffer để log Python hiện ngay lập tức khi xem bằng docker compose logs
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Cài thư viện trước để tận dụng Docker cache (không phải cài lại mỗi khi sửa code)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy toàn bộ code (binance_trade.py, coinbase_trade.py, kraken_trade.py, common/)
COPY . .
