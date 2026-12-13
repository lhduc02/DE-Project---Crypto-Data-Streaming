# Producer CoinGecko (REST polling) -> topic raw.coingecko.markets
# GET /api/v3/coins/markets?vs_currency=usd&ids=... mỗi 10–15 phút (giới hạn quota gói free).
# Chỉ dùng làm DIMENSION (tên, market cap, supply, rank) — KHÔNG dùng giá từ đây.
# Xử lý HTTP 429 (rate limit) bằng backoff.

import json
import os
import time
from datetime import datetime
import requests
from confluent_kafka import Producer

HOST = "api." + "coingecko" + ".com"
PATH = "/api/v3/coins/markets"
API_URL = f"https://{HOST}{PATH}" # Set thế này để tránh lỗi hiển thị

# Danh sách coin_id chuẩn trên CoinGecko khớp 1-1 với 10 đồng coin
COIN_IDS = [
    "bitcoin",
    "ethereum",
    "solana",
    "ripple",       # XRP
    "dogecoin",
    "cardano",
    "avalanche-2",  # AVAX
    "chainlink",
    "sui",
    "litecoin"
]

# Gọi mỗi 15 phút (900 giây) để an toàn với giới hạn API miễn phí
POLL_INTERVAL_SECONDS = 900
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")

producer = Producer({
    'bootstrap.servers': KAFKA_BOOTSTRAP,
    'client.id': 'coingecko-producer-1',
    'acks': 'all',
    'enable.idempotence': True,
    'compression.type': 'lz4'
})


def delivery_report(err, msg):
    if err is not None:
        print(f"[LỖI KAFKA] Gửi thất bại: {err}")


def iso_to_ms(iso_str: str) -> int:
    if not iso_str:
        return int(time.time() * 1000)
    return int(datetime.fromisoformat(iso_str.replace("Z", "+00:00")).timestamp() * 1000)


def fetch_and_produce(max_retries: int = 3):
    params = {
        "vs_currency": "usd",
        "ids": ",".join(COIN_IDS),
        "order": "market_cap_desc",
        "per_page": 20,
        "page": 1,
        "sparkline": "false"
    }
    headers = {
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (compatible; DE-Crypto-Streaming-Project/1.0)"
    }

    backoff = 60  # Bắt đầu đợi 60s nếu dính HTTP 429

    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(API_URL, params=params, headers=headers, timeout=15)

            if response.status_code == 429:
                retry_after = int(response.headers.get("Retry-After", backoff))
                print(f"[CẢNH BÁO 429] Bị Rate Limit (lần {attempt}/{max_retries}). Backoff {retry_after}s...")
                time.sleep(retry_after)
                backoff *= 2
                continue

            response.raise_for_status()
            coins_data = response.json()
            ingest_ts = int(time.time() * 1000)

            for coin in coins_data:
                coin_id = coin.get("id", "unknown")
                event_ts = iso_to_ms(coin.get("last_updated"))

                envelope = {
                    "exchange": "coingecko",
                    "symbol": coin_id,
                    "event_ts": event_ts,
                    "ingest_ts": ingest_ts,
                    "payload": coin
                }

                producer.produce(
                    topic="raw.coingecko.markets",
                    key=coin_id.encode("utf-8"),
                    value=json.dumps(envelope).encode("utf-8"),
                    partition=0,
                    on_delivery=delivery_report
                )

            producer.flush()
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Đã đẩy thông tin {len(coins_data)} coin vào 'raw.coingecko.markets'.")
            return  # Thành công, thoát vòng lặp retry

        except (requests.exceptions.RequestException, ValueError) as e:
            print(f"[LỖI API COINGECKO] (lần {attempt}/{max_retries}): {e}")
            if attempt < max_retries:
                time.sleep(backoff)
                backoff *= 2


if __name__ == "__main__":
    print("Bắt đầu chạy CoinGecko Market Producer (Chu kỳ 15 phút/lần)...")
    try:
        while True:
            fetch_and_produce()
            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("Đang dừng CoinGecko Producer...")
        producer.flush()
