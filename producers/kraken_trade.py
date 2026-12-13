# Producer Kraken trade -> topic raw.kraken.trade
# Endpoint: wss://ws.kraken.com/v2
# Subscribe: {method: subscribe, params: {channel: trade, symbol: [BTC/USD, ...]}}.
# Bỏ qua message heartbeat/status; 1 message có thể chứa nhiều trade -> tách từng trade 1 message Kafka.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send

import asyncio
import json
import time
from datetime import datetime
import websockets
from confluent_kafka import Producer

WS_URL = "wss://ws.kraken.com/v2"

# Danh sách 10 cặp coin đồng bộ với Binance và Coinbase
SYMBOLS = [
    "BTC/USD", "ETH/USD", "SOL/USD", "XRP/USD", "DOGE/USD",
    "ADA/USD", "AVAX/USD", "LINK/USD", "SUI/USD", "LTC/USD"
]

# Chia tải 3 partition cố định: BTC -> 0 | ETH, SOL -> 1 | Còn lại -> 2
PARTITION_MAP = {
    "BTC/USD": 0,
    "ETH/USD": 1,
    "SOL/USD": 1,
}

def get_partition(symbol: str) -> int:
    return PARTITION_MAP.get(symbol, 2)

def iso_to_ms(iso_str: str) -> int:
    return int(datetime.fromisoformat(iso_str.replace("Z", "+00:00")).timestamp() * 1000)

producer = Producer({
    'bootstrap.servers': 'localhost:9094',
    'client.id': 'kraken-producer-1',
    'acks': 'all',
    'enable.idempotence': True,
    'linger.ms': 10,
    'compression.type': 'lz4'
})

def delivery_report(err, msg):
    if err is not None:
        print(f"[LỖI] Gửi thất bại: {err}")

async def stream_kraken():
    backoff = 1
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=60) as ws:
                print("Đã kết nối Kraken WebSocket v2...")
                backoff = 1
                
                # Đăng ký kênh trade cho 10 cặp coin (tắt snapshot để tránh xả dữ liệu cũ)
                sub_msg = {
                    "method": "subscribe",
                    "params": {
                        "channel": "trade",
                        "symbol": SYMBOLS,
                        "snapshot": False
                    }
                }
                await ws.send(json.dumps(sub_msg))
                
                async for message in ws:
                    msg_json = json.loads(message)
                    
                    # Lọc đúng gói tin cập nhật giao dịch thật
                    if msg_json.get("channel") == "trade" and msg_json.get("type") == "update":
                        trades = msg_json.get("data", [])
                        ingest_ts = int(time.time() * 1000)
                        
                        # Kraken gộp nhiều giao dịch vào mảng "data" nên cần duyệt qua từng phần tử
                        for trade in trades:
                            symbol = trade.get("symbol", "UNKNOWN")
                            event_ts = iso_to_ms(trade["timestamp"]) if "timestamp" in trade else ingest_ts
                            
                            envelope = {
                                "exchange": "kraken",
                                "symbol": symbol,
                                "event_ts": event_ts,
                                "ingest_ts": ingest_ts,
                                "payload": trade
                            }
                            
                            try:
                                producer.produce(
                                    topic="raw.kraken.trade",
                                    key=symbol.encode("utf-8"),
                                    value=json.dumps(envelope).encode("utf-8"),
                                    partition=get_partition(symbol),
                                    on_delivery=delivery_report
                                )
                            except BufferError:
                                producer.flush()
                                producer.produce(
                                    topic="raw.kraken.trade",
                                    key=symbol.encode("utf-8"),
                                    value=json.dumps(envelope).encode("utf-8"),
                                    partition=get_partition(symbol),
                                    on_delivery=delivery_report
                                )
                        producer.poll(0)
                        
                    elif msg_json.get("success") is False:
                        print(f"[LỖI KRAKEN WS] {msg_json.get('error')}")
                        
        except Exception as e:
            print(f"Mất kết nối Kraken WS ({e}). Thử lại sau {backoff}s...")
            producer.flush()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

if __name__ == "__main__":
    try:
        asyncio.run(stream_kraken())
    except KeyboardInterrupt:
        print("Đang dừng Kraken Producer và xả dữ liệu tồn...")
        producer.flush()
