# Producer Coinbase trade -> topic raw.coinbase.trade
# Endpoint: wss://ws-feed.exchange.coinbase.com
# Gửi message subscribe: channels = [matches, heartbeat], product_ids = [BTC-USD, ...].
# Message type 'match'/'last_match' là trade; 'sequence' dùng để phát hiện gap.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send

import asyncio
import json
import time
from datetime import datetime
import websockets
from confluent_kafka import Producer

WS_URL = "wss://ws-feed.exchange.coinbase.com"
SYMBOLS = [
    "BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD",
    "ADA-USD", "AVAX-USD", "LINK-USD", "SUI-USD", "LTC-USD"
]
PARTITION_MAP = {
    "BTC-USD": 0,
    "ETH-USD": 1,
    "SOL-USD": 1,
}

def get_partition(symbol: str) -> int:
    return PARTITION_MAP.get(symbol, 2)

def iso_to_ms(iso_str: str) -> int:
    return int(datetime.fromisoformat(iso_str.replace("Z", "+00:00")).timestamp() * 1000)

producer = Producer({
    'bootstrap.servers': 'localhost:9094',
    'client.id': 'coinbase-producer-1',
    'acks': 'all',
    'enable.idempotence': True,
    'linger.ms': 10,
    'compression.type': 'lz4'
})

def delivery_report(err, msg):
    if err is not None:
        print(f"[LỖI] Gửi thất bại: {err}")

async def stream_coinbase():
    backoff = 1
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=60) as ws:
                print("Đã kết nối Coinbase WebSocket...")
                backoff = 1
                
                # Gửi lệnh đăng ký kênh matches (khớp lệnh thực tế) và heartbeat (giữ kết nối)
                sub_msg = {
                    "type": "subscribe",
                    "product_ids": SYMBOLS,
                    "channels": ["matches", "heartbeat"]
                }
                await ws.send(json.dumps(sub_msg))
                
                async for message in ws:
                    msg_json = json.loads(message)
                    msg_type = msg_json.get("type")
                    
                    # Chỉ lấy các tin nhắn khớp lệnh thật ("match" hoặc "last_match")
                    if msg_type in ("match", "last_match"):
                        symbol = msg_json.get("product_id", "UNKNOWN")
                        event_ts = iso_to_ms(msg_json["time"]) if "time" in msg_json else int(time.time() * 1000)
                        
                        envelope = {
                            "exchange": "coinbase",
                            "symbol": symbol,
                            "event_ts": event_ts,
                            "ingest_ts": int(time.time() * 1000),
                            "payload": msg_json
                        }
                        
                        try:
                            producer.produce(
                                topic="raw.coinbase.trade",
                                key=symbol.encode("utf-8"),
                                value=json.dumps(envelope).encode("utf-8"),
                                partition=get_partition(symbol),
                                on_delivery=delivery_report
                            )
                            producer.poll(0)
                        except BufferError:
                            producer.flush()
                            producer.produce(
                                topic="raw.coinbase.trade",
                                key=symbol.encode("utf-8"),
                                value=json.dumps(envelope).encode("utf-8"),
                                partition=get_partition(symbol),
                                on_delivery=delivery_report
                            )
                    elif msg_type == "error":
                        print(f"[LỖI COINBASE WS] {msg_json.get('message')} - {msg_json.get('reason')}")
                        
        except Exception as e:
            print(f"Mất kết nối Coinbase WS ({e}). Thử lại sau {backoff}s...")
            producer.flush()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

if __name__ == "__main__":
    try:
        asyncio.run(stream_coinbase())
    except KeyboardInterrupt:
        print("Đang dừng Coinbase Producer và xả dữ liệu tồn...")
        producer.flush()
