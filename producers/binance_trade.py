# Producer Binance trade -> topic raw.binance.trade
# Endpoint: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/...
# (combined stream: nhiều symbol trên 1 kết nối, symbol viết thường).
# Message có dạng {stream, data}; data.T = trade time, data.t = trade_id, data.s = symbol.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send

import asyncio
import json
import time
import websockets
from confluent_kafka import Producer

SYMBOLS = [
    "btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt",
    "adausdt", "dotusdt", "trxusdt", "linkusdt", "ltcusdt"
]
STREAMS = "/".join([f"{s}@trade" for s in SYMBOLS])
WS_URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"
PARTITION_MAP = {
    "BTCUSDT": 0,
    "ETHUSDT": 1,
    "SOLUSDT": 1
}

def get_partition(symbol: str) -> int:
    return PARTITION_MAP.get(symbol.upper(), 2)


# 1. Cấu hình Producer
conf = {
    'bootstrap.servers': 'localhost:9094',
    'client.id': 'binance-producer-1',
    # Đảm bảo không mất dữ liệu & chống trùng lặp
    'acks': 'all',
    'enable.idempotence': True,
    # Gom nhóm tin nhắn (batching) để tối ưu thông lượng
    'linger.ms': 10,
    'batch.size': 32768,
    'compression.type': 'lz4'
}
producer = Producer(conf)

async def stream_binance():
    backoff = 1
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=60) as ws:
                print("Đã kết nối Binance WebSocket...")
                backoff = 1  # Reset thời gian chờ khi kết nối thành công
                
                async for message in ws:
                    msg_json = json.loads(message)
                    raw_data = msg_json.get("data", {})
                    symbol = raw_data.get("s", "UNKNOWN")
                    
                    envelope = {
                        "exchange": "binance",
                        "symbol": symbol,
                        "event_ts": raw_data.get("E"),
                        "ingest_ts": int(time.time() * 1000),
                        "payload": raw_data
                    }
                    
                    producer.produce(
                        topic="raw.binance.trade",
                        key=symbol.encode("utf-8"),
                        value=json.dumps(envelope).encode("utf-8"),
                        partition=get_partition(symbol)
                    )
                    producer.poll(0)
                    
        except Exception as e:
            print(f"Mất kết nối WS ({e}). Thử lại sau {backoff}s...")
            producer.flush()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60) # Exponential backoff tối đa 60s

if __name__ == "__main__":
    try:
        asyncio.run(stream_binance())
    except KeyboardInterrupt:
        print("Đang dừng Producer và xả dữ liệu tồn...")
        producer.flush()
