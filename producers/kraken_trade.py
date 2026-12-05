# Producer Kraken trade -> topic raw.kraken.trade
# Endpoint: wss://ws.kraken.com/v2
# Subscribe: {method: subscribe, params: {channel: trade, symbol: [BTC/USD, ...]}}.
# Bỏ qua message heartbeat/status; 1 message có thể chứa nhiều trade -> tách từng trade 1 message Kafka.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send
