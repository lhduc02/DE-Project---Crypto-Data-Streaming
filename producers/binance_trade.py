# Producer Binance trade -> topic raw.binance.trade
# Endpoint: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/...
# (combined stream: nhiều symbol trên 1 kết nối, symbol viết thường).
# Message có dạng {stream, data}; data.T = trade time, data.t = trade_id, data.s = symbol.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send
