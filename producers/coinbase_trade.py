# Producer Coinbase trade -> topic raw.coinbase.trade
# Endpoint: wss://ws-feed.exchange.coinbase.com
# Gửi message subscribe: channels = [matches, heartbeat], product_ids = [BTC-USD, ...].
# Message type 'match'/'last_match' là trade; 'sequence' dùng để phát hiện gap.
# Luồng: ws_client -> envelope -> gap_detector -> kafka_client.send
