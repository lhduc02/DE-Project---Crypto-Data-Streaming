# Định nghĩa schema (StructType):
# - ENVELOPE_SCHEMA: {exchange, symbol, event_ts, ingest_ts, payload(string)}
# - Schema payload của từng sàn (Binance/Coinbase/Kraken/CoinGecko) để from_json ở silver
# - SILVER_TRADES_SCHEMA: schema chung sau chuẩn hoá
