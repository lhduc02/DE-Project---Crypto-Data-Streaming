# gold.ohlcv_1m -> gold.cross_exchange_spread_1m
# Self-join theo (base, quote, minute) giữa các cặp sàn khác nhau.
# CHỈ so khi cùng quote (USDT với USDT, USD với USD) hoặc sau khi quy đổi USDT/USD.
# spread_bps = (price_a - price_b) / price_b * 10000.
