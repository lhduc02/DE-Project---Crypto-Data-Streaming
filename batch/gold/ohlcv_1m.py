# silver.trades -> gold.ohlcv_1m
# Gom theo (exchange, base, quote, date_trunc('minute', event_ts)):
# open = giá trade sớm nhất, close = muộn nhất (min_by/max_by theo event_ts), high/low, sum(qty), count.
# Tham số: --start/--end (cửa sổ cần tính lại). Ghi bằng MERGE INTO hoặc overwrite partitions.
