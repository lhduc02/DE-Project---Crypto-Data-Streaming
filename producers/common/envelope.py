# Bọc payload gốc của sàn vào envelope chung, KHÔNG biến đổi payload:
#   {exchange, symbol, event_ts, ingest_ts, payload}
# - event_ts: thời điểm sự kiện theo sàn (epoch ms, UTC)
# - ingest_ts: thời điểm producer nhận được (epoch ms, UTC)
# Envelope giúp bronze có metadata thống nhất dù payload mỗi sàn khác nhau.
