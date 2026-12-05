# Crypto Data Streaming — Lakehouse real-time

Thu thập dữ liệu giao dịch crypto real-time từ nhiều sàn (Binance, Coinbase, Kraken) qua WebSocket, đưa vào Kafka, rồi xử lý theo hai luồng:

- **Luồng nóng (hot path):** dashboard giá live, độ trễ vài giây.
- **Luồng lịch sử (cold path):** lưu dài hạn trên lakehouse Iceberg để phân tích, phát lại (replay) và ML.

Bài toán chính:
- Giá, khối lượng và nến OHLCV theo thời gian thực cho từng sàn
- **So sánh giá giữa các sàn** (spread, cơ hội arbitrage)
- Phân tích lịch sử: VWAP, biến động, khối lượng theo khung giờ

---

## Kiến trúc

Sơ đồ chi tiết (draw.io, 5 trang: Architecture · Data flow · WAP · Deployment · Airflow DAGs): [docs/architecture.drawio](docs/architecture.drawio)

```
 Binance WS ─┐
 Coinbase WS ├─► Producers (Python) ─► Kafka ──┬─► [HOT]  ClickHouse (Kafka engine + MV) ─────────────┐
 Kraken WS ──┘                         raw.*   │                                                     │
 CoinGecko REST (10–15') ──────────────────────┤                                                     ├─► Superset
                                               └─► [COLD] Spark Structured Streaming                 │
                                                          │                                          │
                                                          ▼                                          │
                                         Iceberg (bronze → silver → gold) ◄── ClickHouse đọc Iceberg ─┘
                                         catalog: Nessie · storage: MinIO (s3://warehouse)
                                                          ▲
                                         Airflow: gold batch · compaction · backfill · WAP (Nessie branch)
```

---

## Công nghệ sử dụng

| Lớp | Công nghệ | Vai trò | Trạng thái |
|---|---|---|---|
| Nguồn dữ liệu | Binance WS, Coinbase WS, Kraken WS v2 | Trade real-time (giai đoạn sau thêm kline, orderbook) | — |
| | CoinGecko REST | Thông tin coin, market cap (dữ liệu dimension) | — |
| Thu thập | Python (`websockets`/`aiohttp`, `confluent-kafka`) | Producer: đọc WS, bọc envelope, đẩy vào Kafka | tự code |
| Message broker | **Apache Kafka 4.3** (KRaft) + Kafka UI | Buffer, tách producer khỏi consumer, cho phép replay | ✅ `infra/kafka` |
| Xử lý stream | **Apache Spark Structured Streaming** | Kafka → Iceberg bronze/silver, exactly-once qua checkpoint | ✅ `infra/spark` (Spark 4.1.4) |
| Table format | **Apache Iceberg** | Bảng ACID trên object storage, time travel, schema evolution | — |
| Catalog | **Project Nessie 0.110** (+ Postgres) | Iceberg REST catalog, branch/commit kiểu git | ✅ `infra/nessie` |
| Object storage | **MinIO** | S3-compatible, chứa file Parquet + metadata Iceberg | ✅ `infra/minio` |
| Query / OLAP | **ClickHouse 26.8 LTS** | Hot path (đọc Kafka) + đọc Iceberg qua Nessie (`DataLakeCatalog`) | ✅ `infra/clickhouse` |
| BI | **Apache Superset 6.1** | Dashboard live và lịch sử | ✅ `infra/superset` |
| Orchestration | **Apache Airflow** | Job batch: gold, compaction, backfill | ✅ `infra/airflow` (Airflow 3.4.0) |
| Hạ tầng | Docker Compose, network `lakehouse` | Chạy toàn bộ stack local | ✅ `infra/lakehouse.sh` |

Hướng dẫn chạy hạ tầng: xem [infra/README.md](infra/README.md).

---

## Các bước xử lý

### Bước 1 — Thu thập (Producers)

Mỗi sàn có một producer riêng, chạy liên tục:

| Sàn | Endpoint | Kênh |
|---|---|---|
| Binance | `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/...` | `@trade` (sau thêm `@kline_1m`, `@depth20@100ms`) |
| Coinbase | `wss://ws-feed.exchange.coinbase.com` | `matches` (+ `heartbeat`) |
| Kraken | `wss://ws.kraken.com/v2` | `trade` |
| CoinGecko | `GET /api/v3/coins/markets` | polling mỗi 10–15 phút |

Yêu cầu với producer:
- **Không biến đổi dữ liệu.** Chỉ bọc payload gốc vào một envelope:
  ```json
  {"exchange": "binance", "symbol": "BTCUSDT", "event_ts": 1733400000123,
   "ingest_ts": 1733400000150, "payload": { ...JSON gốc của sàn... }}
  ```
- **Tự kết nối lại** với exponential backoff. Binance ngắt mọi kết nối sau 24h, cần xử lý ping/pong.
- **Phát hiện mất dữ liệu:** `trade_id` của Binance và `sequence` của Coinbase tăng liên tục. Thấy nhảy số thì ghi log và đánh dấu để backfill (bước 7).
- Kafka producer: `acks=all`, `enable.idempotence=true`, **key = symbol** để giữ thứ tự theo symbol.

### Bước 2 — Kafka

| Topic | Key | Partition | Retention |
|---|---|---|---|
| `raw.binance.trade` | symbol | 3–6 | 7 ngày |
| `raw.coinbase.trade` | symbol | 3 | 7 ngày |
| `raw.kraken.trade` | symbol | 3 | 7 ngày |
| `raw.coingecko.markets` | coin_id | 1 | 30 ngày |
| `dlq.*` | — | 1 | 30 ngày, message lỗi parse |

Giai đoạn đầu dùng JSON. Về sau có thể chuyển sang Avro + Schema Registry.

### Bước 3 — Luồng nóng: Kafka → ClickHouse

- Bảng `Kafka` engine đọc topic `raw.*` → **Materialized View** parse JSON → bảng `MergeTree` `trades_live` (TTL vài ngày).
- MV tổng hợp `ohlcv_1m_live` (`AggregatingMergeTree`) và `spread_live` giữa các sàn.
- Superset đọc trực tiếp, refresh 10–30 giây.

### Bước 4 — Bronze: Kafka → Iceberg (Spark Structured Streaming)

- Đọc `raw.*`, ghi **nguyên payload** vào `bronze.trades_raw`, kèm `topic`, `partition`, `offset`, `ingest_ts`.
- Trigger 1 phút, checkpoint trên MinIO hoặc volume bền. Checkpoint đảm bảo **exactly-once**.
- Partition theo `days(ingest_ts)`, `exchange`.

### Bước 5 — Silver: chuẩn hoá

`silver.trades`: một schema chung cho mọi sàn.

| Cột | Kiểu | Ghi chú |
|---|---|---|
| `exchange` | string | binance / coinbase / kraken |
| `symbol` | string | symbol gốc của sàn |
| `base`, `quote` | string | chuẩn hoá: `BTCUSDT` → `BTC`/`USDT`, `BTC-USD` → `BTC`/`USD` |
| `trade_id` | string | |
| `price`, `qty` | **DECIMAL(38,18)** | không dùng float |
| `side` | string | buy / sell (taker) |
| `event_ts`, `ingest_ts` | timestamp (**UTC**) | |

- **Khử trùng lặp** theo `(exchange, trade_id)`, dùng `MERGE INTO`.
- Bản ghi lỗi parse ghi vào `silver.trades_rejected`.

### Bước 6 — Gold: tổng hợp (batch, Airflow mỗi 5 phút)

Chạy lại trên silver cho cửa sổ thời gian gần nhất, rồi ghi đè. Cách này xử lý được dữ liệu đến muộn (late data) mà không cần watermark phức tạp.

| Bảng | Nội dung |
|---|---|
| `gold.ohlcv_1m` | open/high/low/close/volume/trade_count theo `exchange, base, quote, minute` |
| `gold.vwap_1h` | VWAP theo giờ |
| `gold.cross_exchange_spread_1m` | chênh lệch giá giữa các sàn, **chỉ so sánh cùng đồng định giá**, hoặc quy đổi qua tỷ giá USDT/USD |
| `gold.volatility_1d` | độ lệch chuẩn log-return |
| `gold.dim_coin` | thông tin coin từ CoinGecko (có thể làm SCD2) |

**Write-Audit-Publish với Nessie:** job gold ghi vào branch `etl_<run_id>`, sau đó kiểm tra chất lượng dữ liệu (không null, `price > 0`, không trùng, số dòng hợp lý). Đạt thì merge vào `main`; không đạt thì giữ branch lại để debug và `main` không bị ảnh hưởng.

### Bước 7 — Bảo trì và backfill (Airflow)

- **Compaction:** `rewrite_data_files` gộp file nhỏ do streaming tạo ra. Bước này bắt buộc.
- **Dọn snapshot:** dùng Nessie GC (cơ chế khác `expire_snapshots` của Iceberg thuần).
- **Backfill:** lấy lại dữ liệu bị mất qua REST, ví dụ Binance `/api/v3/aggTrades`, `/api/v3/klines`.

### Bước 8 — Phục vụ (Serving)

Superset có hai connection tới ClickHouse:
- **Live:** bảng `trades_live`, `ohlcv_1m_live`, `spread_live`.
- **Lịch sử:** database `nessie`, trỏ tới các bảng Iceberg gold/silver.

Dashboard gợi ý: giá và nến live, spread giữa các sàn, top khối lượng, VWAP và biến động theo ngày, độ trễ và tình trạng mất dữ liệu (theo dõi pipeline).

---

## Lộ trình

| Giai đoạn | Phạm vi | Hoàn thành khi |
|---|---|---|
| **1** | Binance trade (5–10 symbol) → Kafka → Spark → bronze/silver → ClickHouse → Superset | Dashboard lịch sử chạy được, không mất trade (kiểm tra theo `trade_id`) |
| **2** | Luồng nóng ClickHouse, thêm Coinbase/Kraken, chuẩn hoá symbol | Dashboard spread giữa các sàn đúng đồng định giá |
| **3** | Airflow: gold batch, compaction, WAP, backfill, CoinGecko | Pipeline tự chạy và tự phục hồi |
| **4** | Orderbook depth20, kline, cảnh báo bất thường | — |

---

## Cấu trúc thư mục

Các file code hiện mới là **khung**: mỗi file chỉ có comment mô tả nhiệm vụ của nó, chưa có code.

```
.
├── infra/                    # Docker Compose hạ tầng (MinIO, Nessie, Kafka, ClickHouse, Superset) — chạy bằng lakehouse.sh
│   ├── spark/                #   Spark master + worker, submit.sh (chạy job từ streaming/ và batch/)
│   └── airflow/              #   Airflow 3 (LocalExecutor), đọc dags/
├── config/
│   ├── symbols.yaml          # Danh sách symbol + bảng chuẩn hoá (exchange, symbol) -> (base, quote)
│   └── settings.example.env  # Mẫu biến môi trường cho code pipeline
├── producers/                # Bước 1: WebSocket/REST -> Kafka raw.*
│   ├── common/               #   config, envelope, kafka_client, ws_client (reconnect), gap_detector, metrics
│   ├── binance_trade.py      #   -> raw.binance.trade
│   ├── coinbase_trade.py     #   -> raw.coinbase.trade
│   ├── kraken_trade.py       #   -> raw.kraken.trade
│   ├── coingecko_markets.py  #   -> raw.coingecko.markets (chỉ lấy dimension)
│   └── run_all.py            #   entry point
├── clickhouse/               # Bước 3 + 8: DDL luồng nóng (Kafka engine, MV trades_live, ohlcv_1m_live, spread_live) + view Iceberg
├── iceberg/                  # DDL namespace + bảng bronze / silver / gold
├── streaming/                # Bước 4–5: Spark Structured Streaming
│   ├── common/               #   spark_session (Iceberg+Nessie+MinIO), schemas, symbols
│   ├── parsers/              #   mỗi sàn 1 parser: payload gốc -> schema silver chung (nơi duy nhất xử lý lệch cấu trúc)
│   ├── bronze_ingest.py      #   Kafka -> bronze.trades_raw
│   ├── silver_trades.py      #   bronze -> silver.trades (parse, chuẩn hoá, MERGE khử trùng lặp)
│   └── silver_dim_coin.py    #   bronze.coingecko_raw -> silver.coin_snapshot
├── batch/                    # Bước 6–7: Spark batch, do Airflow gọi
│   ├── gold/                 #   ohlcv_1m, vwap_1h, cross_exchange_spread_1m, volatility_1d, dim_coin (SCD2)
│   ├── quality/              #   rule kiểm tra chất lượng dữ liệu (bước Audit)
│   ├── wap/                  #   Write-Audit-Publish bằng branch Nessie
│   ├── maintenance/          #   compaction, dọn snapshot (Nessie GC)
│   └── backfill/             #   lấy bù dữ liệu thiếu qua REST
├── dags/                     # Airflow DAG: gold, maintenance, backfill, dim_coin
├── docs/                     # architecture.drawio — sơ đồ kiến trúc
├── dashboards/               # Export dashboard Superset
├── tests/                    # Unit test: parsers, envelope, gap_detector, quality checks
├── README.md
└── KNOWLEDGE.md              # Ghi chú các vấn đề và bug đã gặp
```

**Thứ tự code gợi ý (giai đoạn 1):** `config/symbols.yaml` → `producers/common/*` → `producers/binance_trade.py`
(kiểm tra trên Kafka UI) → `iceberg/00–02` → `streaming/common/spark_session.py` → `streaming/bronze_ingest.py`
→ `streaming/parsers/binance.py` + `tests/test_parsers.py` → `streaming/silver_trades.py` → `batch/gold/ohlcv_1m.py` → Superset.

## Ghi chú

Các vấn đề, bug và bài học trong quá trình làm được ghi trong [KNOWLEDGE.md](KNOWLEDGE.md).
