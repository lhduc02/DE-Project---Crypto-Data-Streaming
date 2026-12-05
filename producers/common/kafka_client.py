# Tạo Kafka producer dùng chung (confluent-kafka).
# Cấu hình quan trọng: acks=all, enable.idempotence=true, linger.ms/batch.size, compression (lz4/zstd).
# Hàm send(topic, key=symbol, value=envelope) + delivery callback để log lỗi.
# Key = symbol để mọi message của 1 symbol vào cùng partition -> giữ thứ tự.
# Nhớ flush() khi tắt producer.
