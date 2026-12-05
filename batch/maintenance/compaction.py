# Gộp file nhỏ do streaming tạo ra: CALL nessie.system.rewrite_data_files('bronze.trades_raw', ...).
# Chạy cho bronze/silver theo lịch (vd mỗi giờ), chỉ trên partition gần đây.
# Có thể thêm rewrite_manifests.
