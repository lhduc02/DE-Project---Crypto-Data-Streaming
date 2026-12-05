# Các rule kiểm tra cho bảng gold/silver:
# - không null ở cột khoá; price > 0, qty > 0; high >= max(open, close), low <= min(open, close)
# - không trùng khoá; số dòng/phút nằm trong khoảng hợp lý; độ tươi dữ liệu (max(event_ts) gần now)
# Trả về danh sách lỗi; rỗng = PASS.
