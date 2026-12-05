# Thao tác branch Nessie cho WAP:
# 1. tạo branch etl_<run_id> từ main
# 2. job gold ghi vào branch đó (Spark: USE REFERENCE / catalog ref)
# 3. chạy quality/checks.py trên branch
# 4. PASS -> merge vào main; FAIL -> giữ branch để debug, main không bị ảnh hưởng
# Dùng Nessie SQL extensions (CREATE BRANCH / MERGE BRANCH) hoặc REST API /api/v2.
