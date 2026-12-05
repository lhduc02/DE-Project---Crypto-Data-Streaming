import os

# Metadata DB của Superset (Postgres trong cùng compose)
SQLALCHEMY_DATABASE_URI = os.environ["DATABASE_URL"]
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Bật template (để dùng Jinja SQL)
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": True}

# Chạy local qua http -> không ép HTTPS cho cookie
SESSION_COOKIE_SECURE = False
WTF_CSRF_ENABLED = True
