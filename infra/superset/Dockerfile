FROM apache/superset:6.1.0

USER root

# Thư viện hệ thống để build mysqlclient
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        default-libmysqlclient-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Cài driver vào đúng venv của Superset bằng uv
#  - psycopg2-binary: image "lean" của Superset KHÔNG có sẵn driver Postgres cho metadata DB
#  - starrocks + mysqlclient/PyMySQL: kết nối StarRocks (giao thức MySQL)
RUN uv pip install --python /app/.venv/bin/python --no-cache \
        psycopg2-binary \
        starrocks==1.2.2 \
        PyMySQL==1.1.2 \
        mysqlclient==2.2.4 \
        trino

COPY superset-init.sh /app/docker-init.sh
RUN chmod +x /app/docker-init.sh && chown superset:superset /app/docker-init.sh

USER superset

CMD ["/app/docker-init.sh"]
