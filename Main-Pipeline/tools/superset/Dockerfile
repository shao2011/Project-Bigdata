FROM apache/superset:latest

USER root

RUN pip --python /app/.venv/bin/python install --no-cache-dir --progress-bar off clickhouse-connect

USER superset
