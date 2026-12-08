FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TAPEDB_DATA_DIR=/data

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 持久卷挂载点：WAL 与快照均写在此目录
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000

# 单实例部署；workers 固定为 1，WAL 依赖进程内独占
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
