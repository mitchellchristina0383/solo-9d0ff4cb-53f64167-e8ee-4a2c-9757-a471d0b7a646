FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# 三个样例代理容器都监听 8002；docker-compose 把宿主 8002/8003/8004 分别映射到不同容器的 8002，
# 模式由 PROXY_MODE 环境变量切换（vary-obey / vary-ignore / nocache）。
EXPOSE 8002

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8002", "--workers", "1"]
