"""网关运行配置（全部可由环境变量覆盖，Docker Compose 中注入）。"""
from __future__ import annotations

import os


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


ORIGIN_BASE_URL = os.getenv("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
GATEWAY_DEFAULT_MAX_AGE = _int("GATEWAY_DEFAULT_MAX_AGE", 10)
ORIGIN_READ_TIMEOUT_S = float(os.getenv("ORIGIN_READ_TIMEOUT_S", "60"))
GATEWAY_HOST = os.getenv("GATEWAY_HOST", "0.0.0.0")
GATEWAY_PORT = _int("GATEWAY_PORT", 8000)

# 语言缓存巡检 API 的三个内置样例代理地址。
# 本机 run_inspect_local.sh 起在 127.0.0.1 的 8002/8003/8004；
# docker-compose 中由服务名解析为 http://proxy-vary-*:8002。
INSPECT_PROXY_OBEY_URL = os.getenv(
    "INSPECT_PROXY_OBEY_URL", "http://127.0.0.1:8002"
).rstrip("/")
INSPECT_PROXY_IGNORE_URL = os.getenv(
    "INSPECT_PROXY_IGNORE_URL", "http://127.0.0.1:8003"
).rstrip("/")
INSPECT_PROXY_NOCACHE_URL = os.getenv(
    "INSPECT_PROXY_NOCACHE_URL", "http://127.0.0.1:8004"
).rstrip("/")
INSPECT_REQUEST_TIMEOUT_S = float(os.getenv("INSPECT_REQUEST_TIMEOUT_S", "15"))
