FROM python:3.11-slim

WORKDIR /tests

# 自测脚本仅使用 Python 标准库，无需安装依赖。
COPY concurrency_check.py inspect_check.py .

# 默认跑原有 74 项并发复验自测；巡检自测由 compose 的 inspect-selftest
# 服务以 command: ["python", "inspect_check.py"] 覆盖。
CMD ["python", "concurrency_check.py"]
