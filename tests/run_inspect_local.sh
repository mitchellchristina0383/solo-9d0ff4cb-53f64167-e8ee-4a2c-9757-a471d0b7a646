#!/usr/bin/env bash
# 不依赖 Docker 的巡检链路复现脚本：
#   启动 origin(:8001) + gateway(:8000) + 三个 Vary 样例代理
#     proxy-obey   :8002  PROXY_MODE=vary-obey
#     proxy-bad    :8003  PROXY_MODE=vary-ignore
#     proxy-nocache:8004  PROXY_MODE=nocache
#   等待健康检查后运行 tests/inspect_check.py，
#   输出同时落盘 tests/results/inspect-self-test-output.txt，退出码即自测结果。
#
# 用法：
#   PYTHON=/path/to/python bash tests/run_inspect_local.sh
# 若不指定 PYTHON，默认使用 /tmp/pyvenv/bin/python（本沙箱引导的 venv）或 python3。
# 这是 docker compose（proxy-vary-ok / proxy-vary-bad / proxy-nocache / inspect-selftest）
# 的本机等价链路：依赖钉版相同、启动命令与 Dockerfile CMD 一致，仅把容器服务名换成本机回环地址。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-}"
if [[ -z "$PY" ]]; then
  if [[ -x /tmp/pyvenv/bin/python ]]; then PY=/tmp/pyvenv/bin/python; else PY=python3; fi
fi

export ORIGIN_BASE_URL="${ORIGIN_BASE_URL:-http://127.0.0.1:8001}"
export GATEWAY_BASE_URL="${GATEWAY_BASE_URL:-http://127.0.0.1:8000}"
export PROXY_OBEY_URL="${PROXY_OBEY_URL:-http://127.0.0.1:8002}"
export PROXY_BAD_URL="${PROXY_BAD_URL:-http://127.0.0.1:8003}"
export PROXY_NOCACHE_URL="${PROXY_NOCACHE_URL:-http://127.0.0.1:8004}"
export INSPECT_UNREACHABLE_URL="${INSPECT_UNREACHABLE_URL:-http://127.0.0.1:9}"

ORIGIN_PORT="${ORIGIN_PORT:-8001}"
GATEWAY_PORT="${GATEWAY_PORT:-8000}"
OBEY_PORT="${OBEY_PORT:-8002}"
BAD_PORT="${BAD_PORT:-8003}"
NOCACHE_PORT="${NOCACHE_PORT:-8004}"
LOG_DIR="${LOG_DIR:-/tmp/label-inspect-logs}"
mkdir -p "$LOG_DIR"

PIDS=()
cleanup() {
  echo ">> 停止巡检链路服务…"
  for pid in "${PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true
  done
  sleep 1
  for pid in "${PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill -9 "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

launch() {
  # $1=名字 $2=工作目录 $3=端口；其余参数为额外环境变量赋值（KEY=VALUE ...）
  local name="$1" dir="$2" port="$3"; shift 3
  echo ">> 启动 ${name} on :${port} (log: ${LOG_DIR}/${name}.log)"
  (
    cd "$dir"
    exec env "$@" "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$port" --workers 1
  ) >"$LOG_DIR/${name}.log" 2>&1 &
  PIDS+=($!)
}

echo ">> 使用 Python: $PY"
"$PY" -c "import fastapi, uvicorn, httpx; print('   deps ok:', fastapi.__version__, uvicorn.__version__, httpx.__version__)"

# 1) 样例源站（巡检探针 max-age=30，与正式模板 max-age 互不影响）
launch origin "$ROOT/origin" "$ORIGIN_PORT" \
  ORIGIN_MAX_AGE=10 PROBE_MAX_AGE=30

# 2) 三个样例代理（同一代码，不同 PROXY_MODE / 端口）
launch proxy-obey "$ROOT/sample_proxy" "$OBEY_PORT" \
  PROXY_MODE=vary-obey ORIGIN_BASE_URL="$ORIGIN_BASE_URL"
launch proxy-bad "$ROOT/sample_proxy" "$BAD_PORT" \
  PROXY_MODE=vary-ignore ORIGIN_BASE_URL="$ORIGIN_BASE_URL"
launch proxy-nocache "$ROOT/sample_proxy" "$NOCACHE_PORT" \
  PROXY_MODE=nocache ORIGIN_BASE_URL="$ORIGIN_BASE_URL"

# 3) 网关（注入三个巡检预设地址，指向本机代理端口）
launch gateway "$ROOT/gateway" "$GATEWAY_PORT" \
  ORIGIN_BASE_URL="$ORIGIN_BASE_URL" \
  GATEWAY_DEFAULT_MAX_AGE=10 \
  INSPECT_PROXY_OBEY_URL="$PROXY_OBEY_URL" \
  INSPECT_PROXY_IGNORE_URL="$PROXY_BAD_URL" \
  INSPECT_PROXY_NOCACHE_URL="$PROXY_NOCACHE_URL"

echo ">> 等待全部健康检查…"
for i in $(seq 1 90); do
  if "$PY" - <<'PYCHECK'
import urllib.request, sys
checks = [
    "http://127.0.0.1:8001/admin/health",
    "http://127.0.0.1:8002/proxy/health",
    "http://127.0.0.1:8003/proxy/health",
    "http://127.0.0.1:8004/proxy/health",
    "http://127.0.0.1:8000/api/health",
]
for url in checks:
    try:
        if urllib.request.urlopen(url, timeout=2).status != 200:
            sys.exit(1)
    except Exception:
        sys.exit(1)
sys.exit(0)
PYCHECK
  then echo "   全部服务就绪 after ${i} tries"; break; fi
  sleep 0.5
  if [[ $i -eq 90 ]]; then
    echo "!! 服务启动超时，见 $LOG_DIR"; for f in "$LOG_DIR"/*.log; do echo "===== $f ====="; tail -n 40 "$f"; done; exit 1
  fi
done

echo ">> 运行语言缓存巡检自测"
set +e
GATEWAY_BASE_URL="$GATEWAY_BASE_URL" ORIGIN_BASE_URL="$ORIGIN_BASE_URL" \
PROXY_OBEY_URL="$PROXY_OBEY_URL" PROXY_BAD_URL="$PROXY_BAD_URL" PROXY_NOCACHE_URL="$PROXY_NOCACHE_URL" \
INSPECT_UNREACHABLE_URL="$INSPECT_UNREACHABLE_URL" \
  "$PY" "$ROOT/tests/inspect_check.py" 2>&1 | tee "$ROOT/tests/results/inspect-self-test-output.txt"
RC=${PIPESTATUS[0]}
set -e

echo ">> 巡检自测退出码: $RC（完整日志: tests/results/inspect-self-test-output.txt；服务日志: $LOG_DIR）"
exit "$RC"
