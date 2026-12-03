"""遵守 / 忽略 ``Vary: Accept-Language`` 的样例缓存代理。

在“打印终端接入共享 HTTP 缓存”演练中，本服务被网关的**语言缓存巡检 API**
（``POST /api/inspect/vary-check``）当作被检代理。同一个镜像用环境变量
``PROXY_MODE`` 起三种角色：

- ``vary-obey``（遵守 Vary，正确示范）：缓存键为
  ``(probe_id, Accept-Language 原始值)``。源站对专用探针地址返回
  ``Vary: Accept-Language`` + ``Cache-Control: max-age=…``，代理据此把
  中文/英文响应分成两个缓存条目；同语言复取 ``X-Cache: HIT``，换语言取件
  回源拿到对方语言正文。
- ``vary-ignore``（忽略 Vary，故障示范）：缓存键只有 ``probe_id``（URL），
  完全不看 ``Accept-Language`` 与 ``Vary``。先用中文预热后，英文请求会直接
  拿到缓存里的中文正文 —— 巡检据此判定**串版（CONTAMINATED）**。
- ``nocache``（不缓存，未命中示范）：每次请求都透传回源，固定回
  ``X-Cache: MISS``。巡检无法证实“同语言复取命中”，据此给出
  **证据不足（INSUFFICIENT_EVIDENCE）**，而不是误判通过。

所有探针流量只走 ``/inspect/templates/{probe_id}`` 专用地址；代理自身不接触
正式模板 ``/templates/inbound-label`` 的缓存语义（仅作通用反向代理也不需要）。
每个容器单 worker、缓存为进程内 dict；巡检使用唯一 probe_id，并行巡检之间
天然隔离。观测接口：``GET /proxy/health``、``GET /proxy/cache``、
``POST /proxy/cache/reset``；Swagger 见 ``/docs``。
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

MODE_ALIASES = {
    "vary-obey": "vary-obey",
    "obey": "vary-obey",
    "obey-vary": "vary-obey",
    "vary_obeys": "vary-obey",
    "vary-ignore": "vary-ignore",
    "ignore": "vary-ignore",
    "ignore-vary": "vary-ignore",
    "vary-ignores": "vary-ignore",
    "vary_ignore": "vary-ignore",
    "nocache": "nocache",
    "no-cache": "nocache",
    "none": "nocache",
    "bypass": "nocache",
}

MODE = MODE_ALIASES.get(os.getenv("PROXY_MODE", "vary-obey").strip().lower(), "vary-obey")
ORIGIN_BASE_URL = os.getenv("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
DEFAULT_MAX_AGE = int(os.getenv("PROXY_DEFAULT_MAX_AGE", "10"))

MODE_LABEL = {
    "vary-obey": "遵守 Vary: Accept-Language（按语言分键缓存，正确）",
    "vary-ignore": "忽略 Vary（仅按 URL 缓存，会发生中英文串版）",
    "nocache": "不缓存（每次回源，无法证实命中）",
}[MODE]

# 回源响应中允许进入缓存/透传给巡检方的头（探针响应的全部有意义头都在此列）。
PASSTHROUGH_HEADERS = (
    "content-type",
    "etag",
    "vary",
    "cache-control",
    "x-probe-id",
    "x-probe-language",
    "x-origin-request-id",
)


def parse_max_age(cache_control: str | None, default: int) -> int:
    if not cache_control:
        return default
    for part in cache_control.split(","):
        token = part.strip().lower()
        if token.startswith("max-age="):
            try:
                return max(0, int(token.split("=", 1)[1].strip()))
            except ValueError:
                return default
    return default


def sha16(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()[:16]


@dataclass
class CachedEntry:
    key: str
    probe_id: str
    accept_language: str
    status: int
    headers: dict[str, str]
    body: bytes
    stored_at: float
    expires_at: float


class SampleProxyCache:
    """极小的进程内新鲜缓存（只实现巡检需要的 max-age 新鲜命中）。"""

    def __init__(self, mode: str) -> None:
        self.mode = mode
        self._entries: dict[str, CachedEntry] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self.metrics: dict[str, int] = {
            "hit": 0,
            "miss": 0,
            "bypass": 0,
            "upstream_error": 0,
            "expired_refetch": 0,
            "entries_stored": 0,
        }

    def make_key(self, probe_id: str, accept_language: str | None) -> str:
        # 关键差异：obey 模式把 Vary 维度（Accept-Language 原始值）纳入键；
        # ignore 模式只认 URL 路径里的 probe_id。
        if self.mode == "vary-obey":
            return f"{probe_id}||accept-language={accept_language or ''}"
        return probe_id

    def _lock_for(self, key: str) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    def get_fresh(self, key: str) -> CachedEntry | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        if time.time() >= entry.expires_at:
            return None
        return entry

    def put(self, entry: CachedEntry) -> None:
        self._entries[entry.key] = entry
        self.metrics["entries_stored"] += 1

    def clear(self) -> int:
        removed = len(self._entries)
        self._entries.clear()
        self._locks.clear()
        return removed

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        rows = []
        for entry in self._entries.values():
            rows.append(
                {
                    "key": entry.key,
                    "probe_id": entry.probe_id,
                    "accept_language": entry.accept_language,
                    "status": entry.status,
                    "body_bytes": len(entry.body),
                    "body_sha256_16": sha16(entry.body),
                    "age_s": round(now - entry.stored_at, 3),
                    "expires_in_s": round(max(0.0, entry.expires_at - now), 2),
                    "vary": entry.headers.get("vary"),
                    "cache_control": entry.headers.get("cache-control"),
                }
            )
        return {"mode": self.mode, "metrics": dict(self.metrics), "entry_count": len(rows), "entries": rows}


cache = SampleProxyCache(MODE)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.http = httpx.AsyncClient(
        base_url=ORIGIN_BASE_URL,
        timeout=httpx.Timeout(connect=5.0, read=20.0, write=10.0, pool=5.0),
        headers={"User-Agent": f"label-sample-proxy/{MODE}"},
    )
    yield
    await app.state.http.aclose()


app = FastAPI(
    title=f"Vary 样例缓存代理（{MODE}）",
    version="1.0.0",
    description=(
        "巡检演练用样例代理：\n\n"
        f"- 当前模式 **`{MODE}`**：{MODE_LABEL}\n"
        f"- 上游样例源站：`{ORIGIN_BASE_URL}`\n"
        "- 被巡检地址：`GET /inspect/templates/{probe_id}`（响应带 `Vary: Accept-Language` 与 `max-age`）\n"
        "- 每个响应带 `X-Cache: HIT|MISS`、`X-Cache-Key`、`X-Cache-Mode`，供巡检 API 证实命中。\n\n"
        "网关巡检接口 `POST /api/inspect/vary-check` 会分别对 obey / ignore / nocache 三个代理跑双向巡检。"
    ),
    lifespan=lifespan,
)


def _upstream_headers(upstream: httpx.Response) -> dict[str, str]:
    out: dict[str, str] = {}
    for name in PASSTHROUGH_HEADERS:
        value = upstream.headers.get(name)
        if value is not None:
            out[name] = value
    return out


def _cache_headers(entry_or_none: CachedEntry | None, *, cache_status: str, key: str) -> dict[str, str]:
    headers: dict[str, str] = {
        "X-Cache": cache_status,
        "X-Cache-Key": key,
        "X-Cache-Mode": MODE,
        "X-Cache-Body-Sha256-16": sha16(entry_or_none.body) if entry_or_none is not None else "",
    }
    if entry_or_none is not None:
        headers["X-Cache-Age"] = str(max(0, int(time.time() - entry_or_none.stored_at)))
    return {k: v for k, v in headers.items() if v != ""}


@app.get("/", tags=["元信息"], summary="代理信息")
async def root() -> dict[str, Any]:
    return {
        "service": "label-sample-proxy",
        "mode": MODE,
        "mode_label": MODE_LABEL,
        "origin_base_url": ORIGIN_BASE_URL,
        "probe_path": "/inspect/templates/{probe_id}",
        "management": ["/proxy/health", "/proxy/cache", "POST /proxy/cache/reset", "/docs"],
    }


@app.get("/proxy/health", tags=["代理观测"], summary="健康检查（含上游源站可达性与缓存计数）")
async def proxy_health(request: Request) -> JSONResponse:
    upstream_ok = False
    upstream_status: int | None = None
    try:
        resp = await request.app.state.http.get("/admin/health", timeout=3.0)
        upstream_status = resp.status_code
        upstream_ok = resp.status_code == 200
    except httpx.HTTPError as exc:
        return JSONResponse(
            status_code=200,
            content={
                "ok": False,
                "service": "label-sample-proxy",
                "mode": MODE,
                "mode_label": MODE_LABEL,
                "origin_base_url": ORIGIN_BASE_URL,
                "upstream_reachable": False,
                "upstream_error": str(exc),
                "cache": cache.snapshot(),
            },
        )
    return JSONResponse(
        content={
            "ok": True,
            "service": "label-sample-proxy",
            "mode": MODE,
            "mode_label": MODE_LABEL,
            "origin_base_url": ORIGIN_BASE_URL,
            "upstream_reachable": upstream_ok,
            "upstream_status": upstream_status,
            "cache": cache.snapshot(),
        }
    )


@app.get("/proxy/cache", tags=["代理观测"], summary="查看本代理缓存条目/键/命中计数")
async def proxy_cache() -> dict[str, Any]:
    return cache.snapshot()


@app.post("/proxy/cache/reset", tags=["代理观测"], summary="清空本代理进程内缓存与计数")
async def proxy_cache_reset() -> dict[str, Any]:
    removed = cache.clear()
    cache.metrics = {"hit": 0, "miss": 0, "bypass": 0, "upstream_error": 0,
                    "expired_refetch": 0, "entries_stored": 0}
    return {"ok": True, "cleared_entries": removed, "cache": cache.snapshot()}


@app.get(
    "/inspect/templates/{probe_id}",
    tags=["巡检专用模板代理"],
    summary="代理转发巡检专用模板（按 PROXY_MODE 决定是否遵守 Vary）",
    operation_id="proxy_inspect_template",
)
async def proxy_inspect_template(probe_id: str, request: Request) -> Response:
    accept_language = request.headers.get("accept-language")
    client: httpx.AsyncClient = request.app.state.http
    key = cache.make_key(probe_id, accept_language)

    # 模式三：完全不缓存，每次透传（巡检据此判定“无法证实命中/未命中”）。
    if MODE == "nocache":
        cache.metrics["bypass"] += 1
        return await _forward_and_respond(client, probe_id, accept_language, key, store=False)

    # 1) 新鲜缓存直接命中（ignore 模式下不同语言共用同一 key -> 串版由此产生）。
    fresh = cache.get_fresh(key)
    if fresh is not None:
        cache.metrics["hit"] += 1
        headers = dict(fresh.headers)
        headers.update(_cache_headers(fresh, cache_status="HIT", key=key))
        return Response(status_code=fresh.status, content=fresh.body, headers=headers)

    # 2) 未命中/已过期：按 key 加锁回源（演练流量串行，锁主要保证计数与写入一致）。
    async with cache._lock_for(key):
        fresh = cache.get_fresh(key)
        if fresh is not None:
            cache.metrics["hit"] += 1
            headers = dict(fresh.headers)
            headers.update(_cache_headers(fresh, cache_status="HIT", key=key))
            return Response(status_code=fresh.status, content=fresh.body, headers=headers)

        if key in cache._entries:
            cache.metrics["expired_refetch"] += 1

        try:
            upstream = await client.get(
                f"/inspect/templates/{probe_id}",
                headers={"Accept-Language": accept_language} if accept_language else {},
            )
        except httpx.HTTPError as exc:
            cache.metrics["upstream_error"] += 1
            return JSONResponse(
                status_code=502,
                content={"detail": f"样例代理回源失败: {exc}", "proxy_mode": MODE, "key": key},
                headers={"X-Cache": "ERROR", "X-Cache-Mode": MODE, "X-Cache-Key": key},
            )

        if upstream.status_code != 200:
            # 非 200 不缓存，原样把状态/正文/关键头透传给巡检方。
            headers = _upstream_headers(upstream)
            headers.update(_cache_headers(None, cache_status="MISS", key=key))
            return Response(
                status_code=upstream.status_code, content=upstream.content, headers=headers
            )

        upstream_headers = _upstream_headers(upstream)
        max_age = parse_max_age(upstream_headers.get("cache-control"), DEFAULT_MAX_AGE)
        now = time.time()
        entry = CachedEntry(
            key=key,
            probe_id=probe_id,
            accept_language=accept_language or "",
            status=upstream.status_code,
            headers=upstream_headers,
            body=upstream.content,
            stored_at=now,
            expires_at=now + max_age,
        )
        cache.put(entry)
        cache.metrics["miss"] += 1
        headers = dict(upstream_headers)
        headers.update(_cache_headers(entry, cache_status="MISS", key=key))
        return Response(status_code=200, content=upstream.content, headers=headers)


async def _forward_and_respond(
    client: httpx.AsyncClient,
    probe_id: str,
    accept_language: str | None,
    key: str,
    *,
    store: bool,
) -> Response:
    """nocache 模式的纯透传路径。"""
    try:
        upstream = await client.get(
            f"/inspect/templates/{probe_id}",
            headers={"Accept-Language": accept_language} if accept_language else {},
        )
    except httpx.HTTPError as exc:
        cache.metrics["upstream_error"] += 1
        return JSONResponse(
            status_code=502,
            content={"detail": f"样例代理回源失败: {exc}", "proxy_mode": MODE, "key": key},
            headers={"X-Cache": "ERROR", "X-Cache-Mode": MODE, "X-Cache-Key": key},
        )
    headers = _upstream_headers(upstream)
    headers.update(_cache_headers(None, cache_status="MISS", key=key))
    # nocache 下 X-Cache 固定 MISS，并显式标注未使用缓存。
    headers["X-Cache-Bypass"] = "1"
    return Response(status_code=upstream.status_code, content=upstream.content, headers=headers)
