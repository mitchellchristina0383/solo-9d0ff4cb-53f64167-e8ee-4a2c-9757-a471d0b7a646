"""库房打印终端 —— 标签模板下载网关（FastAPI）。

面向打印终端的唯一业务入口：
    GET /api/templates/inbound-label  （按 Accept-Language 取模板，内部带缓存/复验/单飞）

接入共享 HTTP 缓存前的分版巡检（在 Swagger /docs 中按“缓存巡检”标签可直接 Try it out）：
    GET  /api/inspect/targets         列出遵守/忽略 Vary、不缓存三个样例代理及健康
    POST /api/inspect/vary-check      经样例代理访问专用探针地址，双向核对
                                      预热→同语言 HIT→换语言取对；PASS/串版/证据不足

面向演练与自测的运维接口（在 Swagger /docs 中按标签分组，可直接 Try it out）：
    POST /api/admin/switch-mode            换版：公版 <-> 中英文分版（并做缓存代次失效）
    POST /api/admin/publish                发布某语言新版本（ETag 变化，温和过期对应分桶）
    GET  /api/admin/cache                  查看缓存条目/状态/代次/计数
    POST /api/admin/cache/expire|clear     手动置过期 / 清空
    POST /api/admin/origin/slow|config     模拟源站慢回包 / 调整 max-age
    POST /api/admin/origin/gate/arm|release  确定性并发闸门
    GET  /api/admin/origin/status|requests  源站状态与请求日志
    POST /api/admin/reset                  一键重置源站+网关缓存

缓存正确性见 app/cache.py 模块说明；并发自测见 tests/concurrency_check.py。
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal
import time

from fastapi import FastAPI, Header, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field

from . import config
from .cache import CacheStore
from .inspect import InspectionRunner
from .lang import normalize_language
from .origin_client import OriginClient, OriginUpstreamError

_CONSOLE_HTML = Path(__file__).with_name("console.html").read_text(encoding="utf-8")

#: 巡检 API 内置的三个样例代理预设（地址来自 config，Compose 中由服务名解析）。
INSPECT_TARGET_PRESETS: dict[str, dict[str, str]] = {
    "vary-obey": {
        "base_url": config.INSPECT_PROXY_OBEY_URL,
        "label": "遵守 Vary 的样例代理（按 Accept-Language 分键缓存，应判 PASS）",
    },
    "vary-ignore": {
        "base_url": config.INSPECT_PROXY_IGNORE_URL,
        "label": "忽略 Vary 的样例代理（仅按 URL 缓存，应判串版 CONTAMINATED）",
    },
    "nocache": {
        "base_url": config.INSPECT_PROXY_NOCACHE_URL,
        "label": "不缓存样例代理（每次 MISS，应判证据不足 INSUFFICIENT_EVIDENCE）",
    },
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.origin = OriginClient(config.ORIGIN_BASE_URL, config.ORIGIN_READ_TIMEOUT_S)
    app.state.cache = CacheStore(config.GATEWAY_DEFAULT_MAX_AGE)
    app.state.inspector = InspectionRunner(config.INSPECT_REQUEST_TIMEOUT_S)
    await app.state.origin.startup()
    await app.state.inspector.startup()
    yield
    await app.state.inspector.shutdown()
    await app.state.origin.shutdown()


app = FastAPI(
    title="入库标签模板网关 Label Gateway",
    version="1.0.0",
    description=(
        "库房打印终端经本网关下载入库标签模板。\n\n"
        "**核心行为**\n"
        "- 同一模板地址 `/api/templates/inbound-label` 按 `Accept-Language` 提供公版/中文/英文；\n"
        "- 遵守源站 `Vary: Accept-Language` 与 `Cache-Control: max-age`，过期用 `ETag` 做条件复验；\n"
        "- 同一语言桶的并发复验单飞，源站只收到一次请求；\n"
        "- 304 只续用发起复验时选中的正文；换版后的迟到答复因缓存代次失效被拒绝回写；\n"
        "- 语言桶 `zh / en / default` 相互隔离，公版不会被迟到复验重新灌入。\n\n"
        "**接入共享缓存前的分版巡检**：`POST /api/inspect/vary-check` 经样例代理访问"
        "**专用探针地址** `/inspect/templates/{probe_id}`（响应带 `Vary: Accept-Language` 与 max-age），"
        "用独立地址分别预热中文/英文，按“同语言复取证实 HIT → 换语言取对”双向核对；"
        "可在本页直接试跑**遵守 Vary**（应 PASS）与**忽略 Vary**（应报串版）的样例代理，"
        "请求失败或无法证实命中时返回 `INSUFFICIENT_EVIDENCE`。巡检不读写正式模板缓存。\n\n"
        "在本页（/docs）可直接：**取模板**（模板接口的 Accept-Language 头参数）、"
        "**换版**（switch-mode / publish）、**模拟源站慢回包**（slow / gate）、"
        "**跑语言缓存巡检**（inspect/vary-check）。"
    ),
    lifespan=lifespan,
    openapi_tags=[
        {"name": "模板下发", "description": "打印终端调用的模板下载接口"},
        {"name": "缓存巡检", "description": "接入共享 HTTP 缓存前的中英文分版巡检（经样例代理访问专用探针地址）"},
        {"name": "换版", "description": "公版/中英文分版切换与新版本发布"},
        {"name": "缓存观测", "description": "查看、置过期、清空网关缓存"},
        {"name": "源站模拟", "description": "慢回包延迟、确定性闸门、max-age 调整"},
        {"name": "源站观测", "description": "源站状态与请求日志"},
        {"name": "系统", "description": "健康检查与控制台"},
    ],
)


@app.exception_handler(OriginUpstreamError)
async def origin_upstream_handler(request: Request, exc: OriginUpstreamError) -> JSONResponse:
    return JSONResponse(status_code=502, content={"detail": f"源站调用失败: {exc}"})


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #
class SwitchModeRequest(BaseModel):
    mode: Literal["public", "i18n"] = Field(
        ..., description="public=源站只提供公版；i18n=按 Accept-Language 区分 zh/en（公版仍作兜底）"
    )
    public_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时把公版发布到指定版本")
    zh_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时发布中文版本号")
    en_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时发布英文版本号")
    max_age: int | None = Field(default=None, ge=0, le=86400, description="可选：调整源站 max-age 秒数")


class PublishRequest(BaseModel):
    variant: Literal["public", "zh", "en"] = Field(..., description="要发布的变体")
    version: int | None = Field(default=None, ge=1, le=9999, description="指定版本号；缺省 +1")


class ExpireRequest(BaseModel):
    key: str = Field(
        default="all",
        description="要强制置过期的语言桶：zh / en / default / all；"
        "也接受别名 public|pub（=default 公版）、zh-CN、en-US 等 Accept-Language 写法",
    )


class ClearRequest(BaseModel):
    reason: str = Field(default="admin-clear", description="失效原因（仅记录用途）")


class SlowRequest(BaseModel):
    delay_ms: int = Field(ge=0, le=60000, description="源站每个模板请求的固定延迟毫秒，0=关闭")


class ConfigRequest(BaseModel):
    max_age: int | None = Field(default=None, ge=0, le=86400)
    delay_ms: int | None = Field(default=None, ge=0, le=60000)


class InspectRunRequest(BaseModel):
    target: Literal["vary-obey", "vary-ignore", "nocache", "custom"] = Field(
        default="vary-obey",
        description=(
            "被检样例代理预设：`vary-obey`=遵守 Vary（:8002）、"
            "`vary-ignore`=忽略 Vary（:8003，应报串版）、`nocache`=不缓存（:8004，应证据不足）；"
            "`custom`=使用 `proxy_base_url` 指定的任意代理/缓存地址。"
        ),
    )
    proxy_base_url: str | None = Field(
        default=None,
        description="target=custom 时必填，被检代理根地址，如 http://proxy-vary-bad:8002 或 http://origin:8001（直连源站=无命中头）",
    )
    directions: list[Literal["zh-to-en", "en-to-zh"]] = Field(
        default_factory=lambda: ["zh-to-en", "en-to-zh"],
        min_length=1,
        description="巡检方向；默认两个方向都跑（zh 预热→en 取件，en 预热→zh 取件）",
    )
    parallel: bool = Field(
        default=True, description="两个方向是否并行；并行时各方向使用独立 probe_id 地址"
    )
    timeout_s: float = Field(default=15.0, ge=1, le=60, description="每个探针请求的读超时秒数")
    corroborate_origin: bool = Field(
        default=True, description="是否用源站探针请求日志做回源次数佐证（只读）"
    )


# --------------------------------------------------------------------------- #
# 系统 / 控制台
# --------------------------------------------------------------------------- #
@app.get("/", tags=["系统"], summary="中文运维控制台（图形化操作入口）", response_class=HTMLResponse)
async def console() -> HTMLResponse:
    return HTMLResponse(_CONSOLE_HTML)


@app.get("/api/health", tags=["系统"], summary="网关健康检查（含源站连通性）")
async def health(request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    origin_ok = False
    try:
        status, _ = await origin.admin_get("/admin/health")
        origin_ok = status == 200
    except OriginUpstreamError:
        origin_ok = False
    return {
        "status": "ok" if origin_ok else "degraded",
        "gateway": "ok",
        "origin_reachable": origin_ok,
        "origin_base_url": config.ORIGIN_BASE_URL,
        "single_worker_singleflight": True,
    }


# --------------------------------------------------------------------------- #
# 核心业务：取模板
# --------------------------------------------------------------------------- #
@app.get(
    "/api/templates/inbound-label",
    tags=["模板下发"],
    summary="下载入库标签模板（按 Accept-Language 分桶缓存 + ETag 单飞复验）",
    operation_id="getInboundLabel",
)
async def get_inbound_label(
    request: Request,
    accept_language: str | None = Header(
        default=None,
        alias="Accept-Language",
        description=(
            "语言偏好。示例：`zh-CN` 取中文模板、`en-US` 取英文模板；"
            "留空或其它值取公版兜底。缓存按归一化桶 zh/en/default 隔离。"
        ),
        examples={
            "中文 zh-CN": {"value": "zh-CN"},
            "英文 en-US": {"value": "en-US"},
            "繁体 zh-TW": {"value": "zh-TW"},
            "不带该头(公版)": {"value": ""},
        },
    ),
) -> Response:
    cache: CacheStore = request.app.state.cache
    origin: OriginClient = request.app.state.origin
    key = normalize_language(accept_language)

    async def fetch_origin(lang_header: str | None, if_none_match: str | None):
        return await origin.get_template(lang_header, if_none_match)

    result = await cache.get_template(key, accept_language, fetch_origin)

    fresh_ttl = max(0, int(result.expires_at - time.time()) + (1 if result.expires_at > 0 else 0))
    headers = {
        "Content-Type": result.content_type,
        "X-Cache": result.cache_status,
        "X-Cache-Commit": result.commit,
        "X-Cache-Key": result.key,
        "X-Cache-Generation": str(result.generation),
        "Vary": "Accept-Language",
        "Cache-Control": f"public, max-age={fresh_ttl}",
    }
    if result.etag:
        headers["ETag"] = result.etag
    if result.origin_request_id:
        headers["X-Origin-Request-Id"] = result.origin_request_id
    return Response(content=result.body, headers=headers)


# --------------------------------------------------------------------------- #
# 语言缓存分版巡检（接入共享 HTTP 缓存前的值班核对 API）
# --------------------------------------------------------------------------- #
@app.get(
    "/api/inspect/targets",
    tags=["缓存巡检"],
    summary="列出内置样例代理目标及其健康/模式（供 /docs 与巡检脚本选择）",
)
async def inspect_targets(request: Request) -> dict[str, Any]:
    inspector: InspectionRunner = request.app.state.inspector
    targets: list[dict[str, Any]] = []
    for name, meta in INSPECT_TARGET_PRESETS.items():
        health = await inspector.proxy_health(meta["base_url"])
        targets.append(
            {
                "target": name,
                "base_url": meta["base_url"],
                "description": meta["label"],
                "health": health,
            }
        )
    return {
        "targets": targets,
        "custom_hint": "POST /api/inspect/vary-check 时传 target=custom 与 proxy_base_url 可检任意代理",
    }


@app.post(
    "/api/inspect/vary-check",
    tags=["缓存巡检"],
    summary="中英文模板分缓存巡检：经样例代理走专用探针地址，双向验证命中与换语言取件",
    operation_id="inspectVarySeparation",
)
async def inspect_vary_check(body: InspectRunRequest, request: Request) -> dict[str, Any]:
    inspector: InspectionRunner = request.app.state.inspector
    origin: OriginClient = request.app.state.origin

    if body.target == "custom":
        base_url = (body.proxy_base_url or "").strip().rstrip("/")
        if not base_url or not (base_url.startswith("http://") or base_url.startswith("https://")):
            return JSONResponse(
                status_code=400,
                content={
                    "detail": "target=custom 时必须提供 http(s):// 开头的 proxy_base_url",
                    "received": body.proxy_base_url,
                },
            )
        target_name = "custom"
    else:
        base_url = INSPECT_TARGET_PRESETS[body.target]["base_url"]
        target_name = body.target

    report = await inspector.run(
        target_name=target_name,
        proxy_base_url=base_url,
        directions=list(body.directions),
        parallel=body.parallel,
        timeout_s=body.timeout_s,
        corroborate_origin=body.corroborate_origin,
        origin_client=origin,
    )
    # 巡检本身总是“执行完成”并在报告中给出判定；HTTP 层保持 200，
    # 让 /docs Try it out 与值班脚本都能拿到完整证据（失败已内化到 verdict）。
    return report


# --------------------------------------------------------------------------- #
# 换版
# --------------------------------------------------------------------------- #
@app.post("/api/admin/switch-mode", tags=["换版"], summary="换版：公版 ⇄ 中英文分版（同时令网关缓存代次失效）")
async def switch_mode(body: SwitchModeRequest, request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache

    status, origin_state = await origin.admin_post("/admin/mode", {"mode": body.mode})
    if status >= 400:
        raise OriginUpstreamError(f"源站模式切换返回 {status}: {origin_state}")

    if body.max_age is not None:
        await origin.admin_post("/admin/config", {"max_age": body.max_age})

    for variant, version in (
        ("public", body.public_version),
        ("zh", body.zh_version),
        ("en", body.en_version),
    ):
        if version is not None:
            st, pub = await origin.admin_post("/admin/publish", {"variant": variant, "version": version})
            if st >= 400:
                raise OriginUpstreamError(f"源站发布 {variant} v{version} 失败: {pub}")

    # 重新读取源站最终状态，保证返回体反映“切换+发版+配置”完成后的真实状态
    final_status, final_state = await origin.admin_get("/admin/state")
    effective_origin_state = final_state if final_status == 200 else origin_state

    # 关键：源站换版完成后，让网关所有在途/已缓存条目代次 +1 并摘除，
    # 使换版前发起的迟到复验答复无法回写（尤其不能让公版重新入缓存）。
    removed = cache.invalidate_all(reason=f"switch-mode:{body.mode}")
    return {
        "ok": True,
        "action": "switch-mode",
        "mode": body.mode,
        "cache_entries_removed": removed,
        "origin_state": effective_origin_state,
        "cache": cache.snapshot(),
    }


@app.post("/api/admin/publish", tags=["换版"], summary="发布单个语言变体新版本（ETag 更新，对应缓存桶温和置过期）")
async def publish(body: PublishRequest, request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache
    status, origin_state = await origin.admin_post(
        "/admin/publish", {"variant": body.variant, "version": body.version}
    )
    if status >= 400:
        raise OriginUpstreamError(f"源站发布失败: {origin_state}")
    key = {"public": "default", "zh": "zh", "en": "en"}[body.variant]
    expired = cache.expire(key)
    return {
        "ok": True,
        "action": "publish",
        "variant": body.variant,
        "cache_key": key,
        "cache_entry_was_present": expired,
        "origin_state": origin_state,
        "cache": cache.snapshot(),
    }


# --------------------------------------------------------------------------- #
# 缓存观测
# --------------------------------------------------------------------------- #
@app.get("/api/admin/cache", tags=["缓存观测"], summary="查看网关缓存：语言桶状态/ETag/代次/等待者/计数")
async def get_cache(request: Request) -> dict[str, Any]:
    return request.app.state.cache.snapshot()


@app.post("/api/admin/cache/expire", tags=["缓存观测"], summary="把指定语言桶（或全部）强制置为过期，下次请求触发 ETag 复验")
async def expire_cache(body: ExpireRequest, request: Request) -> dict[str, Any]:
    cache: CacheStore = request.app.state.cache
    if body.key.strip().lower() in ("all", "*"):
        keys = [e["key"] for e in cache.snapshot()["entries"]]
        for key in keys:
            cache.expire(key)
        return {"ok": True, "expired_keys": keys, "cache": cache.snapshot()}
    # 复用语言归一化：public/pub/缺省/未知 -> default；zh-CN -> zh；en-US -> en
    key = normalize_language(body.key)
    found = cache.expire(key)
    if not found:
        return JSONResponse(
            status_code=404,
            content={"detail": f"缓存中当前没有键 {key}（输入 {body.key!r}；可能尚未拉取，或已被换版失效摘除）"},
        )
    return {"ok": True, "requested_key": body.key, "cache_key": key, "expired_keys": [key], "cache": cache.snapshot()}


@app.post("/api/admin/cache/clear", tags=["缓存观测"], summary="清空网关缓存（在途复验的迟到提交也会被代次拦截）")
async def clear_cache(body: ClearRequest, request: Request) -> dict[str, Any]:
    removed = request.app.state.cache.clear(body.reason)
    return {"ok": True, "removed_entries": removed, "cache": request.app.state.cache.snapshot()}


# --------------------------------------------------------------------------- #
# 源站模拟（慢回包 / 闸门 / 配置）—— 全部透传源站
# --------------------------------------------------------------------------- #
@app.post("/api/admin/origin/slow", tags=["源站模拟"], summary="模拟源站慢回包：设置每个模板请求的固定延迟")
async def origin_slow(body: SlowRequest, request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/slow", {"delay_ms": body.delay_ms})
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/config", tags=["源站模拟"], summary="调整源站 max-age 与慢延迟")
async def origin_config(body: ConfigRequest, request: Request) -> dict[str, Any]:
    payload = {k: v for k, v in body.model_dump().items() if v is not None}
    status, data = await request.app.state.origin.admin_post("/admin/config", payload)
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/gate/arm", tags=["源站模拟"], summary="武装慢回包闸门：后续模板请求在源站挂起（用于并发复验确定性测试）")
async def gate_arm(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/gate/arm")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/gate/release", tags=["源站模拟"], summary="释放闸门，挂起的模板请求继续应答")
async def gate_release(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/gate/release")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.get("/api/admin/origin/status", tags=["源站观测"], summary="查看源站模式/版本/max-age/闸门/在途数/计数")
async def origin_status(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_get("/admin/state")
    return JSONResponse(status_code=status, content=data)


@app.get("/api/admin/origin/requests", tags=["源站观测"], summary="查看源站模板请求日志（含语言桶、INM、pending/304/200）")
async def origin_requests(request: Request, limit: int = 100) -> JSONResponse:
    status, data = await request.app.state.origin.admin_get(f"/admin/requests?limit={limit}")
    return JSONResponse(status_code=status, content=data)


@app.post("/api/admin/origin/requests/clear", tags=["源站观测"], summary="清空源站请求日志与计数")
async def origin_requests_clear(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/requests/clear")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/reset", tags=["系统"], summary="一键重置：源站回到公版 v1 初始态、闸门放行、延迟清零，并清空网关缓存")
async def reset_all(request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache
    status, origin_state = await origin.admin_post("/admin/reset")
    removed = cache.clear("reset")
    return {"ok": status < 400, "cache_entries_removed": removed, "origin_state": origin_state, "cache": cache.snapshot()}
