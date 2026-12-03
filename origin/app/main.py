"""库房入库标签 —— 本地 HTTP 样例源站（FastAPI）。

职责
----
1. 同一模板地址 ``GET /templates/inbound-label`` 按 ``Accept-Language`` 做内容协商：
   - ``mode=public``（初始“公版”阶段）：任何语言都返回公版模板；
   - ``mode=i18n``（“换版”后）：``zh*`` 返回中文模板、``en*`` 返回英文模板，
     缺省/未知语言仍由公版兜底。
2. 每个版本有稳定强 ETag；携带 ``If-None-Match`` 且当前版本未变时返回 304。
3. 所有模板响应都带 ``Vary: Accept-Language`` 与 ``Cache-Control: max-age=<可配>``。
4. 提供换版/发版、max-age 调整、固定慢回包延迟、确定性闸门（gate）、
   请求日志与计数等模拟/观测接口，供网关自测与 /docs 手工演练。

注意：闸门等待与慢延迟都发生在“读取当前版本状态并做条件判断”之前，
因此在慢回包期间执行换版，释放后的答复会按新版本/新 ETag 判定，
可真实复现“迟到复验答复”的竞态。
"""
from __future__ import annotations

import asyncio
import os
import re
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Literal

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from pydantic import BaseModel, Field

from .negotiation import normalize_language

GATE_WAIT_TIMEOUT_S = 30.0
INITIAL_MAX_AGE = int(os.getenv("ORIGIN_MAX_AGE", "10"))
# 巡检专用探针地址的 max-age（与正式模板的 ORIGIN_MAX_AGE 互不影响）。
PROBE_MAX_AGE = int(os.getenv("PROBE_MAX_AGE", "30"))
# probe_id 只允许字母数字/-/_，杜绝路径穿越与异常字符。
PROBE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")

# 缓存/日志里使用的短变体码；ETag 形如 "pub-1" / "zh-2" / "en-1"。
VARIANT_CODE = {"public": "pub", "zh": "zh", "en": "en"}
VARIANT_LABEL = {
    "public": "公版入库标签模板（通用兜底）",
    "zh": "中文入库标签模板（简体）",
    "en": "English Inbound Label Template",
}
MARKER = {"public": "PUBLIC-TEMPLATE", "zh": "ZH-TEMPLATE", "en": "EN-TEMPLATE"}


def render_template(variant: str, version: int) -> str:
    """渲染确定性的标签模板正文（不含时间戳，保证同版本字节稳定、ETag 有效）。"""
    code = VARIANT_CODE[variant]
    marker = f"{MARKER[variant]}-v{version}"
    title = VARIANT_LABEL[variant]
    banner = {
        "public": "【公版模板 / PUBLIC GENERIC EDITION】",
        "zh": "【中文模板 · 库房入库标签 / CHINESE EDITION】",
        "en": "[ENGLISH TEMPLATE · WAREHOUSE INBOUND LABEL]",
    }[variant]
    return (
        "============================================================\n"
        f"{banner}\n"
        "------------------------------------------------------------\n"
        "template_id : inbound-label\n"
        f"variant     : {variant} ({title})\n"
        f"marker      : {marker}\n"
        f"version     : {version}\n"
        f"etag        : \"{code}-{version}\"\n"
        "vary        : Accept-Language\n"
        "cache       : Cache-Control max-age=<server configurable>; ETag revalidation\n"
        "------------------------------------------------------------\n"
        "fields / 字段:\n"
        "  - inbound_no   入库单号          (CODE128 barcode)\n"
        "  - sku          物料编码\n"
        "  - batch        批次号\n"
        "  - qty          入库数量\n"
        "  - location     目标库位\n"
        "  - supplier     供应商\n"
        "  - printed_at   打印时间(终端渲染时填写)\n"
        "layout      : 100mm x 60mm, 203dpi, thermal transfer\n"
        "note        : 本正文由样例源站生成；网关按 Accept-Language 分桶缓存。\n"
        "============================================================\n"
    )


# 巡检专用探针正文：每种语言带唯一、互不含的标记，便于巡检 API 判定串版。
PROBE_MARKER = {
    "zh": "PROBE-ZH-CONTENT",
    "en": "PROBE-EN-CONTENT",
    "default": "PROBE-DEFAULT-CONTENT",
}
PROBE_LANG_LABEL = {
    "zh": "中文巡检探针 / CHINESE INSPECTION PROBE",
    "en": "English Inspection Probe Template",
    "default": "Generic Inspection Probe Template",
}


def render_probe(probe_id: str, bucket: str) -> str:
    """渲染巡检专用模板正文（含唯一 probe_id 与语言标记；同地址同语言字节稳定）。"""
    marker = PROBE_MARKER[bucket]
    banner = PROBE_LANG_LABEL[bucket]
    return (
        "############################################################\n"
        f"# {banner}\n"
        "############################################################\n"
        f"probe_id     : {probe_id}\n"
        "purpose      : language-cache-vary-inspection（专用巡检地址，勿与正式模板混用）\n"
        f"language     : {bucket}\n"
        f"lang-marker  : {marker}\n"
        "vary         : Accept-Language\n"
        f"cache        : Cache-Control max-age={PROBE_MAX_AGE}\n"
        "sequence     : warm -> same-language refetch(HIT) -> cross-language fetch\n"
        "note         : 若换语言取件看到的是另一语言 lang-marker，说明代理忽略 Vary 发生串版。\n"
        "############################################################\n"
    )

@dataclass
class OriginState:
    mode: Literal["public", "i18n"] = "public"
    max_age: int = INITIAL_MAX_AGE
    slow_delay_ms: int = 0
    gate_closed: bool = False
    gate_wait_timeouts: int = 0
    versions: dict[str, int] = field(default_factory=lambda: {"public": 1, "zh": 1, "en": 1})
    requests: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=400))
    seq: int = 0
    total_template_requests: int = 0
    in_flight: int = 0
    counters: dict[str, int] = field(default_factory=dict)
    gate_event: asyncio.Event | None = None
    # 巡检专用探针请求日志（与正式模板请求日志分开，供巡检 API 做回源次数佐证）。
    probe_requests: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=400))
    probe_seq: int = 0
    probe_total_requests: int = 0

    def snapshot(self) -> dict[str, Any]:
        return {
            "service": "label-origin",
            "mode": self.mode,
            "max_age": self.max_age,
            "slow_delay_ms": self.slow_delay_ms,
            "gate_closed": self.gate_closed,
            "gate_wait_timeouts": self.gate_wait_timeouts,
            "versions": dict(self.versions),
            "counters": dict(self.counters),
            "total_template_requests": self.total_template_requests,
            "in_flight": self.in_flight,
            "request_log_size": len(self.requests),
            "probe_max_age": PROBE_MAX_AGE,
            "probe_total_requests": self.probe_total_requests,
            "probe_request_log_size": len(self.probe_requests),
        }


state = OriginState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    state.gate_event = asyncio.Event()
    state.gate_event.set()  # 闸门默认放行
    yield


app = FastAPI(
    title="入库标签样例源站 Origin",
    version="1.0.0",
    description=(
        "本地 HTTP 样例源站：同一标签模板地址支持公版与中英文分版、ETag 304 复验、"
        "Vary/max-age、换版发版与慢回包模拟。配合 label-gateway 使用。"
    ),
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #
class ModeIn(BaseModel):
    mode: Literal["public", "i18n"] = Field(..., description="public=仅公版；i18n=按 Accept-Language 分中英文")


class PublishIn(BaseModel):
    variant: Literal["public", "zh", "en"] = Field(..., description="要发布新版本的变体")
    version: int | None = Field(default=None, ge=1, le=9999, description="指定版本号；缺省则在当前版本上 +1")


class ConfigIn(BaseModel):
    max_age: int | None = Field(default=None, ge=0, le=86400, description="模板响应 Cache-Control 的 max-age 秒数")
    delay_ms: int | None = Field(default=None, ge=0, le=60000, description="每个模板请求固定慢回包延迟毫秒")


class SlowIn(BaseModel):
    delay_ms: int = Field(ge=0, le=60000, description="模板请求固定延迟毫秒（0 关闭）")


# --------------------------------------------------------------------------- #
# 工具
# --------------------------------------------------------------------------- #
def select_variant(bucket: str, mode: str) -> str:
    """按当前模式与语言桶选择实际正文变体。"""
    if mode == "public":
        return "public"
    # i18n：zh/en 分版；default（无语言或未知语言）继续用公版兜底
    if bucket == "zh":
        return "zh"
    if bucket == "en":
        return "en"
    return "public"


def etag_matches(inm: str, etag: str) -> bool:
    tags = {t.strip() for t in inm.split(",") if t.strip()}
    return etag in tags or "*" in tags


def bump(counter: str) -> None:
    state.counters[counter] = state.counters.get(counter, 0) + 1


def record_start(accept_language: str | None, bucket: str, inm: str | None) -> dict[str, Any]:
    state.seq += 1
    rec: dict[str, Any] = {
        "seq": state.seq,
        "id": uuid.uuid4().hex[:8],
        "ts": round(time.time(), 3),
        "path": "/templates/inbound-label",
        "lang_header": accept_language or "",
        "bucket": bucket,
        "inm": inm or "",
        "status": "pending",
        "variant": None,
        "version": None,
        "duration_ms": None,
        "gate_waited_ms": 0,
    }
    state.requests.append(rec)
    state.in_flight += 1
    bump("template:arrived")
    return rec


# --------------------------------------------------------------------------- #
# 模板接口
# --------------------------------------------------------------------------- #
@app.get(
    "/templates/inbound-label",
    tags=["模板"],
    summary="下载入库标签模板（内容协商 / ETag 复验 / Vary）",
    operation_id="get_inbound_label_origin",
)
async def get_inbound_label(request: Request) -> Response:
    accept_language = request.headers.get("accept-language")
    inm = request.headers.get("if-none-match")
    bucket = normalize_language(accept_language)
    rec = record_start(accept_language, bucket, inm)
    t0 = time.monotonic()

    gate_waited_ms = 0
    try:
        # 1) 确定性闸门：武装后请求挂起，直到 /admin/gate/release
        if state.gate_closed and state.gate_event is not None:
            gw0 = time.monotonic()
            try:
                await asyncio.wait_for(state.gate_event.wait(), timeout=GATE_WAIT_TIMEOUT_S)
            except asyncio.TimeoutError:
                state.gate_wait_timeouts += 1
            gate_waited_ms = int((time.monotonic() - gw0) * 1000)
            rec["gate_waited_ms"] = gate_waited_ms

        # 2) 固定慢回包延迟（可与闸门叠加，用于手工观察）
        if state.slow_delay_ms > 0:
            await asyncio.sleep(state.slow_delay_ms / 1000.0)

        # 3) 等待结束后才按“当前”状态协商并判定条件请求 —— 换版可能发生在等待期间
        variant = select_variant(bucket, state.mode)
        version = state.versions[variant]
        etag = f'"{VARIANT_CODE[variant]}-{version}"'
        headers = {
            "ETag": etag,
            "Vary": "Accept-Language",
            "Cache-Control": f"max-age={state.max_age}",
            "X-Origin-Variant": variant,
            "X-Origin-Version": str(version),
            "X-Origin-Request-Id": rec["id"],
            "X-Origin-Gate-Waited-Ms": str(gate_waited_ms),
        }
        rec["variant"] = variant
        rec["version"] = version
        state.total_template_requests += 1

        if inm and etag_matches(inm, etag):
            rec["status"] = 304
            rec["duration_ms"] = int((time.monotonic() - t0) * 1000)
            bump(f"template:{variant}:304")
            return Response(status_code=304, headers=headers)

        body = render_template(variant, version)
        rec["status"] = 200
        rec["duration_ms"] = int((time.monotonic() - t0) * 1000)
        bump(f"template:{variant}:200")
        return PlainTextResponse(body, media_type="text/plain; charset=utf-8", headers=headers)
    finally:
        state.in_flight = max(0, state.in_flight - 1)


# --------------------------------------------------------------------------- #
# 巡检专用探针模板（独立地址 / 独立日志，绝不与正式 inbound-label 缓存混用）
# --------------------------------------------------------------------------- #
@app.get(
    "/inspect/templates/{probe_id}",
    tags=["巡检专用模板"],
    summary="巡检专用模板地址：按 Accept-Language 返回中/英文探针正文，带 Vary 与 max-age",
    operation_id="get_inspect_probe",
)
async def get_inspect_probe(probe_id: str, request: Request) -> Response:
    if not PROBE_ID_RE.match(probe_id):
        return JSONResponse(status_code=400, content={"detail": "probe_id 仅允许 4-64 位字母/数字/-/_"})

    accept_language = request.headers.get("accept-language")
    bucket = normalize_language(accept_language)
    state.probe_seq += 1
    rec = {
        "seq": state.probe_seq,
        "id": uuid.uuid4().hex[:8],
        "ts": round(time.time(), 3),
        "probe_id": probe_id,
        "path": f"/inspect/templates/{probe_id}",
        "lang_header": accept_language or "",
        "bucket": bucket,
        "status": 200,
        "request_id": f"probe-{state.probe_seq}",
    }
    state.probe_requests.append(rec)
    state.probe_total_requests += 1
    bump(f"probe:{bucket}:200")

    body = render_probe(probe_id, bucket)
    headers = {
        "ETag": f'"probe-{bucket}-1"',
        "Vary": "Accept-Language",
        "Cache-Control": f"max-age={PROBE_MAX_AGE}",
        "X-Probe-Id": probe_id,
        "X-Probe-Language": bucket,
        "X-Origin-Request-Id": rec["request_id"],
    }
    return PlainTextResponse(body, media_type="text/plain; charset=utf-8", headers=headers)


@app.get("/admin/probe/requests", tags=["巡检观测"], summary="巡检探针请求日志（可按 probe_id 过滤，佐证代理是否回源）")
async def admin_probe_requests(probe_id: str | None = None, limit: int = 200) -> dict[str, Any]:
    limit = max(1, min(limit, 400))
    items = list(state.probe_requests)
    if probe_id:
        items = [r for r in items if r.get("probe_id") == probe_id]
    return {
        "requests": items[-limit:],
        "seq": state.probe_seq,
        "total": state.probe_total_requests,
    }


# --------------------------------------------------------------------------- #
# 运维 / 模拟接口
# --------------------------------------------------------------------------- #
@app.get("/", tags=["元信息"], summary="源站信息")
async def root() -> JSONResponse:
    return JSONResponse(
        {
            "service": "label-origin",
            "description": "库房入库标签样例源站",
            "docs": "/docs",
            "template": "/templates/inbound-label",
            "inspect_probe": "/inspect/templates/{probe_id}",
            "admin": [
                "GET /admin/state",
                "POST /admin/mode",
                "POST /admin/publish",
                "POST /admin/config",
                "POST /admin/slow",
                "POST /admin/gate/arm",
                "POST /admin/gate/release",
                "GET /admin/requests",
                "POST /admin/requests/clear",
                "GET /admin/probe/requests",
                "POST /admin/reset",
            ],
        }
    )


@app.get("/admin/health", tags=["源站运维"], summary="健康检查")
async def health() -> dict[str, Any]:
    return {"ok": True, "service": "label-origin"}


@app.get("/admin/state", tags=["源站运维"], summary="查看源站当前模式/版本/慢回包/闸门/计数")
async def admin_state() -> dict[str, Any]:
    return state.snapshot()


@app.post("/admin/mode", tags=["换版"], summary="切换公版 / 中英文分版模式")
async def set_mode(body: ModeIn) -> dict[str, Any]:
    state.mode = body.mode
    bump(f"mode:{body.mode}")
    return state.snapshot()


@app.post("/admin/publish", tags=["换版"], summary="发布某个语言变体的新版本（ETag 随之变化）")
async def publish(body: PublishIn) -> dict[str, Any]:
    if body.version is not None:
        state.versions[body.variant] = body.version
    else:
        state.versions[body.variant] = state.versions[body.variant] + 1
    bump(f"publish:{body.variant}")
    return state.snapshot()


@app.post("/admin/config", tags=["源站模拟"], summary="调整 max-age 与固定慢延迟")
async def configure(body: ConfigIn) -> dict[str, Any]:
    if body.max_age is not None:
        state.max_age = body.max_age
    if body.delay_ms is not None:
        state.slow_delay_ms = body.delay_ms
    return state.snapshot()


@app.post("/admin/slow", tags=["源站模拟"], summary="模拟源站慢回包（每个模板请求延迟 delay_ms）")
async def set_slow(body: SlowIn) -> dict[str, Any]:
    state.slow_delay_ms = body.delay_ms
    return state.snapshot()


@app.post("/admin/gate/arm", tags=["源站模拟"], summary="武装确定性闸门：后续模板请求挂起等待")
async def gate_arm() -> dict[str, Any]:
    state.gate_closed = True
    if state.gate_event is not None:
        state.gate_event.clear()
    return state.snapshot()


@app.post("/admin/gate/release", tags=["源站模拟"], summary="释放闸门：挂起的模板请求继续应答")
async def gate_release() -> dict[str, Any]:
    state.gate_closed = False
    if state.gate_event is not None:
        state.gate_event.set()
    return state.snapshot()


@app.get("/admin/requests", tags=["源站观测"], summary="查看模板请求日志与计数（含 pending/304/200、INM）")
async def admin_requests(limit: int = 100) -> dict[str, Any]:
    limit = max(1, min(limit, 400))
    return {
        "requests": list(state.requests)[-limit:],
        "counters": dict(state.counters),
        "in_flight": state.in_flight,
        "seq": state.seq,
    }


@app.post("/admin/requests/clear", tags=["源站观测"], summary="清空请求日志与计数")
async def requests_clear() -> dict[str, Any]:
    state.requests.clear()
    state.seq = 0
    state.total_template_requests = 0
    state.in_flight = 0
    state.counters.clear()
    return {"ok": True}


@app.post("/admin/reset", tags=["源站运维"], summary="重置源站到初始状态（公版 v1、max-age、闸门开、无延迟）")
async def reset() -> dict[str, Any]:
    state.mode = "public"
    state.max_age = INITIAL_MAX_AGE
    state.slow_delay_ms = 0
    state.gate_closed = False
    state.gate_wait_timeouts = 0
    state.versions = {"public": 1, "zh": 1, "en": 1}
    state.requests.clear()
    state.seq = 0
    state.total_template_requests = 0
    state.in_flight = 0
    state.counters.clear()
    state.probe_requests.clear()
    state.probe_seq = 0
    state.probe_total_requests = 0
    if state.gate_event is not None:
        state.gate_event.set()
    return state.snapshot()
