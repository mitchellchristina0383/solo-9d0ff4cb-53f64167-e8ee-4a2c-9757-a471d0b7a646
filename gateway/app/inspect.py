"""中英文模板分缓存巡检引擎（值班员接入共享 HTTP 缓存前的核对 API）。

巡检协议（每个方向都在**独立的专用探针地址**上完成三步）：

1. ``warm``       用起始语言（如 ``zh-CN``）经被检代理请求
                  ``/inspect/templates/<probe_id>``，预热该语言；
2. ``refetch``    用**同一语言**复取同一地址，要求代理给出明确的命中证据
                  （响应头 ``X-Cache: HIT``）且正文与预热字节一致；
3. ``cross``      换另一种语言（``en-US``）取同一地址；正确结果应是对方语言
                  的探针正文（含 ``PROBE-EN-CONTENT`` 等专属标记、不含预热语言
                  标记、与预热正文哈希不同）。

两个方向（zh→en、en→zh）默认并行，且每个方向使用各自唯一的 ``probe_id``
（即“不同地址分别预热中文和英文”“并行巡检各用独立地址”）；多次巡检之间也
天然隔离。巡检引擎使用**独立的 httpx 客户端**直连被检代理，只访问
``/inspect/templates/...`` 专用路径，**不经过 ``CacheStore``、不调用正式
模板接口、不触发任何管理/重置接口**，因此不读写正式模板缓存。

判定（``direction.status`` 与总评 ``verdict``）：

- ``CONFIRMED``            该方向三步全部满足：预热正文正确、同语言复取证实
                            HIT 且字节一致、换语言取对正文；
- ``CONTAMINATED``         命中已证实，但换语言请求拿到了预热的另一语言正文
                            （正文标记/哈希证据）——即“串版”；
- ``INSUFFICIENT_EVIDENCE`` 请求失败/非 200、预热正文无法识别、代理未提供
                            可证实 HIT 的响应头（MISS/BYPASS/无头）、或证据
                            互相矛盾。**宁可标证据不足，也不误判通过。**

总评：任一方向 ``CONTAMINATED`` → ``CONTAMINATED``；两方向均 ``CONFIRMED``
→ ``PASS``；否则 → ``INSUFFICIENT_EVIDENCE``。即题目要求的
“两个方向都证实命中且换语言取对才算通过”。

可选的源站侧佐证：巡检结束后用网关已有的只读 ``OriginClient`` 查询
``/admin/probe/requests?probe_id=...``，统计该专用地址在源站的实际到达
次数（遵守 Vary 的代理每方向应为 2 次：预热 + 换语言；忽略 Vary 的代理
应为 1 次：仅预热；不缓存代理应为 3 次）。佐证缺失不改变判定。
"""
from __future__ import annotations

import asyncio
import hashlib
import time
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

from .origin_client import OriginClient

#: 方向定义：warm=预热/同语言复取语言；cross=换语言取件语言。
DIRECTIONS: dict[str, dict[str, str]] = {
    "zh-to-en": {
        "warm_lang": "zh-CN",
        "warm_bucket": "zh",
        "warm_marker": "PROBE-ZH-CONTENT",
        "cross_lang": "en-US",
        "cross_bucket": "en",
        "cross_marker": "PROBE-EN-CONTENT",
        "code": "z2e",
    },
    "en-to-zh": {
        "warm_lang": "en-US",
        "warm_bucket": "en",
        "warm_marker": "PROBE-EN-CONTENT",
        "cross_lang": "zh-CN",
        "cross_bucket": "zh",
        "cross_marker": "PROBE-ZH-CONTENT",
        "code": "e2z",
    },
}

PROBE_PATH_TEMPLATE = "/inspect/templates/{probe_id}"

#: 报告中保留的响应头（小写键）；其余头不进报告以免噪声。
REPORT_HEADER_NAMES = (
    "x-cache",
    "x-cache-status",
    "x-cache-result",
    "x-cache-key",
    "x-cache-mode",
    "x-cache-bypass",
    "x-cache-age",
    "x-cache-body-sha256-16",
    "vary",
    "cache-control",
    "etag",
    "content-type",
    "x-probe-id",
    "x-probe-language",
    "x-origin-request-id",
)


def sha256_16(body: bytes) -> str:
    return hashlib.sha256(body or b"").hexdigest()[:16]


def language_markers(text: str) -> dict[str, bool]:
    return {
        "zh": "PROBE-ZH-CONTENT" in text,
        "en": "PROBE-EN-CONTENT" in text,
        "default": "PROBE-DEFAULT-CONTENT" in text,
    }


def parse_hit_evidence(headers: dict[str, str]) -> tuple[bool | None, str | None]:
    """从代理响应头判断是否给出了明确的“命中”证据。

    返回 ``(is_hit, raw_value)``：
    - 有明确 HIT 记号 → ``(True, "HIT")``；
    - 有缓存状态头但不是 HIT（MISS/BYPASS/ERROR/…）→ ``(False, <原值>)``；
    - 完全没有缓存状态头（例如直连源站）→ ``(None, None)``（无法证实）。
    """
    raw = None
    for name in ("x-cache", "x-cache-status", "x-cache-result"):
        if headers.get(name):
            raw = headers[name]
            break
    if raw is None:
        return None, None
    token = raw.split(",", 1)[0].split(";", 1)[0].strip().upper()
    if token == "HIT" or token.startswith("HIT-") or token.startswith("HIT_"):
        return True, raw
    return False, raw


def _header_report(headers: httpx.Headers | dict[str, str]) -> dict[str, str]:
    lowered = {k.lower(): v for k, v in headers.items()}
    return {name: lowered[name] for name in REPORT_HEADER_NAMES if name in lowered}


@dataclass
class StepOutcome:
    name: str
    request_url: str
    accept_language: str
    status: int | None
    headers: dict[str, str]
    body: bytes
    elapsed_ms: int
    error: str | None

    def to_record(self) -> dict[str, Any]:
        text = self.body.decode("utf-8", "replace") if self.body else ""
        return {
            "step": self.name,
            "request": {
                "method": "GET",
                "url": self.request_url,
                "accept_language": self.accept_language,
            },
            "elapsed_ms": self.elapsed_ms,
            "error": self.error,
            "response": (
                None
                if self.status is None
                else {
                    "status": self.status,
                    "headers": self.headers,
                    "body_bytes": len(self.body),
                    "body_sha256_16": sha256_16(self.body),
                    "language_markers": language_markers(text),
                    "body_preview": text[:600],
                }
            ),
        }


class InspectionRunner:
    """巡检执行器：持有独立 httpx 客户端，不触碰网关正式缓存。"""

    def __init__(self, default_timeout_s: float = 15.0) -> None:
        self.default_timeout_s = default_timeout_s
        self._client: httpx.AsyncClient | None = None

    async def startup(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(
                    connect=5.0, read=self.default_timeout_s, write=10.0, pool=5.0
                ),
                headers={"User-Agent": "label-inspection/1.0 (+fastapi)"},
            )

    async def shutdown(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def proxy_health(self, base_url: str, timeout_s: float = 4.0) -> dict[str, Any]:
        """探测被检代理的 /proxy/health（best-effort，供 targets 列表展示）。"""
        await self.startup()
        assert self._client is not None
        try:
            resp = await self._client.get(f"{base_url}/proxy/health", timeout=timeout_s)
            try:
                data = resp.json()
            except ValueError:
                data = {"_raw": resp.text[:300]}
            return {"reachable": resp.status_code == 200, "status": resp.status_code, "health": data}
        except httpx.HTTPError as exc:
            return {"reachable": False, "status": None, "error": str(exc)}

    async def _get_probe(
        self, url: str, accept_language: str, timeout_s: float
    ) -> StepOutcome:
        await self.startup()
        assert self._client is not None
        t0 = time.monotonic()
        try:
            resp = await self._client.get(
                url,
                headers={"Accept-Language": accept_language},
                timeout=httpx.Timeout(connect=5.0, read=timeout_s, write=10.0, pool=5.0),
            )
            elapsed = int((time.monotonic() - t0) * 1000)
            return StepOutcome(
                name="",  # 由调用方填
                request_url=url,
                accept_language=accept_language,
                status=resp.status_code,
                headers=_header_report(resp.headers),
                body=resp.content,
                elapsed_ms=elapsed,
                error=None,
            )
        except httpx.HTTPError as exc:
            elapsed = int((time.monotonic() - t0) * 1000)
            return StepOutcome(
                name="",
                request_url=url,
                accept_language=accept_language,
                status=None,
                headers={},
                body=b"",
                elapsed_ms=elapsed,
                error=f"{type(exc).__name__}: {exc}",
            )

    async def run(
        self,
        *,
        target_name: str,
        proxy_base_url: str,
        directions: list[str],
        parallel: bool,
        timeout_s: float,
        corroborate_origin: bool,
        origin_client: OriginClient | None,
    ) -> dict[str, Any]:
        inspection_id = f"insp{uuid.uuid4().hex[:12]}"
        started_at = time.time()
        base = proxy_base_url.rstrip("/")

        async def _one(dir_key: str) -> dict[str, Any]:
            try:
                return await self._run_direction(
                    inspection_id=inspection_id,
                    dir_key=dir_key,
                    base_url=base,
                    timeout_s=timeout_s,
                    corroborate_origin=corroborate_origin,
                    origin_client=origin_client,
                )
            except Exception as exc:  # 巡检自身意外也必须落成“证据不足”报告而非 500
                spec = DIRECTIONS.get(dir_key, {})
                return {
                    "direction": dir_key,
                    "label": f"{spec.get('warm_bucket', '?')}预热 → 同语言复取 → {spec.get('cross_bucket', '?')}换语言",
                    "probe_id": None,
                    "address": None,
                    "languages": spec,
                    "status": "INSUFFICIENT_EVIDENCE",
                    "hit_confirmed": False,
                    "contamination_detected": False,
                    "cross_language_correct": False,
                    "evidence": {},
                    "checks": [],
                    "steps": [],
                    "origin_corroboration": None,
                    "problems": [f"巡检方向执行异常：{type(exc).__name__}: {exc}"],
                }

        if parallel and len(directions) > 1:
            direction_reports = await asyncio.gather(
                *[_one(k) for k in directions], return_exceptions=False
            )
        else:
            direction_reports = [await _one(k) for k in directions]

        contaminated = [d for d in direction_reports if d["status"] == "CONTAMINATED"]
        confirmed = [d for d in direction_reports if d["status"] == "CONFIRMED"]
        insufficient = [d for d in direction_reports if d["status"] == "INSUFFICIENT_EVIDENCE"]

        if contaminated:
            verdict = "CONTAMINATED"
            reason = (
                f"{len(contaminated)}/{len(direction_reports)} 个方向证实命中后发生串版："
                "换语言取件拿到了预热的另一种语言正文（证据见对应方向 cross 步骤）。"
            )
        elif len(confirmed) == len(direction_reports):
            verdict = "PASS"
            reason = (
                "两个方向均完成 预热→同语言复取证实 HIT（正文一致）→换语言取对正文；"
                "该代理按 Accept-Language 分开缓存中英文模板。"
            )
        else:
            verdict = "INSUFFICIENT_EVIDENCE"
            reason = (
                f"{len(insufficient)}/{len(direction_reports)} 个方向存在请求失败或无法证实命中/正文证据矛盾，"
                "按约定标记为证据不足，不能判定分缓存正确。"
            )

        return {
            "inspection_id": inspection_id,
            "verdict": verdict,
            "verdict_reason": reason,
            "criteria": {
                "protocol": "每方向：唯一 probe 地址预热起始语言 → 同语言复取要求 X-Cache=HIT 且字节一致 → 换语言取件核对语言标记",
                "pass": "两个方向均 CONFIRMED（双向都证实命中且换语言取对）",
                "contaminated": "命中已证实，但换语言响应包含预热语言标记或与预热正文同哈希",
                "insufficient_evidence": "请求失败/非 200/无明确 HIT 证据/正文矛盾",
                "isolation": "每方向独立 probe_id 专用地址；巡检不经过网关 CacheStore，不读写正式模板缓存",
            },
            "target": {
                "preset": target_name,
                "proxy_base_url": base,
                "note": "巡检 API 服务端直接向该代理发请求；该地址应为样例缓存代理根地址",
            },
            "parallel_directions": parallel and len(directions) > 1,
            "directions": direction_reports,
            "summary": {
                "directions_total": len(direction_reports),
                "confirmed": len(confirmed),
                "contaminated": len(contaminated),
                "insufficient_evidence": len(insufficient),
            },
            "duration_ms": int((time.time() - started_at) * 1000),
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        }

    async def _run_direction(
        self,
        *,
        inspection_id: str,
        dir_key: str,
        base_url: str,
        timeout_s: float,
        corroborate_origin: bool,
        origin_client: OriginClient | None,
    ) -> dict[str, Any]:
        spec = DIRECTIONS[dir_key]
        probe_id = f"{inspection_id}-{spec['code']}-{uuid.uuid4().hex[:6]}"
        url = f"{base_url}{PROBE_PATH_TEMPLATE.format(probe_id=probe_id)}"
        problems: list[str] = []
        checks: list[dict[str, Any]] = []

        def add_check(name: str, ok: bool, detail: str) -> None:
            checks.append({"check": name, "ok": bool(ok), "detail": detail})

        # ---- step 1: 预热起始语言 -------------------------------------------
        warm_out = await self._get_probe(url, spec["warm_lang"], timeout_s)
        warm_out.name = "warm"
        warm_rec = warm_out.to_record()

        warm_status = warm_out.status
        warm_text = warm_out.body.decode("utf-8", "replace") if warm_out.body else ""
        warm_markers = language_markers(warm_text)
        warm_sha = sha256_16(warm_out.body)
        warm_expected = spec["warm_marker"]
        warm_ok = (
            warm_out.error is None
            and warm_status == 200
            and warm_expected in warm_text
        )
        add_check(
            "warm_status_and_marker",
            warm_ok,
            f"status={warm_status}, expected_marker={warm_expected}, "
            f"marker_present={warm_expected in warm_text}, error={warm_out.error}",
        )
        if not warm_ok:
            problems.append(
                f"预热失败或正文无法识别：status={warm_status}, error={warm_out.error}, "
                f"缺少标记 {warm_expected}"
            )

        # ---- step 2: 同语言复取，证实代理命中 ------------------------------
        ref_out = await self._get_probe(url, spec["warm_lang"], timeout_s)
        ref_out.name = "same_language_refetch"
        ref_rec = ref_out.to_record()
        ref_hit, ref_hit_raw = parse_hit_evidence(ref_out.headers)
        ref_same_bytes = bool(warm_out.body) and ref_out.body == warm_out.body
        ref_200 = ref_out.error is None and ref_out.status == 200
        hit_confirmed = bool(warm_ok and ref_200 and ref_hit is True and ref_same_bytes)
        add_check(
            "same_language_cache_hit",
            hit_confirmed,
            f"status={ref_out.status}, x-cache={ref_hit_raw!r} "
            f"(parsed_hit={ref_hit}), body_identical_to_warm={ref_same_bytes}, error={ref_out.error}",
        )
        if ref_out.error is not None:
            problems.append(f"同语言复取请求失败：{ref_out.error}")
        elif not ref_200:
            problems.append(f"同语言复取返回非 200：HTTP {ref_out.status}")
        elif ref_hit is None:
            problems.append(
                "同语言复取响应没有任何缓存状态头（如 X-Cache），无法证实代理命中"
            )
        elif ref_hit is False:
            problems.append(
                f"同语言复取未命中缓存（X-Cache={ref_hit_raw}），无法证实代理命中"
            )
        elif not ref_same_bytes:
            problems.append("同语言复取虽声明 HIT，但正文与预热字节不一致，证据矛盾")

        # ---- step 3: 换语言取件 --------------------------------------------
        cross_out = await self._get_probe(url, spec["cross_lang"], timeout_s)
        cross_out.name = "cross_language"
        cross_rec = cross_out.to_record()
        cross_text = cross_out.body.decode("utf-8", "replace") if cross_out.body else ""
        cross_markers = language_markers(cross_text)
        cross_sha = sha256_16(cross_out.body)
        cross_hit, cross_hit_raw = parse_hit_evidence(cross_out.headers)

        cross_200 = cross_out.error is None and cross_out.status == 200
        warm_marker_in_cross = spec["warm_marker"] in cross_text
        cross_expected_present = spec["cross_marker"] in cross_text
        same_body_as_warm = bool(warm_out.body) and cross_out.body == warm_out.body
        contamination = bool(cross_200 and (warm_marker_in_cross or same_body_as_warm))
        cross_correct = bool(
            cross_200
            and cross_expected_present
            and not warm_marker_in_cross
            and not same_body_as_warm
            and cross_sha != warm_sha
        )
        add_check(
            "cross_language_correct_body",
            cross_correct,
            f"status={cross_out.status}, expected={spec['cross_marker']} present="
            f"{cross_expected_present}, warm_marker {spec['warm_marker']} present={warm_marker_in_cross}, "
            f"same_sha_as_warm={same_body_as_warm}, x-cache={cross_hit_raw!r}",
        )
        add_check(
            "contamination_scan",
            not contamination,
            f"contamination={contamination}; cross_markers={cross_markers}; "
            f"warm_sha={warm_sha} cross_sha={cross_sha}",
        )
        if cross_out.error is not None:
            problems.append(f"换语言取件请求失败：{cross_out.error}")
        elif not cross_200:
            problems.append(f"换语言取件返回非 200：HTTP {cross_out.status}")
        elif contamination:
            problems.append(
                f"★ 串版：换语言({spec['cross_lang']})响应中出现预热语言标记 "
                f"{spec['warm_marker']} 或与预热正文同哈希（warm_sha={warm_sha}）"
            )
        elif not cross_correct:
            problems.append(
                f"换语言正文既不是预期的 {spec['cross_marker']}，也未发现预热标记，正文证据无法判定"
            )

        # ---- 源站侧只读佐证（按唯一 probe_id 查探针日志） -------------------
        origin_evidence: dict[str, Any] | None = None
        if corroborate_origin and origin_client is not None:
            origin_evidence = await self._corroborate_origin(origin_client, probe_id)

        # ---- 方向终判（优先级：失败/证据不足 > 串版 > 通过） ----------------
        if contamination and hit_confirmed:
            status = "CONTAMINATED"
        elif contamination and not hit_confirmed:
            status = "INSUFFICIENT_EVIDENCE"
            problems.append(
                "观察到疑似串版正文，但同语言命中未被证实，按证据不足处理（需带 X-Cache 的代理复跑）"
            )
        elif problems:
            status = "INSUFFICIENT_EVIDENCE"
        elif hit_confirmed and cross_correct:
            status = "CONFIRMED"
        else:
            status = "INSUFFICIENT_EVIDENCE"
            problems.append("未满足“命中已证实且换语言取对”的全部条件")

        return {
            "direction": dir_key,
            "label": f"{spec['warm_bucket']}预热 → 同语言复取 → {spec['cross_bucket']}换语言",
            "probe_id": probe_id,
            "address": url,
            "languages": {
                "warm": spec["warm_lang"],
                "warm_bucket": spec["warm_bucket"],
                "warm_marker": spec["warm_marker"],
                "cross": spec["cross_lang"],
                "cross_bucket": spec["cross_bucket"],
                "cross_marker": spec["cross_marker"],
            },
            "status": status,
            "hit_confirmed": hit_confirmed,
            "contamination_detected": contamination,
            "cross_language_correct": cross_correct,
            "evidence": {
                "warm": {
                    "status": warm_status,
                    "sha256_16": warm_sha,
                    "markers": warm_markers,
                    "marker_ok": warm_ok,
                },
                "refetch": {
                    "status": ref_out.status,
                    "x_cache_raw": ref_hit_raw,
                    "hit_parsed": ref_hit,
                    "body_identical_to_warm": ref_same_bytes,
                    "sha256_16": sha256_16(ref_out.body),
                },
                "cross": {
                    "status": cross_out.status,
                    "x_cache_raw": cross_hit_raw,
                    "sha256_16": cross_sha,
                    "markers": cross_markers,
                    "expected_marker_present": cross_expected_present,
                    "warm_marker_present": warm_marker_in_cross,
                    "body_identical_to_warm": same_body_as_warm,
                },
            },
            "checks": checks,
            "steps": [warm_rec, ref_rec, cross_rec],
            "origin_corroboration": origin_evidence,
            "problems": problems,
        }

    async def _corroborate_origin(
        self, origin_client: OriginClient, probe_id: str
    ) -> dict[str, Any]:
        try:
            # probe_id 由本模块生成且受源站正则约束（字母数字/-/_），可直接拼接。
            status, data = await origin_client.admin_get(
                f"/admin/probe/requests?probe_id={probe_id}&limit=50"
            )
            records = data.get("requests", []) if isinstance(data, dict) else []
            return {
                "available": status == 200,
                "http_status": status,
                "origin_request_count": len(records),
                "buckets": [r.get("bucket") for r in records],
                "lang_headers": [r.get("lang_header") for r in records],
                "seq": [r.get("seq") for r in records],
                "interpretation": (
                    "源站到达次数：obey 代理预期 2（预热+换语言各一次，同语言 HIT 不回源）；"
                    "ignore 代理预期 1（仅预热回源，复取/换语言均被 URL 键缓存应答）；"
                    "nocache 代理预期 3（全部透传）"
                ),
            }
        except Exception as exc:  # 佐证通道失败不影响主判定
            return {"available": False, "error": f"{type(exc).__name__}: {exc}"}
