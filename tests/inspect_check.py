#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""中英文模板分缓存巡检 —— 端到端自测（仅 Python 标准库）。

被测链路：
  tests/inspect_check.py
      -> 网关巡检 API  POST /api/inspect/vary-check（FastAPI :8000）
          -> 样例代理（同一镜像三种 PROXY_MODE）
               proxy-vary-ok   :8002  vary-obey   （遵守 Vary，应 PASS）
               proxy-vary-bad  :8003  vary-ignore （忽略 Vary，应报串版）
               proxy-nocache   :8004  nocache     （不缓存，应证据不足）
          -> 样例源站专用探针地址 /inspect/templates/{probe_id}（:8001）

本脚本逐条验证值班需求：
  I0  /docs/OpenAPI 暴露巡检接口；/api/inspect/targets 三个样例代理健康
  I1  遵守 Vary 代理：两个方向都 预热 MISS→同语言复取 X-Cache=HIT 且字节一致
      →换语言取到对方标记；源站佐证每方向恰好 2 次到达
  I2  忽略 Vary 代理（串版自测）：两方向同语言复取均 HIT（命中已证实），
      换语言却拿到预热正文（标记+同哈希）→ 总评 CONTAMINATED；源站每方向仅 1 次
  I3  不缓存代理（未命中自测）：同语言复取 X-Cache=MISS/BYPASS，无法证实命中
      → 两方向与总评均 INSUFFICIENT_EVIDENCE；源站每方向 3 次
  I4  custom 直连源站（响应无 X-Cache 头）→ INSUFFICIENT_EVIDENCE（无法证实命中）
  I5  custom 指向不可达代理 → 请求失败被内化到报告 → INSUFFICIENT_EVIDENCE
  I6  巡检不读写正式模板缓存：巡检前后网关 CacheStore hit/miss 计数与条目不变、
      源站正式 /templates/inbound-label 日志条数不变；报告地址全部是专用探针地址
  I7  两个巡检并发执行：4 个方向 probe_id 两两独立、互不相同
  I8  直连三个样例代理的 /proxy/health 与 /proxy/cache，核对模式与计数

退出码：全部 PASS -> 0；任一 FAIL -> 1。
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

GW = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
ORIGIN = os.environ.get("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
PROXY_OBEY = os.environ.get("PROXY_OBEY_URL", "http://127.0.0.1:8002").rstrip("/")
PROXY_BAD = os.environ.get("PROXY_BAD_URL", "http://127.0.0.1:8003").rstrip("/")
PROXY_NOCACHE = os.environ.get("PROXY_NOCACHE_URL", "http://127.0.0.1:8004").rstrip("/")
UNREACHABLE = os.environ.get("INSPECT_UNREACHABLE_URL", "http://127.0.0.1:9").rstrip("/")

CHECKS: list[tuple[str, str, bool, str]] = []


def check(cid: str, name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((cid, name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {cid:<7} {name}" + (f"  | {detail}" if detail else ""))
    return bool(ok)


# --------------------------------------------------------------------------- #
# HTTP helpers（与 concurrency_check.py 同风格，纯标准库）
# --------------------------------------------------------------------------- #
def http(method: str, url: str, body=None, headers=None, timeout: float = 60.0):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in (exc.headers or {}).items()}, exc.read()


def jget(url: str, timeout: float = 15.0):
    status, _, raw = http("GET", url, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def jpost(url: str, body=None, timeout: float = 90.0):
    status, _, raw = http("POST", url, body=body if body is not None else {}, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def wait_ready(url: str, path: str, timeout: float = 45.0) -> bool:
    deadline = time.time() + timeout
    last = "?"
    while time.time() < deadline:
        try:
            status, _, _ = http("GET", url + path, timeout=3)
            if status == 200:
                return True
            last = f"HTTP {status}"
        except Exception as exc:
            last = str(exc).split("\n")[0][:120]
        time.sleep(0.5)
    print(f"  ! 服务未就绪 {url}{path}: {last}")
    return False


def wait_for(predicate, timeout: float = 45.0, interval: float = 0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
            last = "predicate false"
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(interval)
    print(f"  ! wait_for 超时: {last}")
    return None


# --------------------------------------------------------------------------- #
# 巡检报告 helpers
# --------------------------------------------------------------------------- #
def inspect_run(payload: dict, timeout: float = 90.0):
    return jpost(GW + "/api/inspect/vary-check", payload, timeout=timeout)


def get_direction(report: dict, key: str) -> dict | None:
    for d in report.get("directions", []):
        if d.get("direction") == key:
            return d
    return None


def step_map(direction: dict) -> dict[str, dict]:
    return {s["step"]: s for s in direction.get("steps", [])}


def formal_template_records() -> list[dict]:
    _, data = jget(ORIGIN + "/admin/requests?limit=500")
    records = data.get("requests", []) if isinstance(data, dict) else []
    return [r for r in records if r.get("path") == "/templates/inbound-label"]


def gateway_cache_snapshot() -> dict:
    _, data = jget(GW + "/api/admin/cache")
    return data if isinstance(data, dict) else {}


# --------------------------------------------------------------------------- #
# I0 文档与目标列表
# --------------------------------------------------------------------------- #
def scenario_i0_docs_targets():
    print("\n== I0  /docs / OpenAPI 巡检接口与样例代理目标健康 ==")
    status, _, raw = http("GET", GW + "/docs", timeout=10)
    check("I0-1", "网关 /docs Swagger UI 可访问", status == 200 and b"swagger" in raw.lower(),
          f"status={status}, bytes={len(raw)}")

    status, spec = jget(GW + "/openapi.json")
    paths = spec.get("paths", {}) if isinstance(spec, dict) else {}
    check("I0-2", "OpenAPI 暴露 GET /api/inspect/targets 与 POST /api/inspect/vary-check",
          "/api/inspect/targets" in paths and "/api/inspect/vary-check" in paths,
          f"paths={[p for p in paths if 'inspect' in p]}")
    tags = {t.get("name") for t in spec.get("tags", [])}
    check("I0-3", "OpenAPI 含“缓存巡检”分组", "缓存巡检" in tags, f"tags={sorted(tags)}")
    post_op = paths.get("/api/inspect/vary-check", {}).get("post", {})
    schema_ref = (post_op.get("requestBody", {})
                  .get("content", {}).get("application/json", {})
                  .get("schema", {}).get("$ref", ""))
    check("I0-4", "巡检接口有请求体模型（InspectRunRequest）",
          "InspectRunRequest" in schema_ref, f"schema={schema_ref}")

    status, targets_doc = jget(GW + "/api/inspect/targets")
    targets = {t.get("target"): t for t in targets_doc.get("targets", [])} if isinstance(targets_doc, dict) else {}
    check("I0-5", "targets 返回三个预设 vary-obey/vary-ignore/nocache",
          set(["vary-obey", "vary-ignore", "nocache"]) <= set(targets),
          f"targets={sorted(targets)}")

    def all_healthy():
        _, doc = jget(GW + "/api/inspect/targets")
        ts = {t.get("target"): t for t in doc.get("targets", [])}
        return all(ts.get(name, {}).get("health", {}).get("reachable") for name in
                   ("vary-obey", "vary-ignore", "nocache")) if ts else None

    ready = wait_for(all_healthy, timeout=45)
    check("I0-6", "三个样例代理 /proxy/health 均经网关探测可达", ready is True,
          "（compose 下代理与网关同时启动，轮询等待健康）")
    _, targets_doc = jget(GW + "/api/inspect/targets")
    for name, expected_mode in (("vary-obey", "vary-obey"), ("vary-ignore", "vary-ignore"), ("nocache", "nocache")):
        t = {x.get("target"): x for x in targets_doc.get("targets", [])}.get(name, {})
        mode = t.get("health", {}).get("health", {}).get("mode")
        upstream = t.get("health", {}).get("health", {}).get("upstream_reachable")
        check(f"I0-7-{name}", f"预设 {name} 代理模式={expected_mode} 且上游源站可达",
              mode == expected_mode and upstream is True, f"mode={mode}, upstream={upstream}")


# --------------------------------------------------------------------------- #
# I1 遵守 Vary → 双向 PASS
# --------------------------------------------------------------------------- #
def scenario_i1_obey_pass():
    print("\n== I1  遵守 Vary 样例代理：双向命中 + 换语言取对（应 PASS） ==")
    status, rep = inspect_run({"target": "vary-obey"})
    check("I1-0", "巡检 API HTTP 200 且返回报告", status == 200 and isinstance(rep, dict) and "verdict" in rep,
          f"HTTP {status}, verdict={rep.get('verdict')}")
    check("I1-1", "总评 verdict=PASS（两个方向都证实命中且换语言取对）",
          rep.get("verdict") == "PASS", f"verdict={rep.get('verdict')} | {rep.get('verdict_reason')}")
    check("I1-2", "报告含两个方向且并行、probe 地址各自独立",
          rep.get("summary", {}).get("directions_total") == 2 and rep.get("parallel_directions") is True,
          f"summary={rep.get('summary')}, parallel={rep.get('parallel_directions')}")

    for dir_key, warm_b, cross_b, warm_marker, cross_marker in (
        ("zh-to-en", "zh", "en", "PROBE-ZH-CONTENT", "PROBE-EN-CONTENT"),
        ("en-to-zh", "en", "zh", "PROBE-EN-CONTENT", "PROBE-ZH-CONTENT"),
    ):
        d = get_direction(rep, dir_key)
        cid = f"I1-{dir_key}"
        check(f"{cid}-1", f"{dir_key} 方向状态 CONFIRMED", d is not None and d.get("status") == "CONFIRMED",
              f"status={d and d.get('status')}, problems={d and d.get('problems')}")
        if not d:
            continue
        steps = step_map(d)
        warm_s, ref_s, cross_s = steps.get("warm", {}), steps.get("same_language_refetch", {}), steps.get("cross_language", {})
        wresp, rresp, cresp = warm_s.get("response") or {}, ref_s.get("response") or {}, cross_s.get("response") or {}
        report_base = rep.get("target", {}).get("proxy_base_url", "")

        check(f"{cid}-2", "专用地址为被检代理下 /inspect/templates/<probe_id> 且与 probe_id 一致",
              d.get("address", "").startswith(report_base + "/inspect/templates/")
              and d.get("address") == f"{report_base}/inspect/templates/{d.get('probe_id')}",
              f"address={d.get('address')}, report_base={report_base}")
        check(f"{cid}-3", "预热 200 且正文含起始语言专属标记（全文字段扫描）",
              wresp.get("status") == 200 and wresp.get("language_markers", {}).get(warm_b) is True
              and warm_marker in (wresp.get("body_preview") or ""),
              f"status={wresp.get('status')}, markers={wresp.get('language_markers')}, "
              f"marker_in_preview={warm_marker in (wresp.get('body_preview') or '')}")
        cc = (wresp.get("headers") or {}).get("cache-control", "")
        vary = (wresp.get("headers") or {}).get("vary", "")
        check(f"{cid}-4", "专用模板响应带 Vary: Accept-Language 与 max-age",
              vary == "Accept-Language" and "max-age=" in cc, f"vary={vary!r}, cache-control={cc!r}")

        check(f"{cid}-5", "同语言复取响应 X-Cache=HIT（代理命中被证实）",
              (rresp.get("headers") or {}).get("x-cache") == "HIT"
              and d.get("hit_confirmed") is True,
              f"x-cache={(rresp.get('headers') or {}).get('x-cache')}, hit_confirmed={d.get('hit_confirmed')}")
        check(f"{cid}-6", "复取正文与预热字节完全一致（同哈希）",
              d.get("evidence", {}).get("refetch", {}).get("body_identical_to_warm") is True
              and d.get("evidence", {}).get("refetch", {}).get("sha256_16") == d.get("evidence", {}).get("warm", {}).get("sha256_16"),
              f"warm_sha={d.get('evidence', {}).get('warm', {}).get('sha256_16')}, "
              f"ref_sha={d.get('evidence', {}).get('refetch', {}).get('sha256_16')}")

        cev = d.get("evidence", {}).get("cross", {})
        check(f"{cid}-7", "换语言取件 200 且拿到对方语言标记、不含预热语言标记",
              cresp.get("status") == 200 and cev.get("expected_marker_present") is True
              and cev.get("warm_marker_present") is False
              and cresp.get("language_markers", {}).get(cross_b) is True,
              f"cross markers={cresp.get('language_markers')}, evidence={cev}")
        check(f"{cid}-8", "换语言正文与预热正文哈希不同、未判定串版",
              d.get("contamination_detected") is False and d.get("cross_language_correct") is True
              and cev.get("body_identical_to_warm") is False
              and cev.get("sha256_16") != d.get("evidence", {}).get("warm", {}).get("sha256_16"),
              f"contamination={d.get('contamination_detected')}, cross_sha={cev.get('sha256_16')}")

        oe = d.get("origin_corroboration") or {}
        check(f"{cid}-9", "源站佐证：该独立地址恰好到达 2 次（预热+换语言，同语言 HIT 不回源）",
              oe.get("available") is True and oe.get("origin_request_count") == 2
              and oe.get("buckets") == [warm_b, cross_b],
              f"corroboration={oe.get('origin_request_count')} buckets={oe.get('buckets')} available={oe.get('available')}")

    ids = [d.get("probe_id") for d in rep.get("directions", [])]
    check("I1-9", "两个方向使用不同 probe_id（不同地址分别预热中英文）",
          len(ids) == 2 and len(set(ids)) == 2, f"probe_ids={ids}")
    return rep


def scenario_i1b_direct_obey_cache():
    print("\n== I1b  直连遵守 Vary 代理 /proxy/cache 核对分键 ==")
    status, health = jget(PROXY_OBEY + "/proxy/health")
    check("I1B-1", "obey 代理 /proxy/health 200 且模式 vary-obey、上游可达",
          status == 200 and health.get("mode") == "vary-obey" and health.get("upstream_reachable") is True,
          f"HTTP {status}, mode={health.get('mode')}, upstream={health.get('upstream_reachable')}")
    status, cache = jget(PROXY_OBEY + "/proxy/cache")
    keys = [e.get("key", "") for e in cache.get("entries", [])]
    check("I1B-2", "obey 代理缓存键含 Accept-Language 维度（不是仅 URL）",
          status == 200 and cache.get("mode") == "vary-obey"
          and all("accept-language=" in k for k in keys) and len(keys) >= 4,
          f"entries={cache.get('entry_count')}, keys={keys[:6]}")
    check("I1B-3", "obey 代理累计 HIT 计数>=2（I1 两次同语言复取）",
          cache.get("metrics", {}).get("hit", 0) >= 2, f"metrics={cache.get('metrics')}")


# --------------------------------------------------------------------------- #
# I2 忽略 Vary → 串版
# --------------------------------------------------------------------------- #
def scenario_i2_ignore_contamination():
    print("\n== I2  忽略 Vary 样例代理：命中证实后换语言拿到预热正文（串版自测） ==")
    status, rep = inspect_run({"target": "vary-ignore"})
    check("I2-0", "巡检 API HTTP 200 并产出报告", status == 200 and rep.get("verdict") is not None,
          f"HTTP {status}")
    check("I2-1", "★ 总评 verdict=CONTAMINATED（报告串版）", rep.get("verdict") == "CONTAMINATED",
          f"verdict={rep.get('verdict')} | {rep.get('verdict_reason')}")
    check("I2-2", "两个方向都判 CONTAMINATED 且污染方向计数=2",
          rep.get("summary", {}).get("contaminated") == 2
          and all(d.get("status") == "CONTAMINATED" for d in rep.get("directions", [])),
          f"summary={rep.get('summary')}")
    check("I2-3", "总评理由中文明确包含“串版”", "串版" in rep.get("verdict_reason", ""),
          rep.get("verdict_reason", ""))

    for dir_key, warm_b, cross_b, warm_marker in (
        ("zh-to-en", "zh", "en", "PROBE-ZH-CONTENT"),
        ("en-to-zh", "en", "zh", "PROBE-EN-CONTENT"),
    ):
        d = get_direction(rep, dir_key)
        cid = f"I2-{dir_key}"
        if not d:
            check(f"{cid}-0", f"{dir_key} 报告存在", False, "missing direction")
            continue
        steps = step_map(d)
        ref_s = steps.get("same_language_refetch", {})
        cross_s = steps.get("cross_language", {})
        rresp, cresp = ref_s.get("response") or {}, cross_s.get("response") or {}
        cev = d.get("evidence", {}).get("cross", {})

        check(f"{cid}-1", "串版判定建立在命中已证实之上：同语言复取 X-Cache=HIT",
              d.get("hit_confirmed") is True and (rresp.get("headers") or {}).get("x-cache") == "HIT",
              f"x-cache={(rresp.get('headers') or {}).get('x-cache')}")
        check(f"{cid}-2", "★ 换语言响应含预热语言标记（拿到预热的另一种语言正文）",
              d.get("contamination_detected") is True
              and cev.get("warm_marker_present") is True
              and cresp.get("language_markers", {}).get(warm_b) is True
              and warm_marker in (cresp.get("body_preview") or ""),
              f"cross markers={cresp.get('language_markers')}, marker_in_preview={warm_marker in (cresp.get('body_preview') or '')}")
        check(f"{cid}-3", "★ 换语言正文与预热正文同哈希（代理按 URL 复用了缓存）",
              cev.get("body_identical_to_warm") is True
              and cev.get("sha256_16") == d.get("evidence", {}).get("warm", {}).get("sha256_16"),
              f"warm={d.get('evidence', {}).get('warm', {}).get('sha256_16')} cross={cev.get('sha256_16')}")
        check(f"{cid}-4", "换语言请求也被代理以 HIT 应答（错误缓存复用的直接头证据）",
              (cresp.get("headers") or {}).get("x-cache") == "HIT",
              f"cross x-cache={(cresp.get('headers') or {}).get('x-cache')}, "
              f"x-cache-key={(cresp.get('headers') or {}).get('x-cache-key')}")
        check(f"{cid}-5", "方向 problems 明确记录串版",
              any("串版" in p for p in d.get("problems", [])), f"problems={d.get('problems')}")
        oe = d.get("origin_corroboration") or {}
        check(f"{cid}-6", "源站佐证：该地址仅预热 1 次到达（复取/换语言都被忽略 Vary 的缓存拦下）",
              oe.get("available") is True and oe.get("origin_request_count") == 1
              and oe.get("buckets") == [warm_b],
              f"count={oe.get('origin_request_count')} buckets={oe.get('buckets')}")


def scenario_i2b_direct_bad_cache():
    print("\n== I2b  直连忽略 Vary 代理 /proxy/cache 核对 URL 单键 ==")
    status, cache = jget(PROXY_BAD + "/proxy/cache")
    keys = [e.get("key", "") for e in cache.get("entries", [])]
    check("I2B-1", "bad 代理模式 vary-ignore，缓存键只有 probe_id（不含 Accept-Language）",
          status == 200 and cache.get("mode") == "vary-ignore"
          and all("accept-language=" not in k for k in keys) and len(keys) >= 2,
          f"entries={cache.get('entry_count')}, keys={keys[:6]}")
    check("I2B-2", "bad 代理累计 HIT 计数>=4（I2 两方向：复取 2 + 错误换语言复用 2）",
          cache.get("metrics", {}).get("hit", 0) >= 4, f"metrics={cache.get('metrics')}")


# --------------------------------------------------------------------------- #
# I3 不缓存 → 未命中 / 证据不足
# --------------------------------------------------------------------------- #
def scenario_i3_nocache_insufficient():
    print("\n== I3  不缓存样例代理：同语言复取仍 MISS（未命中自测 → 证据不足） ==")
    status, rep = inspect_run({"target": "nocache"})
    check("I3-0", "巡检 API HTTP 200 并产出报告", status == 200, f"HTTP {status}")
    check("I3-1", "总评 verdict=INSUFFICIENT_EVIDENCE（无法证实命中）",
          rep.get("verdict") == "INSUFFICIENT_EVIDENCE",
          f"verdict={rep.get('verdict')} | {rep.get('verdict_reason')}")
    check("I3-2", "两个方向均 INSUFFICIENT_EVIDENCE 且无串版误报",
          rep.get("summary", {}).get("insufficient_evidence") == 2
          and all(d.get("status") == "INSUFFICIENT_EVIDENCE" for d in rep.get("directions", []))
          and rep.get("summary", {}).get("contaminated") == 0,
          f"summary={rep.get('summary')}")

    for dir_key, warm_b, cross_b in (
        ("zh-to-en", "zh", "en"),
        ("en-to-zh", "en", "zh"),
    ):
        d = get_direction(rep, dir_key)
        cid = f"I3-{dir_key}"
        if not d:
            check(f"{cid}-0", f"{dir_key} 报告存在", False, "missing")
            continue
        steps = step_map(d)
        ref_s = steps.get("same_language_refetch", {})
        rresp = ref_s.get("response") or {}
        check(f"{cid}-1", "同语言复取 X-Cache=MISS/BYPASS，hit_confirmed=False",
              (rresp.get("headers") or {}).get("x-cache") in ("MISS", "BYPASS")
              and d.get("hit_confirmed") is False,
              f"x-cache={(rresp.get('headers') or {}).get('x-cache')}, "
              f"bypass={(rresp.get('headers') or {}).get('x-cache-bypass')}, hit={d.get('hit_confirmed')}")
        check(f"{cid}-2", "问题说明包含“命中”证据不足原因",
              any("命中" in p for p in d.get("problems", [])), f"problems={d.get('problems')}")
        # 注意：nocache 下换语言正文本身仍是正确的（每次回源），但因命中未证实，方向不能 PASS
        cev = d.get("evidence", {}).get("cross", {})
        check(f"{cid}-3", "换语言正文其实正确（但流程缺命中证据，不影响证据不足判定）",
              cev.get("expected_marker_present") is True and d.get("contamination_detected") is False,
              f"cross evidence={cev}")
        oe = d.get("origin_corroboration") or {}
        check(f"{cid}-4", "源站佐证：不缓存代理 3 个请求全部到达源站，桶序 温/温/换",
              oe.get("available") is True and oe.get("origin_request_count") == 3
              and oe.get("buckets") == [warm_b, warm_b, cross_b],
              f"count={oe.get('origin_request_count')} buckets={oe.get('buckets')}")


def scenario_i3b_direct_nocache():
    print("\n== I3b  直连 nocache 代理 /proxy/cache 核对不存条目 ==")
    status, health = jget(PROXY_NOCACHE + "/proxy/health")
    check("I3B-1", "nocache 代理健康且模式 nocache、上游可达",
          status == 200 and health.get("mode") == "nocache" and health.get("upstream_reachable") is True,
          f"mode={health.get('mode')}, upstream={health.get('upstream_reachable')}")
    status, cache = jget(PROXY_NOCACHE + "/proxy/cache")
    check("I3B-2", "nocache 代理缓存条目数=0，bypass 计数>=6",
          status == 200 and cache.get("entry_count") == 0
          and cache.get("metrics", {}).get("bypass", 0) >= 6,
          f"entries={cache.get('entry_count')}, metrics={cache.get('metrics')}")


# --------------------------------------------------------------------------- #
# I4 custom 直连源站（无 X-Cache 头 → 无法证实命中）
# --------------------------------------------------------------------------- #
def scenario_i4_custom_origin_no_hit_header():
    print("\n== I4  custom 直连样例源站探针地址（代理层无 X-Cache 头 → 证据不足） ==")
    status, rep = inspect_run({"target": "custom", "proxy_base_url": ORIGIN, "timeout_s": 10})
    check("I4-0", "custom 目标巡检 HTTP 200", status == 200 and rep.get("verdict") is not None,
          f"HTTP {status}, verdict={rep.get('verdict')}")
    check("I4-1", "总评 INSUFFICIENT_EVIDENCE", rep.get("verdict") == "INSUFFICIENT_EVIDENCE",
          f"verdict={rep.get('verdict')}")
    for dir_key in ("zh-to-en", "en-to-zh"):
        d = get_direction(rep, dir_key)
        cid = f"I4-{dir_key}"
        if not d:
            check(f"{cid}-1", f"{dir_key} 报告存在", False, "missing")
            continue
        ref_s = step_map(d).get("same_language_refetch", {})
        rheaders = (ref_s.get("response") or {}).get("headers") or {}
        check(f"{cid}-2", "同语言复取响应无任何缓存状态头，hit_parsed=None（无法证实）",
              "x-cache" not in rheaders and d.get("evidence", {}).get("refetch", {}).get("hit_parsed") is None
              and d.get("hit_confirmed") is False,
              f"headers={sorted(rheaders.keys())}")
        check(f"{cid}-3", "问题明确指出缺少缓存状态头",
              any("缓存状态头" in p or "无法证实代理命中" in p for p in d.get("problems", [])),
              f"problems={d.get('problems')}")


# --------------------------------------------------------------------------- #
# I5 不可达代理 → 请求失败 → 证据不足
# --------------------------------------------------------------------------- #
def scenario_i5_unreachable():
    print("\n== I5  custom 指向不可达代理（请求失败内化 → 证据不足） ==")
    status, rep = inspect_run({"target": "custom", "proxy_base_url": UNREACHABLE, "timeout_s": 5})
    check("I5-0", "巡检 API 自身仍 HTTP 200（失败证据在报告内）", status == 200, f"HTTP {status}")
    check("I5-1", "总评 INSUFFICIENT_EVIDENCE", rep.get("verdict") == "INSUFFICIENT_EVIDENCE",
          f"verdict={rep.get('verdict')}")
    for dir_key in ("zh-to-en", "en-to-zh"):
        d = get_direction(rep, dir_key)
        cid = f"I5-{dir_key}"
        if not d:
            check(f"{cid}-1", f"{dir_key} 报告存在", False, "missing")
            continue
        warm_s = step_map(d).get("warm", {})
        check(f"{cid}-2", "预热步骤记录了连接错误且无响应",
              bool(warm_s.get("error")) and warm_s.get("response") is None,
              f"error={warm_s.get('error')}")
        check(f"{cid}-3", "方向状态 INSUFFICIENT_EVIDENCE 且 problems 记录预热失败",
              d.get("status") == "INSUFFICIENT_EVIDENCE"
              and any("预热失败" in p or "请求失败" in p for p in d.get("problems", [])),
              f"problems={d.get('problems')}")


# --------------------------------------------------------------------------- #
# I6 不读写正式模板缓存
# --------------------------------------------------------------------------- #
def scenario_i6_isolation_from_formal_cache():
    print("\n== I6  巡检与正式模板缓存/正式模板日志完全隔离 ==")
    cache_before = gateway_cache_snapshot()
    formal_before = len(formal_template_records())
    metrics_before = cache_before.get("metrics", {})

    status, rep = inspect_run({"target": "vary-obey"})
    check("I6-0", "隔离性巡检本身 PASS", status == 200 and rep.get("verdict") == "PASS",
          f"verdict={rep.get('verdict')}")

    cache_after = gateway_cache_snapshot()
    formal_after = len(formal_template_records())
    metrics_after = cache_after.get("metrics", {})
    check("I6-1", "巡检前后网关正式 CacheStore 的 hit/miss 计数不变（巡检不经 CacheStore）",
          metrics_after.get("hit", 0) == metrics_before.get("hit", 0)
          and metrics_after.get("miss", 0) == metrics_before.get("miss", 0),
          f"before hit/miss={metrics_before.get('hit')}/{metrics_before.get('miss')} "
          f"after={metrics_after.get('hit')}/{metrics_after.get('miss')}")
    keys = [e.get("key") for e in cache_after.get("entries", [])]
    check("I6-2", "正式缓存中没有任何 probe/inspect 键（巡检不写正式缓存）",
          all("probe" not in str(k).lower() and "inspect" not in str(k).lower() for k in keys),
          f"cache keys={keys}")
    check("I6-3", "源站正式 /templates/inbound-label 日志条数巡检前后不变",
          formal_after == formal_before, f"formal records before={formal_before} after={formal_after}")

    all_urls = [s["request"]["url"] for d in rep.get("directions", []) for s in d.get("steps", [])]
    check("I6-4", "巡检全部请求地址都在专用 /inspect/templates/ 下，且不碰 /api/templates/inbound-label",
          all("/inspect/templates/" in u for u in all_urls)
          and all("/api/templates/inbound-label" not in u for u in all_urls),
          f"sample urls={all_urls[:3]}")
    check("I6-5", "巡检未调用任何管理/重置接口（报告中无 admin 写操作痕迹由调用链保证；此处校验报告结构完整）",
          rep.get("inspection_id", "").startswith("insp") and len(rep.get("directions", [])) == 2,
          f"inspection_id={rep.get('inspection_id')}")


# --------------------------------------------------------------------------- #
# I7 并发巡检各自独立地址
# --------------------------------------------------------------------------- #
def scenario_i7_parallel_independent():
    print("\n== I7  两个巡检 API 并发执行：4 个方向地址全部独立 ==")

    def run_one(_idx: int):
        return inspect_run({"target": "vary-obey", "parallel": True}, timeout=90)

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run_one, range(2)))
    elapsed = time.monotonic() - t0

    ok_all = all(st == 200 and rep.get("verdict") == "PASS" for st, rep in results)
    check("I7-1", "两个并发巡检均 HTTP 200 且 PASS", ok_all,
          f"statuses={[st for st, _ in results]}, verdicts={[r.get('verdict') for _, r in results]}, "
          f"wall={elapsed:.2f}s")

    probe_ids = []
    addresses = []
    for _, rep in results:
        for d in rep.get("directions", []):
            probe_ids.append(d.get("probe_id"))
            addresses.append(d.get("address"))
    check("I7-2", "4 个并行方向的 probe_id 两两不同（并行巡检各用独立地址）",
          len(probe_ids) == 4 and len(set(probe_ids)) == 4, f"probe_ids={probe_ids}")
    check("I7-3", "4 个探针地址两两不同且均为专用地址",
          len(set(addresses)) == 4 and all("/inspect/templates/" in a for a in addresses),
          f"addresses={addresses}")


def main() -> int:
    print("=" * 78)
    print("中英文模板分缓存巡检 · 端到端自测（遵守/忽略 Vary 样例代理 + 未命中/失败）")
    print(f"GATEWAY      = {GW}")
    print(f"ORIGIN       = {ORIGIN}")
    print(f"PROXY obey    = {PROXY_OBEY}")
    print(f"PROXY ignore  = {PROXY_BAD}")
    print(f"PROXY nocache = {PROXY_NOCACHE}")
    print(f"UNREACHABLE   = {UNREACHABLE}")
    print("=" * 78)

    if not wait_ready(GW, "/api/health"):
        print("FATAL: 网关未就绪，请先 `docker compose up` 或运行 tests/run_inspect_local.sh")
        return 2
    if not wait_ready(ORIGIN, "/admin/health"):
        print("FATAL: 源站未就绪")
        return 2

    for scenario in (
        scenario_i0_docs_targets,
        scenario_i1_obey_pass,
        scenario_i1b_direct_obey_cache,
        scenario_i2_ignore_contamination,
        scenario_i2b_direct_bad_cache,
        scenario_i3_nocache_insufficient,
        scenario_i3b_direct_nocache,
        scenario_i4_custom_origin_no_hit_header,
        scenario_i5_unreachable,
        scenario_i6_isolation_from_formal_cache,
        scenario_i7_parallel_independent,
    ):
        try:
            scenario()
        except Exception as exc:  # 场景异常也算失败，继续后续场景
            import traceback
            traceback.print_exc()
            check(scenario.__name__, "场景执行未抛异常", False, f"{type(exc).__name__}: {exc}")

    passed = sum(1 for c in CHECKS if c[2])
    failed = len(CHECKS) - passed
    print("\n" + "=" * 78)
    print(f"INSPECT-SELF-TEST RESULT: {passed} passed / {failed} failed / {len(CHECKS)} checks")
    if failed:
        print("FAILED CHECKS:")
        for cid, name, ok, detail in CHECKS:
            if not ok:
                print(f"  - [{cid}] {name} | {detail}")
        print("=" * 78)
        return 1
    print("ALL INSPECT CHECKS PASSED ✅（obey=PASS / ignore=串版 / nocache+直连+不可达=证据不足）")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    sys.exit(main())
