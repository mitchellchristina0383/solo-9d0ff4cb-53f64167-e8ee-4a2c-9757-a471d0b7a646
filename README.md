# 库房打印终端 · 入库标签模板网关（FastAPI + Docker Compose）

库房打印终端经网关下载入库标签模板。同一个模板地址
`GET /api/templates/inbound-label` 起初对应**公版**模板；在 `/docs` 一键换版后，
源站按 `Accept-Language` 返回**中文 / 英文**分版。网关严格遵守源站的
`Vary: Accept-Language` 与 `Cache-Control: max-age`，过期用 `ETag` 复验，
同一语言的并发复验在网关内**单飞**（源站只收到一次请求），并通过**缓存代次**
保证两条竞态不变量：

1. 收到 304 时，只续用**发起复验那一刻选中的正文**；
2. 换版后迟到的复验答复（无论 304 还是 200）都**不能回写缓存**，
   另一种语言的请求也绝不会共用其它语言的模板正文。

> **本次新增：中英文分缓存巡检 API（值班员接入共享 HTTP 缓存前的核对工具）。**
> `POST /api/inspect/vary-check` 经三个内置**样例代理**（遵守 Vary / 忽略 Vary / 不缓存，
> 由 Docker Compose 一并启动）访问**专用探针模板地址** `/inspect/templates/{probe_id}`
> （响应带 `Vary: Accept-Language` 与 `max-age`），用每方向独立的地址完成
> “中文/英文分别预热 → 同语言复取证实 `X-Cache: HIT` → 换语言取对”的双向巡检：
> 遵守 Vary 的代理判 **PASS**，忽略 Vary 的代理被当场抓到**串版（CONTAMINATED）**，
> 请求失败或无法证实命中判 **INSUFFICIENT_EVIDENCE（证据不足）**。
> 巡检链路与正式模板缓存完全隔离，详见[第 8 节](#8-中英文分版缓存巡检-api本次新增)。

---

## 1. 架构与数据流

```
库房打印终端 / 浏览器 / 自测脚本
        │  GET /api/templates/inbound-label
        │  Accept-Language: zh-CN | en-US | (空)
        ▼
┌──────────────────────────────────────────────┐
│  gateway  (FastAPI, 单 worker, :8000)         │
│  ┌──────────────────────────────────────────┐ │
│  │ CacheStore（按语言桶 zh/en/default 分键）  │ │
│  │  fresh HIT / stale ETag 复验 / 单飞 Future│ │
│  │  304 正文快照 + generation 代次提交校验     │ │
│  └───────────────┬──────────────────────────┘ │
│                  │ httpx (AsyncClient)         │
└──────────────────┼────────────────────────────┘
                   │  GET /templates/inbound-label
                   │  Accept-Language + If-None-Match
                   ▼
┌──────────────────────────────────────────────┐
│  origin  样例源站 (FastAPI, :8001)            │
│  · 内容协商：public 模式全返公版；             │
│    i18n 模式 zh→中文、en→英文、其余→公版兜底  │
│  · 每版稳定 ETag ("pub-1"/"zh-2" …)           │
│  · 响应头 Vary: Accept-Language                │
│  · Cache-Control: max-age=<可配>              │
│  · 304 条件复验；慢延迟 + 确定性闸门(gate)     │
│  · /admin/* 换版、发版、慢回包、请求日志       │
└──────────────────────────────────────────────┘
```

两个服务都是 FastAPI；`docker-compose.yml` 编排 `origin`、`gateway` 两个常驻服务，
以及一个 `test` profile 下的一次性 `selftest` 容器。

### 关键竞态是怎么被代码封死的

缓存条目 `Entry` 以**语言归一化桶**为键（`gateway/app/lang.py` 与
`origin/app/negotiation.py` 同一份契约：`zh* → zh`、`en* → en`、其余/缺省 →
`default`）。核心逻辑在 `gateway/app/cache.py`：

- **分语言隔离**：缓存键含语言桶，`zh` 条目永远不会被 `en` 请求读到；
  网关响应同样带 `Vary: Accept-Language` 与 `X-Cache-Key` 便于核对。
- **同语言单飞**：条目过期后，第一个请求成为 leader，把一个
  `asyncio.Future` 挂到 `entry.inflight`；同键并发请求直接 `await` 同一个
  Future（计数 `joined_singleflight`、快照里的 `waiters` 可观测）。
  leader 回源只发一次带 `If-None-Match` 的复验请求。
- **304 只用发起时正文**：进入复验时立即快照
  `selected_body = entry.body`、`selected_etag = entry.etag`；
  收到 304 后只把这个快照续期写回（`entry.body = selected_body`），
  不重新读取可能已被换版流程改动/摘除的条目。
- **代次防迟到回灌**：每次换版/清缓存都对条目 `generation += 1` 并从字典摘除
  （`CacheStore.clear / invalidate_all`）。复验返回时若
  `entry.generation != 发起时 gen`，提交一律丢弃并计入
  `commit_rejected_generation`，响应头给出
  `X-Cache: REVALIDATED_304_GENERATION_REJECTED` /
  `REVALIDATED_200_GENERATION_REJECTED` 与 `X-Cache-Commit: rejected`。
  发起请求的调用方仍拿到它该得的响应（304 场景是发起时选中的旧正文，
  200 场景是源站刚返回的新正文），但缓存里不会留下任何迟到内容——
  公版因此不可能被迟到复验重新灌回 `default` 键。

> 单飞范围是**单个网关进程的事件循环**，所以 Compose 中网关固定
> `--workers 1`（Dockerfile 内有注释）。多副本水平扩展的方案见文末未完成项。

---

## 2. 目录结构

```
/workspace
├── docker-compose.yml            # 编排 origin / 3 个 Vary 样例代理 / gateway / selftest(profile=test)
├── .gitignore
├── README.md                     # 本文档（实现 + 实测结果 + 未完成项）
├── origin/                       # 本地 HTTP 样例源站（FastAPI）
│   ├── Dockerfile
│   ├── requirements.txt          # fastapi / uvicorn
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # 正式模板协商/ETag/304/max-age/换版/闸门/日志
│       │                         #   + ★ 巡检专用探针 /inspect/templates/{probe_id} 与探针日志
│       └── negotiation.py        # Accept-Language 归一化契约
├── sample_proxy/                 # ★ Vary 样例缓存代理（同一镜像，PROXY_MODE 三角色）
│   ├── Dockerfile                # 容器内固定监听 8002；compose 映射宿主 8002/8003/8004
│   ├── requirements.txt          # fastapi / uvicorn / httpx（钉版与其余服务一致）
│   ├── .dockerignore
│   └── app/
│       └── main.py               # vary-obey(按 AL 分键) / vary-ignore(仅 URL 键→串版) / nocache
├── gateway/                      # 标签模板下载网关（FastAPI）
│   ├── Dockerfile                # 单 worker（单飞前提）
│   ├── requirements.txt          # fastapi / uvicorn / httpx（版本与实测一致）
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # /api/templates/... 与全部 /api/admin/*、★ /api/inspect/*、/ 控制台
│       ├── cache.py              # ★ 分桶缓存 / 单飞 / 304 快照 / generation 代次
│       ├── inspect.py            # ★ 巡检引擎：三步协议 / 双向并行 / PASS·串版·证据不足判定 / 源站佐证
│       ├── lang.py               # 语言桶归一化
│       ├── origin_client.py       # httpx 异步源站客户端
│       ├── config.py              # 环境变量配置（含三个巡检代理预设地址）
│       └── console.html           # 零外部依赖的中文运维控制台（/ 路径，含巡检面板）
└── tests/
    ├── Dockerfile                # selftest 镜像（仅标准库脚本，COPY 两个检查脚本）
    ├── concurrency_check.py     # ★ 74 项端到端断言（确定性闸门同步）
    ├── inspect_check.py         # ★ 86 项巡检断言（PASS/串版/未命中/失败/隔离/并行独立地址）
    ├── run_local.sh             # 无 Docker 时一键起 origin+gateway 跑 74 项并发自测
    ├── run_inspect_local.sh     # ★ 无 Docker 时起 origin+gateway+3 代理跑 86 项巡检自测
    ├── .dockerignore
    └── results/
        ├── self-test-output.txt  # 正式复现运行：74/74（本轮改动后重新执行落盘）
        ├── repeat-run-1.txt      # 稳定性复跑 1（基线代码）：74/74
        ├── repeat-run-2.txt     # 稳定性复跑 2（基线代码）：74/74
        ├── repeat-run-3-post-inspect.txt  # ★ 加入巡检改动后再次复跑：74/74
        ├── inspect-self-test-output.txt  # ★ 巡检正式运行：86/86
        ├── inspect-repeat-run-1.txt      # ★ 巡检稳定性复跑：86/86
        └── inspect-manual-walkthrough.txt # ★ /docs 等价 curl 手工走查（含原始 curl 串版复现）
```

---

## 3. 启动方式

### 3.1 推荐：Docker Compose

```bash
# 在仓库根目录
docker compose up --build          # 前台启动；或  docker compose up -d --build
```

启动后：

| 地址 | 用途 |
|---|---|
| http://localhost:8000/docs | **网关 Swagger UI**：取模板、换版、慢回包、**缓存巡检（“缓存巡检”标签）** 全部可 Try it out |
| http://localhost:8000/ | 零依赖中文运维控制台（同样可完成全部操作，含⑥巡检面板，自动刷新缓存/日志） |
| http://localhost:8000/openapi.json | OpenAPI 描述（18 个业务/页面路径，含 2 个 `/api/inspect/*`） |
| http://localhost:8001/docs | 样例源站自己的 Swagger（观测协商/ETag/闸门/**巡检探针**接口） |
| http://localhost:8001/admin/state | 源站模式、版本、max-age、闸门、计数（含探针计数） |
| http://localhost:8002/docs | **样例代理 A：遵守 Vary**（`PROXY_MODE=vary-obey`），巡检应判 PASS；`/proxy/cache` 可看分键 |
| http://localhost:8003/docs | **样例代理 B：忽略 Vary**（`PROXY_MODE=vary-ignore`），巡检应判串版 CONTAMINATED |
| http://localhost:8004/docs | **样例代理 C：不缓存**（`PROXY_MODE=nocache`），巡检应判证据不足 |

停止：`docker compose down`。

运行内置并发自测（一次性容器，结果直接打印）：

```bash
docker compose --profile test run --rm selftest          # 74 项换版并发复验断言
docker compose --profile test run --rm inspect-selftest # 86 项语言分版巡检断言（串版+未命中+隔离）
```

### 3.2 本机无 Docker 复现（本沙箱就是这样验证的）

需要 Python 3.11+ 与 `fastapi==0.115.6 uvicorn[standard]==0.34.0 httpx==0.28.1`
（可用 `uv venv`/`pip install -r gateway/requirements.txt`，三份 requirements 钉版一致），然后：

```bash
# 原有 74 项并发自测：自动起 :8001 origin 与 :8000 gateway
PYTHON=/path/to/python bash tests/run_local.sh
# 脚本会等待健康检查、运行 74 项自测，输出同时写入 tests/results/self-test-output.txt

# 本次新增 86 项巡检自测：自动起 origin + gateway + 三个样例代理（:8002/8003/8004）
PYTHON=/path/to/python bash tests/run_inspect_local.sh
# 输出写入 tests/results/inspect-self-test-output.txt，退出码即巡检自测结果
```

也可以手动起各进程后直接 `python tests/concurrency_check.py` /
`python tests/inspect_check.py`（地址可用 `GATEWAY_BASE_URL` / `ORIGIN_BASE_URL` /
`PROXY_OBEY_URL` / `PROXY_BAD_URL` / `PROXY_NOCACHE_URL` 覆盖）。

---

## 4. 在 /docs 上的操作脚本（等价 curl）

**① 取模板**——打开 `GET /api/templates/inbound-label`，在
`Accept-Language` 头参数里填 `zh-CN` / `en-US` / 留空：

```bash
curl -i http://localhost:8000/api/templates/inbound-label \
     -H 'Accept-Language: zh-CN'
# 关键响应头：
#   X-Cache: MISS | HIT | REVALIDATED_304 | REVALIDATED_200 | *_GENERATION_REJECTED | STALE_FALLBACK
#   X-Cache-Key: zh | en | default
#   X-Cache-Commit: committed | rejected | none
#   ETag: "zh-1"     Vary: Accept-Language
```

**② 换版**——`POST /api/admin/switch-mode`：

```bash
# 初始公版模式（任何语言都返回 PUBLIC-TEMPLATE-v1）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"public"}'

# 换成中英文分版（同时令网关缓存代次失效、摘除旧条目）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"i18n"}'

# 换版同时发布新版本（可只传需要的变体）
curl -X POST http://localhost:8000/api/admin/switch-mode -H 'Content-Type: application/json' \
     -d '{"mode":"i18n","public_version":2,"zh_version":2,"en_version":1}'

# 或只发布某语言新版本（对应缓存桶温和置过期，下次请求走 ETag 复验拿 200 新正文）
curl -X POST http://localhost:8000/api/admin/publish \
     -H 'Content-Type: application/json' -d '{"variant":"zh","version":2}'
```

**③ 模拟源站慢回包**——两种手段：

```bash
# 固定延迟：每个模板请求 sleep delay_ms（端到端可测耗时）
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":0}'      # 关闭

# 确定性闸门：武装后模板请求在源站挂起（用于并发复验同步），释放后才应答
curl -X POST http://localhost:8000/api/admin/origin/gate/arm
# ... 此时发并发请求 / 换版 ...
curl -X POST http://localhost:8000/api/admin/origin/gate/release
```

**④ 语言分版缓存巡检**——在 `/docs` 打开 `POST /api/inspect/vary-check`，
或等价 curl（详细判定与实测见[第 8 节](#8-中英文分版缓存巡检-api本次新增)）：

```bash
# 先看三个内置样例代理预设的健康/模式
curl -s http://localhost:8000/api/inspect/targets | python -m json.tool

# 遵守 Vary 的样例代理 -> 期望 "verdict": "PASS"（两方向均 HIT 证实 + 换语言取对）
curl -s -X POST http://localhost:8000/api/inspect/vary-check \
     -H 'Content-Type: application/json' -d '{"target":"vary-obey"}'

# 忽略 Vary 的样例代理 -> 期望 "verdict": "CONTAMINATED"（报告串版证据）
curl -s -X POST http://localhost:8000/api/inspect/vary-check \
     -H 'Content-Type: application/json' -d '{"target":"vary-ignore"}'

# 不缓存代理 -> 期望 "verdict": "INSUFFICIENT_EVIDENCE"（同语言复取仍是 MISS）
curl -s -X POST http://localhost:8000/api/inspect/vary-check \
     -H 'Content-Type: application/json' -d '{"target":"nocache"}'

# 也可检任意代理/缓存：target=custom + proxy_base_url（例如直连源站 = 无 X-Cache 头）
curl -s -X POST http://localhost:8000/api/inspect/vary-check \
     -H 'Content-Type: application/json' \
     -d '{"target":"custom","proxy_base_url":"http://localhost:8001"}'
```

观测与重置：

```bash
curl http://localhost:8000/api/admin/cache            # 缓存条目/状态/代次/metrics
curl http://localhost:8000/api/admin/origin/requests   # 源站请求日志（seq/桶/INM/304|200/pending）
curl -X POST http://localhost:8000/api/admin/cache/expire -H 'Content-Type: application/json' -d '{"key":"zh"}'
# key 也接受别名："public"/"pub" 映射到 default 公版桶，"zh-CN"/"en-US" 等按归一化映射
curl -X POST http://localhost:8000/api/admin/reset     # 一键回到公版 v1 初始态并清空缓存
```

---

## 5. 自测方案与实测结果

### 5.1 自测如何做到确定性

`tests/concurrency_check.py` 纯标准库、黑盒 HTTP，共 **74 条断言**，分 7 组。
并发场景不靠 sleep 猜时序，而是用源站**闸门**同步：武装闸门 → 屏障同时发起 N 个
并发请求 → 轮询 `/admin/requests` 直到源站出现 1 条 `pending` 记录（单飞 leader
已挂在闸门上）→ 断言源站请求数/INM/网关 waiters → 在挂起期间执行换版 →
释放闸门 → 收集全部响应并核对缓存快照与计数。每个场景开头先
`POST /api/admin/reset`，可重复执行。

| 组别 | 断言数 | 覆盖的需求点 |
|---|---:|---|
| DOCS | 4 | `/docs` 200、OpenAPI 13 个关键路径齐全、模板接口声明 Accept-Language 参数、中文控制台 200 |
| S0 公版预热 | 6 | 初始公版正文/ETag/Vary；MISS→HIT；max-age 内源站仅 1 次 |
| S1 语言隔离与换版 | 14 | switch-mode 生效并失效缓存；zh-CN/zh-TW→中文桶，en-US/en-GB→英文桶，fr-FR→公版兜底；三正文标记互不含、字节两两不同；快照三键独立；各语言仅首次回源 |
| S2 过期+304+6 并发单飞 | 16 | 真实 `max-age=2` 等待 2.3s 自然过期；6 并发只产生 **1** 个源站请求（INM `"zh-1"`）；快照 `waiters=5`；6 响应同为 `REVALIDATED_304/committed` 且正文唯一；源站终态 304（闸门等待 453ms）；`joined_singleflight` 增量 5；续期后 TTL≈1.79s 且再请求 HIT |
| S3 迟到 304 不回灌公版 | 17 | 公版复验 seq=2（INM `"pub-1"`）挂起期间换 i18n（公版版本不变）→ 缓存 `keys=[]`；释放后源站 304；发起方拿到发起时正文 PUB-v1，响应为 `..._GENERATION_REJECTED/rejected`；缓存仍无 default；代次拦截计数 +1；新请求 seq=3 无 INM 完整回源 MISS |
| S4 换版发公版 v2 + 4 并发 | 13 | 4 并发仅 1 个源站请求；换版并发布 `public_version=2`；迟到答复为 **200 且 version=2**；4 个调用方共享 `REVALIDATED_200_GENERATION_REJECTED`；缓存保持空、拦截 +1、单飞加入 +3；之后新请求 MISS 拿到 `"pub-2"`；源站恰有 2 条 default 记录（旧 INM 复验 + 无 INM 新请求）；中文桶仍 ZH-v1 且与 PUB-v2 隔离 |
| S5 慢回包旋钮 | 4 | 经网关设 700ms 延迟，实测请求耗时 **0.70s** 且返回 EN-v1；关闭后 zh 请求 **0.004s** 返回 ZH-v1 |

### 5.2 实测结果（本沙箱真实执行）

- 环境：Linux x86_64，Python 3.11.2，独立 venv 安装
  `fastapi 0.115.6 / uvicorn 0.34.0 / httpx 0.28.1`（与两份
  `requirements.txt` 钉版一致），用与 Dockerfile 相同的
  `uvicorn app.main:app` 命令分别在 :8001/:8000 起服务。
- **正式运行**（`bash tests/run_local.sh`，自带起服务/健康等待/落盘）：
  `SELF-TEST RESULT: 74 passed / 0 failed / 74 checks`，脚本退出码 0，
  完整输出见 [`tests/results/self-test-output.txt`](tests/results/self-test-output.txt)。
- **稳定性复跑**：对同一组服务连续再跑两轮，均为 `74 passed / 0 failed`、
  退出码 0，日志见
  [`repeat-run-1.txt`](tests/results/repeat-run-1.txt)、
  [`repeat-run-2.txt`](tests/results/repeat-run-2.txt)。
- 服务日志无任何 traceback/5xx：网关访问日志全部 `200`；两轮复跑期间
  源站模板响应统计为 `133 × 200`、`4 × 304`——恰好对应每轮 S2 的中文 304
  与 S3 的迟到公版 304（S4 的迟到答复按设计是 200）。
- 跨两轮的网关累计计数与断言互相吻合：
  `joined_singleflight=16`（每轮 S2 加入 5 + S4 加入 3）、
  `commit_rejected_generation=4`（每轮 S3/S4 各拦截 1 次迟到提交）、
  `revalidate_304=4`、`revalidate_200=2`。
- `docker-compose.yml` 已用 PyYAML 解析通过，服务/构建上下文/健康检查/
  test profile 结构完整；所有 Python 文件 `py_compile` 通过。

> 说明（如实记录）：**本沙箱没有 Docker 运行时**（无 `docker`/`docker compose`
> 二进制、无 `/var/run/docker.sock`、当前用户非 root），因此未能在这里实际执行
> `docker compose build/up` 与 `selftest` 容器。Docker 路径的等价性由以下事实
> 支撑：镜像基于 `python:3.11-slim`、依赖钉版与本机实测 venv 完全相同、
> 启动命令与 Dockerfile CMD 一致、Compose 网络内使用的
> `ORIGIN_BASE_URL=http://origin:8001` 仅替换为本机 `127.0.0.1`（巡检代理预设
> 同理：Compose 用 `http://proxy-vary-*:8002`，本机脚本用 `127.0.0.1:8002/3/4`）。
> 在装有 Docker 的环境执行第 3.1 节命令即可复现全部结果。
>
> **加入巡检特性后的回归复跑（同一沙箱、同一钉版 venv）**：
> `bash tests/run_local.sh` 重新执行原有并发自测，仍为 **74/74**（落盘
> `tests/results/self-test-output.txt`，另存稳定性复跑
> `repeat-run-3-post-inspect.txt` 同为 74/74）；新增巡检自测连续两轮
> **86/86**（`inspect-self-test-output.txt` 与 `inspect-repeat-run-1.txt`）；
> 手工 `/docs` 等价 curl 走查见 `inspect-manual-walkthrough.txt`。
> 所有服务日志无 traceback/5xx。

---

## 6. 收尾核对：改动清单

工程在既有标签网关基础上**新增语言缓存巡检能力**（并对源站/编排/测试做加法式扩展），改动清单：

```
# —— 本次新增（巡检特性）——
sample_proxy/Dockerfile  sample_proxy/requirements.txt  sample_proxy/.dockerignore
sample_proxy/app/__init__.py  sample_proxy/app/main.py     # 遵守/忽略 Vary + 不缓存三模式样例代理
gateway/app/inspect.py                                   # ★ 巡检引擎（协议/判定/佐证）
tests/inspect_check.py                                   # ★ 86 项巡检端到端断言
tests/run_inspect_local.sh                               # 无 Docker 一键起五进程跑巡检
tests/results/inspect-self-test-output.txt               # 巡检正式运行 86/86
tests/results/inspect-repeat-run-1.txt                   # 巡检稳定性复跑 86/86
tests/results/inspect-manual-walkthrough.txt             # /docs 等价 curl 手工走查实录
tests/results/repeat-run-3-post-inspect.txt              # 改动后原 74 项并发自测复跑 74/74

# —— 本次修改（全部为加法/接线，未改既有缓存正确性逻辑）——
docker-compose.yml                 # 新增 proxy-vary-ok/bad/nocache 三服务、gateway 巡检预设环境变量、
                                   #   inspect-selftest(profile=test)；origin 注入 PROBE_MAX_AGE
origin/app/main.py                 # 新增 GET /inspect/templates/{probe_id} 专用探针、
                                   #   GET /admin/probe/requests 日志；state/snapshot/reset 加探针计数
gateway/app/config.py              # 新增 INSPECT_PROXY_OBEY/IGNORE/NOCACHE_URL 与超时配置
gateway/app/main.py                # 注册 InspectionRunner 生命周期；新增 GET /api/inspect/targets、
                                   #   POST /api/inspect/vary-check 与“缓存巡检”OpenAPI 标签/模型
gateway/app/console.html           # 新增⑥巡检面板（三个按钮 + 人话摘要 + 完整 JSON）
tests/Dockerfile                   # 镜像内 COPY inspect_check.py
README.md                          # 本文档更新

# —— 既有文件（保持不变或仅随运行刷新结果落盘）——
.gitignore
origin/Dockerfile  origin/requirements.txt  origin/.dockerignore
origin/app/__init__.py  origin/app/negotiation.py
gateway/Dockerfile  gateway/requirements.txt  gateway/.dockerignore
gateway/app/__init__.py  gateway/app/cache.py  gateway/app/lang.py
gateway/app/origin_client.py
tests/Dockerfile(上)  tests/concurrency_check.py  tests/run_local.sh  tests/.dockerignore
tests/results/self-test-output.txt  tests/results/repeat-run-1.txt  tests/results/repeat-run-2.txt
```

自查要点：

- 全部 Python 文件 `python -m py_compile` 通过；`docker-compose.yml` 经 PyYAML 解析，
  7 个服务与 `depends_on`/端口/环境变量结构完整；两个 shell 脚本 `bash -n` 通过。
- 巡检自测连续两轮 **86/86**（含 I2 串版、I3/I4/I5 三类证据不足、I6 正式缓存隔离、
  I7 并发独立地址、I8 代理直连观测）；原并发自测改动后复跑 **74/74**（两轮）。
- 手工 `/docs` 等价走查（`inspect-manual-walkthrough.txt`）：obey 代理 API 判 PASS、
  原始 curl 在 ignore 代理上用固定地址复现“zh 预热→zh HIT→en 拿到同字节 zh 正文”的串版，
  obey 代理同场景 zh/en 分键 MISS/HIT 且标记各自正确；三个代理自身 `/docs` 均 200；
  中文控制台巡检面板随 `/` 正常下发。
- 巡检全程不调用 `/api/templates/inbound-label`、不实例化读写 `CacheStore`、不调用任何
  `/api/admin/*` 写接口；测试 I6 用前后计数/日志条数证明正式缓存与正式模板日志零变化。
- 未执行 git commit（按约定仅在用户要求时提交）；工作区改动即上述文件（当前仓库索引
  处于基线归档时的“暂存删除 + 工作区未跟踪”状态，未做任何 git 写操作）。

---

## 7. 未完成项与已知限制

1. **未在本机真实跑 Docker**：沙箱无 Docker/Podman 守护进程且无 root，Compose 构建/
   `proxy-*`/`inspect-selftest` 容器未实际执行；已用同版本依赖（独立 venv 钉版
   fastapi 0.115.6 / uvicorn 0.34.0 / httpx 0.28.1）+ 与 Dockerfile 一致的启动命令
   在本机以 5 个进程完成等价实测（巡检 86/86 ×2、并发 74/74 ×2）。
   目标环境若 Docker Hub/PyPI 网络受限，需准备基础镜像与 wheel 缓存。
2. **单飞仅限单进程**：网关固定 1 worker；若要多副本/多 worker 水平扩展，
   需要把单飞锁与缓存放到共享存储（如 Redis `SET NX` +  pub/sub 等待），
   否则同一语言的并发复验可能在不同进程各发一次源站请求。
3. **语言匹配为简化契约**：采用 `Accept-Language` 首标签前缀归一
   （`zh*`/`en*`/其余公版），未实现 RFC 4647 的 q 值加权与
   `zh-Hant/zh-Hans` 细分；样例源站与网关共享同一约定，适合演练，
   生产应换成完整内容协商库并按完整 header 值做 Vary 键。
4. **缓存新鲜度计算简化**：以“收到响应时刻 + `max-age`”作为过期点，
   未校正 `Date`/`Age`，也未实现 `stale-while-revalidate`、
   网关对终端的条件请求（网关自身目前对终端始终回 200 + ETag 头）。
   本任务要求的 max-age 过期与 ETag 复验主路径已完整覆盖。
5. **Swagger UI 资源走 CDN**：FastAPI 默认 `/docs` 的 swagger-ui 静态资源
   来自 jsDelivr；完全离线的浏览器里 Swagger 界面可能加载不全
   （`/docs` 本身与 `/openapi.json` 正常）。已提供**零外部依赖**的
   中文控制台 `GET /`（`gateway/app/console.html`）完成全部操作；
   如需离线 `/docs`，可 vendored swagger-ui-dist 并用
   `FastAPI(docs_url=None)` + 自定义路由挂载静态资源。
6. **运维能力为样例级**：没有鉴权/TLS、Prometheus 指标、结构化日志与
   速率限制；`/api/admin/*` 与源站 `:8001` 端口在 Compose 中对宿主暴露，
   仅用于本地演练，生产部署应收敛端口并加访问控制。
7. **故障注入覆盖有限**：已实现“源站不可用/非 2xx 时沿用发起时正文”的
   stale 降级分支（`STALE_FALLBACK`），但自测未自动化覆盖源站 500、
   连接重置、客户端断连取消等路径；闸门有 30s 兜底超时防止永久挂起。
8. **巡检的“命中证实”依赖代理给出缓存状态头**：判定以被检代理响应的
   `X-Cache: HIT`（或 `X-Cache-Status`）为直接证据；对不返回任何缓存状态头的
   第三方代理，巡检会如实判 `INSUFFICIENT_EVIDENCE`（本项目的三个样例代理都
   显式输出 `X-Cache/X-Cache-Key/X-Cache-Mode`，并额外用源站探针日志做回源
   次数佐证）。若要对任意共享缓存做黑盒判定，可再补“源站访问计数/响应年龄”
   等独立证据通道。
9. **样例代理是教学级实现**：进程内 dict 缓存、单 worker、只实现 max-age 新鲜
   命中（无 ETag 复验、无单飞、无淘汰上限）；`vary-obey` 模式把**完整
   `Accept-Language` 原始值**纳入键（比网关的 zh/en 归一化更严格，zh-CN 与
   zh-TW 会是两个条目），适合演示 Vary 语义，不能直接当作生产缓存/代理。
10. **巡检 API 无鉴权且可指定任意 `proxy_base_url`**：与现有 `/api/admin/*`
    一样仅用于本地演练；`target=custom` 会让网关服务端向给定 URL 发起请求
    （受控 SSRF 面），生产部署应加访问控制、目标白名单与超时/重定向限制，
    并收敛 8000–8004、8001 端口的宿主暴露。
11. **巡检为一次性主动探测**：报告给出当次双向证据，不做持续监控/定时巡检/
    告警订阅；如需值班常态化，可在调度器中周期调用
    `POST /api/inspect/vary-check` 并对 `CONTAMINATED`/
    `INSUFFICIENT_EVIDENCE` 接告警。

---

## 8. 中英文分版缓存巡检 API（本次新增）

### 8.1 需求 → 实现对照

| 值班需求 | 实现位置与方式 |
|---|---|
| 加个巡检 API | 网关新增 `GET /api/inspect/targets` 与 `POST /api/inspect/vary-check`（`gateway/app/main.py` + `gateway/app/inspect.py`），在 `/docs` 的“缓存巡检”标签可 Try it out，中文控制台 `/` 新增⑥面板 |
| 经样例代理访问专用模板地址，响应带 `Vary: Accept-Language` 和 max-age | 新增 `sample_proxy/` 三个样例代理；源站新增专用探针 `GET /inspect/templates/{probe_id}`，固定回 `Vary: Accept-Language`、`Cache-Control: max-age=30` 与互斥语言标记 `PROBE-ZH-CONTENT`/`PROBE-EN-CONTENT` |
| 用不同地址分别预热中文和英文 | 每个巡检方向生成唯一 `probe_id`（含 `z2e`/`e2z` 方向码与随机段），即每个方向一个独立 URL；一次巡检两个方向默认 `asyncio.gather` 并行 |
| 先同语言复取证实代理命中 | 第 2 步要求代理响应 `X-Cache: HIT`（可解析的明确命中记号）且复取正文与预热字节哈希一致，否则 `hit_confirmed=false` |
| 再换语言取件；拿到预热的另一种语言正文就报告串版 | 第 3 步核对对方语言专属标记、预热标记是否出现、与预热正文是否同哈希；命中已证实且串内容成立 → 方向 `CONTAMINATED`，总评 `CONTAMINATED` |
| 两个方向都证实命中且换语言取对才算通过 | 总评仅在两方向均 `CONFIRMED` 时为 `PASS`；任一 `CONTAMINATED` 即总评串版；其余（失败/无命中证据/矛盾）为 `INSUFFICIENT_EVIDENCE` |
| 请求失败或无法证实命中时标明证据不足 | 每步捕获网络异常/非 200/无 `X-Cache`/`MISS`/正文矛盾，全部内化为报告证据与中文 `problems`，HTTP 层仍返回 200；测试覆盖不可达代理、不缓存代理、直连源站三种证据不足 |
| 并行巡检各用独立地址 | 方向内地址唯一；`tests/inspect_check.py` I7 再并发发起两个巡检，断言 4 个 `probe_id`/地址两两不同 |
| 不读写正式模板缓存 | 巡检引擎用**独立 httpx 客户端**直连被检代理，只访问 `/inspect/templates/*`；不经过 `CacheStore`、不调用正式模板接口与任何 admin 写接口。I6 用缓存 metrics/条目与源站正式日志条数前后对比证明零接触 |
| 用 Docker Compose 启动，在 /docs 试跑遵守和忽略 Vary 的样例代理 | `docker-compose.yml` 新增 `proxy-vary-ok`(:8002)、`proxy-vary-bad`(:8003)、`proxy-nocache`(:8004) 常驻服务与 `inspect-selftest` profile 服务；网关注入三个预设 URL；三个代理自身也有 `/docs` |
| 自测串版和未命中 | `tests/inspect_check.py` 共 **86 条断言**，I2 专测串版、I3/I4/I5 专测未命中/无法证实/请求失败 |
| 交付前核对改动、写明实现/实测/未完成 | 全量 py_compile/YAML/shell 校验；巡检 86/86 两轮、原并发 74/74 两轮；本文件第 8.7 节与 `tests/results/` 落盘证据 |

### 8.2 链路与隔离边界

```
值班员 / /docs / 控制台⑥ / tests/inspect_check.py
        │  POST /api/inspect/vary-check {target, directions, parallel, ...}
        ▼
┌──────────────────────────────────────────────────────────────┐
│ gateway  InspectionRunner（独立 httpx.AsyncClient，不碰 CacheStore）│
│  每个方向：生成唯一 probe_id → 3 步顺序请求，两方向 asyncio 并行    │
│  判定：warm 标记 → refetch X-Cache=HIT+同字节 → cross 语言核对     │
│  可选只读佐证：GET origin /admin/probe/requests?probe_id=…         │
└───────────────┬──────────────────────────────────────────────┘
                │ ① target=vary-obey  → http://proxy-vary-ok:8002
                │ ② target=vary-ignore→ http://proxy-vary-bad:8003
                │ ③ target=nocache    → http://proxy-nocache:8004
                │ ④ target=custom     → 任意 base_url（如直连 origin:8001）
                ▼
┌────────────────────────────┐   ┌────────────────────────────┐
│ sample_proxy（FastAPI）     │──▶│ origin /inspect/templates/  │
│ vary-obey：键=(id,AL 原值)  │   │   {probe_id}               │
│ vary-ignore：键=id（URL）    │   │  Vary: Accept-Language      │
│ nocache：不存，恒 MISS/BYPASS│   │  Cache-Control: max-age=30 │
│ 每响应加 X-Cache/Key/Mode   │   │  PROBE-ZH/EN-CONTENT 标记   │
│ /proxy/health /proxy/cache  │   │ /admin/probe/requests 日志 │
└────────────────────────────┘   └────────────────────────────┘
```

隔离有三层：**地址隔离**（唯一 `probe_id`，代理缓存键含路径，不同巡检/方向/并发
互不命中）、**代码隔离**（巡检不走网关正式 `CacheStore`，独立客户端与独立路由）、
**数据隔离**（源站探针日志 `probe_requests` 与正式模板 `requests` 两个 deque）。
巡检全程只读，不触发 reset/switch/publish/clear 等任何变更接口。

### 8.3 判定规则（报告字段与状态机）

每个方向产出 `status ∈ {CONFIRMED, CONTAMINATED, INSUFFICIENT_EVIDENCE}`：

1. `warm`：HTTP 200 且全文含起始语言标记（`PROBE-ZH-CONTENT` 或
   `PROBE-EN-CONTENT`）；网络异常/非 200/标记缺失 → 证据不足。
2. `same_language_refetch`：响应头缓存状态解析为明确 `HIT`（`X-Cache` 首 token
   为 `HIT`）、HTTP 200、且正文与预热**字节相同**（哈希一致）→ `hit_confirmed=true`；
   `MISS/BYPASS/ERROR`、无头、或 HIT 但正文不一致 → 命中无法证实 → 证据不足。
3. `cross_language`：HTTP 200；正确 = 含对方标记、不含预热标记、与预热哈希不同；
   串版事实 = 含预热标记 **或** 与预热正文同哈希。
4. 方向终判优先级：请求失败/证据矛盾 → `INSUFFICIENT_EVIDENCE`；
   串内容且命中已证实 → `CONTAMINATED`；观察到疑似串版但命中未证实 →
   `INSUFFICIENT_EVIDENCE`（并附疑似说明，绝不把证据不足当成通过或直接定串版）；
   全部满足 → `CONFIRMED`。

总评 `verdict`：任一方向 `CONTAMINATED` → **`CONTAMINATED`**；
两方向均 `CONFIRMED` → **`PASS`**；否则 → **`INSUFFICIENT_EVIDENCE`**。
巡检接口本身恒返回 HTTP 200（`target=custom` 缺合法 URL 时 400），
完整逐步证据（请求 URL/语言、响应状态、精选头、正文 sha16、语言标记、
600 字预览、耗时、错误串、逐条 checks、源站佐证、problems）都在 JSON 报告里，
方便值班员直接归档。

### 8.4 三个样例代理（同一镜像，`PROXY_MODE` 切换）

| 服务（Compose 服务名 / 宿主端口） | 模式 | 缓存键 | 行为 | 巡检预期 |
|---|---|---|---|---|
| `proxy-vary-ok` / :8002（容器 8002） | `vary-obey` | `probe_id||accept-language=<原始头>` | 遵守 `Vary`，中英文分条目；新鲜期内 HIT | 两方向 `CONFIRMED`，总评 **PASS**；源站每方向恰 2 次到达 |
| `proxy-vary-bad` / :8003 | `vary-ignore` | 仅 `probe_id`（URL） | 忽略 Vary，首个语言正文被同 URL 所有语言复用 | 两方向 `CONTAMINATED`，总评 **CONTAMINATED**；源站每方向仅 1 次 |
| `proxy-nocache` / :8004 | `nocache` | 不缓存 | 每请求透传，回 `X-Cache: MISS` + `X-Cache-Bypass: 1` | 两方向 `INSUFFICIENT_EVIDENCE`（未命中）；源站每方向 3 次 |

代理还提供 `/proxy/health`（含上游可达性与缓存计数）、`GET /proxy/cache`
（条目键/哈希/TTL/metrics）、`POST /proxy/cache/reset` 与自带 `/docs`。
Compose 中网关通过环境变量
`INSPECT_PROXY_OBEY_URL/IGNORE_URL/NOCACHE_URL` 指向
`http://proxy-vary-*:8002`；本机脚本用 `127.0.0.1:8002/8003/8004`。

### 8.5 在 /docs 试跑（值班操作路径）

1. `docker compose up --build`（或本机 `bash tests/run_inspect_local.sh`）；
2. 打开 http://localhost:8000/docs，找到 **“缓存巡检”** 标签；
3. 先 `GET /api/inspect/targets` 查看三个代理 `reachable/mode/upstream_reachable`；
4. 对 `POST /api/inspect/vary-check` 点 Try it out，请求体分别填
   `{"target":"vary-obey"}`、`{"target":"vary-ignore"}`、`{"target":"nocache"}`
   （可展开 `directions`/`parallel`/`timeout_s`/`corroborate_origin`）；
5. 对照 `verdict` 与 `directions[].status`、`problems`、`steps[].response.headers`
   读数；也可直接打开 http://localhost:8000/ 的⑥面板点三个按钮看中文摘要。
   三个代理各自的 `http://localhost:800{2,3,4}/docs` 可单独观察其缓存/健康接口。

### 8.6 自测脚本 `tests/inspect_check.py`（纯标准库，86 断言）

运行：`docker compose --profile test run --rm inspect-selftest`
或本机 `bash tests/run_inspect_local.sh`（自动起五进程并落盘结果）。

| 组 | 断言数 | 覆盖点 |
|---|---:|---|
| I0 文档与目标 | 9 | `/docs` 200；OpenAPI 含两个巡检路径与“缓存巡检”标签/请求模型；targets 三预设；轮询三代理健康且模式/上游正确 |
| I1 遵守 Vary→PASS | 22 | 总评 PASS；每方向 CONFIRMED；专用地址一致；预热标记；`Vary`+max-age；复取 `X-Cache=HIT` 且同哈希；换语言标记正确/不串；源站佐证每方向 2 次 `[warm,cross]`；两方向 probe_id 不同 |
| I1B obey 代理直连观测 | 3 | `/proxy/health` 模式；缓存键全部含 `accept-language=` 维度且≥4 条目；HIT 计数≥2 |
| I2 忽略 Vary→串版 | 16 | 总评 CONTAMINATED、两方向 CONTAMINATED、理由含“串版”；串版建立在复取 HIT 之上；换语言响应含预热标记且与预热同哈希；cross 也被 HIT；problems 记录串版；源站每方向仅 1 次 `[warm]` |
| I2B bad 代理直连观测 | 2 | 键仅 probe_id（无语言维度）；HIT 计数≥4（复取 2 + 错误换语言复用 2） |
| I3 不缓存→未命中 | 11 | 总评/两方向 INSUFFICIENT；复取 `X-Cache=MISS`+bypass、`hit_confirmed=false`；问题含“命中”；换语言正文本身正确但不能补命中证据；源站每方向 3 次桶序 `[温,温,换]` |
| I3B nocache 直连观测 | 2 | 健康/模式；缓存条目 0、bypass≥6 |
| I4 直连源站（无缓存头） | 6 | custom=`ORIGIN` 直连探针地址 → INSUFFICIENT；复取响应无 `x-cache`、`hit_parsed=None`；问题指明缺少缓存状态头 |
| I5 不可达代理 | 6 | custom 指向关闭端口 → API 仍 200、总评 INSUFFICIENT；warm 步骤记录 `ConnectError` 且无响应；三步骤失败入报告 |
| I6 正式缓存隔离 | 6 | 巡检前后网关 CacheStore `hit/miss` 计数不变；缓存键无 probe/inspect；源站正式 `/templates/inbound-label` 日志条数不变；全部请求 URL 都在 `/inspect/templates/` 且不含正式模板路径；报告 id 完整 |
| I7 并发独立地址 | 3 | 两个巡检并发均 PASS；4 个 probe_id 与 4 个地址两两不同 |

### 8.7 实测结果（本沙箱真实执行，2026-12-03）

- 环境：Linux x86_64，Python 3.11.2；新建 venv 安装与三份
  `requirements.txt` 完全相同的钉版 `fastapi==0.115.6 / uvicorn[standard]==0.34.0 /
  httpx==0.28.1`；用与各 Dockerfile CMD 相同的 `uvicorn app.main:app --workers 1`
  命令在 `127.0.0.1` 起 origin:8001、gateway:8000、proxy:8002/8003/8004。
  沙箱无 Docker 二进制/套接字、非 root，故 Compose 容器路径未实际运行
  （YAML 已用 PyYAML 解析，7 服务结构完整；等价性论证同第 5.2 节说明）。
- **巡检自测正式运行**：`INSPECT-SELF-TEST RESULT: 86 passed / 0 failed / 86 checks`，
  退出码 0，完整输出 [`tests/results/inspect-self-test-output.txt`](tests/results/inspect-self-test-output.txt)；
  **稳定性复跑**再得 86/86，见 [`inspect-repeat-run-1.txt`](tests/results/inspect-repeat-run-1.txt)。
  关键终评：`vary-obey → PASS`（两方向 CONFIRMED，refetch 全 HIT 且哈希一致，
  cross 标记正确，源站佐证 `2 次 [zh,en] / [en,zh]`）；
  `vary-ignore → CONTAMINATED`（两方向命中已证实后换语言同哈希拿到预热正文，
  源站各仅 1 次）；`nocache`、直连源站、不可达三类均 `INSUFFICIENT_EVIDENCE`。
- **原并发自测回归**：加入巡检代码后重跑 `tests/run_local.sh`，
  `SELF-TEST RESULT: 74 passed / 0 failed / 74 checks`
  （[`self-test-output.txt`](tests/results/self-test-output.txt)），
  另一轮存 [`repeat-run-3-post-inspect.txt`](tests/results/repeat-run-3-post-inspect.txt)，
  既有 74 项竞态断言无回归。
- **/docs 等价手工走查**：[`inspect-manual-walkthrough.txt`](tests/results/inspect-manual-walkthrough.txt)
  记录了真实 curl 会话。其中在忽略 Vary 的 :8003 上用固定地址 `demo-bad-0001`
  原始复现串版：中文预热 `X-Cache: MISS`（正文 `lang-marker: PROBE-ZH-CONTENT`）→
  中文复取 `X-Cache: HIT` → 带 `Accept-Language: en-US` 取件仍 `X-Cache: HIT`、
  `x-probe-language: zh`、正文仍是 `PROBE-ZH-CONTENT`，且与预热正文
  `cmp` 字节相同（`>>> 串版确认`）；同一固定演示在遵守 Vary 的 :8002 上
  `X-Cache-Key=demo-ok-0001||accept-language=zh-CN` 复取 HIT，英文请求键
  `...||accept-language=en-US` 为 MISS 并返回 `PROBE-EN-CONTENT`
  （`>>> 分版确认`）。网关 `/docs`、三个代理 `/docs`、控制台 `/`（含巡检按钮）均 200。
- 全部服务日志（`/tmp/label-inspect-logs/`、`/tmp/manual-walk-logs/`、
  `/tmp/label-gateway-logs/`）扫描无 `Traceback`/5xx；巡检期间网关访问日志全部 200。
- 交付前静态核对：14 个 Python 文件 `py_compile` 通过；两个 shell 脚本
  `bash -n` 通过；`docker-compose.yml` YAML 解析通过且 `depends_on` 引用的
  服务全部存在；FastAPI 路由枚举确认网关 18 个业务/页面路径（含 2 个巡检路径）、
  样例代理三种 `PROXY_MODE` 导入与路由一致。
