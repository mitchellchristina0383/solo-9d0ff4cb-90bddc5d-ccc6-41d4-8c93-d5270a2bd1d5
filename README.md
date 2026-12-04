# 网关客户指标压缩服务（FastAPI + Docker Compose）

面向网关值班场景：客户标签太多、指标基数爆炸。服务按 **路由** 接收每笔请求的
`路由 / 客户 / 状态码 / 发生分钟`，统计 **当前分钟及前四分钟（共 5 个分钟桶）** 的
请求数与 5xx 数；每条路由最多单列 `K` 个客户——优先名单先占位，余位给窗口内请求量
最高的普通客户，其余客户共用一份按分钟计数的「其他」。值班员可随时按路由同时调整
`K` 与优先名单（名单长度 ≤ K），调整期间上报、查询不中断，且每次查询的分项与
「其他」之和恒等于路由两项总数。

- 技术栈：Python 3.11 + FastAPI + Pydantic v2 + Uvicorn，纯内存分钟桶，无外部依赖。
- 启动：`docker compose up --build`，然后打开 <http://localhost:8000/docs> 交互演示。
- 健康检查：`GET /healthz`；接口契约见 `/openapi.json` 与 `/docs`（中文说明）。

---

## 1. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| FastAPI 接收每笔请求的路由、客户、状态码、发生分钟 | `POST /v1/records`，Pydantic 校验四字段；`minute` 接受 Unix 纪元分钟整数或 ISO-8601 字符串 |
| 按路由查当前及前四分钟的请求数和 5xx 数 | `GET /v1/routes/{route}/stats`；`window.minutes` 为 `[now-4 … now]` 5 个桶，`minute_series` 给路由级逐分钟两项计数，`totals` 给窗口合计 |
| 每路由最多单列 K 个客户，优先名单先留位，余位给普通客户 | 查询时计算展示集：优先名单（按配置顺序，始终给行，零流量也显示）+ `K-len(名单)` 个普通客户，按窗口请求数 desc、5xx desc、客户名 asc 取 Top |
| 值班员按路由同时调整 K 和优先名单，名单最多 K 个 | `PUT /v1/routes/{route}/config`（或 `PUT /v1/config` 路由在 body），同一 payload 校验通过后**原子替换**；`len(priority) > k`、重复、空名、`k<0` 均返回 422，旧策略保持不变 |
| 被挤出的计数并入「其他」，仍按原分钟过期 | 存储保留**原始** `route→customer→minute→[req,5xx]` 单元格；K/名单变更只是查询时重新分区，不搬运、不改写计数。离开展示集的客户按其原始分钟桶汇入 `other.minute_series`，过期也按原始分钟 |
| 窗口内迟到照收，窗口外退回 | 入库校验 `now-4 ≤ minute ≤ now`；窗口内（含 `now-4` 边界、迟到数分钟）返回 202；更早或未来分钟返回 422 `OUT_OF_WINDOW`，响应带允许区间 |
| 调整时仍可上报和查询 | 全局一把可重入锁只保护字典读写（微秒级临界区）；配置是单次赋值的不可变快照；实测 6 上报线程 + 1 配置线程 + 3 查询线程并发无错误、所有查询对账通过 |
| 分项 + 其他 = 所报两项总数 | 分区是原始计数的严格划分；响应内 `reconciliation` 同时校验窗口合计与**逐分钟**分区和，`match=true` 才返回（自测中随机 churn 与并发下从未破坏） |
| Docker Compose 启动，/docs 演示 | `Dockerfile`（python:3.11-slim，内置 HEALTHCHECK）+ `docker-compose.yml`（端口 8000、健康检查、`DEFAULT_K`）；`/` 跳转 `/docs`；另有 `POST /v1/demo/seed` 一键造场景与 `scripts/demo.sh` 走查 |

## 2. 核心设计：为什么“改名单”不会算错

如果把聚合结果直接存成“当前名单客户 + 一个 other 桶”，那么改名单时就必须把客户
计数在桶之间搬运，极易丢失原始分钟、破坏过期语义。本服务反过来：

```
存储（唯一事实源）:
  routes[route][customer][epoch_minute] = [requests, errors_5xx]

配置（每路由一份，原子替换）:
  DisplayConfig(k=K, priority_customers=[...有序...])

查询（纯函数式视图，加锁快照后计算）:
  1. 取窗口 [cur-4, cur] 内全部客户的原始分钟单元格；
  2. 展示集 = 优先名单 ∪ Top-(K-|P|) 普通客户（确定性排序）；
  3. 每个展示客户输出各自 5 个分钟点；
  4. 其余所有客户按分钟求和进 other；
  5. 路由级 minute_series 由全部原始单元格累加；
  6. 对账：Σ客户行 + other，在总量和每个分钟点上都必须等于路由序列。
```

因此：

- **换名单/K 是纯重分区**：被提升的客户立刻带着自己的原始分钟曲线出现（哪怕此前它在
  “其他”里）；被挤出的客户立刻回到 other，分钟分布原样保留；
- **过期按原始分钟**：入库时只裁剪 `minute < now-4` 的桶；查询可选 `?at_minute=`
  只读回看（不改变存储与服务端时钟），便于排障回放和自测；
- **不变量是结构性的**，不依赖额外修补逻辑。

并发模型：FastAPI 同步端点跑在线程池；`MinuteStore` 用 `threading.RLock` 保护所有
字典与配置读写，临界区内只做内存加减，不存在长事务。单进程 Uvicorn 与当前内存态
匹配（多副本/多 worker 需要外置共享存储，见第 7 节）。

## 3. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── timeutil.py        # 纪元分钟 / ISO-8601 解析、窗口常量（5 桶=当前+前4）
│   ├── store.py           # MinuteStore：原始分钟桶、配置原子更新、查询分区与对账
│   ├── main.py            # FastAPI 工厂 create_app(clock_minute=...)、路由、Pydantic 模型、demo/reset
│   └── static/swagger/    # 本地化的 Swagger UI 5.18 资产（/docs 不依赖 CDN，离线可用）
├── scripts/
│   ├── selfcheck.py       # 确定性自测：TestClient + 假时钟，17 组检查（换名单/到期/随机/并发 + 总览时点一致性）
│   ├── live_check.py      # 对真实运行的服务器做 HTTP 活测：快速 25 项；--expiry 另加 4 项真实墙钟到期验证
│   └── demo.sh            # curl 分步演示（seed → 查询 → 改 K/名单 → 再查 → 上报）
├── requirements.txt       # 与实测一致的版本钉选
├── Dockerfile             # python:3.11-slim + uvicorn + HEALTHCHECK
├── docker-compose.yml     # 一键启动服务
├── .dockerignore / .gitignore
└── README.md
```

## 4. 用 Docker Compose 启动（交付的主路径）

前置：安装 Docker Engine + Compose 插件（`docker compose version` 可用）。

```bash
cd /workspace
docker compose up --build -d        # 构建并后台启动
docker compose ps                   # 健康状态应为 healthy
docker compose logs -f              # 看日志
# 浏览器打开 http://localhost:8000/docs
docker compose down                 # 停止（内存数据随容器释放）
```

Compose 把宿主 `8000` 映射到容器 `8000`，设置 `DEFAULT_K=5`（路由未显式配置时的
默认 K），并带与 Dockerfile 一致的 Python 健康检查。容器内启动命令：

```
uvicorn app.main:app --host 0.0.0.0 --port 8000 --proxy-headers
```

`/docs` 的 Swagger UI 资源（`swagger-ui-bundle.js / swagger-ui.css / favicon`，
取自 swagger-ui-dist 5.18.2，CSS 内图标均为 data URI）已随仓库放在
`app/static/swagger/` 并由应用挂载到 `/static`，因此内网/离线环境打开 `/docs`
也能完整渲染，不依赖 jsdelivr CDN。

### 在 /docs 里的推荐演示动线

1. 打开 <http://localhost:8000/docs>，找到 `demo` 分组，执行
   `POST /v1/demo/seed`（会按服务器当前分钟造好 `order-api`、`pay-api` 两套场景并
   配好名单）；
2. 执行 `GET /v1/routes/order-api/stats`：看到 `totals={requests:48,errors_5xx:10}`、
   K=3、优先客户 `vip-troubleshoot`，余位是 `regular-alpha`、`regular-beta`，
   `regular-gamma / bulk-other-*` 在 `other`（10 请求 / 5 个 5xx），
   `reconciliation.match=true`；
3. 执行 `PUT /v1/routes/order-api/config`，body 改为
   `{"k":2,"priority_customers":["vip-troubleshoot","regular-alpha"]}`
   —— 同时调 K 和名单；
4. 再查同一接口：单列只剩两个优先客户（合计 30/5），`regular-beta` 的 8 笔被并入
   `other`（other 变 18/5，逐分钟曲线保留），总数仍是 48/10，对账仍为 true；
5. 用 `POST /v1/records` 上报一笔
   `{"route":"order-api","customer":"vip-troubleshoot","status_code":503,"minute":<当前纪元分钟>}`
   （先调 `GET /v1/clock` 取 `now_minute`，或 shell 里 `$(($(date +%s)/60))`），
   再查询即可看到排障客户的分钟级 5xx 曲线增长。

也可以直接跑脚本化走查（需要本机有 curl、python3；jq 可选）：

```bash
bash scripts/demo.sh http://localhost:8000
```

## 5. 本地裸机运行（本环境实际采用的验证方式）

本交付环境没有安装 Docker 守护进程/CLI 且无 root、禁止 user namespace，无法在此
实际执行 `docker compose up`；因此我用与镜像同系的 Python 3.11 建 venv 直接跑
Uvicorn 完成了全部实测（Dockerfile 基于 `python:3.11-slim`（Debian 12 bookworm），
与本机 Python 3.11.2 / Debian 12 一致，依赖版本已在 venv 中实测安装并运行）：

```bash
python3 -m venv .venv                       # 若 ensurepip 缺失：python3 -m venv --without-pip 后用 get-pip 引导
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 6. API 参考

所有计数均为窗口内整数；5xx 定义为 `500 ≤ status_code < 600`。

### `POST /v1/records` → 202

```json
{ "route": "order-api", "customer": "vip-troubleshoot", "status_code": 503, "minute": 29939424 }
```

- `minute`：纪元分钟整数，或 `"2026-12-04T06:05:00Z"` 形式的 ISO-8601（ naive 按 UTC）。
- 窗口外：`422`，`detail.code = "OUT_OF_WINDOW"`，并回带 `minute / now_minute / window`。
- 字段非法（缺字段、状态码不在 100–599、客户名空白等）：FastAPI/Pydantic 标准 422。

### `PUT /v1/routes/{route}/config` 与 `PUT /v1/config`（body 带 `route`）

```json
{ "k": 3, "priority_customers": ["vip-troubleshoot", "regular-alpha"] }
```

约束：`k` 为 0–10000 的整数；名单元素为去空白后非空、≤128 字符、不重复；
`len(priority_customers) ≤ k`。失败 422 且**不影响**现有策略。
读取：`GET /v1/routes/{route}/config`。

### `GET /v1/routes/{route}/stats`（主查询）

可选 query：`?at_minute=29939424`（整数纪元分钟或 ISO 字符串）——以该时刻为“当前
分钟”只读回看，用于回放/自测，不影响服务端窗口与存储。另有等价的
`GET /v1/stats?route=order-api`（路由名含 `/` 等特殊字符时用 URL 编码的 query 形式；
`PUT /v1/config` 的 body 形式同理）。

响应骨架（真实演示数据，分钟为当时服务器纪元分钟）：

```json
{
  "route": "order-api",
  "window": { "as_of_minute": 29939424, "from_minute": 29939420,
              "to_minute": 29939424, "minutes": [29939420, ..., 29939424], "bucket_count": 5 },
  "config": { "k": 3, "priority_customers": ["vip-troubleshoot"], "source": "explicit",
              "default_k": 5, "priority_count": 1, "regular_slots": 2 },
  "totals": { "requests": 48, "errors_5xx": 10 },
  "total_requests": 48, "total_errors_5xx": 10,
  "minute_series": [ {"minute": 29939420, "requests": 2, "errors_5xx": 0}, "...共5点..." ],
  "customers": [
    { "customer": "vip-troubleshoot", "tier": "priority", "requests": 20, "errors_5xx": 4,
      "minute_series": [ {"minute": 29939420, "requests": 2, "errors_5xx": 0}, "..."] },
    { "customer": "regular-alpha", "tier": "regular", "requests": 10, "errors_5xx": 1, "minute_series": [...] },
    { "customer": "regular-beta",  "tier": "regular", "requests": 8,  "errors_5xx": 0, "minute_series": [...] }
  ],
  "other": { "customer": "__other__", "label": "其他（未单列客户共用）",
             "requests": 10, "errors_5xx": 5, "minute_series": [...] },
  "reconciliation": { "match": true, "totals_match": true, "per_minute_match": true,
                      "listed_requests": 38, "other_requests": 10, "total_requests": 48,
                      "listed_errors_5xx": 5, "other_errors_5xx": 5, "total_errors_5xx": 10 }
}
```

> 上例是 seed 后、改名单前的状态（K=3、1 个优先、2 个普通余位）。改名单为
> `K=2 + [vip, alpha]` 后，`customers` 只剩前两者，`other` 变为 `18/5`，
> `reconciliation` 仍 `match=true`。

其他：`GET /v1/routes`（路由总览，见下节）、`GET /v1/clock`（当前分钟与窗口）、
`GET /healthz`、`POST /v1/demo/seed`、`POST /v1/admin/reset`（清空内存，演示/自测用）。

### `GET /v1/routes`（值班总览，同一时点快照）

值班员用这个接口决定要排查哪条路由，因此它对**时点一致性**有专门保证：

- **同一五分钟窗口**：响应在一次请求里只读一次时钟，顶层 `window` 标明本次使用的
  五分钟窗口（`as_of_minute / from_minute / to_minute / minutes / bucket_count`），
  所有路由行的配置、请求数、5xx 都取自该窗口的同一时点——分钟切换发生在汇总途中也
  不会出现两行各按不同窗口计数；
- **清空/重灌不混行**：路由集合、各路由配置与原始分钟单元格在同一个短临界区内复制
  成快照后才汇总，并发 `POST /v1/admin/reset` 或 `POST /v1/demo/seed` 时，一次响应
  要么全是变更前、要么全是变更后，不会出现新旧行混杂；
- **清单规则**：显式配置过的路由即使窗口内零流量也始终列出（`totals` 为 0、对账仍
  为 true）；其余路由只在窗口内确有流量（至少一个分钟桶）时列出，流量全部过期后自动
  从总览消失；
- **汇总不阻塞上报**：锁内只做快照复制，分区聚合（O(客户数×分钟数)）在锁外的副本上
  进行；大路由正在汇总时，其他路由的 `POST /v1/records` 照常受理；
- 行内字段保持不变（`route / config / totals / reconciliation.match`），仅在响应顶层
  新增 `window`，并支持与 stats 同义的 `?at_minute=` 只读回看。

```json
{
  "window": { "as_of_minute": 29939541, "from_minute": 29939537, "to_minute": 29939541,
              "minutes": [29939537, "...", 29939541], "bucket_count": 5 },
  "routes": [
    { "route": "order-api", "config": { "...": "与单路由 stats 完全一致" },
      "totals": { "requests": 48, "errors_5xx": 10 }, "reconciliation": { "match": true } },
    { "route": "zero-traffic", "config": { "source": "explicit", "...": "..." },
      "totals": { "requests": 0, "errors_5xx": 0 }, "reconciliation": { "match": true } }
  ],
  "count": 2
}
```

## 7. 自测与实测结果

### 7.0 本次修复（GET /v1/routes 总览）的针对验证

修复前先用旧代码复现了两个线上隐患（复现脚本在工作区外，避免污染交付目录）：

1. **跨分钟混窗**：用“首次读数返回 T、其后返回 T+1”的翻转时钟调用旧总览，
   一次响应内三条路由的 `as_of_minute` 分别为 `30000000 / 30000001 / 30000001`，
   即两行按新窗口、一行按旧窗口计数；
2. **清空时新旧混杂**：在旧端点逐路由查询循环的首行读完后触发 `reset()`，
   同一响应里 `hot-a=6`（清空前快照）而 `hot-b=0`（清空后读取），构成半新半旧的混合行。

修复后针对四点需求新增确定性自测（`scripts/selfcheck.py` 第 9 节，假时钟+门控线程）：

- 显式配置零流量路由始终列出；纯流量路由数据过期后自动消失；`at_minute` 回看一致；
- 翻转时钟下总览把全部行钉在首次读取的同一五分钟窗口，且每行与同窗口 stats 等值；
- 门控让 `reset()` 恰好落在快照之后、聚合途中：响应仍是完整的清空前快照（两行计数
  6/4 全保留且全部对账通过），下一次总览才反映清空后的空世界；
- 400 客户的大路由聚合途中（人为 sleep 0.4s），另一路由的 ingest 在 0.25s 内完成，
  证明聚合已移到锁外、不再阻塞上报。

### 7.1 确定性自测 `scripts/selfcheck.py`（TestClient + 注入假时钟，秒级）

命令：`.venv/bin/python scripts/selfcheck.py`
结果：**17 组检查全部 PASS，`SELFCHECK_PASS`，退出码 0**（原 13 组 + 总览新增 4 组）。
原有 13 组覆盖：

1. `/healthz`、`/docs`（Swagger UI）、`/openapi.json` 路径齐全、`/`→`/docs` 307；
2. 窗口边界：`now` 与 `now-4` 受理、`now-3` 的迟到记录受理、`now-5` 与未来分钟
   422 `OUT_OF_WINDOW`、ISO 分钟归一化、缺字段/状态码越界/空白客户名 422、`/v1/clock`；
3. 初始分区（K=2、1 优先→1 普通余位）：总量 48/10、列表明细顺序、优先客户与
   other 的**逐分钟**数值、路由分钟序列全部与手算一致，对账（总量+逐分钟）通过；
4. 同时改 `K=3 + [vip-a, reg-mid]`：被提升客户保留原分钟桶；再改为
   `K=1 + [reg-low]`：vip-a 等被挤出，other 的 5 个分钟点等于各被挤客户原始桶
   的精确合并（如 `CUR-3 = vip 3/1 + other-x 5/2 = 8/3`）；
5. 非法配置（名单超长、重复、K 负）422 且旧策略 `(1,[reg-low])` 原样保留；
   body 形式与含 `/` 路由的 query 别名可用；
6. 假时钟推进到 `CUR+4`：`CUR` 桶仍可见（18/2），`CUR-2` 的 reg-low 过期归零但
   优先行保留；推进到 `CUR+5`：全部旧桶到期、总量 0；新窗口内 `CUR+2` 的迟到记录
   受理、`CUR`（相对新窗口为 -5）被拒；
7. 随机 300+ 笔上报 + 40 轮随机 K/名单调整 + 时钟推进，每步及多个 `at_minute`
   回看均对账；
8. 8 个上报线程（各 300 笔）+ 配置线程（100 次）+ 查询线程（200×3 路由）并发，
   无异常、每次查询 `match`、最终对账通过；
9. `POST /v1/demo/seed` 场景对账、名单与 other=10 符合设计；`/v1/routes` 与
   `/v1/admin/reset` 正常。

### 7.2 真实 Uvicorn HTTP 活测 `scripts/live_check.py`

命令：`.venv/bin/python scripts/live_check.py`（对 `http://127.0.0.1:8000`）
结果：**25 项全部 PASS，`LIVE_CHECK_PASS`，退出码 0**（原快速阶段 15 项 + 总览专项
10 项）。在真实进程、真实 socket、真实 Pydantic/响应序列化下复现换名单分区（46/10
场景；提升 `reg-mid` 保留 `m0-1` 的 8 笔）、`m0-5` 真实时钟拒收，以及 6 上报线程
（720 笔）+ 1 配置线程（40 次合法切换）+ 3 查询线程持续轮询期间 **0 个 HTTP 错误、
所有查询对账**。总览专项验证了：零流量显式路由列出、行字段保持原样、顶层五分钟窗口
标注、每行与同窗口 stats 等值、`at_minute` 回看、非法 `at_minute` 返回 422，以及
3 个总览轮询线程在持续 reset/reseed（200+ 代）下每个响应都内部自洽。

### 7.2.1 真实墙钟跨分钟与清空竞态（工作区外的临时脚本，针对本次修复）

- **跨分钟**：在分钟切换前 2 秒起以 50ms 间隔密集轮询 `GET /v1/routes` 共约 9 秒，
  捕获到切换前后两个窗口（如 `29939533..29939537` → `29939534..29939538`）的
  157 个响应；每个响应内部所有行共享同一窗口、全部 `reconciliation.match=true`，
  边界桶（`now-4` 的 4 笔）在切换后精确老化、显式配置路由零流量保留，纯流量路由在
  其桶全部出窗后（`at_minute=now+5` 回看验证）从总览消失；
- **清空竞态**：4 个总览线程 + 269 代 reset/reseed/写入并发，未出现任何半新半旧响应、
  未出现 5xx；`/docs` 仍渲染本地化 Swagger UI，`/openapi.json` 中 `/v1/routes` 带
  `at_minute` 参数，静态 bundle/css 正常返回。

### 7.3 `scripts/demo.sh` 端到端走查（8001 实例实录）

退出码 0，关键输出（完整实录见 `demo-transcript.txt`）：

```
totals: {'requests': 48, 'errors_5xx': 10} flat: 48 10
customers: [('vip-troubleshoot', 'priority', 20, 4), ('regular-alpha', 'priority', 10, 1)]
other: (18, 5)
reconciliation: {'match': True, 'totals_match': True, 'per_minute_match': True,
                'listed_requests': 30, 'other_requests': 18, 'total_requests': 48,
                'listed_errors_5xx': 5, 'other_errors_5xx': 5, 'total_errors_5xx': 10}
DEMO_RECONCILIATION_OK
vip-troubleshoot now: 21 requests / 5 5xx   # 上报一笔 503 后
```

### 7.4 真实墙钟到期验证 `scripts/live_check.py --expiry`

命令：`.venv/bin/python -u scripts/live_check.py --expiry`（对长驻 Uvicorn
`http://127.0.0.1:8000`，原始输出存于 `expiry-live-result.log`）
结果：**19 项检查全部 PASS，`LIVE_CHECK_PASS`，进程退出码 0**（含快速阶段的
15 项 HTTP 检查 + 到期阶段 4 项）。

设计与实测轨迹（服务器真实纪元分钟，非假时钟）：对 `live-expiry` 设
`K=1、优先=[expiry-vip]`；在 `m0=29939432` 给 `old-timer` 写 6 笔
（4×200 + 2×500，主桶），在 `m0-4=29939428` 给 `boundary-cust` 写 1 笔。
脚本每 10 秒用**自然时钟**轮询，观察到的总量变化与过期规则逐分钟吻合：

| 服务器当前分钟 | 窗口下限 | 查询总量（请求/5xx） | 说明 |
| --- | --- | --- | --- |
| 29939432（播种当分钟） | 29939428 | 7 / 2 | 主桶 6/2 + `m0-4` 边界桶 1/0 |
| 29939433 | 29939429 | 6 / 2 | `m0-4` 边界桶已按原分钟过期，少 1 笔 |
| 29939434 / 435 / 436 | 430 / 431 / 432 | 6 / 2 | 主桶 `m0=432` 仍在 `[cur-4,cur]` 内 |
| **29939437（=m0+5）** | 29939433 | **0 / 0** | 主桶也按原始分钟到期，全部计数消失 |

最终断言全部通过：`old current-minute bucket expired naturally after ~5 min`、
`expiry query still reconciles`（到期后空窗口对账仍 `match=true`）、
`priority customer row retained with zeroed series`（优先客户行保留、分钟点归零）。

> 过程说明：第一次后台运行该测试时，承载它的 Uvicorn 是用后台任务默认 10 分钟
> 超时启动的，在约第 10 分钟被执行环境回收，导致轮询连接拒绝、测试脚本以
> `EXPIRY_EXIT=1` 中止（失败发生在测试基础设施，不是服务逻辑；服务日志中此前的
> 数百次请求均为 202/200/422，无 500）。改用 60 分钟超时重启服务器并给轮询加
> 瞬时连接重试后重跑，即得到上述 19/19 的完整结果；首次失败日志保留在
> `/tmp/expiry-attempt1-server-killed.log`。

## 8. 完成前核对的实际改动

### 8.1 本次总览修复改动（在既有平台档案之上）

- `app/store.py`
  - 把原 `query()` 拆成 **锁内快照** `_snapshot_route_locked()`（深拷贝原始
    `route→customer→minute→[req,5xx]` 单元格，临界区只做内存复制）与 **锁外纯函数
    分区** `_build_query()`；`query()` 的输入输出契约完全不变，原有 13 组自测无需
    改动即全绿；
  - 新增 `overview(as_of=None)`：只读一次时钟确定五分钟窗口，在同一个锁持有期内复制
    全部候选路由的配置与单元格，并按“显式配置 **或** 窗口内有流量”过滤路由；聚合在
    锁外逐路由进行，因此大路由汇总不再阻塞其他路由上报；
- `app/main.py`
  - `GET /v1/routes` 改为调用 `store.overview()`：保留每行原有字段
    （`route/config/totals/reconciliation.match`），顶层新增本次使用的五分钟窗口
    `window`，并新增与 stats 同义的 `?at_minute=` 回看参数（非法值返回 422
    `BAD_AS_OF`）；
- `scripts/selfcheck.py`：新增第 9 节 4 组确定性检查（可见性规则、翻转时钟单窗口、
    reset 门控快照一致性、聚合不阻塞他路由上报），总数 13 → **17 组**；
- `scripts/live_check.py`：新增总览专项 10 项 HTTP 检查（含 3 线程 × 200+ 代
    reset/reseed 竞态），快速阶段 15 → **25 项**；
- `README.md`：补充 `/v1/routes` 总览语义小节（第 6 节）与本次实测记录（7.0、7.2.1）。

未改动：`timeutil.py`、ingest/配置/stats 接口的行为、Dockerfile、docker-compose.yml、
requirements.txt、Swagger 静态资产、`scripts/demo.sh`。

### 8.2 核对方式与结论

- `python -m py_compile` 全部源码/脚本通过；
- `scripts/selfcheck.py` → **17/17 PASS，SELFCHECK_PASS**（旧 13 组零改动全绿，
  新 4 组针对本次修复；另已验证新测试在旧代码上全部失败，确认为有效回归测试）；
- 真实 Uvicorn + `scripts/live_check.py` 快速阶段 → **25/25 PASS，LIVE_CHECK_PASS**；
- 真实墙钟跨分钟轮询（工作区外临时脚本）→ 捕获分钟切换前后 157 个响应，窗口标注、
  边界桶老化、显式路由零流量保留、纯流量路由出窗消失全部符合预期；
- 真实 HTTP 清空竞态（269 代 reset/reseed + 4 总览线程）→ 无混合行、无 5xx；
- `curl /docs` 200 且 HTML 引用 `/static/swagger/...`；`/openapi.json` 仍含全部
  10 条路径，`/v1/routes` 已登记 `at_minute` 参数；
- `docker-compose.yml` 经 PyYAML 解析与结构断言（端口、build、healthcheck、环境
  变量）；Dockerfile 健康检查单行命令对运行中的服务实跑退出码 0；
- 到期（expiry）相关逻辑本次未改动，确定性自测中的到期两组检查仍通过；既有
  `expiry-live-result.log` 为上一轮墙钟实测产物，本次未重跑约 5 分钟的 `--expiry`
  长测（无相关代码变更）。

### 8.3 首轮交付的文件清单（平台档案，保留备查）

- 源码：`app/__init__.py`、`app/timeutil.py`、`app/store.py`、`app/main.py`
  （10 个 HTTP 路径与中文 OpenAPI 说明）；
- 离线文档资产：`app/static/swagger/`（Swagger UI 5.18.2 的 bundle/css/favicon，
  由 npm 官方 tarball 解包取 4 个文件，CSS 无外部 URL 依赖）；
- 部署：`Dockerfile`、`docker-compose.yml`、`requirements.txt`、
  `.dockerignore`、`.gitignore`；
- 测试/演示：`scripts/selfcheck.py`、`scripts/live_check.py`、`scripts/demo.sh`；
- 验证产物：`demo-transcript.txt`、`expiry-live-result.log`（被 `.gitignore` 的
  `*.log` 规则忽略但保留在工作区）；
- 本地验证用虚拟环境与 `__pycache__/` 均被 `.gitignore` 忽略，不属于交付源码。

## 9. 未完成项与限制（如实说明）

1. **未能在本环境实际运行 Docker Compose**：环境中没有 `docker`/`docker compose`
   二进制与守护进程，当前用户 uid=1001 无 sudo/apt 装包权限，且
   `unshare -Ur` 被禁（无法 rootless Docker）。因此 Compose/Dockerfile 只做了
   YAML 解析与逐行审查，镜像构建与 `compose up` 需在有 Docker 的环境执行
   （预期一条命令即可；应用本身已用同版本 Python + 钉选依赖在 venv/uvicorn 实测）。
2. **纯内存、单进程**：重启或 `docker compose down` 数据丢失；当前模型匹配任务的
   分钟级短时窗口与演示/值班排障场景。若要多副本水平扩展或持久化，需把
   `MinuteStore` 换成 Redis（按 `route:customer:minute` 哈希/排序集合 + TTL 600s）
   或类似存储，并把配置放共享 KV；接口与对账逻辑可保持不变。
3. **未做鉴权/限流/审计**：任务未要求；生产接入网关时应在前面加认证、配额与
   上报批量接口（当前为单笔 `POST /v1/records`，已预留清晰的批量扩展点）。
4. **普通客户排名规则**采用窗口请求量（并列看 5xx、再看名字），这是确定性的
   合理默认；若值班希望按“最近活跃”或 5xx 优先排序，只需改 `store._build_query`
   中 `regular_rows` 的排序键，分区与对账不受影响。
5. `?at_minute=`（stats 与 routes 两个查询接口均支持）与 `/v1/admin/reset`、
   `/v1/demo/seed` 是为可测试性和 /docs 演示提供的只读回看/管理辅助接口；
   生产部署可按需要移除或加权限。
6. **未重跑约 5 分钟的 `live_check.py --expiry` 墙钟长测**：本次修改不涉及入库、
   裁剪与到期路径（`ingest/_prune_locked/bounds_for` 均未改），确定性自测中的两组
   到期检查仍全绿；上一轮 19/19 的墙钟到期实录保留在 `expiry-live-result.log`。
