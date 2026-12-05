# CI 制品字节计量 · 双 SQLite 分片退役演练台

两个下载进程把 CI 制品的传输字节数分别写入两份 SQLite 库（`shard_a.db` / `shard_b.db`，
对应页面上的「入口 A / 入口 B」）。准备缩减下载进程时，值班员需要撤下其中一份库，
同时**继续查询每个制品的累计下载量、继续接收上报**。

本仓库用一个 Flask 本地演练页把整条退役流程做成可操作、可交错、可故障注入的演练：

- 从 **两个入口**上报字节增量（带 `event_id` 幂等键）；
- 按制品查询 **跨两份库去重后的累计字节**；
- 启动对指定分片的退役，操作先停在 **生效前暂停检查点**——此时仍可查询、上报；
- 在检查点选择 **继续切换** 或 **模拟失败**；切换窗口内上报可选
  **短等（wait，超时 503 可同 ID 重试）** 或 **立即转到保留库（redirect）**；
- 切换流程：`draining（切换窗口）→ merging（目标库幂等合并进保留库，单事务）→ completed（路由切 retired）`；
- 任一环节故障/中止 → **回滚为双分片读写**，已确认的上报（含已 redirect 到保留库的）全部保留并计入总量；
- 退役成功后一键 **把退役库文件移到 `data/retired/` 归档**，然后 **重启服务/容器**，
  仍能查到完整总量、两个入口的新上报仍写入保留库。

## 用 Docker Compose 启动（推荐）

```bash
docker compose up --build -d        # 构建并后台启动
docker compose ps                   # 健康状态
# 打开 http://localhost:8000
docker compose logs -f drill        # 看日志
docker compose restart drill       # 验证“移库后重启”的持久化
docker compose down                 # 停止；数据保留在宿主机 ./data
```

- 端口：`8000:8000`
- 数据卷：`./data:/data`（两份分片库、`coordinator.db` 控制面状态、`retired/` 归档库都在宿主机）
- 健康检查：`GET /api/health`（容器内用 Python 标准库探测，无需 curl）
- 切换窗口默认 1200ms（`DRILL_SWITCH_DELAY_MS` 可调），方便在页面/自测中制造交错。

> 没有 Docker 时也可以本地直接跑（需要 Python 3.11+）：
>
> ```bash
> python3 -m venv .venv && . .venv/bin/activate
> pip install -r requirements.txt
> DRILL_DATA_DIR=./data python -m drill.server     # http://127.0.0.1:8000
> ```

## 页面操作导览

1. **分片状态卡**：A/B 两库按**各库实际已提交记录**显示事件数、库内字节合计、
   文件大小与当前状态（正常 / 切换目标 / 待移库 / 已移走）；卡内「计数口径」
   行标明数字来源——事件数与字节数取自该库 `shard_stats` 持久计数表，与
   `increments` 台账在同一事务维护（两个数同源），每 1.5s 刷新只做一次主键
   读取、**不再全量扫描台账**；旧卷首次接入会显示「已一次性补齐」（backfill），
   移走后显示「旧数已撤下」。
2. **① 上报字节增量**：选入口、填制品名与字节数；`event_id` 预填（可换、可留空自动生成）。
   策略三选一：
   - `默认短等`：切换中请求短暂等待切流结果；
   - `显式短等 wait`：自定义等待毫秒数，超时返回 `503 SWITCH_IN_PROGRESS`，**本次未入账**，
     结果框提供「用同一 event_id 重试」；
   - `转到保留库 redirect`：切换窗口内立即写入保留分片。
   成功结果会显示实际写入的物理库与路由（`home` / `redirect_to_retained` /
   `waited_then_retained` / `waited_then_restored_home` / `all_to_retained`）。
   成功后可点「用同一 event_id 重放一次」验证幂等去重。
   另有「生成示例流量」（6 条固定事件、交错落在两入口）与「重置演练数据」。
3. **② 查询总量**：输入/选择制品名查询；留空看全部制品表。
   大数字为**跨片按 `event_id` 全局去重**后的权威累计，并给出按原始入口的贡献条、
   被折叠的跨片重复数与载荷冲突（正常为 0）。
4. **③ 退役编排**：选要撤下的分片 →「开始退役」→ 出现带步骤条的检查点卡片：
   - 暂停态：「▶ 继续切换」（可勾选注入故障，故障点可选切换窗口/合并事务/切流提交，
     可设窗口延迟）或「⛔ 模拟失败（回滚双分片）」；
   - 切换中：可「🛑 注入中止并回滚」；
   - 成功：显示合并条数与「📦 移走退役库」按钮；移库后显示归档路径与重启指引；
   - 失败：红色卡片展示原因与「双分片已恢复」，可关闭后开始新一轮。
   下方「退役操作记录」表保留全部操作、错误与合并/移库明细。
5. **④ 台账 + 操作日志**：最近 40 条已入账增量（含物理库与原始入口标记）与浏览器端操作日志。
   页面每 1.5s 轮询状态、每 3s 刷新总量与台账。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查 |
| GET | `/` | 演练页 |
| GET | `/api/state` | 路由模式、活动/最近操作、分片状态、配置、数据目录 |
| POST | `/api/report` | 上报增量。body：`entry(a/b)`、`artifact`、`bytes`、可选 `event_id`、`note`、`switch_policy(normal/wait/redirect)`、`wait_timeout_ms` |
| GET | `/api/totals?artifact=…` | 去重后总量；不带 artifact 返回全部制品与跨片重复统计 |
| GET | `/api/increments?artifact=…&limit=40` | 已入账台账（原始行，带 `physical_shard`） |
| POST | `/api/retire/start` | `{target:"a"|"b"}`，创建停在 paused 的退役操作 |
| POST | `/api/retire/<id>/resume` | `{switch_delay_ms?, inject_failure?, fail_stage:"drain\|merge\|cutover"}`，后台执行切换 |
| POST | `/api/retire/<id>/fail` | 暂停态立即回滚；切换中置中止信号，线程在检查点回滚 |
| POST | `/api/retire/<id>/detach` | 把退役库文件（含 -wal/-shm/-journal 若有）移到 `data/retired/` |
| GET | `/api/ops` | 退役操作历史 |
| POST | `/api/seed` | 生成示例流量（固定 event_id，重复调用幂等） |
| POST | `/api/admin/reset` | 清空 `data/` 运行期数据并恢复双分片初始态（有活动退役时拒绝） |

错误约定：`400 VALIDATION_ERROR`、`409 CONFLICT/RETIREMENT_STATE`（同 event_id 不同载荷、
活动操作冲突、终态再操作、retired 后再开退役）、`404 NOT_FOUND`、
`503 SWITCH_IN_PROGRESS`（短等超时且**未入账**，带 `retry_after_ms`）。

## 一致性与故障语义（实现要点）

- **只计一次**：每条增量的 `event_id` 是幂等键，分片表内 `PRIMARY KEY`；
  上报前还会跨两片做一次同 ID/同载荷检查；总量查询对两片（退役后只读保留库）的行
  按 `event_id` 去重（稳定取首见行），并报告 `duplicates_collapsed` 与载荷冲突。
  因此重放、切换期 redirect 与合并副本都不会重复计数。
- **未入账不计**：只有 SQLite 事务提交后接口才返回成功；短等超时返回 503 时不写任何行；
  合并在单事务内 `INSERT OR IGNORE … SELECT`，故障即回滚。
- **卡片计数与台账同事务（本次加速的核心）**：每个分片库内新增 `shard_stats`
  单行计数表（`events` / `total_bytes` / `source`），普通上报在插入
  `increments` 的**同一事务**内 UPSERT 累加；合并时按合并前后
  `COUNT(*)`/`SUM(bytes)` 的**真实差值**累加——被 `INSERT OR IGNORE` 跳过的
  同号记录 `inserted=0`、不加数，合并事务回滚时计数随之一并撤销。因此：
  - 卡片两个数永远来自同一份已提交台账，刷新（`GET /api/state` 每 1.5s）
    与重启都只读计数行（O(1)），不再每次 `COUNT/SUM` 全表扫描；
  - 合并事务未提交时，卡片经独立短连接读到的仍是上一个已提交计数（实测
    合并持事务 2s 期间 10+ 次轮询均为旧值，单次 `stats()` 读取约 0.5ms）；
  - 旧数据卷（只有 `increments`、没有 `shard_stats`）首次接入时在
    `bootstrap/init_schema` 做**一次**全量补齐并落盘（`source=backfill`），
    此后刷新与进程重启均不再扫描（新实例扫描计数为 0）；
  - 退役库 detach 移走后 `stats()` 返回 `exists=false`，前端撤下事件/字节
    旧数；`/api/admin/reset` 删除库文件并重建空计数行，卡片从 0/0 起算；
  - 切流提交点故障发生在**合并提交之后**时，两库保留各自实际存有的记录
    （目标库原件不删、保留库含已提交合并副本），卡片按实存显示；故障后
    重试同一退役，合并跳过全部同号记录，保留库计数不重复增加。
- **失败恢复**：任何切换故障/中止都把 `coordinator.db` 中的路由模式置回 `dual`、
  清空活动操作；目标库全程不被修改/删除；保留库中已提交的 redirect 等写入继续存在，
  总量（跨片去重）完整。短等中被唤醒的上报在回滚后改投恢复的本入口库。
- **成功与重启**：合并提交后才把模式置为 `retired` 并通知等待中的上报；
  detach 只移动目标库文件；重启时 `bootstrap()` 读取控制面状态——retired 模式只初始化
  保留库、**不会把已移走的退役库重建为空库**；切换中崩溃的残留操作会被判定失败并回滚 dual。
- **持久化布局**（`DRILL_DATA_DIR`，容器内 `/data`）：
  ```
  data/
    shard_a.db            # 入口 A / 下载进程 1 的库（退役后被移走）
    shard_b.db            # 入口 B / 下载进程 2 的库（最终保留库，含合并历史）
    coordinator.db        # kv 路由模式 + ops 退役状态机（独立于分片）
    retired/
      shard_a.retired-<时间戳>-<随机>.db   # 移走的退役库归档，仍可独立打开核对
  ```

  每个 `shard_*.db` 内同时包含 `increments` 台账表与 `shard_stats` 单行计数表；
  计数随库文件一起持久化，退役库移走/归档时其计数也随归档库保留。

## 自测

```bash
# 全流程 E2E：脚本自行在临时目录拉起真实 python -m drill.server 子进程，
# 含并发交错、6 个场景与多次真实进程重启（仅依赖标准库 + 被测环境的 Flask）
python scripts/self_test.py

# 分片计数专项（标准库即可导入 drill；需已装 Flask 依赖）：
# 旧卷补齐/重启免扫、合并未提交并发刷新、回滚不计、重试跳过同号、10 万行性能对比
python scripts/stats_cache_test.py

# 对已用 Docker Compose（或任意方式）启动的服务做在线交错/失败冒烟
python scripts/self_test.py --base-url http://localhost:8000

# 页面 DOM 冒烟（需先 npm install jsdom；可选）：
NODE_PATH=$(npm root -g 2>/dev/null):./node_modules node scripts/jsdom_smoke.js http://localhost:8000 [--seed-click]
```

覆盖的场景（本次交付环境内**连续两次全量运行：127 项断言全部通过、0 失败**）：

1. 基础双入口上报、指定制品总量、同 ID 重放去重、异载荷 409、参数校验、页面与静态资源（17 项）；
2. 成功切换 × 上报交错：暂停期上报、`wait` 成功落保留库、`redirect` 立即转保留库、
   保留入口正常、`wait` 150ms 超时 503 且不计、并发查询单调；合并 A→B 2 条；
   超时事件同 ID 重试入账；权威总量 530/8，并对照朴素 `UNION ALL`=680 vs 去重=530；
   **卡片计数逐段核对**（移库前 A=2/150、B=9/1030；重启后 B 持久 9/1030，新上报后 11/1040）；
   detach 移库；**杀掉并重启服务进程**后总量仍 530/8、两入口新上报后 540/10、归档库可打开且 A 历史=150（29 项）；
3. 退役失败：暂停点模拟失败回滚；合并事务注入故障回滚（物理断言 A 的 5 条在 A、
   B 仅 `b1/redir`，合并副本未进入 B；**卡片同步断言回滚后 A=5/1693、B=2/2077**）；
   短等上报回滚后改投 A；已确认上报总量 3770/7；
   随后再次退役成功（合并 5 条，卡片 B=8/3783）→ 3783/8 → 移库后不变（27 项）；
4. 切换窗口中手动中止：等待中的上报被唤醒改投 A（109/2）、操作 failed、活动操作互斥 409；
   并核对 A 卡片=2/109、未使用的 B 卡片=0/0（9 项）；
5. **合并提交后切流失败 × 卡片实存口径 × 故障重试**（服务端经
   `DRILL_MERGE_HOLD_MS=2000` 把合并事务卡在提交前 2s）：合并保持窗口内轮询
   `/api/state` 十余次、HTTP 全 200，B 卡片连续显示已提交旧值 1/50；切流故障
   回滚 dual 后 A=3/600、B=4/650（合并副本已实际入账）；回滚后新增 A 事件
   （A=4/670）；重试合并 `source_events=4 / inserted=1 / inserted_bytes=70`
   （3 个同号跳过），重试保持窗口 B 始终 4/650，提交后 B=5/720 与物理台账一致；
   移库+真实重启后 A 撤下（exists=false）、B 持久 5/720，新上报后 6/730；
   重启后页面「生成示例流量」走保留库（6 条全落 B、不重建 shard_a.db），B=12（32 项）；
6. **旧数据卷首次接入**：预置只有旧版 `increments`（无 `shard_stats`）的
   shard_a/b.db（3 条/4200B、2 条/4800B），服务首启即 backfill，卡片显示
   `stats_source=backfill` 且计数行与台账聚合一致并落盘；8 次刷新稳定；
   **真实重启进程**后计数不变、基线来源保留、新上报递增到 4/4300；
   `/api/admin/reset` 后两库卡片从 0/0 起算、新上报 B=1/9（13 项）。

`scripts/stats_cache_test.py` 另外在进程内做了 36 项确定性核对：旧卷补齐后
`stats_scans=1`、20 轮刷新不增；新建 `ShardStore` 模拟重启后 `stats_scans=0`；
用阻塞事件把合并事务卡在提交前，另一线程 `stats()` 0.6ms 返回旧值 1/50；
`fault="merge"` 回滚后计数与台账都恢复；二次合并 `inserted=0` 计数不变。
10 万行台账基准（本机 SQLite 3.40）：旧 `COUNT+SUM` 全量扫描平均 **46.9ms/次**，
首次 backfill 一次性 **51.8ms**，新 `shard_stats` 主键读取平均 **0.50ms/次**
（约 **94×** 提速）。

页面侧用 jsdom 加载真实页面与 `app.js` 做了 DOM 冒烟（`scripts/jsdom_smoke.js`，
对本交付环境常驻服务运行）：退役移走态下 A 卡显示「库文件已移走 / 旧数已撤下」
absent 样式、B 卡显示 `8 条（201,053,792 B）` 与计数口径行、徽标为退役生效；
表单上报经真实 submit 监听成功、结果框显示物理库、卡片随轮询自动刷新（B 8→9）；
含 `--seed-click` 的双分片新卷路径点击「生成示例流量」后 A/B 各 3 条；
**14/14 断言通过、0 个页面脚本错误**。对常驻服务的 `--base-url` 在线冒烟 **9/9 通过**。

## 已实现 / 已验证 / 未完成项

**已实现**

- Flask 应用（`drill/` 包：配置、SQLite 存储与跨片去重、退役状态机与路由、API、中文单页）；
- 两份独立 SQLite 分片 + 独立 coordinator 状态库；Dockerfile 与 docker-compose.yml（含健康检查、`./data` 卷、可调切换窗口）；
- **分片卡片持久计数台账 `shard_stats`**：与入账/合并同事务维护事件数与字节数，旧卷首次接入一次性 backfill，刷新/重启只读计数行；卡片 API 新增 `stats_source` 口径字段，页面新增计数口径行；
- 幂等上报、跨片 event_id 去重总量、503 未入账语义、wait/redirect 两种切换策略；
- paused 检查点、继续、三类故障注入、窗口中止、失败回滚双分片、成功合并（按真实插入增量维护计数、跳过同号不加数）、detach 移库、
  重启恢复（含崩溃残留恢复与不重建已移走库；退役后种子流量也路由保留库）；
- 示例流量、重置、操作历史、台账、轮询与操作日志；
- `scripts/self_test.py`（6 场景自托管全流程 + `--base-url` 冒烟）、
  `scripts/stats_cache_test.py`（计数专项 + 性能基准）、`scripts/jsdom_smoke.js`（页面 DOM 冒烟）。

**已验证（在本交付环境内实际执行）**

- 用与容器 `CMD` 完全相同的 `PYTHONPATH=<flask>` 下 `python -m drill.server`
  真实入口启动（端口 8011、临时数据卷，并以 `DRILL_MERGE_HOLD_MS=2000` 制造合并窗口），
  `/api/health`、页面/静态资源 200；现场走查完成 种子→上报→切流故障→重试→移库→重启 全链路；
- `python scripts/self_test.py` 连续两次运行 **127/127 断言通过、0 失败**
  （含真实子进程重启、旧卷补齐重启、合并期间轮询、切流失败重试跳过同号、移库后 seed 不重建库）；
- `python scripts/stats_cache_test.py` **36/36 通过**；10 万行基准卡片计数读取
  46.9ms→0.50ms（约 94×），一次性补齐 51.8ms；
- 对常驻服务的 `--base-url` 在线冒烟 **9/9 通过**；jsdom 页面冒烟 **14/14、0 脚本错误**；
- `node --check drill/static/app.js` 通过；所有改动的 Python 文件 `py_compile` 通过；
  `docker-compose.yml` 通过 YAML 解析与引用路径核对。

**未完成 / 受限项（如实说明）**

- 本沙箱**没有安装 Docker/containerd，也没有 `/var/run/docker.sock`，且无 root**，
  因此未能在此环境实际执行 `docker compose up --build`；Compose 配置未改动、已做
  YAML 解析与路径/健康检查静态核对，应用本身用与容器 `CMD` 完全相同的
  `python -m drill.server` 方式（同环境 Python 3.11 + Flask 3.1.3）验证。
  在有 Docker 的机器上应先跑 `docker compose up --build -d`，打开 http://localhost:8000
  按页面操作，并可执行 `python scripts/self_test.py --base-url http://localhost:8000`
  （在线冒烟只覆盖 API 交错/失败；旧卷/移库+重启/合并窗口的完整断言用默认自托管模式）。
- 性能基准在沙箱临时库（10 万行、单进程短连接）测得，绝对耗时随磁盘/负载变化；
  结论“计数行读取 O(1)、不再随台账行数扫描”与量级提升是稳定的。
- 演练页使用 Flask 内置多线程服务器（定位为本地演练）；未引入 gunicorn/uWSGI 与鉴权，
  如需长期运行可在 compose 中覆盖 `command` 并自行加反向代理/认证。
- 未做浏览器真机（Chrome/Firefox）视觉回归；页面逻辑由 jsdom DOM 冒烟覆盖。
