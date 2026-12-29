# 采集/双副本/研究快照三层水位、缺口回执下钻、因子排行、全血缘复用及算力容量 HTTP 读契约

从 [模块地图](agent-map.md)、[API 概览](api.md)、[Drive 研究快照与隔离试迁移](drive-research-library.md)、[研究对象与 PIT 数据契约](research-data-contracts.md) 或 [`research.v4` 矩阵与 GPU 协议](research-v4-protocol.md) 进入。数据脱敏与入仓规则遵循 [数据入仓防护](data-guard.md)。

本文档定义 `finance-api` 面向下游 `fertile` 生产状态采集、`web` 网关（生产机状态与实时雷达代理）及 `frontend` 界面（接口设置水位诊断、K 线+期权时点叠加、`/factors?view=screener` 因子筛选排行、研究目录全血缘复用及算力容量面板）的只读 HTTP 契约与 Python 状态投影辅助函数。

---

## 1. 模块职责与安全硬边界

| 模块路径 | 语言 / 层级 | 暴露路由或接口 | 核心职责 |
| --- | --- | --- | --- |
| [`python/fertile_finance/data_layer/ingest_status.py`](../python/fertile_finance/data_layer/ingest_status.py) | Python `data_layer` (rank 1) | `summarize_production_watermarks` / `summarize_source_watermarks` / `summarize_watermarks_by_source` | 按 `ib`、`options`、`tape`、`events` 四源投影采集、双副本归档与 Drive `dev` 研究快照水位、重试时刻、积压原因与最多 32 个合法缺口标的，字段与下游 `web/src/ops/production.rs` 1:1 对齐 |
| [`crates/finance-api/src/radar/watermarks.rs`](../crates/finance-api/src/radar/watermarks.rs) | Rust (`finance-api::radar`) | `GET /api/v1/market/radar/watermarks`<br>`GET /api/v1/market/radar/option-overlay`<br>（及 `/api/v1/market/radar/coverage` 增量字段） | 三层水位汇总、单日缺口直达分区与处理回执下钻、受许可门禁保护且严格防 T+1 持仓量前视的时点 K 线+期权截面叠加 |
| [`crates/finance-api/src/research_index.rs`](../crates/finance-api/src/research_index.rs) | Rust (`finance-api`) | `GET /api/v1/factors/screener`<br>`GET /api/v1/research/catalog`<br>`GET /api/v1/research/lineage`<br>`GET /api/v1/research/capacity` | 已核验发布的横截面因子排行、`ObjectRef` / `CatalogIndex` / `lineage-index.v1` 目录与正反向复用血缘遍历、托管 Colab 与 24h 研究节点算力容量只读汇总 |

[按流发布的分钟分区](integrations/minute-source-plan.md)使用 `feeds/` 对象 ID 前缀，单独记录三层进度。Python 与 Rust 的旧四源水位均排除此命名空间，未识别的股票流与期货流不归入 IB 或期权。

### 三条常设红线

1. **零浮点契约（`RadarDecimalText` / `ResearchDecimalText`）**：OpenAPI 导出的所有价格、行权价、成交量、成交额、持仓量（OI）、隐含波动率（IV）、偏度（Skew）、Greeks、Rank-IC、ICIR、净/毛收益率、换手率、相关性、组合权重与剩余计算单元（CU）一律使用带正则约束的精确十进制字符串（`type: "string"`）或精确整数，**严禁 `f64` / `f32` / JSON `number` 浮点泄漏**。快照文件出现裸 JSON 浮点数时直接按损坏快照拒绝（HTTP `500`）。
2. **零路径与零凭据泄漏**：所有文件与 SQLite 账本统一经 `O_NOFOLLOW` 描述符（`read_store` / `_open_ro_sqlite`）只读打开，拒绝软链接越界；HTTP 响应与错误体绝不回显宿主机绝对文件系统路径、`rclone crypt` 口令、`catalog_key`、API Token 或未脱敏 IBKR 账户号（如 `DU1234567`、`U7654321`）。
3. **零 Holdout 污染与零时点前视**：
   - `research_snapshot_at` 与 `research_snapshot_published` **仅**统计 `visibility_partition == "dev"` 的已发布快照水位，任何 `holdout` 分区记录绝不推进开发侧可见水位；
   - 时点期权叠加强制执行 `quote_ts_ns <= bar_close_ns` 且 `oi_available_ts_ns <= bar_close_ns`，彻底阻断 T+1 早晨发布的 EOD 持仓量混入 T 日日内或收盘柱。

---

## 2. Python 生产状态三层水位投影（`ingest_status.py`）

`summarize_production_watermarks` 在纯 Python 3.12 标准库环境即可运行，不发起任何网络请求，按 `("ib", "options", "tape", "events")` 产出可直接写入生产 `status.json["coverage"]` 的封闭字典列表：

- **基础覆盖计数**（均限制在 `< 2^53` 精确整数范围，且满足 `first_day` 与 `last_day` 同空或 `first_day <= last_day`）：
  `product`、`first_day`、`last_day`、`completed`、`pending`、`gaps`、`blocked`、`archived`。
- **v2 扩展水位与积压诊断字段**（`omit_none_optional=True` 时自动省略未设置项）：
  - `latest_data_at`（RFC3339 UTC）：源最新有效采集或封存记录时间；
  - `verified_archive_at`（RFC3339 UTC）：双副本 `history-v1/cache.sqlite3` 已核验 `Receipt`（无需读取 `catalog_key`）或账本归档回执水位时间；
  - `research_snapshot_at`（RFC3339 UTC）：来自 `publish_watermarks.sqlite3` 或 `dev` 目标目录 `research-dataset-index.v1.json` / `research-dataset-manifest.v1.json` 的 `dev` 快照时间；
  - `next_retry_at`（RFC3339 UTC）：由 `due_ms`、`pause_until` 或 `next_ns` 推导的最近重试调度时刻（限制在 `[2000-01-01Z, now + 366d]`）；
  - `backlog_by_cause`（`slug -> count`，最多 32 项）：通过 `normalize_cause_slug` / `valid_cause_slug` 归一化为小写 ASCII 封闭 token，自动将含路径（`/`、`..`）或敏感词（`password`、`api_token`、`client_secret` 等）的异常原因折叠为 `"other"`；
  - `sample_gap_symbols`（最多 32 项）通过 `sanitize_gap_symbols` / `valid_gap_symbol` 去重并保留可操作的大写标的、期权根。IB 水位还保留[清单内的定月期货](../crates/finance-ib/src/market/reference.rs)，包括以数字开头的 `6E-YYYYMMDD`。所有来源均过滤账户样式。

---

## 3. 雷达水位、缺口至分区回执下钻与时点期权叠加

### 3.1 `GET /api/v1/market/radar/watermarks`（及 `/api/v1/market/radar/coverage` 增量字段）

同时挂载于主 HTTP 路由与独立私有 Unix Socket `serve-radar`（响应头固定 `Cache-Control: private, no-store`）。

- **查询参数**（`RadarWatermarksQuery`，未知参数一律返回 `400`）：
  - `source`（可选）：`ib`（别名 `ibkr`）| `options`（别名 `theta`）| `tape`（别名 `flow`）| `events`（别名 `macro`）；
  - `symbol`（可选）用于下钻合法标的或期权根。查询定月期货时使用实际到期日，指定 `source=ib` 或省略来源。查询只读本地账本，不改变授权、订阅或采集清单；
  - `start` / `end`（可选，`YYYY-MM-DD`，跨度 `< 93` 天）：下钻日期窗口；
  - `limit`（可选，`1..=200`，默认 `50`）：返回的分区与回执下钻记录上限。
- **响应结构**（`RadarWatermarksResponse`）：
  - `as_of`：服务器观测 UTC 时间；
  - `sources`：每源 `RadarSourceWatermark`（含 `access`、基础计数、`latest_data_at`、`verified_archive_at`、`research_snapshot_at`、`pending_backfill_window`、`next_retry_due_ms`、`next_retry_at`、`backlog_by_cause`、`sample_gap_symbols`）；
  - `partitions`：按日分区与回执下钻列表 `PartitionReceiptDrilldown`，允许用户或 Agent 将任意缺口直接定位到底层分区与处理记录：
    - `partition_key`：规范化逻辑分区键（如 `"ibkr/bars.1m/MSFT/2025-11-26"`）；
    - `receipt_sha256`：64 位小写十六进制双副本回执摘要；
    - `archive_replicas_verified`：双副本远端归档是否已完成读回签名核验；
    - `research_snapshot_published` 依据当前开发清单摘要关联的来源、根和交易日逐日判断，与归档核验独立。只有来源水位、留出记录或其他标的的快照均不算。无状态库时只沿开发索引读取摘要与引用核验通过的清单，仅单日分区可由清单直接推断交易日。
    - History 缓存通过 `history_series` 将内部系列标识关联到来源与通道，只用已核验回执时间和账本实测时间。缺失时返回空，不使用缓存访问或收市时间代替。
    - 在纽约时间 18 时起，定月期货可按已开盘的下一交易日下钻，周末及休市日仍按交易日历校验。
    - `attempt_count`、`due_ms`、`failure_cause`；
    - `settled_sparse` 与可选 `settled_sparse_detail`（收盘后多轮一致性复核次数 `confirmations`、应有分钟数 `expected_minutes` 与实测分钟数 `observed_minutes`）。
- **`GET /api/v1/market/radar/coverage` 向后兼容增量**：
  - 日内任务按单个切片计数，另将同许可的日快照按根和交易日一次计入，链与持仓量回执不重复计数。分区回执用 `option.chain`、`option.oi` 或 `ingest.rows` 标示对应产品。待领取、重试和受阻依据工作状态，混合切片按 blocked、retry、paused、running、waiting、done、empty 顺序判定。
  - 热明细释放后，叠加接口返回 503，逐笔页标记 pending，覆盖页标记待补。回填完成后才重读明细。原始逐笔恢复不能证明研究明细已归档。单根成交冲突只标记对应根，断流仍按日报告。
  - `MinuteCoverage` 新增可选 `watermarks: Option<RadarSourceWatermark>`；
  - `CoverageDay` 新增可选 `receipt: Option<DayPartitionReceipt>`；当未设置时序列化自动省略，100% 兼容既有客户端。

### 3.2 `GET /api/v1/market/radar/option-overlay`

为 Web 行情与研究复盘页面提供单次请求的「时点标的 K 线柱 + 可见期权链/成交活跃度/持仓量/波动率偏度」叠加视图。

- **许可门禁**：同时校验 `ib.access`（核对 `handoff.ib_license`）与 `theta.access`（核对 `option_owner.license`）；任一许可 `display_live == false` 时返回 `403 market_read_forbidden`，源未连接时返回 `503 market_read_source_unavailable`。
- **查询参数**（`OptionOverlayQuery`）：
  - `symbol`（必填）使用标的根代码，拒绝定月期货、`VX-*` 与非法符号；
  - `session_date`（必填，`YYYY-MM-DD`）；
  - `minute`（可选）：美东（ET）分钟起点（如 `570` 代表 `09:30–09:31 ET`），缺省取该交易日最后已闭合分钟；
  - `bar_close_ns`（可选）：柱窗口内的显式 UTC 纳秒截止点（若超出该柱闭合时刻 `computed_bar_close_ns` 立即以 `400` 拒绝，防止调用方越界偷看未来分钟）；
  - `expiry`（可选）、`max_contracts`（`1..=200`，默认 `64`）。
- **双重防前视过滤**：
  1. 逐笔成交配对（`pairs`）、期权分钟柱（`option_bars`）与分钟 Greeks（`greeks`）要求事件与到达时间均满足 `quote_ts_ns <= bar_close_ns`，被拦截记录计入 `activity_summary.excluded_future_quotes`；
  2. 持仓量（`contracts`）要求具备明确发布时间 `oi_ns` 且满足 `oi_available_ts_ns <= bar_close_ns`（缺失 `oi_ns` 或 T+1 早晨发布的记录一律剔除并计入 `activity_summary.excluded_future_oi`）。
- 显式截止可取分钟起点到终点，含两端。闭合前 `underlying_bar` 为 null，参考价只取截止时已可见的最新 Greeks 现价。没有现价时保留空偏斜，按合约键排序。
- 同一逐笔仅在当时可见的版本中按 live、ordered、strict、inclusive 选一次。更正、冲突及量价不一致的记录剔除。单份历史配对或方向不稳定的成交计入张数和可核准金额，不计净方向。按 `theta.multipliers` 配置计算权利金，普通根默认 100。含数字且未核准乘数的根仅保留张数和方向，不贡献金额，因此金额合计 0 也可能表示无可核准的金额。
- 成交、闭合分钟、Greeks 和按合约取最新可见交易日的持仓量先汇总，再用 `max_contracts` 限制链表。每次请求最多读取 500000 条匹配输入、累计 50000 份不同合约。超过任一上限返回 503，不提供截断汇总。

---

## 4. 横截面因子排行、`ObjectRef` 全血缘复用与算力容量读契约

### 4.1 `GET /api/v1/factors/screener`

只读读取离线已核验发布的横截面因子排行快照（`finance-state/factor-research/screener-v1.json` 或 `research_root/factor-research/screener-v1.json`），不触发任何在线研究或回测计算；快照未发布时返回 `200` 空列表与 `freshness: "unknown"`。

- 支持按 `factor_id`、固定 `version`（传入 `"latest"` 等可变别名返回 `400 mutable_version_forbidden`）、`review_state`、`universe` 过滤及 `after` + `limit`（`1..=100`）游标分页。按排名、标识、版本及种类升序返回，续页原样传入 `rank@id@version@kind`。旧式三段游标继续跳过对应排名、标识与版本的整组条目。跨版本恢复并列页时建议从首页开始。
- 换手和成交额不得为负，相关系数绝对值不超过 1，覆盖率在 0 到 1 之间，百分位为 0 到 100。按原始十进制文本判界，支持 48 位整数、32 位小数。
- 每条 `FactorScreenerItem` 同时携带：
  - 因子级不可变身份与评价摘要：`object_ref`（`kind/id/version/digest`）、`review_state`、`tradable: false`、`study_digest`、`access`、精确十进制字符串 `rank_ic`、`icir`、`net_return`、`gross_return`、`turnover`、`max_pairwise_corr`、`coverage_ratio`、`dataset_window` 与 `applicability_bounds`；
  - 面向前端 `/factors?view=screener` 的标的池横截面排名 `universes`（`id`、`label`、`traded_value_currency` 及每标的 `rank`、`instrument`、`value`、`percentile`、`return_5d_percent`、`return_20d_percent`、`traded_value`、`freshness`）。

### 4.2 `GET /api/v1/research/catalog` 与 `GET /api/v1/research/lineage`

传递遍历以含摘要的完整引用判重。引用同一版本但摘要不同的对象时，悬空引用保留依赖边且不携带已登记元数据，匹配摘要的引用继续展开上游。

自动识别 `drive_library_migration.py` 原子切换的活动指针 `active_pointer.v1.json -> releases/<active_release_id>/catalog/lineage-index.v1.json`，或直接读取 `catalog/lineage-index.v1.json` / `object-catalog.v1.json`。

- **`GET /api/v1/research/catalog`**：
  - 支持按七大逻辑分类 `category`（`bars | options | macro | library | factors | studies | strategies`）、十四种具体 `kind`、`id`、`instrument`、`topic`、`quality_status`、`review_state`、`visibility_partition`（`dev | holdout`）、时间窗 `[start_ns, end_ns]` 及 `cursor=offset:<N>` + `limit`（`1..=200`）分页查询；
  - 每个 `ResearchCatalogItem` 返回完整 `ObjectRef` 信封视图 `envelope`、正向依赖 `dependencies`、产出 `outputs`、全库反向消费方 `consumers`、脱敏后的旧引用别名 `legacy_aliases`（如 `sheet:<file_id>:gid=0@r3`）及结构化产物元数据 `metadata`（涵盖 `hypothesis`、`formula_dag_summary`、`parameters`、`source_reference` 含 `section`/`tab`/`cell_range`、`sample_interval`、`data_gaps`、`validation_and_holdout` 揭示审计、`correlation_blocks`、`combination_weights` 与 `applicability_limits`）。
- **`GET /api/v1/research/lineage`**：
  - 强制要求固定 `(kind, id, version)`（拒绝 `"latest"` -> `400`；若传入 `digest` 与在册摘要不符 -> `409 object_ref_digest_mismatch`；未注册 -> `404 research_object_not_found`）；
  - 当 `transitive=true`（默认）时，执行有向图 BFS 遍历：
    - `forward_dependencies`：返回直接与传递上游依赖（含距离 `distance`、信封、元数据与 `tainted_license` 传染标记）；
    - `reverse_consumers`：返回直接与传递下游复用方（清晰展示下游哪些相关性矩阵、小模型、组合研究运行或策略模板复用了该产物！）；
    - `edges`（支持 `cursor=offset:<N>` 分页）与 `integrity`（悬空引用数 `dangling_refs_count`、环检测 `has_cycles`、`holdout_leak_detected` 与 `license_tainted`）。

### 4.3 `GET /api/v1/research/capacity`

不接受任何查询参数（带参数返回 `400 invalid_capacity_query`），只读汇总托管 Colab GPU 派单器状态与在线 24h 研究节点能力清单：

- 当状态文件尚未生成时，干净返回 `state: "unconfigured"`、`dispatcher.status: "unconfigured"`、`nodes: []` 默认空态；
- `dispatcher` 汇总 `status`、`active_colab_sessions`、`max_colab_sessions`、`available_tiers`（`T4 | L4 | A100 | H100`）、精确十进制 `remaining_daily_cu`、`last_orphan_reap_at`、`reaped_orphans`、`low_cu_alert` 与有效未过期 `online_research_nodes`；
- `nodes` 原生兼容 `gpu-capability-manifest.v1`（由 `gpu_capabilities.py` / 节点自检生成）与节点摘要结构，输出 `node_id`、`state`、`gpu_model`、`gpu_tier`、`vram_mb`、`free_vram_mb`、`cuda_version`、`verification_mode`（**严禁 `simulated: true` 或无物理 GPU 的节点伪造 `hardware_verified`，违者直接按 `500 research_capacity_invalid` 拒绝**）、`verified_at` 与 `expires_at`。

---

## 5. 本地验证命令

测试源码位于 [`crates/finance-api/tests/watermarks_lineage_and_screener.rs`](../crates/finance-api/tests/watermarks_lineage_and_screener.rs) 与 [`tests/test_ingest_watermarks_status.py`](../tests/test_ingest_watermarks_status.py)：

```bash
CARGO_TARGET_DIR=/tmp/fertile-cargo-cache/finance cargo fmt --all -- --check
CARGO_TARGET_DIR=/tmp/fertile-cargo-cache/finance cargo clippy -j 2 --workspace --all-targets --locked -- -D warnings
CARGO_TARGET_DIR=/tmp/fertile-cargo-cache/finance cargo test -j 2 --locked -p finance-api --test watermarks_lineage_and_screener
PYTHONPATH=python python3 -B -m unittest tests/test_ingest_watermarks_status.py -v
python3 -B scripts/check_python_layers.py
python3 -B scripts/data_guard.py staged
```
