# 面向 web 的 HTTP API

finance-api 是独立的 Rust / axum 进程。web 通过 HTTP 调用，frontend 只调用 web。旧 `api.subscription_owner` 仅兼容解析，独立 API 不装配真实 IB 股票、期权或深度所有者。API 启动无需 Nautilus、trader 或独立 collector，回测作业由 worker 执行。服务部署由 fertile deploy/ 管理，本仓库 service.yaml 记录组件接口。[行情订阅需求](#行情订阅需求)

用于接口测试和文档的行情样本须来自已登记的合成 fixture。[日常 CI](ci.md) 在 PR 上以基分支 SHA 的硬规则检查 Git 对象，样本来源和 SHA-256 由候选树的清单提供。防护启用前已发布分支的合成样本也须通过该检查。将实际 API 响应、运行日志和数据库留在工作树之外，目录和样本准入方式见 [数据入仓防护](data-guard.md)。

## 运行与配置

```sh
cargo build --locked -p finance-api
# 先建立可读数据根目录；API 不会自动创建它掩盖挂载错误。
mkdir -p /home/box/fertile/data
FERTILE_PROFILE=cloudbox cargo run --locked -p finance-api
```

从仓库根运行；其他工作目录须设置 FINANCE_CONFIG_DIR 为 config 的绝对路径。默认监听 127.0.0.1:8081，覆盖顺序为 config/base.yaml → config/<FERTILE_PROFILE>.yaml → 环境变量。profile 默认 cloudbox，只允许 cloudbox / stable，不决定运行模式或实盘权限。

| 环境变量 | 作用 |
| --- | --- |
| FINANCE_CONFIG_DIR | 配置目录，默认当前工作目录下 config |
| FERTILE_PROFILE | cloudbox / stable |
| FINANCE_API_BIND_HOST | IP 地址，默认 127.0.0.1 |
| FINANCE_API_PORT | 1～65535，默认 8081 |
| FERTILE_DATA_ROOT | 绝对数据根目录，默认 /home/box/fertile/data |
| FINANCE_BINANCE_CONFIG | 沿用 Binance profile 覆盖，仅供 API 读取启用状态和用途许可，默认 `FINANCE_CONFIG_DIR/binance/<profile>.yaml` |

未知 YAML 字段、未知 profile、非法 IP / 端口、相对数据根路径在启动时拒绝。配置不读取账户密钥。finance API 默认绑定 loopback。web 负责调用方授权和限流，部署方只在受控内网显式覆盖绑定地址。

## 接口与状态

- GET /healthz/live：进程存活返回 200，status=ok，checks 含 process=true。
- GET /healthz/ready：实际 read_dir 数据根目录成功返回 200 / ready，否则 503 / not_ready；checks 含 data_root_readable 布尔值。目录没有回测结果仍可 ready；这不是交易、行情新鲜度或 Gateway 健康证明。
- GET /api/v1/backtests/sample：读取数据根下 finance-state/backtests/sample/latest.json。200 返回 run_id、strategy、instrument、start、end、total_orders、total_positions、pnl、currency、generated_at。时间为 UTC RFC3339（序列化时可规范化等价格式）；计数为整数，pnl 为精确十进制字符串，禁止 JSON 数字。当前示例 PnL 是 USD 账户最终余额减初始余额，不使用浮点统计接口；上游示例不下单，因此当前订单 / 持仓计数和 PnL 为零。

没有结果为 404，统一错误体包含 error.code=sample_not_found 和 error.message。不可读为 500 / sample_unreadable，损坏 JSON、字段缺失或金额非法为 500 / sample_invalid；响应不暴露文件路径和底层错误。liveness / readiness 使用健康体及逐项 checks。

## 私有账户读取

开启 `FERTILE_ENABLE_ACCOUNTS=1` 后只能监听回环地址，面向经过管理员校验的 web 进程，拒绝浏览器 Origin 和 Sec-Fetch-Mode。只读接口均返回 `private, no-store`，不接受交易操作。配置和计算口径见[账户手册](accounts.md)。

- `GET /api/v1/accounts` 可按 account 别名选择，默认列出全部启用账户。未配置返回 disconnected。每项提供账户类型、渠道、币种、权益、资金（含可选精确十进制 `settled_cash` 与 `excess_liquidity`，保留负净值与 Margin 负现金）、持仓、匹配差异、统计归因和历史。超过三倍轮询周期标记 stale，采集失败标记 error。模拟与回测以刷新时间判断新鲜度。
- `AccountDay` 的 `net_cash_flow` 和 `twr_return_pct` 表示本期净流量与累计时间加权收益率。`GET /api/v1/accounts/subaccounts` 与 `GET /api/v1/accounts/subaccounts/{account_id}` 在 `EntityAccountView` 上独立输出券商只读估值 `broker_valuation`（`EntityBrokerValuationView`：`freshness` 为 `fresh | stale | missing`、`complete`、`missing_fields`、带符号 `net_liquidation`、`base_currency`、`cash_balance`、`settled_cash`、`available_funds`、`excess_liquidity`、`unrealized_pnl` 与 UTC `as_of_ms`）、初始资金核验 `initial_funding`（`EntityFundingVerificationView`）以及清晰分离的授权状态（`live_authorized`、`live_grant_persistent`、`live_grant_mode`：`none | temporary | persistent`、`live_grant_expires_ns`）、实际执行状态（`execution_mode`、`execution_enabled`）与阻断原因（`block_reasons`），并在 `EntityReconciliationView` 中分离 `internal_tree_status` 与 `broker_reconciled` / `broker_status`；`POST /api/v1/accounts/subaccounts/{account_id}/broker-valuation` 仅更新只读券商估值快照，不改变策略可分配本金或执行开关。详情接口支持 `daily_sub_account_id`、`daily_limit`、`daily_after`，按 `daily_attribution_next_cursor` 读取更早的 `daily_attribution_series`。[估值与逐日归因口径](research-views.md#血缘期权账户与缺口)

- `GET /api/v1/accounts/activity` 必填 account 和 kind。trade 为匹配批次，fill 为原始成交对应的规范化记录，order 为 Paper 对账，flow 为资金流水，group 为手工指定组合。可选 symbol、strategy、group_id、from_ms（含）、until_ms（不含）、limit（1～100，默认 50）、cursor。UTC 毫秒和事件号降序，沿相同过滤条件传回 next_cursor。非法查询、禁用或缺失的账户、异常存储分别返回 400、404、503。
- 金额、数量和收益率使用十进制字符串，可为 null 表示尚无法确认。不得对不同币种或不同交易模式直接求和。导出不含原始账户、交易密钥、供应商会话或字节报文。

私有管理端的[账户绑定和换绑确认](subaccount-execution.md#绑定和换绑确认)沿用账户管理接口。`POST /api/v1/execution/subaccounts/{account_id}/mode` 的 `live_grant`（`LiveGrantSpec`）支持 `persistent: true`（无固定 8 小时到期上限，幂等保存并在重启/重连后保留选择、`live_grant_expires_ns` 为 `null`）与向后兼容的短期许可（`persistent: false` 时必填 `ttl_ns <= 8h`）；Live 实体切至 `disabled` 立即幂等撤销授权。启用虚拟子账户时提交完整版本引用、摘要和绑定修订。换绑须确认当前修订与确切目标，冲突后先刷新账本。现有停发、只读查询和对账不需要这些确认字段。

## 行情与作业

GET /api/v1/market/status 从 bar collector 持久状态读取各标的水位和新鲜度。心跳以完整时差落在 [0, 11 秒) 为有效，闭合柱以 [0, max_age_seconds) 为新鲜，整数秒仅用于展示。未来心跳为 expired，未来闭合柱为 stale。本机顶档缓存也在接收时丢弃未来事件，不阻塞后续有效报价。没有状态文件时返回明确的缺失状态，collector 停止后会反映过期。可用性和精度验证见 [行情目录](../catalog/README.md)。Binance 的 profile 状态和 IBKR 的私有查询见 [第三批读契约](#第三批读契约)。

IBKR 顶档订阅与权限验收由 `finance-ib` 的 Rust 接口和私有 CLI 提供。共享行情所有者通过 `finance_collector::line_budget::LineHandle` 提供行情线预算、确认的期权链与覆盖，在核对许可后接入第三批查询。Nasdaq TotalView 的页面焦点由所有者在进程内控制。[IBKR 顶档权限](integrations/ib.md#美股-l1-和-opra-权限验收) · [行情线预算](integrations/ib-line-budget.md) · [场所深度](integrations/ib.md#nasdaq-totalview-场所深度)

期权流观察及历史核验由 `finance_collector::option_flow` 生产，可通过[第四批期权流读契约](#第四批期权流读契约)查询已取得的结果。获准本地记录的历史原始证据可通过已有的 WAL、投影和质量接口读取。[期权流接口](option-flow.md)

POST /api/v1/backtests 接收带 Idempotency-Key 的任务并返回 202。GET /api/v1/backtests/{id} 查看执行进度与摘要，GET /api/v1/backtests 按 cursor 和 limit 翻页。提交使用同库事务完成幂等检查和容量检查。多个 worker 可独立领取并续租，租约是服务端状态。完整输入范围、超时和恢复见 [作业运维](backtest-jobs.md)。公网入口由 web 鉴权并限流。

`finance-decision` 的信号与检查点保存在本地决策库。信号发布和分页见[第二批契约](#第二批策略回测与研究契约)，进程边界见[实时决策接口](decision-process.md)。

### 回测列表分页

`GET /api/v1/backtests` 按作业 ID 升序返回 `Page { items, next_cursor }`。

| 参数 | 语义 |
| --- | --- |
| `limit` | 每页 1～100 条，默认 20。 |
| `cursor` | 排他的 ID 下界，接受非负 int64，默认 0。 |
| `visibility` | 可选，唯一有效值为 `legacy`，仅列出 `DemoStrategy` 和 `SmaCrossover` 作业。省略时返回完整队列，包含 `StrategyBundle`。 |
| `include_summary` | 默认 `true`，保留列表中已有的回测结果。设为 `false` 时，列表的 `summary` 为 `null`，查询只读取作业状态和请求等字段。完整结果可从作业详情读取。 |

`next_cursor` 为 JSON int64 或 `null`。同一筛选下还有作业时，它等于当前页最后一条作业的 ID。续页时原样传回该值并使用相同的可见性筛选。`null` 表示该筛选已到末页。客户端须无损解码 int64，以保留大于 JavaScript 安全整数上限的 ID 和游标。无效或重复的 `visibility` 或 `include_summary` 返回 `422 / invalid_request`。web 负责调用方授权并对匿名列表固定发送 `visibility=legacy`。该筛选只适用于列表。

## 配置策略提交与结果

`POST /api/v1/strategies` 接受 `{"format":"yaml","content":"<配置文件内容>"}`，也接受带 `format: "json"` 的 JSON 配置文档。通过校验时返回 200 和 `{id, version, content_sha256}`。同一版本的等价文档可重复登记。登记或内联入队遇到已绑定不同内容的版本时返回 409 `VERSION_CONFLICT`，`error.path` 为 `/metadata/version`，`error.location` 指向本次提交的 YAML 或 JSON 配置中的版本值，行列从 1 起算。配置校验错误返回 422，`error` 包含编译器错误码、消息、字段 `path` 和行列 `location`。原始配置上限为 256 KiB。

`POST /api/v1/backtests` 支持如下请求，继续使用 `Idempotency-Key`。配置作业使用 UTC 午夜端点和半开区间 `[start, end)`，可覆盖 1970-01-01 至 2100-12-31，最晚结束端点为 2101-01-01。决策及成交按 XNYS 当地会话时钟执行。

```json
{
  "strategy": "StrategyBundle",
  "start": "2024-03-01T00:00:00Z",
  "end": "2024-04-15T00:00:00Z",
  "source": {"kind": "registered", "id": "example.equity-momentum", "version": "1.0.0"}
}
```

使用 `source: {"kind":"inline","format":"yaml","content":"<配置文件内容>"}` 可直接编译并登记。内联文件和相同已登记版本使用同一编译路径。同一键、相同区间和相同规范化配置哈希返回原作业 ID。使用同一键提交另一份有效配置或区间返回 409 `key_conflict`。指定未知登记版本返回 404 `strategy_version_not_found`，缺少已发布的本地回放快照返回 422 `no_data`。

配置文档的 `spec.portfolio.account_type` 选择账户口径，缺省为 `cash`。`margin` 作业在 `spec.portfolio.margin` 提供全部显式参数。旧注册版本按已固定的配置哈希运行。[保证金策略配置](strategy-bundle.md#保证金策略配置)

列表与详情以已登记版本和 `content_sha256` 表示配置作业请求。成功摘要保留通用作业字段，`instrument` 为 `PORTFOLIO`，并带有 `run_manifest` 与 `strategy_report`。前者锁定实际执行版本、回放数据和所用账户及流动性口径，后者包含净值、仓位、成交、子账、冲突归因、覆盖、成交量审计和保证金持有成本。金额、价格、数量、权重和成交量审计的整股计数以十进制字符串表示，回放时钟的 UTC 纳秒时间戳以字符串传输。已有 `DemoStrategy` 和 `SmaCrossover` 请求、详情及历史摘要仍可读取。[配置策略作业](backtest-jobs.md#配置策略作业)

## 回测复盘读契约

通过审计并发布复盘记录的历史 SMA 和配置策略作业，在详情和列表响应的 `summary` 中附带 `review_schema: "fertile.finance/backtest-review/v1"`。历史 SMA 的 `recent_fills` 和 `recent_blocked` 继续返回。复盘数据与成功终态同一事务提交。API 从独立复盘记录读取版本标记，队列中的摘要 JSON 沿用原格式供旧版 API 读取。

路径使用 `/api/v1/backtests/{id}/review` 前缀。所有响应带 `Cache-Control: private, no-store`。web 按回测可见范围授权调用，K 线还需行情读取权限。网关可以用 `visibility=legacy` 限定作业类型。不存在或在该可见范围外的作业返回 `404 / job_not_found`。

| GET 路径后缀 | 查询 | 响应 |
| --- | --- | --- |
| 无 | 无 | `BacktestReview`，包含账户类型 `account_kind`、价格口径 `price_basis`、`equity` 中的逐会话 `net_equity`、`drawdown_pct`、`benchmark_equity` 及可空的 `benchmark_title`、`benchmark_reason`。 |
| `/fills` | 可选 `cursor`、`limit`、`instrument_id`、含端点的 `start` 和 `end` 会话日期。 | `BacktestReviewFills`，每行包括原生外部成交和 `decision` 快照。 |
| `/blocked` | 可选 `cursor`、`limit` 和 `reason`。 | `BacktestReviewBlocked`，每行包括标的、信号和执行会话、`blocked` 或 `reduced` 状态、原原因、已记录的请求/成交量、可成交量或现金差额。 |
| `/bars` | `instrument_id` 必填，同时提供 `start` 和 `end` 时为含端点的日期范围，`padding` 可再取两侧各 0～20 条观测。省略日期读取该标的作业捕获的完整范围。 | `BacktestReviewBars`，按会话升序提供 `session` 和 `open`、`high`、`low`、`close`、`volume`。 |

复盘响应的 `state` 可为 `available` 或 `unavailable`。后者的 `reason` 说明是旧作业没有采集（`legacy_job`）、作业未成功（`job_not_succeeded`）、来源未许可复盘展示（`source_not_allowed`）或标的与区间没有捕获的 K 线（`no_bars`）。错误参数返回 `422 / invalid_request`，读取失败返回 `500 / backtest_review_storage_error`。已采集且无成交或无受阻订单时，状态可用且 `items` 为空。`benchmark_reason: "not_configured"` 表示此作业没有基准，基准标题和各会话基准净值使用 `null`。回撤为相对于此前含当日净值峰值的水下百分比，净值无法标记时净值和回撤均为 `null`。

成交和受阻订单按各自的 `sequence` 升序分页，`cursor` 为排他下界，默认 0。`limit` 可取 1～500，默认 100。保留相同筛选条件并传回 `next_cursor` 续页，`null` 表示该筛选已到末页。`decision` 从执行时已记录证据返回信号会话及 UTC 时刻、信号收盘价 `signal_close_price`、执行日未加滑点的收盘价 `close_price`、实际成交价、费用、滑点、目标与请求数量、成交数量、原因、指标读数和因子排名。配置策略的聚合外部成交可附带配方 `claims`。未知字段为 `null`，价格、份额、金额、指标读数和回报率均为精确十进制字符串。

K 线从回测实际消费的日线输入中截取。采集要求输入发布者明确登记获准研究及复盘用途。接口只读已捕获的本次运行数据。缺少许可时，净值、成交和拒单仍可按作业权限读取。[回测作业](backtest-jobs.md)

## 第二批策略回测与研究契约

路径使用 `/api/v1` 前缀。以下为新增操作，返回 `Cache-Control: private, no-store`。网关按会话授权，回测取消与策略登记需要写权限。因子快照、决策发布文件及数据库、策略输入和回测队列须位于配置数据根内的实体目录。API 遇到这些路径中的符号链接时返回存储错误。

| 请求 | 参数和行为 | OpenAPI 响应 schema |
| --- | --- | --- |
| `POST /strategies/validate` | 接收原有 `StrategyDocument` YAML/JSON 包装，编译预览。校验不写入注册表或队列。 | `StrategyPreview`（`RegisteredStrategy`、`CompiledPlan`） |
| `GET /strategies` | 可选 `id`、`after`、`limit`。按 `id`、`version` 的文本顺序排序，`after` 使用上一页返回的 `id@version`。 | `StrategyVersionPage`（`RegisteredStrategy`） |
| `GET /strategies/{id}/versions/{version}` | 选择已登记的精确版本，以固定输入元数据编译。不存在返回 `404 / strategy_version_not_found`。 | `StrategyPreview` |
| `POST /backtests/{id}/cancel` | 空请求体。取消排队或运行中的回测，重复取消返回同一作业。已完成且未取消的作业返回 `409 / job_already_finished`，未知 ID 返回 `404 / job_not_found`。 | 既有 `Job` |
| `GET /backtests/worker-status` | 读取队列和当前租约数，有效租约按 `as_of` UTC 判断。租约缺失或过期的运行作业计入 `unleased_running`。队列未初始化时 `queue_present` 为 false，计数为 0。 | `WorkerStatus` |
| `GET /decisions/signals` | 分页读取获准发布的已提交目标。可选 `after`、`limit`。 | `DecisionSignalPage`（`DecisionAccess`、`DecisionSignal`、`SmaSignal`、`BundleSignal`） |
| `GET /factors/{id}/evaluations/{evaluation_id}` | 必须指定 `version`，按因子 ID、版本、评价 ID 精确匹配同一个 F8 快照。无报告返回 `404 / factor_evaluation_not_found`。 | `FactorEvaluationDetail`（原有 `FactorEvaluationItem`，含报告和同行因子的许可） |

策略和决策列表的 `limit` 默认 20，取值 1～100。带上其他筛选项并原样传回 `next_cursor` 以续页，值为 `null` 时结束。尚未建立策略注册表时列表为空。策略预览和选择返回同一个编译器生成的计划。等价 YAML 和 JSON 的规范化配置与 `content_sha256` 一致，`source_sha256` 标记各自的原始字节。版本选择使用首次登记的源码及输入元数据。原始配置限 256 KiB，编译错误使用既有 `ErrorBody` 的字段位置和行列。预览中的 `plan.bundle` 遵循代码导出的 [StrategyBundle v1 JSON Schema](../strategies/schema/strategy-bundle-v1.schema.json)。登记仍调用 `POST /strategies`，版本冲突由登记和入队返回。

沿用 `POST /backtests`、`GET /backtests/by-key`、`GET /backtests` 和 `GET /backtests/{id}`。详情的 `summary` 承载成功结果，配置作业的 `run_manifest` 和 `strategy_report` 保留精确十进制字符串与现有 F7 字段。取消后的详情沿用原有状态枚举，`status` 为 `failed`，`error` 为 `job_cancelled`，`summary` 为 `null`。同一请求和幂等键重交会返回原 ID，重新运行须使用新键。取消和完成按 SQLite 事务先后决定终态。worker 状态查询反映队列与租约，进程存活由运维监控。

### 决策信号发布与分页

API 只读打开现有 `finance-state/decisions/decisions.sqlite3`。运维或已授权的回放提供方核对允许本地留存和非展示计算后，在同一目录原子发布普通文件 `read-v1.json`。下列为固定合成配置。部署时登记 `decisions` 或 `bundle_decisions` 表的 `plan_sha256`。配置策略使用信号行的完整计划哈希，检查点哈希另绑定指标求值器版本。SMA 的发布许可还须与生产者校验整个已提交回放前缀后记录的许可一致，范围包括预热与控制帧。首次遇到不同许可的帧即停止，保留上一份已提交检查点。API 仅返回许可证明覆盖的信号。旧 SMA 库需要用原始同许可回放启动新版决策进程，完整验证旧检查点后才能发布。证明缺失、过期或许可不匹配时返回 `404 / decision_not_published`。配置策略由发布方为全部输入核对共同授权并登记适用许可。

```json
{
  "schema_version": 1,
  "kind": "sma_crossover",
  "plan_sha256": "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
  "access": {
    "license": "fixture.synthetic",
    "record_local": true,
    "derive_non_display": true,
    "redistribute": false
  }
}
```

`kind` 可用 `sma_crossover` 或 `strategy_bundle`。许可与计划哈希一同出现在响应中。记录按 SMA 的回放字节偏移，或配置策略的回放字节偏移、配方 ID 和标的 ID 升序排列。游标绑定发布计划。`replay_offset`、事件 `epoch`、`seq` 和各纳秒时钟为精确整数的字符串，`target_shares` 为十进制字符串。每行公开目标及其输入血缘字段，配置策略另保留可空的 `reason`。缺少发布文件、数据库或获准用途时返回 `404 / decision_not_published`。查询或游标非法返回 400，发布文件或数据库损坏返回 500。仅展示产品不得提供给离线回放、回测、因子或决策发布通道。

第二批新增 REST 操作。首批的 WS/SSE schema 和样本继续由原生成器校验。场所深度、GEX/0DTE 和历史期权查询见[第三批读契约](#第三批读契约)。web 的代理、浏览器授权和策略页面由下游交付。

## 首批读契约

以下查询使用 `/api/v1` 前缀，返回 `Cache-Control: private, no-store`。finance-api 读取本地数据根，web 负责调用方授权、限流和客户端可见范围。新增查询只使用 GET。状态、健康与原回测路由仍按上述约定调用。

| GET 路径 | 查询和分页 | 返回 |
| --- | --- | --- |
| `/market/products` | 可选 `source`、`offset`、`limit` | 按 source/product 排序的已登记、可落盘产品许可 `items`，以及 `next_offset`。 |
| `/market/wal` | `source`、`product`，可选排除式 `after`、含端点的 `through`、`limit` | `access`、`records`、`durable_through`、本次固定前缀上界 `through`、`next_after`。一页默认 512 条，上限 4096 条，F3 帧预算约 16 MiB，可能提前分页。续页传上次的 `through` 和 `next_after`，后者为 `null` 即结束。 |
| `/market/projection/latest` | `source`、`product`、`channel`、`instrument_id`、`epoch`、`seq` | `access`、`projected_through`、`record`。按原始事件位置查 F3 SQLite 已提交索引，再从持久 WAL 取同一记录。已有更正时返回最新更正信封。 |
| `/market/projection/market-partitions` | `source`、`product`，可选成对的 `after_instrument_id`、`after_channel` 及 `limit` | `access`、`projected_through`、`items`、`next_after`。按标的和通道排序，返回实际观测到的行情种类、可用时间首尾、最近行情位置和最近记录的盘口快照位置。每页默认 100 个分区，上限 500 个。 |
| `/market/projection/market-partition-records` | `source`、`product`、`instrument_id`、`channel`，可选 `before`、`through`、`from_ns`、`until_ns`、`until_available_ns` 及 `limit` | `access`、`projected_through`、`through`、`records`、`next_before`。读取该分区最新匹配的记录，按 WAL 位置升序返回。每页默认 64 条，上限 128 条，并沿用约 16 MiB 的帧预算。 |
| `/market/watermarks` | `source`、`product` | `access` 和 F3 的 `watermarks`。`source_latest` 取最后一条已持久事件，`remote_verified` 在远端回执接入前为 `null`。 |
| `/market/analytics` | `source`、`product`、`instrument_id`、`start`、`end`，可选 WAL 游标、点时截止和统计参数 | 成交量差及累计值、分价分布、足迹、逐笔均价、盘口深度与失衡、成交与报价配对统计。`as_of` 为查询的 UTC Unix 纳秒截止时刻。[成交与盘口指标](market-analytics.md) |
| `/quality/gaps` | `source`、`product`，可选 `channel`、`instrument_id`、`from_ts`、`to_ts`、`offset`、`limit` | `access`、按报告写入顺序的 `items`、`next_offset`。返回与 `[from_ts, to_ts)` 相交的报告，报告自身仍保存含两端的 UTC 纳秒区间。 |
| `/factors` | 可选 `factor_id`、`version`、`after`、`limit` | 因子定义、研究状态、状态迁移、历史研究登记以及许可。普通因子可带 `details.approval_horizon`，表示[首次登记的验收期限](factor-research.md#因子版本与状态)，缺省为 1 个交易会话。游标为 `factor_id@version`。 |
| `/factors/{id}/evaluations` | 可选 `version`、`after`、`limit` | 评价报告摘要，含样本窗、IC/衰减、覆盖、费前费后及换手数据。游标为 `version@evaluation_id`。 |

行情查询的 `as_of` 是 API 的 UTC 观察时间。事件时间与覆盖分别由 F1 时钟、持久和投影水位、质量报告说明。`position`、`generation`、`epoch`、`seq`、`revision` 与 UTC 纳秒时间在 JSON 和查询参数中均使用十进制字符串，`after` 默认 `"0"`。价格与数量沿用 F1 的精确十进制字符串。`offset` 默认 0，`limit` 默认 100、最大 500，`next_offset: null` 表示已到列表末尾。[F1 事件](market-protocol.md) · [F3 存储](market-wal.md)

WAL 的 `records[].event` 和投影的 `record.event` 保留原始 `schema_version`。同一 WAL 页面可包含多个版本，消费端按每条记录的版本与消息种类解码。Hyperliquid 使用 `2.0` 的 `perpetual_context`。Binance 使用 `2.0` 的 `funding_rate`、`open_interest` 及该产品的控制消息。期权逐笔证据使用 `3.0` 的 `option_history_trade` 和 `option_history_quote`，其重置消息使用 `1.0`。OpenAPI 含上述事件类型。独立导出的 WS/SSE 消息使用 `1.0`。[版本化行情协议](market-protocol.md)

市场响应的 `access` 来自 F3 的落盘策略，含 `license`、`display_live`、`record_local`、`derive_non_display`、`backup_personal_drive`。事件另携带原 `license`。仅展示产品由生产者在内存处理，不进入这些查询和生成物。项目禁止再分发。参数不合法返回 `400 / market_query_invalid`。产品未登记或目标投影位置缺失返回 `404 / market_product_not_found` 或 `market_projection_not_found`。策略、索引或 WAL 损坏返回 `500 / market_storage_error`，响应省略本地路径和数据正文。

`/market/projection/latest` 从同一份 SQLite v1 索引取得提交水位和最新位置，释放读事务后从 WAL 取一条记录。除核对当前许可、查询键、更正目标、种类和修订外，接口还按返回事件自身的通道、标的、epoch 和 seq 查找 `seen` 主键。更正信封使用自己的序号查摘要。摘要与 Python 投影器一致，去掉 `receive_ts` 后将所有对象按键排序，保留数组顺序、精确十进制文本和 UTF-8 字符，对紧凑 JSON 计算 SHA-256。重投仅改变接收时间时仍可读取。缺失、长度错误或不匹配的摘要返回 `500 / market_storage_error`，不返回事件正文。已有 SQLite v1 索引具备 `seen` 表即可核验，无需等待分区目录回填。

分区记录的 `before` 是排除式上界，`through` 是包含式投影截点，续页使用同一 `through` 与上一页的 `next_before`。`next_before: null` 表示选定范围读完。`from_ns` 包含、`until_ns` 排除，使用精确 UTC 纳秒字符串。K 线及其更正按 K 线起始时点筛选，其他记录按交易所时钟或接收时钟筛选。`until_available_ns` 按 `first_available_ts` 提供独立的排除式上界，可供历史盘口查询应用当时已知的事件。F1 更正和流控制信封跟随记录返回，盘口快照位置是重建候选，消费者需检查后续重置和缺口。新索引尚未建立时查询返回 `404 / market_projection_not_found`。升级回填期间，两个接口的 `projected_through` 表示已完成分区索引的前缀。

`/market/projection/latest` 和 `/market/watermarks` 读取投影时要求数据根位于 Git 工作树之外。投影路径包含符号链接或文件类型不符时返回 `500 / market_storage_error`，响应说明路径限制。[投影路径与发布约定](market-wal.md#parquet-与投影游标)

因子查询读取由离线研究程序显式发布到 `FERTILE_DATA_ROOT/finance-state/factor-research/read-v1.json` 的本地快照。响应包含 `schema_version: 1`、快照的 UTC `as_of`、`items` 和 `next_cursor`。`after` 排除游标本身，按完整游标文本的字典序翻页，`limit` 默认 50、最大 100。接续时保留筛选项，若 `as_of` 变化则重新分页。条目保留授权，普通因子和评价附 `data_version`。报告 Decimal 字段为字符串，未知值用 `null`。无快照时返回空列表和 `as_of: null`。请求无效为 `400 / invalid_factor_query`，已发布快照内找不到评价请求指定的因子或因子版本时为 `404 / factor_not_found`，快照无效或不可读为 500。[离线因子评价与发布](factor-research.md)

`GET /api/v1/factors/screener` 在排行给出全截面直方图。以 `factor_id`、`version` 与 `universe` 下推取单组明细。`GET /api/v1/factors/correlations` 按固定 `corr_matrix_ref`、`row_start`、`column_start` 和 `limit` 只读矩阵上三角。评价序列、授权、大报告分页和错误码见[私有研究与账户读快照](research-views.md)。

`GET /api/v1/market/radar/option-overlay` 的底层、交易根、资产类别、参考来源和金额覆盖见[合约手册](market-contracts.md)。响应可带同期可见的 `term_structure` 与 `smile_points`。`GET /api/v1/market/radar/coverage` 及研究元数据可带 UTC 半开区间 `gap_spans`。只有明确时段和许可证据才能给出缺口原因，查询不启动新订阅。

分钟覆盖可传产品限定代码，例如 `symbol=EQUS.MINI%3ASPY&start=2025-07-03&end=2025-07-03&detail=2025-07-03`。只需雷达的独立 `mini` 展示许可。返回原代码 `SPY` 和 `databento/equs.mini` 授权。读取 `databento-v1.sqlite` 中同许可、同版本的常规时段观测量，按绑定时可见的名录核对。完整归档显示释放标记和原回执，不打开冷存储。零行及部分回执保留未知缺口和已记录的重试时间。没有确认无成交的证据时不补零。MINI 不提供 IB 水位，逐日回执中的尝试次数和研究快照字段为缺省值，不能据此判断实际次数和发布状态。未限定代码仍用于原 IB 底层及 ThetaData 期权查询，拒绝 SUMMARY 分钟和跨产品补齐。

## 主图行情与指标

| 请求 | 响应 |
| --- | --- |
| `GET /api/v1/market/bars` | 精确 OHLCV，可在同一行附带零至 16 个指标。 |
| `GET /api/v1/indicators` | `definitions` 列出版本化指标、参数、输出及算法口径。`label`、`defaults` 和 `pane` 用于生成图表选择器，面板类型为 `price`、`volume` 或 `separate`。 |
| `GET /api/v1/indicators/values` | 使用同一投影和计算过程，每行保留 bar 时钟和指标，须请求 1 至 16 个指标。 |

两个时间序列接口都要求 `instrument_id`、`source`、`product`、`timeframe`、`adjustment`、`start` 和 `end`。前三项沿用 [F1 标的与产品](market-protocol.md#标的与产品) 格式。`timeframe` 支持 1 至 86400 秒（`s`）、1 至 1440 分钟（`m`）、1 至 24 小时（`h`）和 `1d`，数字无前导零。`adjustment` 是发布方登记的 F1 标识，例如 `raw`。查询与周期和复权标签精确匹配，跨口径转换由发布方处理。

区间使用带时区的 RFC3339 时间，按 `open_ts` 落在 `[start, end)` 选取，按 `open_ts` 升序返回。`limit` 默认为 500，范围为 1 至 1000。存在 `next_start` 时将其作为下页的 `start`，保留其余参数。分页读取最新快照，`as_of` 改变时应重新开始。`as_of` 是投影发布时间。历史点时查询由策略输入方按实际可见版本回放。

`indicators` 是 URL 编码的 JSON 数组，例如 `[{"use":"indicator.sma@1.0.0","params":{"period":2}}]`。指标声明及逐行 `indicator_values` 按请求顺序排列。区间内首点会使用同一投影中的前置闭合历史。`include_provisional` 默认为 `false`。请求预览时，可在末尾返回一根未闭合 bar。每行的 `provisional` 标签独立于指标的 `status`。`status` 为 `ready` 时，`values` 提供各列的十进制字符串，`warmup` 和 `undefined` 都返回空 `values`。OHLCV 也保留源十进制字符串。交易时钟与精度见 [v1 指标口径](indicators.md)。

响应携带 `series`、`provenance`、`as_of`、`coverage`、`next_start`、`indicators` 和 `rows`。`provenance` 保留 `license`、`delay_tier`、`calendar_id`、`market_timezone` 和发布方的展示授权标记。每行的 `first_available_ts` 属于这一版源 bar。最新快照的指标可能包含后到的前置 bar 或更正。图表可用源 bar 的时钟显示延迟，由 web 对浏览器执行身份和产品权限检查。三个端点均设置 `Cache-Control: private, no-store`。

`coverage` 包含 `history_complete`、`first_closed_open_ts`、`last_closed_end_ts`、`closed_bars`、`returned_closed_bars` 和 `returned_provisional`。快照首尾为已观测闭合 bar 的边界，两者之间可能有缺口。bars 端点的 `rows[].bar` 含 OHLCV 和时钟，values 端点把 `open_ts`、`end_ts`、`first_available_ts`、`trading_day` 放在每行顶层。OpenAPI 用 `ChartCoverage` 描述两个时间序列端点的覆盖率对象，历史回测窗口的 `coverage` 使用 `Coverage` 字符串枚举（`full`、`insufficient`）。

| HTTP 状态 | `error.code` | 含义 |
| --- | --- | --- |
| 400 | `invalid_bars_query`、`invalid_indicator` | 查询参数、范围、分页或指标声明非法。 |
| 404 | `bars_not_found` | 未发布匹配序列。 |
| 422 | `indicator_history_unavailable` | 匹配投影缺少从起点计算所需的历史。 |
| 422 | `indicator_work_limit` | 从序列起点到本页末尾（含返回的预览）的估算工作量超出 5,000,000。窗口扫描及会话状态的指标按单次更新工作量计入预算。可减小 `limit` 或选择更少、周期更短的指标。 |
| 500 | `bars_invalid`、`bars_unreadable`、`indicator_calculation_failed`、`bars_query_failed` | 投影无效、不可读，或计算失败。指标计算错误可来自本页或更早的回放前缀。 |

投影的 OHLCV 字符串遵守 [F1 十进制文本规则](market-protocol.md#精确值与时钟)，整数位和小数位合计最多 28 位。整数部分至少占一位，所以小数部分最多 27 位。超出位数的投影在解析时返回 500 `bars_invalid`。

### 只读展示投影

finance-api 读取现有 `FERTILE_DATA_ROOT` 下的 `finance-state/bars/v1/<source>/<product>/<instrument_id>/<adjustment>/<timeframe>.json`。受信的投影发布方按整份快照原子替换普通文件，并递增该序列的 `as_of`。投影目录下的路径使用实际目录和文件。快照结构为 `schema_version: "1.0"`、`series`（与请求相同的五项序列键）、`provenance`（含 `display: "authorized_display"`）、`as_of`、`history_complete`、`closed` 和可为空的 `provisional`。`closed` 最多 50,000 行，文件最多 32 MiB。编制投影时由发布方核对产品是否同时允许本地留存与展示。文件只放在受控数据根，访问权限交由部署配置管理。

每根 bar 包含 `open_ts`、`end_ts`、`first_available_ts`、`trading_day`（`YYYY-MM-DD`）和十进制 `open`、`high`、`low`、`close`、`volume`。同一序列的区间按时间递增且互不重叠。闭合 bar 要求 `end_ts ≤ first_available_ts ≤ as_of`，未闭合 bar 以 `open_ts ≤ first_available_ts ≤ as_of` 验证，允许延迟源在理论收盘后继续输出未闭合预览。`24X7` 序列的 `market_timezone` 为 `UTC`，单根 bar 的半开区间落在同一 UTC 交易日，允许在次日零点结束。`history_complete` 表示已包含声明序列起点以来的历史。缺少起点历史时仍可请求原始 bars，指标请求返回 422。交易日内缺 bar 的处理由 [指标口径](indicators.md) 定义。

当前查询端提供 `BarsSource` 读取边界。[F3 投影](market-wal.md#parquet-与投影游标)发布获准落盘的 F1 事件 Parquet 和修订索引。受信的主图发布方可用该索引构建上述 `bars/v1` 快照，并在事件更正后重新发布。长期分钟历史需要向指标内核提供完整闭合前缀，或接入与同一组件版本对应的等价状态检查点。现有 collector 闭合 bar Parquet 和研究目录使用各自管道。

## 市场上下文指标

`POST /api/v1/research/market-metrics` 接收截至指定 `as_of` 的精确时点输入，计算基准对比、市场宽度、永续、期权链和流动性指标。请求边界以及结果中的覆盖与计算口径见 [市场上下文指标](market-context-metrics.md)。

## 第三批读契约

以下路径使用 `/api/v1` 前缀，均为 GET，成功和错误响应均设置 `Cache-Control: private, no-store`。符合展示权限的 web 调用在鉴权和产品授权后向浏览器转发。

| 路径 | 查询 | OpenAPI 响应与含义 |
| --- | --- | --- |
| `/market/bars` | 标的、复权、时窗等 | 复用 F6 的 `ChartBars`、`ChartContext`、`ChartCoverage`。 |
| `/indicators`、`/indicators/values` | 注册表或带指标的时窗 | 复用 F6 的 `IndicatorCatalog`、`ChartValues`。见 [主图行情与指标](#主图行情与指标)。 |
| `/market/binance/status` | 无 | `BinanceReadStatus`。禁用或 profile 文件缺失时为 `disabled_by_profile`、`products: []`。启用时为 `enabled_by_profile` 及配置中各产品的 `ProductPolicy`。配置无法读取或校验时返回 `500 / binance_profile_invalid`。 |
| `/market/book` | `symbol` 为 QQQ、AAPL、MSFT、NVDA、AMZN、GOOGL、META、TSLA | `DepthBook`。Nasdaq TotalView 的具体场所、L1/TotalView/EDS 确认状态、请求和返回档数、同步状态及精确价量。 |
| `/market/subscriptions` | 无 | `SubscriptionBudget`。账户上限、预留、各池实际占用、确认数、观察数和发现状态。 |
| `/market/subscriptions/coverage` | 正整数 OPRA `con_id`，UTC RFC3339 的 `start`、`end` | `SubscriptionCoverage`。半开区间内的 `covered`、`uncovered`、`unknown`，以及最近一次观察时间。未知合约在有效区间内返回 `unknown`。报告键须匹配所查合约和带 OI 的共享 OPRA 行。 |
| `/options/chain` | 正整数 `underlying_con_id`，可选 `expiry`（YYYY-MM-DD）、排他游标 `after_con_id` 和 `limit` | `OptionChainPage`。返回已确认未过期的合约、乘数与执行价等，按 `con_id` 升序。API 在分页前排除早于候选集 `as_of` 对应美东日期的到期日，保留当日到期合约。每页默认 100 条，最大 500 条，`next_after_con_id: null` 表示查询到末页。 |
| `/options/open-interest` | `underlying_con_id` 或 `symbol`，可选 `expiry`、`session_date`、`compare_date` | `OptionInterestResponse` 的 `window` 包含已确认标的、保留期内的到期日及观测日、两日五分钟观测、合约明细、覆盖和同合约变化。[采集与比较口径](integrations/ib-line-budget.md#两日持仓量与-0dte) |
| `/options/exposure` | F1 `underlying_id`，可选 UTC RFC3339 `as_of` 和 `scenario` | `OptionExposureResponse` 包装 `ExposureReport`，包含情景、估值时点、`all`、`zero_dte`、`later` 的 GEX、wall、`GammaFlip` 和 `ExposureCoverage`。默认 `absolute`，另有 `dealer_short`、`dealer_long` 和 `call_long_put_short`。 |
| `/options/history` | 正整数 `underlying_con_id`，UTC Unix 纳秒字符串 `start`、`end`，可选 `offset`、`limit` | `OptionHistoryPage`。每个 `HistoricalOptionResult` 保留 `available`、`no_bars`、`expired` 或 `request_failed`，可用时附一分钟 `OptionMinuteBar`（F1 `ClosedBar` 外加 `close_ts`）。按已发布批次的合约顺序分页，默认 20 条，最多 50 条，`next_offset: null` 表示末页。 |

Binance profile 状态是配置意图。启用后的采集进程状态仍由 F4 日志报告。行情正文通过 F3 的 `/market/products`、`/market/wal`、`/market/projection/latest`、`/market/watermarks` 和 `/quality/gaps` 读取，`source=binance`，`product` 依次可选 `spot`、`usdt-perp`、`usdt-perp-context`。读取仍受 F3 已登记的记录许可约束。永续上下文用 v2.0 的 `funding_rate` 和 `open_interest`。策略状态包含许可元数据，仅展示品种的行情正文留在内存。相关标识与降级行为见 [Binance 公共行情](integrations/binance.md)。

IBKR 响应的 `access` 是 API 的显示用途许可，来源为 `ibkr`，产品为 `opra` 或 `nasdaq-totalview`，含所有者提供的 `license`、`display_live: true`、`record_local: false`、`derive_non_display: false`、`backup_personal_drive: false`。深度仅在三项权限已确认且 `state=receiving` 时提供行；`market_data_type` 为 `null`，时间为本地 `received_at`。链分页基于当前候选集，继续请求需保留筛选条件；一轮分页期间确认集可能变化。`discovery_complete` 是调度器自选范围的发现状态。覆盖始于合格的本地观察，止于取消或中断；`end` 须不晚于调度器当前时间。敞口的 `as_of` 缺省取最近快照，指定时查询完全相同的估值时点，见 [模型和覆盖口径](option-exposure.md)。

历史请求只查所有者已取得的精确 `[start, end)` 窗口，完整 bar 可在 `end` 处闭合。`as_of` 表示该批次的取得时间；换批后应从第一页开始。失败只返回状态，省略供应商错误详情。时间戳及已有流序号沿用 `U64Text`，价格、数量、乘数和敞口沿用 `DecimalText`。接口不会触发 IBKR 历史请求或 Databento 下载。[F12 窗口与限制](option-history.md)

### 行情所有者接入

独立进程保留本地 bars、加密市场和 F3 查询。旧 LineHandle、OPRA、DepthFrames 及敞口只接受已有证据或离线回放。查询和管理需求不能分配新行情线。真实参考和期权雷达见[采集说明](integrations/market-radar.md)。

数据源未接入时返回 `503 / market_read_source_unavailable`。数据源已接入但深度、估值或历史窗口不可用时返回 `404 / market_read_not_found`。查询参数无效返回 `400 / market_read_query_invalid`。覆盖键、估值快照键或历史标的和窗口与请求不匹配，链快照时钟无法转换为美东日期，或估值计算失败时，返回 `500 / market_read_failed` 和固定消息 `Could not read market data`，省略底层详情。IBKR 响应和敞口计算结果只在进程内与授权的私有请求中使用。页面焦点经[行情订阅需求](#行情订阅需求)提交。本批复用 F1/F3 数据通道与既有 WS/SSE 导出。

## 第四批期权流读契约

两条路由只读，成功和错误响应均使用 `Cache-Control: private, no-store`。web 须核对会话和相应 IBKR 产品的私有展示授权。查询使用正整数 `con_id` 与 RFC3339 `start`、`end`，时窗为 `[start, end)`。`offset` 从 0 开始，`limit` 默认 20，范围 1～100，`next_offset: null` 表示到达末页。

| 请求 | 查询与分页 | OpenAPI 响应及主要 schema |
| --- | --- | --- |
| `GET /api/v1/options/flow/observations` | 按接收时间查内存观察快照，保留所有者的记录顺序。同一接收时刻可有多条记录。`as_of` 是快照时间。 | `OptionFlowObservationPage`。`items` 包含 `FlowObservation`、`BudgetStatus` 和可空的 `SubscriptionCoverage`，线索保留 `pending_verification`、规则版本及 `volume_increase` 或 `quote_widening` 的证据。 |
| `GET /api/v1/options/flow/verification` | 查单一美东交易日期内已经取得的精确成交窗口，边界须为整秒。`quote_start` 是原报告的报价起点。仅对 `trades` 分页，`counts` 与 `issues` 始终覆盖整份报告。 | `OptionFlowVerificationPage`。含 `VerifiedTrade`、`HistoricalCounts`、`HistoricalIssue`、可空的 `observation_coverage` 和 `durable_through`。逐笔返回请求页证据、原始条件码及映射、成交状态、配对报价、方向估计及原因和权利金。 |

观察记录和历史逐笔没有共享的成交标识。放量线索的权利金估计覆盖整个采样区间。历史逐笔的方向是带置信度的估计，参与者身份为 `unknown`。同秒同价的来源行以各自的出现序号保留。`issues` 按 `kind`（`trades` 或 `bid_ask`）给出未完成或不可回补的半开区间 `[start, end)`，并保留发现时间 `observed_at` 和原因 `reason`。已有报告可以包含零笔逐笔和 `expired_contract` 等原因。继续分页时保留原筛选条件，若 `as_of` 或 `verified_at` 变化，从首页重新读取。

`access` 分别返回来自 `ibkr/opra` 与 `ibkr/opra-history` 的 `ProductPolicy`，包含 `license` 和四项用途标记。历史报告的 `observation_coverage` 另外要求 OPRA 展示许可，其 `access` 属于 OPRA。价格、数量、合约乘数、阈值和金额沿用十进制字符串 `DecimalText`。观察 `generation`、修订 `revision` 与 F3 `durable_through` 沿用无符号 64 位整数字符串 `U64Text`。速率基线的 `contracts` 是无符号整数字符串，`elapsed_millis` 是分母。`durable_through` 对应历史产品的 F3 本地位置，未获本地记录许可时为 `null`。展示专用结果仅可通过授权的私有内存视图读取。契约生成只读取代码和固定合成样本，查询路径没有文件导出或落盘入口。历史原始证据仍遵循 [F3](#首批读契约) 和 [F1 v3 事件 schema](../protocol/v3/event.schema.json)。

共享行情所有者通过 `MarketReadSources.flow_observations` 和 `flow_verifications` 提供本地快照查询及当前许可。查询只读取结果。未接入源返回 `503 / market_read_source_unavailable`，无符合条件的快照、报告或展示许可返回 `404 / market_read_not_found`，非法参数返回 `400 / market_read_query_invalid`。所有者返回的键、窗口、许可或水位冲突时返回 `500 / market_read_failed`。每次观察查询先校验整个快照再分页。任一记录冲突时，同一快照的所有分页请求均返回 `500`，包括超出记录范围的请求。合法观察快照可返回空页。授权所有者负责快照生命周期，独立 API 进程默认无这些数据源。[领域接口和生产者规则](option-flow.md)

第四批导出新增 REST schema。自选和页面焦点通过行情订阅需求接口提交。期权流推送使用单独接入的观察发布器。web 接入按产品鉴权与限流，浏览器页面由 frontend 交付。[期权流推送与续传](#期权流观察推送与续传)

## 期权流观察推送与续传

三条 finance 私有读路由共享同一实例的观察缓冲区，响应使用 `Cache-Control: private, no-store`。web 在每次订阅、快照查询和重连时校验会话及 OPRA 展示授权，并对连接和请求限流。代理 SSE 时逐帧转发并保留 `Last-Event-ID`。

| 请求 | 参数及行为 |
| --- | --- |
| `GET /api/v1/options/flow/ws` | WebSocket 升级。`con_id` 为正整数，可选 `cursor` 为上次确认的事件 ID。应用层只接收服务端消息，客户端发送应用数据会关闭连接。 |
| `GET /api/v1/options/flow/sse` | `text/event-stream`，同样要求 `con_id`。使用非空 `Last-Event-ID` 续传，缺省或为空时使用可选 `cursor` 查询参数。查询参数可用于从 REST 快照建立新的 EventSource。 |
| `GET /api/v1/options/flow/snapshot` | `con_id`、RFC3339 `start`、`end`。返回 `cursor` 和 `snapshot`，后者沿用 `OptionFlowObservationPage`，包含缓冲区内接收时间位于 `[start, end)` 的全部匹配项，`next_offset` 为 `null`。空结果也有游标。 |

无游标的新订阅从当前发布位置开始，并在 `status` 的 `id` 中收到该位置。有效游标从其后一条匹配的观察开始重放，然后继续接收新观察。仍在保留窗内的交付按发布顺序排列。100 条观察的保留窗由同一实例的所有合约共用，序号可因合约筛选而跳跃，观察接收时间也可能比上一条更早。客户端保留 `id` 原文，按事件 `id` 去重，应用观察后保存游标。重连时只接收当前连接的帧，避免延迟到达的旧帧回退游标。交付序号只在该实例内可比，使用十进制字符串或无损整数处理。SSE 约每 15 秒发送保活注释，WS 发送控制 ping。

过期、跨实例、跨合约或无法定位的游标会触发 `reset_required` 并关闭流。慢读者的未交付位置被淘汰时也会重置。客户端收到重置时主动关闭旧连接，使用同一 `con_id` 和页面所需时窗读取 REST 快照，以快照替换本地视图，再原样传回新 `cursor` 建立连接。EventSource 客户端调用 `close()` 结束带旧游标的自动重连。快照与游标在同一发布位置取得，随后发布的观察可从该游标续传。服务重启会清空进程内保留窗并使旧游标失效。

非法查询参数或含糊的续传请求返回 `400 / market_read_query_invalid`。默认独立 API 没有注册观察源，WS 和 SSE 发送 `status` 的 `disabled` 并保持空闲，快照返回 `503 / market_read_source_unavailable`。`live` 表示进程已接入发布器，行情可用性和覆盖以观察内容为准。推送订阅和快照只读内存，采集连接由共享行情所有者管理。历史核验状态和证据水位继续由 F10d 的已完成报告提供。[消息格式与合成样本](market-protocol.md#期权流观察的-ws-与-sse-消息) · [源接入](option-flow.md#推送接入)

## 行情订阅需求

| 请求 | 行为 |
| --- | --- |
| `GET /api/v1/market/subscriptions/demand` | 返回所有者当前已接收的需求及已有的额度和展示许可。 |
| `PUT /api/v1/market/subscriptions/demand` | 以 `application/json` 对象提交管理员当前自选和页面深度，整体替换上一次需求。 |

web 负责管理员鉴权、保存自选和串行转发完整快照，finance 仅接受受信内网调用。成功和错误响应均使用 `Cache-Control: private, no-store`。请求只接受下列字段。

| 字段 | 约定 |
| --- | --- |
| `watchlist` | 完整 F1 标的 ID 的集合，示例为 `["SPY.ARCA","BTC-USD-PERP.HYPERLIQUID"]`。省略或 `[]` 清除追加自选。按完整 ID 去重、排序。 |
| `depth_focus` | 一个有资格使用 Nasdaq TotalView 的完整 F1 标的 ID，示例为 `"AAPL.NASDAQ"`。省略或 `null` 清除页面 focus。SPY 仅支持 L1。固定深度名额由所有者管理。 |
| `allow_partial` | 可选，默认 `false`。为 `true` 时接纳已登记的自选标的，跳过未登记标的。无深度资格的焦点请求保留当前焦点。 |

`{}` 清除全部追加需求。参数按独立于活动订阅和预算的完整注册表校验，未采集的登记标的仍可加入自选。默认注册表包含 F9b 的九只美股及 BTC、ETH、SOL 的 Hyperliquid 永续、Binance 现货与永续的 F1 标识。接入方可以按部署提供完整 F1 ID 注册表替换默认值。focus 同时受 F9c 的八个 Nasdaq 标的限制，保留场所区分。默认校验模式下，未知标的和无深度资格的请求返回 `400 / subscription_demand_invalid`，整份需求不生效。两种模式下，非法格式及重复或未知 JSON 字段均返回同一固定错误。部分接纳模式的 200 响应增加 `rejections`，其 `watchlist` 为去重排序后的未登记标的，`depth_focus` 表示是否拒绝了新焦点。采集器停用时仍执行注册表校验并报告拒绝项。

GET 和合法 PUT 返回 200。未接入或已移除接收端时为 `state: disabled`，`demand` 返回空自选及空 focus，PUT 不留存需求或启动网络请求。接入时为 `state: enabled`，`demand` 是最近接收的内存快照，表示需求已交给所有者。重复提交等价集合不会再次通知所有者。并发提交按快照整体替换，以最后一次写入为准。

`budget` 复用原行数接口的实际使用量、额度、调度状态和 OPRA 展示策略，未接入对应读源时为 `null`。`depth_budget` 的 `pinned_slots` 与 `page_focus_slots` 分别为 2 和 1，`access` 是已接入的 TotalView 私有展示策略，未接入时为 `null`。产品权限确认及簿新鲜度见 `GET /api/v1/market/book`。需求响应不带价量、金额或流序号。预算、期权链和覆盖继续使用原有 GET 路径和响应格式。

即使保留旧 profile，生产 API 也只返回上述关闭态。以下为解析旧文件和合成回放的兼容样本，不会启用真实订阅。

```yaml
api:
  subscription_owner:
    client_id: 94
    equity_l1_confirmed: true
    opra_license: approved-opra-example
    nasdaq_totalview_license: approved-totalview-example
```

旧 in-process 读者可核对已记录状态。真实传输禁止 OPRA 轮转与 Nasdaq TotalView。

## 示例批任务

先完成 [源码构建](build.md)，执行一条命令：

```sh
FERTILE_DATA_ROOT=/home/box/fertile/data bash scripts/backtest-sample.sh
```

入口验证本地源码 wheel，调用 #3 同一个上游 CSV 示例和 DemoStrategy，不编辑 vendor、不写自研策略。在 engine.dispose 前提取真实结果与 Money.as_decimal() 余额，最后释放引擎；临时文件与 latest.json 在同一目录，flush / fsync 后 os.replace 原子替换，失败保留旧结果并清理临时文件。只在回测成功后写结果。worker 独立领取 HTTP 提交的作业。批任务的数据路径使用 FERTILE_DATA_ROOT 或上述默认值，不读取 API profile 文件；调度时向批任务与 API 注入相同根路径。

## OpenAPI 与契约

```sh
cargo run --locked --offline -q -p finance-api -- export-openapi > /tmp/finance.openapi.json
cargo run --locked --offline -q -p finance-api -- export-read-stream /tmp/finance-read-stream
```

utoipa 从 handler 注解和实际响应类型导出紧凑的确定性 JSON，供下游校验与生成。流生成器使用 F1 v1.0 行情事件、行情状态类型和期权流观察的消息类型。导出仅使用代码和固定合成输入。[手动完整验证](ci.md#bumpversion-与手动完整验证)中的 Finance API 作业比较两次导出的字节，并将流产物与 `protocol/v1/` 中的文件逐一比对，成功后上传 `finance-openapi` 和 `finance-read-stream-v1` artifact。兼容测试用旧客户端类型检查已有字段。[首批 WS/SSE 消息](market-protocol.md#首批读契约的-ws-与-sse-消息) · [期权流 WS/SSE 消息](market-protocol.md#期权流观察的-ws-与-sse-消息)

finance 合并后，web 先固定 `openapi/finance.commit` 的完整 SHA，从同一提交更新快照与客户端，并扩充 web 自己的契约。frontend 随后固定 `openapi/web.commit` 并生成客户端。fertile 最后更新已合并的子仓 gitlink 和集成快照 `contracts/finance.openapi.json`，并验证契约链。生成物由相应生成流程更新，破坏性接口变更需要兼容迁移计划。[fertile contracts](https://github.com/viramoon/fertile/tree/main/contracts)

历史价量补拉通过本地命令运行。入口、JSON 运行报告和 Parquet 目录见批任务文档。[历史价量批任务](historical-pull.md)

历史期权读取与 OPRA 费用估算通过 collector 的 Rust 库调用。IBKR 读取使用 `IbkrOptionHistory` 和 F9a 的只读 `PaperMarket` 会话。已取得的批次可接入第三批 HTTP 查询，费用估算和期权流证据各自沿用独立边界。[历史期权链](option-history.md)

## 历史回测与提交确认

GET /api/v1/backtests/datasets 返回具名日线 catalog 的可选标的、来源和日期范围。POST /api/v1/backtests 接受 `SmaCrossover`、一个已导入的 `instrument`、UTC 午夜的 `start` / `end`，以及整数 `fast_period`、`slow_period`、`shares`。要求 `2 ≤ fast_period < slow_period ≤ 250` 与 `1 ≤ shares ≤ 1000`。研究结果的 `research` 字段含数据血缘、执行模型、覆盖与成交审计。无匹配 catalog 的新请求返回 422。缺失会话或 warmup 不够的作业进入失败终态，错误码为 `missing_sessions` 或 `insufficient_history`。不替换为示例数据。

新成功作业的 `summary.research.windows` 依序返回四行，`window` 为 `50y`、`10y`、`5y` 或 `longest_sample`。使用 `label` 展示覆盖不足的固定窗口，例如 `50y (insufficient)`。每行包含 `requested_years`、`requested_start`、`actual_start`、`actual_end`、`actual_years`、`calendar_start`、`calendar_end`、`observations`、`expected_sessions`、`missing_sessions`、`missing_pct`、`coverage` 和 `rf_source`。请求区间超出所选日历的可用范围时，行内附有 `coverage_reason="calendar_out_of_range"`。最长样本行的 `requested_years` 为 `null`。日期采用 `YYYY-MM-DD`，实际跨度及比例使用十进制字符串，数量为整数。

`coverage=insufficient` 时 `metrics` 为 `null`。满窗的 `metrics` 包含 `return_pct`、`cagr_pct`、`max_drawdown_pct`、`volatility_pct`、`turnover_pct` 和无量纲的 `sharpe`，计算值为十进制字符串，无法计算的单项为 `null`。已有的成功摘要仍可读取，可能只有三个固定窗口及原有字段。判定和计算口径见 [日线窗口](../python/README.md#日线窗口)。

官方作业不使用 FRED，HTTP 作业无需 FRED 序列 ID、`cosd` 或 `coed`。2024 年示例的 `DGS10` 和本次截止 2026-09-30 的 Ken French 日频均供归档与研究。官方四窗口无需导入这两类数据，Sharpe 使用 `rf=0`，结果标记 `rf_source="rf=0"`。

日历构造失败的行记录 `coverage_reason="calendar_unavailable"` 和 `calendar_diagnostic`，该行的 `calendar_start`、应有交易日数、缺失交易日数及缺失比例为 `null`。`calendar_end` 省略。

GET /api/v1/backtests/by-key 使用提交时的同一 `Idempotency-Key` 请求头。存在时返回原作业 ID，不存在时返回 404。经 web 查询时也使用提交凭据。详情继续用 GET /api/v1/backtests/{id}。回测条件和风险边界见 [历史回测](historical-backtest.md)。

通过独立的本机 API 实例验收官方历史作业时，提交和轮询仍使用上述路由。使用方法见 [隔离运行官方历史作业](backtest-jobs.md#隔离运行官方历史作业)。

## 市场雷达

参考行兼容新增可选 `l1`，字段、宽度和时钟见[参考合约](integrations/market-radar.md)。旧筛选继续解析，冻结的扫描与股票池不产生新结果。

私有接口 `GET /api/v1/market/radar` 和 `GET /api/v1/market/radar/interest` 由显式配置的本地投影提供。筛选、分页、授权、两日公布值和盘后复盘口径见[市场雷达](integrations/market-radar.md)。

### 期权热力图和逐笔追溯

以下 GET 接口仅供有许可的私有研究使用。均需精确期权根 `root`。查询不访问 Terminal 或启动任务。返回中数量、价格、序列号和纳秒为十进制字符串，`ms` 为纽约当日毫秒。授权或本地库缺失返回 503，非法查询返回 400。详见[采集和配对口径](integrations/option-history.md)。

| 路径 | 参数与边界 |
| --- | --- |
| `/api/v1/market/radar/heatmap` | `session_date` 必填。每页 21 个行权价 × 8 个到期日，含 Call、Put。可选 `zero_dte` 按最后交易日筛选，`expiry_offset` 切换到期页，`strike_offset` 或 `center` 二选一。汇总与曲线始终覆盖整个根 |
| `/api/v1/market/radar/prints` | `session_date` 和 `expiry/strike/right` 完整合约，方向为 C 或 P。可加 `unusual=true`，也可只给根和日期查询该根的所有大单。逆序每页 50 条，`before` 原样回传上页 `next_cursor`，绑定原条件。合约首屏额外返回分钟、最近 62 个自然日的已发布记录及截至当日的累计观测。分钟与逐笔可先于日汇总到达，检查 `pending` |
| `/api/v1/market/radar/reconciliation` | `start` 到 `end` 含首尾，最多 62 个自然日。按日倒序，只返回已有报告，保留六组对比的原始分母。检查整日缺失请使用 CLI audit |

日报中的 `stream_open`、`stream_invalid` 来自上次实收同步，分别表示连接尚未闭合和全市场无效消息数。后者和本根的 `rejected` 分开计数。无可核验连接时保留空值。配对中 `matched / other` 与 `matched / base` 可验证两个方向的覆盖率，无分母时保留空值。

## 私有分钟策略接口

[PaperStrategy v1 与 v2](paper-strategies.md) 的 API 仅供受保护的管理网关调用。所有响应禁止缓存。登记只改变本机库，云盘同步由单独的受限进程完成，接口不提供启用、审批或下单操作。

| 路径 | 用途 |
| --- | --- |
| `POST /api/v1/paper-strategies/validate` | 输入 `StrategyDocument`，`format` 为 `yaml` 或 `json`，`content` 为最多 32 KiB 的正文。返回 `strategy` 摘要与 `canonical` 字符串，无写入 |
| `POST /api/v1/paper-strategies` | 同样的请求，保存不可变版本并返回 `PaperStrategyVersion`。超时先按 ID 和版本查询并比对 `content_sha256` |
| `GET /api/v1/paper-strategies` | `items` 返回本机全部版本摘要。`verified_at_ms` 为该内容上次成功读回时间，未核验为 `null` |
| `GET /api/v1/paper-strategies/{id}/versions/{version}` | 取回摘要与规范正文。找不到返回 404 |

v1 摘要保留 `instrument_id`。v2 摘要省略该字段，返回规则摘要 `spec_sha256`、`reference_count` 和 `backtest_count`。`asset` 仍为交易角色类别。完整角色、开发标的和各回测指标仅见私有详情的 `canonical` 或校验预览。运行绑定只在本机固定，不能通过此接口提交。

v2 的校验和指定版本预览额外提供 `supported_index_roots`，列出当前编译器识别的现金指数根。该字段位于 `canonical` 外，不写入登记正文、版本摘要或云盘。只用于本次输入校验，不表示已经订阅、获准获取行情或允许下单。

两个 POST 只接受 JSON 对象，`format` 和 `content` 均须为字符串且各出现一次。位置数组、对象形式的枚举、额外字段和重复键返回 422，校验失败不会登记。登记同版本异内容或库已满返回 409。若本机已有相同 ID 和版本、不同内容的两个规范对象，目录与指定版本读取也返回 409（`paper_version_conflict`）。先停止发布并核对来源，不要自动重交。目录、权限或对象完整性异常返回 500 并停止读写。金额与阈值以十进制字符串传输。请勿在请求日志中记录正文。

## 私有研究计划

`GET /api/v1/research/plans` 和 `finance-api research list RESEARCH_ROOT` 只读本机账本。HTTP 响应禁止缓存。HTTP 每页最多 64 条，参数为 `schema`、`state`、`study_id`、`limit` 和 `after`。使用上一页的 `next_cursor` 按原筛选续读。先列最近更新的 Drive 任务，再列原有研究、调度器状态和明确获准的 SDK 结果。CLI 读取默认首屏。没有来源时列表为空，原账本无法安全读取时返回 503。登记、预览、控制的 POST 和对应外部 CLI 已移除。新任务及取消只在 [Drive 输入区](colab-research.md) 投递。

Drive 复用 `StudyIndex.items`。`plan.research_id` 为任务代号，`version`、`rounds`、`max_attempts` 和 `attempt_limit` 为 1，`revision` 为零，`actions` 为空数组。`plan.canonical` 是按键升序、无空白的 12 项投影，包含 `schema`、`task_id`、`manifest_sha256`、`symbol_count`、`option_count`、`start_date`、`end_date`、`frequency`、`allow_partial_symbols`、`hardware`、`timeout_seconds`、`expires_at`。`plan.digest` 为该投影的 SHA-256。以原始清单的 `manifest_sha256` 区分同名冲突。响应不包含代码、标的清单、文件 ID、路径、账号或自由文本日志。

`state` 与 `progress.status` 同值。`coverage` 是以斜杠分隔的三个非负整数，依次为已核实云端分区数、仍需覆盖的全部分区数、排除代码数。`synced_at` 是最近进度更新的 UTC 秒。`reason` 是受限原因代码，`report` 为空或本地终态回执摘要。终态回执可能仍待上传，状态不证明实时在线。进入就绪、运行和完成三阶段时已验证数必须等于所需数并大于零。损坏投影单独隔离，不传出任意内容。任务进度不产生统计结论、审批或执行授权。

历史 `research.v2`、[事件研究](study-evidence.md) `research.v3` 和[矩阵研究](research-v4-protocol.md) `research.v4` 仍按原始规范字节、摘要、控制修订和同版报告验证。事件结果只返回受限统计和证据摘要，未定义比率不能转成零。从日线报告反查已独立审批的因子时，对比 `report` 与[迁移记录](factor-research.md)的 `evidence_ref`。事件报告不绑定为可选因子。

`StudyEntry` 外层可带课题轮次、父计划、中文标题和假设。`GET /api/v1/research/capacity` 只给当前租约证据一致的活动计划。运行分片、实测次数、模型损失、各来源进度与独立采信是可选观察字段。历史结果和未批准的机器计算不能自行填充。见[读快照生产、权限和撤销](research-views.md)。
