# finance

[四仓总览](https://github.com/viramoon/fertile/blob/main/docs/agent-map.md) · [Finance 模块与故障定位](docs/agent-map.md) · [数学索引](docs/math-index.md) · [从研究卡到可复算的事件报告](docs/study-evidence.md)

[分布式离线研究](docs/distributed-research.md)提供受限计划、对等领取、独立复算和周报。见[覆盖核对](docs/research-coverage.md)、[搜索对照](docs/research-search.md)和[Paper 回放](docs/paper-replay.md)。

[分钟 Paper 策略库](docs/paper-strategies.md)支持私有配置同步、规则投票、分层限额和按追踪号排障。

fertile 的主项目与 submodule，基于 NautilusTrader 的交易与数据系统。负责策略、做市商数据 adapter、配置、trader / collector / projector / backtest / api 入口、运维和研究；以源码 submodule 引入上游，不自研交易核心。

本仓库按 [issue #1 方案 v2](https://github.com/viramoon/finance/issues/1#issuecomment-6834604073) 初始化。当前提供 [Nautilus 源码构建](docs/build.md)、实时与长期采集（`finance-collector`、`finance-binance`、`finance-hyperliquid`、`finance-market-wal`、`finance-ingest`、`finance-options`、`finance-macro`）、`finance-projector`、上游离线回测批任务、[配置策略回测](docs/backtest-jobs.md#配置策略作业)、[只读实时决策](docs/decision-process.md) 及 [行情与回测 HTTP API](docs/api.md)（无下单接口）。可选用默认关闭的独立执行入口（`scripts/finance-execute` 本地模拟与专用 `4003` Paper、`scripts/finance-execute-live` 需显式临时授权的 `4004` Live，均使用本机 SQLite 决策与执行恢复账本），详见 [目标仓位执行](docs/target-execution.md)。开发从 [AGENTS.md](AGENTS.md) 开始。

`finance-ib` 提供 IBKR 只读的美股及 OPRA 顶档订阅接口，以及需显式启用的私有权限探针。受管行情与账户采集 Gateway 默认 `IB_ACCOUNT_MODE=paper`（`127.0.0.1:4002`），受管 `live`（`127.0.0.1:4001`）仅用于只读访问，必须配置单账户 `IB_ALLOWED_ACCOUNT` 并启用 `ReadOnlyApi=yes`；委托执行严禁复用采集连接，仅走默认关闭的独立执行通道（`4003` Paper / `4004` Live）。真实账户各产品权限仍待验收。[IBKR 接入](docs/integrations/ib.md)

`finance_collector::line_budget` 为美股 L1 和 OPRA 提供进程内订阅调度、分批期权链轮询、共享读者和覆盖查询。使用方显式启动调度器，默认分配 9 个股票行、16 个热点期权行、45 个轮换行并预留 30 行。[IBKR 行情线预算](docs/integrations/ib-line-budget.md)

期权 [两日持仓量与 0DTE](docs/integrations/ib-line-budget.md#两日持仓量与-0dte) 使用同一组 OPRA 订阅。按美东观测日对齐同一标的、到期日的看涨与看跌持仓量，保留未知值、覆盖数和可比合约变化。私有展示窗口仅在进程内保留。

新接入可选用[市场雷达](docs/integrations/market-radar.md)。盘前本地筛选、Theta 全市场期权异动和 IBKR 动态底层行情线分别记录候选与实际覆盖。

[美股分钟补录和期权长期采集](docs/integrations/market-ingest.md)支持独立股票及 ETF 名录、一次性 Databento 导入、IBKR 空闲时补录、ThetaData 逐笔和对应报价、每日合约目录与 OI。按日核实覆盖后可将获准的历史发布到双副本仓库。

期权流接口从共享 OPRA L1 识别待核验的放量和报价线索，并通过 IBKR 只读历史逐笔核验指定合约和交易时窗。获准记录的历史报价与成交证据通过 F3 发布。[期权流观察与历史核验](docs/option-flow.md)

第四批 HTTP 读契约提供期权流观察和历史核验分页，保留产品许可、观察覆盖、逐笔核验状态和 F3 证据水位。共享行情所有者提供已取得的结果，独立 API 未接入时返回 503。[第四批读契约](docs/api.md#第四批期权流读契约)

期权流观察可按合约订阅 WS 或 SSE，事件保留产品许可、预算和覆盖。断开后可用游标接续，收到 `reset_required` 时从 REST 快照恢复。独立 API 默认发布停用状态。[推送接口与恢复](docs/api.md#期权流观察推送与续传)

Nasdaq TotalView 提供八只自选标的的场所深度，最多同时钉住两只，另有一个名额跟随当前页面。SPY 保留综合顶档。场所簿仅供授权的会话在内存中展示。接口和权限见 [Nasdaq TotalView 场所深度](docs/integrations/ib.md#nasdaq-totalview-场所深度)。

本地行情链路支持 F1 事件追加、恢复和独立 Parquet 投影。已接入 [Hyperliquid 公共永续行情](docs/integrations/hyperliquid.md) 和 [Binance 现货与 USDT 永续](docs/integrations/binance.md)，Binance 内置 profile 默认关闭。[本地行情 WAL、投影与封段接口](docs/market-wal.md)

F3 的投影重放校验和 Python 最新事件查询同步读取单个 Parquet 分区，关闭预读与并行列解码。[投影读写约定](docs/market-wal.md#parquet-与投影游标)

finance-api 提供 v1 行情 WAL、投影、水位、缺口及因子研究只读查询，并从代码导出 REST OpenAPI 和版本化 WS/SSE 消息契约。第三批覆盖主图 K 线、指标、Binance profile 状态以及期权链、订阅预算、Nasdaq 场所簿、期权敞口和历史窗口。IBKR 查询由获准的共享行情所有者接入，独立 API 未接入时返回 503。[第三批读契约](docs/api.md#第三批读契约)

web 可通过 `GET` 和 `PUT /api/v1/market/subscriptions/demand` 读取或替换管理员的追加自选与页面深度 focus。独立 API 默认返回 `disabled`。经产品权限核验后，可用 `api.subscription_owner` 在 API 进程内启用 IBKR 只读行情所有者，由行数调度器消费自选，Nasdaq 深度循环按最新 focus 使用页面名额。[行情订阅需求](docs/api.md#行情订阅需求)

第二批生产者契约覆盖配置策略校验与版本选择、离线回测与取消、worker 租约状态、获准发布的决策信号以及因子报告直达查询。[第二批契约](docs/api.md#第二批策略回测与研究契约)

finance 提供 `GET /api/v1/backtests?visibility=legacy`，供 web 匿名回测列表按公开的 `DemoStrategy` 和 `SmaCrossover` 作业分页。省略参数时读取完整队列。[回测列表分页](docs/api.md#回测列表分页)

历史期权库复用 F9a 的 IBKR 只读会话确认合约，读取未到期 IBKR 期权的闭合分钟 bar。合成回放覆盖到期、权限与数据边界。Databento OPRA 提供默认禁用的离线费用估算。[历史期权链](docs/option-history.md)

## 系统中的位置

| 仓库 | 在 fertile 系统中的职责 |
| --- | --- |
| [fertile](https://github.com/viramoon/fertile) | 金融看板 + 自动交易系统的总仓库；初始化、集成、监控、运维和发布 |
| [finance](https://github.com/viramoon/finance) | 主项目；基于 NautilusTrader 的策略、数据采集、交易、回测和 HTTP API |
| [web](https://github.com/viramoon/web) | axum 后端网关；调用 finance HTTP API，管理 PostgreSQL 业务与博客数据，托管前端静态文件 |
| [frontend](https://github.com/viramoon/frontend) | React + TypeScript + Vite 单页应用；只调用 web |
| [agent](https://github.com/viramoon/agent) | 独立的开发流程知识库；通用 skill、prompt、工作流、评估和复盘 |


系统关系、版本、契约、配置、健康和环境规则见 [docs/README.md](docs/README.md)。服务部署唯一来源是 fertile deploy/，agent 只分发知识；只有 fertile 对外发版，Maas · Ruler 只按 fertile tag 部署 / 回滚。
## 目录说明

```text
finance/
├── README.md / AGENTS.md / RUNBOOK.md / service.yaml
├── .agents/skills/          本仓库专属 skill 约定
├── crates/                  finance-api / finance-collector / finance-ib / finance-market-protocol
├── python/fertile_finance/  core / data_layer / domain / runtime 分层实现与顶层兼容入口
├── scripts/                 构建、校验及 finance-{ingest,options,macro,decision,execute*} CLI
├── tests/                   源码树外的合成单元测试与回归测试
├── strategies/              策略配置契约、示例和离线研究
├── adapters/mm_api/         做市商数据 adapter 边界说明（设计占位）
├── nodes/                   通用节点职责边界说明（设计占位）
├── config/                  base / cloudbox / stable 分层配置
├── catalog/                 Parquet 数据约定，真实数据不进 git
├── vendor/nautilus_trader/  上游 NautilusTrader 源码 submodule
├── docs/                    架构、依赖、连接、IB、接口、研究与 ADR
└── .github/                 模板、数据防护与 CI 工作流
```

目录中的 README 说明职责和边界。已运行的进程入口由 `crates/` 与 `scripts/finance-*` 提供；`adapters/mm_api/` 与 `nodes/` 下仅含说明的条目保持设计占位。策略目录提供配置契约、示例和离线研究。

## 文档索引

- [AGENTS.md](AGENTS.md)：开发流程与硬规则
- [docs/README.md](docs/README.md)：知识放置、系统约定与文档索引
- [架构与进程边界](docs/architecture.md)
- [Nautilus 使用与升级](docs/nautilus.md)
- [连接恢复与熔断](docs/connectivity.md)
- [IBKR 接入](docs/integrations/ib.md)
- [Hyperliquid 公共永续行情](docs/integrations/hyperliquid.md)
- [HTTP 与代码导出](docs/api.md)
- [行情标的、事件与流协议](docs/market-protocol.md)
- [历史价量补拉与逐笔归档](docs/historical-pull.md)
- [策略历史分区归档、预取和按需读取](docs/history-archive.md)
- [宏观、消息和财报的时点归档与事件窗复算](docs/macro-history.md)
- [本地行情 WAL、投影与封段接口](docs/market-wal.md)
- [统一指标与回放口径](docs/indicators.md)
- [期权 GEX、gamma wall、flip 与 0DTE 计算接口](docs/option-exposure.md)
- [期权流观察与历史核验](docs/option-flow.md)
- [StrategyBundle v1 配置与编译](docs/strategy-bundle.md)
- [实时决策进程与共享求值](docs/decision-process.md)
- [目标仓位模拟、IBKR Paper 与独立 Live 执行](docs/target-execution.md)
- [离线因子评价与研究登记](docs/factor-research.md)
- [技术栈决策](docs/adr/ADR-0001-tech-stack.md)
- [依赖、许可与替换](docs/adr/ADR-0002-nautilus-dependency.md)
- [分层配置字段](config/README.md)
- [数据与备份](catalog/README.md)
- [数据入仓防护与 fixture 来源](docs/data-guard.md)
- [运行手册](RUNBOOK.md)
- [服务设计清单](service.yaml)

## 协作与检查

一个任务对应一个 issue，使用 issue-<号>-<简述> 分支和 PR，CI 通过后合并，禁止直接推送 main。PR 需含 Closes #<号>、测试结果和逐条验收自检；开发问题在原分支解决，文档随行为在同一 PR 更新。文档 CI 检查必需文件、非空内容、YAML、相对链接及 PR 描述；Finance API CI 编译和测试 API，Nautilus CI 构建源码并执行上游回测、批任务和 HTTP 端到端验证。没有真实交易验证。

Nautilus CI 从 runner 的 Ubuntu 官方源安装系统编译依赖。文档 CI 离线验证 apt 源隔离和失败传播。[源码构建 CI](docs/build.md#源码构建-ci-的系统编译依赖)

开发克隆先在仓库根运行 `sh scripts/install-data-guard-hooks.sh`。Git 钩子和 Repository Data Guard CI 检查提交的文件与合成 fixture 来源。提交、推送和 PR 分别从 `HEAD`、远端跟踪默认分支和 PR 基分支 SHA 读取硬规则。PR 和推送同时检查提交历史与净差异。防护启用前已发布的历史经单独评审后可豁免逐提交检查。真实行情、截图、数据库、日志导出和备份均存放在工作树之外。规则、故障处置与例外登记见 [数据入仓防护](docs/data-guard.md)。

## 源码构建入口

```sh
git clone --recurse-submodules https://github.com/viramoon/finance.git
cd finance
bash scripts/build.sh
bash scripts/smoke.sh
```

先准备与 fertile/deploy/toolchain.env 一致的工具链；方法、持久缓存、耗时证据见 [构建](docs/build.md)。源码位置 vendor/nautilus_trader，双模式验收、升级和公开镜像策略见 [Nautilus 维护](docs/nautilus.md) 与 [ADR-0003](docs/adr/ADR-0003-nautilus-source-submodule.md)。

## API 与示例回测

```sh
FERTILE_DATA_ROOT=/home/box/fertile/data bash scripts/backtest-sample.sh
cargo run --locked -p finance-api
curl http://127.0.0.1:8081/healthz/ready
curl http://127.0.0.1:8081/api/v1/backtests/sample
```

端口默认 8081，配置优先级、错误状态、精确金额与 OpenAPI 导出见 [API 文档](docs/api.md)。示例接口读取 latest.json。多个回测 worker 可在同一宿主上通过 SQLite 租约并行领取作业。collector 的行情状态可在 /api/v1/market/status 查询。`scripts/finance-decision` 独立消费闭合行情与策略所需的本地只读快照，与 `SmaCrossover` 和 `StrategyBundle` 回测共用对应的目标求值器。配置策略通过本地 `finance-strategy` 使用主图的 Rust 指标内核。启动与恢复见 [运行手册](RUNBOOK.md#实时决策与并行回测)。

主图通过 `GET /api/v1/market/bars` 查询已发布的 bar 和派生指标。版本、参数、数值域和预览规则见 [统一指标](docs/indicators.md)，数据源接入见 [主图 API](docs/api.md#主图行情与指标)。

逐笔成交和盘口指标通过 `GET /api/v1/market/analytics` 读取许可范围内的行情 WAL。跨标的、市场宽度、永续和期权研究可通过 `POST /api/v1/research/market-metrics` 计算由调用方提供的点时输入。

`StrategyBundle` 作业用同一编译器接受内联 YAML/JSON 或已登记版本，支持入场/出场与目标权重两类配方。作业锁定本地回放快照，可从结果查看各配方的资金、仓位、净额和成本归因。离线复验方法见 [运行手册](RUNBOOK.md#隔离验收配置策略作业)。

[期权研究与核验](docs/integrations/option-history.md)按期权根、交易日、到期日和行权价读取完整矩阵。可选择性初始化 OI、Greeks、历史逐笔和盘口，比较四种配对证据，复核 0DTE、异常成交和 Gamma Flip 情景。
