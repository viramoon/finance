# 文档与知识放置规则

[合约准入、换月与逐笔对账](market-contracts.md) · [ADR-0389](adr/ADR-0389-contract-evidence.md)

[四仓总览](https://github.com/viramoon/fertile/blob/main/docs/agent-map.md) · [模块与排错](agent-map.md) · [数学与统计](math-index.md) · [研究卡、投影与独立复核](study-evidence.md) · [ADR-0203](adr/ADR-0203-study-evidence.md)

[分钟 Paper 策略库与排障](paper-strategies.md) · [ADR-0171](adr/ADR-0171-paper-strategies.md) · [ADR-0178 研究模板与运行绑定](adr/ADR-0178-paper-roles.md)

| 载体 | 保存什么 | 更新方式 |
| --- | --- | --- |
| issue | 需求原话、实现方案和验收标准，作为历史记录 | 方案改版不覆盖原文，以评论追加版本、变化和理由，例如 v2 |
| PR | 怎么实现、测试结果、开发中问题及解决过程 | 关联 `Closes #<号>`，按验收标准自检 |
| 仓库文档 | 当前事实（current truth）与明确标注的设计 | 行为发生变化时，在同一个 PR 更新对应文档 |
| ADR | 重大决策、背景、备选和后果 | `docs/adr/ADR-<编号>-<标题>.md`，使用 [模板](adr/TEMPLATE.md)，后续变更另记 ADR |

原始需求与历史讨论留在 issue，PR 说明实现过程，文档只保留当前结论；仓库之外不维护第二份文档。文档统一用中文。目录中的 README 说明职责与边界，不代表该模块已经实现。

`TBD` 必须紧跟待确认事项、确认依据或负责阶段，不能用空文件代替说明。当前 service.yaml 与业务配置例子仍为设计文档；源码构建 scripts 已实现，不能把构建通过等同于业务服务已部署。

[只读账户与成交对账](accounts.md)记录可运行的配置、报表导入、核算和追踪方式。参见 [ADR-0162](adr/ADR-0162-read-only-accounts.md)。

[按账户绑定执行、换绑与回执](subaccount-execution.md) · [ADR-0386](adr/ADR-0386-account-strategy-execution.md)

[Web3 跨账号做市与套利](web3-arbitrage-mm.md)涵盖策略组、执行门禁、行情监管、资金费与离线合成验收。

## 文档检查

所有 PR 都要在描述中写明 `Closes #<号>` 和测试结果。文档工作流检查引入的 Git 对象、必需文件、文档非空、相对链接和 YAML。安装 PyYAML 和 jq 后，可在仓库根目录运行 `python -B -m unittest discover -s .github/tests -v` 复核门禁和源码构建工作流。

对于 `issue-<正整数>-init` 分支，PR 基准必须是检出合并提交的第一父提交，并提供完整的 40 位提交号。以该基准到合并结果的差异为准，只允许变更普通、不可执行的 `.md`、`.yaml` 和 `.yml` 文件。重命名同时检查原路径与新路径，禁止符号链接和子模块。未改动的业务代码不参与这项范围检查。

### 初始化历史

[issue #1](https://github.com/viramoon/finance/issues/1) 的方案 v2 取代了正文 v1。当时只建立中文文档、仓库目录和最小文档检查 CI，规划中的目录只放 README，待定事项用 `TBD` 说明。该期不引入 Rust、Python、TypeScript、JavaScript 实现、交易逻辑、自研核心 crate 或 Cargo.toml、package.json、pyproject 等构建配置。后续任务按各自最新审定方案实施。

## 系统共同约定

| 仓库 | 在 fertile 系统中的职责 |
| --- | --- |
| [fertile](https://github.com/viramoon/fertile) | 金融看板 + 自动交易系统的总仓库；初始化、集成、监控、运维和发布 |
| [finance](https://github.com/viramoon/finance) | 主项目；基于 NautilusTrader 的策略、数据采集、交易、回测和 HTTP API |
| [web](https://github.com/viramoon/web) | axum 后端网关；调用 finance HTTP API，管理 PostgreSQL 业务与博客数据，托管前端静态文件 |
| [frontend](https://github.com/viramoon/frontend) | React + TypeScript + Vite 单页应用；只调用 web |
| [agent](https://github.com/viramoon/agent) | 独立的开发流程知识库；通用 skill、prompt、工作流、评估和复盘 |

fertile 以 git submodule 引入 finance、web、frontend，agent 单独维护。finance 提供可独立运行的实时与长期采集（`finance-collector`、`finance-binance`、`finance-hyperliquid`、`finance-market-wal`、`finance-ingest`、`finance-options`、`finance-macro`）、`finance-projector`、回测 worker（`finance-backtest-worker`）、`finance-decision`、可选只读对账（`finance-accounts`）和 `finance-api`，以及默认关闭的独立执行入口 `finance-execute`（本地模拟与专用 Paper）和 `finance-execute-live`（需显式临时授权的独立 Live 通道）；`nodes/` 下仅含说明的通用 trader 节点仍为设计占位。web 托管 frontend 的构建产物。进程部署由 fertile 管理。[架构与进程边界](architecture.md)

- **发布**由 fertile 统一管理。子仓先通过 PR 合入主线，总仓锁定完整提交、核对契约和集成结果，在发布 PR 内更新 `VERSION` 和脚本生成的 `RELEASES.md`。正式发布另行授权，只给总仓打对应版本的标签。部署和回滚按总仓标签还原各组件。详见 [fertile 发版规则](https://github.com/viramoon/fertile/blob/main/docs/release.md)。
- **部署**：服务部署以 [fertile deploy/](https://github.com/viramoon/fertile/tree/main/deploy) 为唯一准绳。agent 的 deploy-map.yaml 只管 skill / prompt / 工作流分发，涉及服务只引用 fertile。
- **契约**：web 通过 HTTP 调用 finance，frontend 只调用 web。finance、web 的 OpenAPI 从代码导出（Rust 侧用 utoipa）。web 固定 `openapi/finance.commit` 并生成客户端，frontend 随后固定 `openapi/web.commit`，fertile 最后同步已合并的 gitlink 和集成快照。WS/SSE 消息 schema 另按版本核对。CI 比对生成物，更新使用相应生成器。[finance 导出流程](api.md#openapi-与契约) · [fertile contracts](https://github.com/viramoon/fertile/tree/main/contracts)
- **配置**：部署环境使用 `config/base.yaml` + `config/cloudbox.yaml` 或 `config/stable.yaml`，profile 与运行模式是两个独立维度。finance 的运行模式为 Backtest / Sandbox / Live。IBKR 受管行情与账户采集 Gateway 默认 `paper`（`4002`），受管 `live`（`4001`）始终保持只读（`ReadOnlyApi=yes` 且须配置单账户白名单 `IB_ALLOWED_ACCOUNT`）；委托仅走默认关闭的独立执行通道（`4003` Paper `finance-execute` 与需本机管理员显式临时授权的 `4004` Live `finance-execute-live`），绝不复用行情采集连接。[配置](../config/README.md) · [目标仓位执行](target-execution.md)
- **路径与恢复**：按只有 `/home/box` 持久处理。所有运行时路径从配置读取，默认根目录位于 `/home/box` 下，不硬编码 `/srv`、`/etc`。系统级改动纳入可重复执行的初始化设计。环境约束见 [fertile ADR-001](https://github.com/viramoon/fertile/blob/main/docs/adr/ADR-001-cloud-box-network-constraints.md)。
- **健康**：finance、web 提供 `/healthz`，区分 `live`（进程存活）与 `ready`（关键依赖可用且数据新鲜）。web/frontend 故障不影响 finance 交易核心，finance 不依赖 Cloudflare Tunnel。

## 本仓库文档索引

- [架构与进程边界](architecture.md)
- [Nautilus 使用与升级](nautilus.md)
- [连接恢复与熔断](connectivity.md)
- [IBKR 接入](integrations/ib.md)
- [Binance 公共行情适配](integrations/binance.md)
- [Hyperliquid 公共永续行情](integrations/hyperliquid.md)
- [历史期权链与 OPRA 费用估算](option-history.md)
- [HTTP 与代码导出](api.md)
- [行情标的、事件与流协议](market-protocol.md)
- [历史价量补拉与逐笔归档](historical-pull.md)
- [策略历史分区归档、预取和按需读取](history-archive.md)
- [FRED 版本采集、预期交接与研究投影](macro-collection.md) · [ADR-0256](adr/ADR-0256-macro-collection.md)
- [官方日程、经济数据与法定财报](official-sources.md) · [ADR-0257](adr/ADR-0257-official-feeds.md)
- [宏观、消息和财报的时点归档与事件窗复算](macro-history.md)
- [美股分钟补录和期权长期采集](integrations/market-ingest.md)
- [分来源请求及行情账本观测](integrations/source-observations.md)
- [期权链、逐笔证据与实收对账](integrations/option-history.md)
- [本地行情 WAL、投影与封段接口](market-wal.md)
- [成交与盘口指标](market-analytics.md)
- [盘口粒度预检、MBO 重建与双源对照](book-granularity-alignment.md)
- [统一指标与回放口径](indicators.md)
- [期权 GEX、gamma wall、flip 与 0DTE 计算接口](option-exposure.md)
- [期权流观察与历史核验](option-flow.md)
- [StrategyBundle v1 配置与编译](strategy-bundle.md)
- [实时决策进程与共享求值](decision-process.md)
- [目标仓位模拟、IBKR Paper 与独立 Live 执行](target-execution.md)
- [私有研究与账户读快照、审核和恢复](research-views.md)

- [离线因子评价与研究登记](factor-research.md)
- [Drive 唯一入口、按需补数与临时 Colab](colab-research.md) · [ADR-0219](adr/ADR-0219-drive-colab-tasks.md)
- [分布式研究与验收](distributed-research.md) · [独立复算和预算边界](adr/ADR-0198-distributed-research.md) · [中断工作的本地预留](adr/ADR-0218-local-reservations.md)
- [逐次执行与资源回执](execution-receipts.md) · [ADR-0267](adr/ADR-0267-execution-receipts.md)
- [受管 Colab 程序能力表与矩阵程序](managed-gpu-programs.md)
- [同预算搜索与反例](research-search.md)
- [内部开发数据、因子、神经网络与逐轮研究](unified-research.md) · [托管与本机演练](hosted-neural.md) · [范围决策](adr/ADR-0333-unified-research.md)
- [策略实验室、参数回测、信号及受控执行](strategy-lab.md)
- [全市场覆盖核对与席位预演](research-coverage.md)
- [Paper 故障回放与证据比较](paper-replay.md)
- [跨市场、期权与流动性指标](market-context-metrics.md)
- [技术栈决策](adr/ADR-0001-tech-stack.md)
- [依赖、许可与替换](adr/ADR-0002-nautilus-dependency.md)
- [分层配置字段](../config/README.md)
- [数据与备份](../catalog/README.md)
- [数据入仓防护与 fixture 来源](data-guard.md)
- [运行手册](../RUNBOOK.md)
- [服务设计清单](../service.yaml)

- [源码构建与官方回测](build.md)
- [源码 submodule 决策](adr/ADR-0003-nautilus-source-submodule.md)
- [冻结回测输入](adr/ADR-0254-frozen-replay.md)
- [已取代的 Yahoo 拆股归一化日线准入](adr/ADR-0004-yahoo-split-normalized-research.md)
- [永续上下文流版本](adr/ADR-0034-hyperliquid-context-stream.md)
- [回测现金与保证金账户](adr/ADR-0095-backtest-margin-accounts.md)
- [决策目标与 Paper 执行隔离](adr/ADR-0107-paper-execution.md)
- [持久控制端与临时研究机](adr/ADR-0154-disposable-research.md)
- [历史数据归档与决策重启](adr/ADR-0163-history-archive.md)
- [宏观、消息与财报的双时点归档](adr/ADR-0202-macro-history.md)
- [美股行情交接和期权采集](adr/ADR-0166-market-ingest.md)
- [实收与重建的独立期权逐笔证据](adr/ADR-0168-option-history.md)
