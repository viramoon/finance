# finance 架构与边界

[三源分工](adr/ADR-0298-three-source-l1.md)由 serve-radar 托管。ThetaData 期权和 IBKR 参考在原宿主，Databento 股票、ETF 使用独立写者与锁。长期按 1m 对齐，禁止 L2/L3。回放与旧账本读兼容不代表仍可开启旧网络路径。

finance 是 fertile 的主项目与 submodule，交易核心以 vendor/nautilus_trader 源码 submodule 引入并从源码构建，补丁维护遵守 ADR-0003。Rust 内核与 PyO3 Python 接口提供统一回测、模拟和实盘基础；我们只管理策略、做市商数据 adapter、配置、进程入口、运维和研究。

```text
CSV Replay → finance-collector → Nautilus Parquet catalog + 状态文件
F1 事件生产者（finance-collector / finance-binance / finance-hyperliquid / finance-market-wal）→ MarketIngress
  ├─ 仅展示的顶档事件→ 短时内存
  └─ 允许落盘事件 → 本地 WAL → finance-projector → 事件 Parquet + SQLite 索引与游标
美股分钟补录 / 期权链与逐笔 / 宏观消息财报 → finance-ingest / finance-options / finance-macro → 本机 SQLite 账本 + 双副本归档（finance-history）
获准快照 → replay_session → 组合、配置策略与单标的回测
Ken French / FRED 存档 → 历史适配器 → catalog/historical → Python 研究
经审核的 NYSE CSV → 独立研究 catalog → finance-backtest-worker → 共享策略求值 → 历史模拟
F1 闭合 bar 回放 / 配置策略会话快照 / 分钟策略输入 → finance-decision → 共享策略求值 → decisions.sqlite3
decisions.sqlite3 → 默认关闭的独立执行入口（finance-execute 模拟或 4003 Paper / finance-execute-live 显式临时授权 4004 Live）→ simulate*.sqlite3 / paper-*.sqlite3 / live-*.sqlite3
开发端受权评价和结果复核 → 本机不可变记录及当前指针 → finance-api 复核权限
生产调度器 → 独立运行快照和租约 → finance-api 只读核对
浏览器 → web → HTTP / WS / SSE → finance-api（只读行情、回测作业、研究计划、因子快照与决策信号，无下单接口）
上游 CSV 示例 → 回测批任务 → 原子 latest.json
```

`finance-collector`（含独立采集入口 `finance-binance`、`finance-hyperliquid`、`finance-market-wal`）、`finance-ingest`、`finance-options`、`finance-macro`、`finance-projector`、`finance-backtest-worker`、`finance-decision`、默认关闭的只读对账 `finance-accounts` 与 `finance-api` 均可独立运行，示例回测是批任务。委托执行由默认关闭的独立入口 `finance-execute` 与 `finance-execute-live` 承担；`nodes/` 下仅含说明的通用常驻交易节点仍为设计占位。查询或 API 故障不影响采集、决策与执行主循环，采集停止或心跳超期时触发行情与信号陈旧保护，并在执行侧落实发单前预留幂等和风控核验。

[研究与账户读快照](research-views.md)把表示运行状态的临时数据与表示研究结论的审批分开。读取者只在已有许可和固定版本范围内提供报告、血缘、矩阵切片和账户统计。签名原文、调度权限、采信、交易资格各自独立。

回测 worker 通过本地 SQLite 作业队列租约横向扩展。实时决策从持久断点重启，与 `SmaCrossover`、`StrategyBundle` 回测及 [PaperStrategy 分钟绑定](paper-strategies.md)共用对应的闭合行情求值器，向 `decisions.sqlite3` 追加目标。配置策略的会话输入包含点时成分及只读组合快照，回测继续使用原有成交模型。独立的 [finance-execute 与 finance-execute-live](target-execution.md) 默认关闭，按已提交目标分别执行内部仓位模拟、专用 IBKR Paper 委托或经显式临时授权的独立 Live 委托。输入与数据目录见 [实时决策接口](decision-process.md)。

IBKR 网关严格区分**受管只读采集**与**独立执行通道**。受管行情及账户采集 Gateway 默认使用 `IB_ACCOUNT_MODE=paper`（`127.0.0.1:4002`）；受管 `live`（`127.0.0.1:4001`）仅用于只读行情与账户采集，必须启用 `ReadOnlyApi=yes` 并配置单账户白名单 `IB_ALLOWED_ACCOUNT`。委托通道默认关闭且绝不复用行情采集连接：`scripts/finance-execute` 仅支持本地模拟或连接专用可写 Paper Gateway（同机独立实例使用 `127.0.0.1:4003`，仅接受 `DU` 模拟账号并拒绝 Live）；`scripts/finance-execute-live`（[独立 Live 执行](target-execution.md#独立-live-执行)）禁止写入开机任务，须由本机管理员经私有管道显式签发临时授权（最长 8 小时），以只读 `4001` 核对报价、专用可写 Live 委托网关 `127.0.0.1:4004` 发送单账户（`U` 账号）日内美股与 ETF 整股 IOC 限价单。`finance-api` 无 HTTP 下单接口。迁移时网关和实时采集可部署到稳定服务器，离线研究与回测留在独立计算节点，部署环境与运行模式相互独立。[fertile ADR-001](https://github.com/viramoon/fertile/blob/main/docs/adr/ADR-001-cloud-box-network-constraints.md) · [配置](../config/README.md)

`finance-collector` 可将闭合 bar 写入 Nautilus Parquet；允许落盘的 F1 事件先提交到本地 WAL，再由 `finance-projector` 投影为事件 Parquet 与 SQLite 索引。长期分钟、期权与宏观时点归档分别见 [美股分钟补录和期权长期采集](integrations/market-ingest.md)、[历史期权链](option-history.md) 与 [宏观归档](macro-history.md)。封段备份和恢复、四条水位及许可规则见 [本地行情 WAL](market-wal.md)。

业务与博客 PostgreSQL 归 web。`finance` 的决策断点、订单引用与恢复状态持久化在 `$FERTILE_DATA_ROOT` 本机 SQLite WAL（`synchronous=FULL`）账本中：决策目标保存在 `finance-state/decisions/decisions.sqlite3`；执行账本按模式与账户摘要隔离为 `simulate.sqlite3`（及命名场所 `simulate-venue-*.sqlite3`）、`paper-<摘要>.sqlite3` 和 `live-<摘要>.sqlite3`，调用 SDK 发送前先按稳定 `orderRef` 持久化 `pending` 预留记录，重启时先对账未决委托与持仓，结果不明时停机核查、绝不自动重发；可选只读账户对账保存在 `private-accounts/ledger.sqlite3`（[只读账户与成交对账](accounts.md)）。web 数据库与 Cloudflare Tunnel 绝不成为采集、决策或执行的前置依赖。连接恢复、补数、对账与熔断归属见 [connectivity.md](connectivity.md)。

不再规划 v1 的自研核心 crate。新增能力先查 [Nautilus 组件](nautilus.md)，替换自研必须符合 [ADR-0002](adr/ADR-0002-nautilus-dependency.md)。所有 API 数值保持精度，契约由代码导出，见 [api.md](api.md)。

finance-api 通过数据根目录中的 collector 心跳与水位提供市场状态。冷启动缺文件与过期状态的规则、回放及原子发布协议见 [行情目录](../catalog/README.md)。

公开历史行情和因子由离线 Python 适配器读取，按序列写入数据根 `catalog/historical` 下的 Nautilus Parquet 版本。研究读取 API 返回源价格、复权因子、公司行为与宏观数据。指数以参考序列保存。`SmaCrossover` 仍从独立的审核快照加载 NYSE 股票或 ETF，且继续执行原有准入、覆盖和价格口径检查。分区与行情语义见 [历史数据目录](../catalog/README.md#公开历史数据)。
