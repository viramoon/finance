# Finance 模块地图与故障入口

[合约证据与资金](market-contracts.md)由 core/contract_spec、data_layer/contract_catalog、runtime/reference_owner、domain/capital 及 runtime/contract_account 负责。先跑 test_market_first_order、test_market_references、test_contract_paths。

研究想法从[开发数据、指标库与预测](unified-research.md)开始。实现由 runtime/unified 负责，测试用 test_unified_data、test_unified_ideas、test_unified_forecasts、test_unified_workflow。

[本机下单前报价](adr/ADR-0300-private-pretrade-quotes.md)由 `runtime/pretrade_quotes.py`、`finance-api/src/radar/quote_stream.rs` 负责。核对本机双边报价运行 `test_pretrade_execution.py` 和 `cargo test --locked -p finance-api --lib quote_stream`。

当前行情分工见 [ADR-0298](adr/ADR-0298-three-source-l1.md)。Theta 独占期权，IB 仅参考，Databento 独占股票和 ETF。生产机沿用总仓安装脚本。

[四仓与部署](https://github.com/viramoon/fertile/blob/main/docs/agent-map.md) · [操作手册](../RUNBOOK.md) · [数学索引](math-index.md) · [研究样例和数据字典](study-evidence.md) · [许可](data-guard.md) · [架构](architecture.md)

`可用` 是已有代码与合成回归。`需配置` 要求设备、供应商许可、独立部署或本地授权。`实验` 只用于离线诊断。`计划` 没有生产入口。issue #1 的初始化限制只管初始交付。后续按 [AGENTS](../AGENTS.md) 和对应 issue 执行。开发分支只负责一个 issue。进程由总仓部署，Finance 的服务声明文件不能代替主机配置。

## 定位与最短验收

Python 模块名相对 [python/fertile_finance](../python/fertile_finance/)。根目录同名文件保留原导入与 CLI，实现在 `core`、`data_layer`、`domain` 和 `runtime`。沿 `runtime → domain → data_layer → core` 查依赖，跨层规则由 `scripts/check_python_layers.py` 校验。Rust 模块相对 `crates/<包>/src`。下表 Python 测试名在 `tests/test_<名称>.py`，Rust 集成测试在相应 crate 的 `tests/<名称>.rs`。无授权时只运行合成例，禁止用真实环境做探测。

```bash
export PYTHONPATH="$PWD/python"
python -B -S -m fertile_finance.runtime.research.distributed demo
python -B -m unittest discover -s tests -p 'test_distributed*.py'
python -B -m unittest discover -s tests -p 'test_factor*.py'
python -B scripts/check_python_layers.py
cargo test --locked -p finance-api --test research_plans --test factor_read
cargo test --locked -p finance-collector --test wal_license
```

例子用现有本机环境运行。需要源码环境和专用解释器的测试见 [构建说明](build.md)。核对 `research.v4` 的本地登记与投递证据见 [Agent SDK](research-agent-sdk.md#本地队列与执行凭证)。查找历史 `research.v3` 报告时按原请求摘要和修订[只读复核既有事件报告](study-evidence.md#复核既有事件报告)。生产交易日保护依赖锁定交易日历。轻节点缺日历时相关策略应拒绝工作，不能据此把保护开关关掉。

在 Finance 根目录运行 `PYTHONPATH=python python -B -S tests/benchmark_history_data.py`，可用[合成基准](../tests/benchmark_history_data.py)复测历史队列、快照和股票切片。脚本先核对结果，再报告每项 5 次耗时的中位数。SQLite 连接次数和快照操作的 Python 峰值分配单独测量，不计入耗时。比较两个版本时，在同一台机器上运行同一份脚本，将 `PYTHONPATH` 分别指向两个版本的 `python` 目录。

## 根目录、时钟和生产进程

`D` 表示 `FERTILE_DATA_ROOT`，默认 `/home/box/fertile/data`。`R` 表示 `FERTILE_RESEARCH_ROOT`，默认 `/home/box/fertile/data/research`。两者均为绝对路径。若分别覆盖，两端须显式匹配。`--root` 是每个身份自己的私有状态，`--registry` 是 R，`--source` 是只给相应角色的输入保险库。备份分别对账。SQLite 与锁只留本地，不同步目录。除特别标明的账户毫秒、服务控制秒和框架原生时间外，事件时钟按 UTC 纳秒。API 金融数值和纳秒均使用十进制文本。日线价格基准或交易日不能从文件名猜测。

|模块与入口|生产者、使用方及读写边界|合成例、故障与恢复|
|---|---|---|
|可用 · [行情协议](market-protocol.md) `finance-market-protocol`、`core/{market_protocol,epoch,historical_types}`|`instrument,event,scalar,diagnostics,schema_export` 与 Python 校验同一来源、产品、时间、精确值和能力。`protocol/v1,v2` 为导出和例子。采集写入，投影、API 与历史读取|`market_protocol`、`epoch`、`read_contract`。版本或能力不符先核对导出工具与锁定来源，不手改 schema|
|可用 · `finance-collector`、`finance-market-wal` 和 `data_layer/{collector_store,market_projector,projection_sqlite}`|`config/collector/replay.csv` 产生合成收盘柱。`source,market_ingress,store,market_wal,health` 写本机 catalog、WAL、封段清单与游标。Python projector 读取许可后输出 Parquet。API 的 `market_read,read_store` 与采集端 `projection_read` 读已确认水位|[目录](../catalog/README.md)、[封段](market-wal.md)。`collector_recovery`、`market_projector_cli`、`market_wal_projector`。确认源和许可后按已提交游标重放，未证明封段前不清 WAL|
|需配置 · `finance-binance,finance-hyperliquid`|`collector/{binance,hyperliquid}` 与 `data_layer/{binance_transport,hyperliquid_transport}` 处理公开市场及上下文，`api/{binance_read,market_context_metrics}` 对照 profile 和产品。Binance 默认关闭|[Binance](integrations/binance.md)、[Hyperliquid](integrations/hyperliquid.md)，`binance_cli`、`hyperliquid_protocol`。连接断开看时钟、水位、来源和回补，不混接实盘密钥|
|需配置 · [参考合约](integrations/market-radar.md) `finance-ib`、`radar/{ib,state,minute_sync}`|受管计划以真实回执交接 L1，历史独立有限窗口，旧版兼容 core/locked 和 full_market.references，minutes-v1.sqlite 兼容旧账本。股票、期权及深度真实入口冻结|[席位](integrations/ib-line-budget.md)、reference_cases、test_ingest_references。先查合约、权限、时段和水位|
|需配置 · [美股与 ETF](integrations/market-ingest.md) `equities.rs`、`data_layer/databento*`|serve-radar 托管独立写者。SUMMARY 仅存日线，MINI 存分钟，盘中 L1 在内存，秒级仅本地白名单|equity_writer、test_ingest_databento、test_ingest_databento_reconciliation、test_ingest_three_sources。检查私有授权、点时名录、报价、双副本和产品标识|
|需配置 · `finance-ingest,finance-options`、`collector/{option_flow,option_history,option_exposure}`|`runtime/{ingest,options}`、`data_layer/ingest_{auto,universe,minutes,snapshots,status,archive,index,continuity,legacy}` 按许可采集。[期权历史](option-history.md) 的 `option_history/{terminal,collect,rows,store,bars,project,analysis,exposure,acceptance,restore,runner}` 分开原始、重建及验证，API 做链、观察、敞口、逐笔核实与推送|[采集](integrations/market-ingest.md)、[期权流](option-flow.md)、[敞口](option-exposure.md)。`market_ingest`、`ingest_recovery`、`ingest_automatic`、`option_history`、`option_flow_stream_contract`。序列不全先按日核账和恢复，禁止把观察当逐笔成交|
|可用 · `finance-api` [本机 HTTP](api.md)|`main::serve,config,market,market_read,market_options,radar,bars,indicators,market_analytics,market_context_metrics,read_stream,option_flow_stream`。默认 127.0.0.1:8081，按 base、profile、环境变量覆盖，profile 默认 cloudbox。读取 D，Web 负责会话与对外权限。REST、WS、SSE 根据版本协商|`api`、`market_read`、`bars`、`read_stream`。`/healthz/ready` 只证明根可读。缺流按游标和 REST 重取，未接模块按 [API](api.md) 返回停用或服务不可用。指标见 [算法表](math-index.md)|

```mermaid
sequenceDiagram
    participant C as collector
    participant W as 本地 WAL
    participant P as projector
    participant A as Finance API
    participant G as Web
    C->>W: 来源、精确事件、许可
    P->>W: 从已确认游标续读
    P->>P: 发布投影和水位
    A->>P: 读取同产品快照
    G->>A: 校验管理员会话后查询
    A-->>G: 精确文本、缺口和能力状态
```

## 研究输入、分发与审核

新研究草稿可声明[逐标的行情需求](integrations/research-market-requirements.md)。在数据持有机核验覆盖和口径，齐备后按原有 v4 协议冻结引用。

|模块与入口|数据、权限和消费者|验证及恢复|
|---|---|---|
|需配置 · [历史拉取](historical-pull.md)、`data_layer/historical_{pull,catalog,crypto,equity,factors,records,research}`|按来源分代的历史 catalog，`convert_research_csv,session_calendar,replay_session` 负责中立转换、日历和冻结回放。FRED 版本和 French 日频按截止筛选。`research_catalog` 的 `dataset.json` 是经核准的日线数据集，`research_snapshot` 另编译研究快照|`historical_catalog`、`fred_vintages`、`replay_session`。同观测日仍多版时先按可见性解决，不覆盖旧代。时间、拆股与来源证据不全先隔离|
|需配置 · `scripts/finance-history`、`runtime/history`|`core/history_paths`、`data_layer/history_{ibkr,partitions,archive,storage}` 管理分钟、交易日、许可、Parquet、双副本与热缓存。`core/atomic_file` 为本机无覆盖提交，已授权的回放和研究按版本读取|[历史归档](history-archive.md)，`history_archive`、`history_native`、`history_recovery`。核对两份回执、前驱及本地检查点，缺盘不得落到根分区|
|需配置 · `scripts/finance-macro`、`runtime/macro`|`core/macro_event`、`data_layer/macro_{seed,partitions,archive}` 校验原始包、去重并保留隔离证据，`domain/macro_events` 做公告可见性与意外值。`runtime/research/macro_projection` 从两份已核实分区读取当时可见行|[归档、时点与恢复](macro-history.md)、`macro_archive`、`event_projection`。先核验传输再按批准来源发布，恢复以受信检查点为准。不能用候选缓存或最新值代替|
|需配置 · [Drive 任务](colab-research.md) 和 `runtime/research/drive_colab`|`task_package,task_ledger,task_storage,machine,hosted_task` 管理清单、单机认领、回执和回收。`data_layer/{task_demands,research_bars,research_pool}` 复用 IBKR 正股、指数与 ThetaData 期权历史。宏观单独维护|`test_ingest_drive_colab`、[ADR-0219](adr/ADR-0219-drive-colab-tasks.md)。先查负载信号、精确交易日缺口和云端读回，再核对专用会话及占用，不删账本|
|需配置 · [受管程序](managed-gpu-programs.md)、`core/managed_capabilities`、`runtime/research/{matrix_compute,matrix_worker}`|能力表统一 SDK、调度和执行器的准入原因。`approved-matrix.v1` 从审定计划导出挖掘、相关性和组合搜索的 int64 定点内核，控制器抽样精确重算，`gpu_only` 不回退|`test_matrix_managed`，另跑 `test_shard_computation`、`test_neural_shard`。真实 Colab GPU 与成本对比未验证|
|可用 · `finance-api research list`、`GET /api/v1/research/plans`|`finance-api/src/research_plans` 只读 Drive 受限摘要、原研究库、调度快照与获准结果。旧登记和控制夹具仅编入测试|`research_plans`、`distributed_roles`、`visual_projections`。核对原始清单、来源进度、租约、报告和独立采信|
|需配置 · [私有研究与账户读快照](research-views.md)|`runtime/research/{factor_views,plan_views,review_study}` 负责离线发布、课题关联和审批。`finance-api` 复核授权、时间、摘要、窗口和缺口|`read_contract`、`test_factor_views`、`test_research_dispatch_views`、`test_research_study_reviews`。按记录的根路径核对当前目录和可撤回授权|
|可用 · `runtime/research/distributed` 的 `example,demo,review-input,project,macro-input`|`publish,event_inputs,macro_projection` 编译，`data_layer/event_projection` 按用途分片。`package,isolated,isolated_events` 只加载本机批准工作包。`domain/{daily_ridge,decision_window,event_windows,event_trial,research_search}` 评分并冻结。`core/{research_decimal,research_errors}` 可由轻节点单独导入|[数据字典](study-evidence.md)，`distributed_evidence`、`event_projection`。越界、重复键、错模板拒绝，传输中断只复用核对过的内容。工作包改变要重审计划，不能从远端执行模块|
|需配置 · `distributed sync,worker,measure,inspect,weekly,qualify`|`exchange,storage,events,node,ledger,disclosure,reporting,brief,sensors,resources` 只用专属 root、research-in 和 research-out。依赖先传，清单后传。额度与尝试保存在 `charges.sqlite`，揭示历史按批准组和输入对账。`sync --stops-only` 先发纯暂停、取消与降额并回读。`--phase holdout` 和 `sync --verify --verify-existing` 为同一评价边界的两步|[传输与授权](distributed-research.md)、`distributed_recovery`、`distributed_roles`。失联检查控制与按 ID 回读，缓存清理不删计费或揭示史。周报仅汇总最近已记录信号，缺记录保持未知|
|可用 · `core/book_granularity`、`domain/{granularity_preflight,order_book_reconstruction,signal_consistency}`|因子 DAG 汇总盘口粒度需求，按用途和角色分别核对来源能力、许可与覆盖；同场所 MBO 重建为 MBP-5 并计算五档失衡；共同决策时点只取当时可见版本做双源对照。仅离线、合成输入|[粒度预检与双源对照](book-granularity-alignment.md)、`test_book_granularity_alignment`。缺口保留原分母，不拼接、不自动切源|
|可用 · `distributed factors`、`/api/v1/factors`|`domain/{research_factors,factor_evaluation,factor_approvals,factor_read}` 与 `runtime/research/factor_store` 维护独立审核链，`api/factor_read` 只读 `D/finance-state/factor-research/read-v1.json`。仅批准的完整版本可发布。相关性、无风险利率、窗口和统计见 `research_stats,research_metrics,research_windows,factor_analysis`|[F8 与审批](factor-research.md)、`factor_store`、`factor_read`、`factor_research_catalog`。核对外存最新审核摘要，再从完整授权和原证据重建。事件报告无 `IC`，不能据此晋级|
|可用 · `runtime/research/{coverage,coverage_exchange}`|`domain/{research_coverage,research_inventory}` 检查成分、分钟与期权覆盖、席位和证据，`summary` 输出用于周报。须显式选中已核实数据|[覆盖](research-coverage.md)、`research_coverage`、`research_coverage_exchange`。缺连续记录或权利时先回补或隔离，不能扩大席位|
|实验或需配置 · `research_runner`、`runtime/research/{machine,notebook,journal,worker,benchmark}`|[旧控制端](colab-research.md) 仍按日线研究与临时设备授权。`domain/{research_search_audit,research_search_statistics}` 用合成开发样本做多重比较。异构设备需要单独认证，默认不创建云会话|`research_colab`、`research_search_audit`、`research_runner`。确认设备和本地日志一致后续接，不从 v3 计划自动启动云端|

## 策略、账户及回放

|模块、状态与消费者|边界、存储和最小对照|故障处理|
|---|---|---|
|默认关闭 · [Web3 跨账号策略](web3-arbitrage-mm.md)|`domain/{cross_account_group,arbitrage_state}`、`runtime/{web3_execution_gate,web3_venues,web3_backtest,web3_coordinators}`。本地 SQLite WAL，测试 `test_web3_*`|断流撤空报价，先查围栏、未决预留、净敞口和单边保证金，对账后再授权|
|可用 · `finance-strategy`、`finance-api/{strategy_bundle,bundle_jobs,jobs,backtest_review}`|`strategies/schema` 约束 [组合规则](strategy-bundle.md)，`domain/{strategy_plan,strategy_indicators,strategy_signals,strategy_replay,strategy_evaluation,strategy_allocation,strategy_fee_search}` 共享闭合柱和规则。`strategy_bundle`、`config_strategy_worker`、`strategy_fee_regressions`|按规范 SHA 和编译版本重建。缺预热、成员或输入时停止，不读取未完成柱|
|需配置 · `scripts/finance-backtest-worker`|`D/finance-state/backtests/jobs.sqlite3` 与 `sql/backtest-queue*.sql`，`runtime/{worker,backtest_queue,backtest_job,backtest_sample,backtest_research,backtest_review,isolated_historical_job,portfolio_backtest,research_backtest,strategy_backtest,strategy_backtest_job}`。`core/portfolio_contracts`、`data_layer/portfolio_inputs`、`domain/{backtest_account,backtest_liquidity}` 核对精度、保证金与流动性|[队列与恢复](backtest-jobs.md)、[历史](historical-backtest.md)、[组合](portfolio-backtest.md)。`jobs`、`worker_leases`、`portfolio_margin`。先查租约和已提交摘要，再按原数据重放，不直接改已完成作业|
|需配置 · `finance-strategies,finance-decision`|`runtime/{decision,decision_history,decision_bundle,strategy_library,minute_inputs,minute_session,minute_report,trial}` 读取已核版本与绑定，`domain/minute_strategy` 做分时投票，`D/finance-state/decisions/decisions.sqlite3` 写目标，`api/{paper_strategies,decision_read}` 提供范围受限的读模型|[分钟策略](paper-strategies.md)、[决策](decision-process.md)、`minute_roles`、`decision_commit`。缺版本、缺柱、未知运行角色先停并查本机输入。目标不会自动授权委托|
|旧 `finance-paper-feed` 实时上游已停用 · `runtime/research/{paper_drill,paper_orders,paper_replay}` 按原许可核验|`runtime/{paper_feed,paper_gateway,targets,execution,execution_layer,execution_checks,fill_audit}` 按独立模式检查。回放使用获准的订单、目标、成交与校验口径，供本地核对与周报。`paper_replay`、`paper_feed`、`target_execution`|[Paper 复盘](paper-replay.md)。断档检查水位、追踪号和对账窗口。模拟回放不向 Gateway 发送订单|
|需配置 · `scripts/finance-accounts`，默认关|`runtime/accounts/{inputs,store,ibkr,binance,hyperliquid,transport,paper,report}`、`domain/accounting`，`FERTILE_ENABLE_ACCOUNTS=1` 时核对私有凭据。`D/private-accounts/ledger.sqlite3` 与 `runtime/diagnostics` 的 `private-diagnostics` 分开。账户记录采用接口指定的 UTC 毫秒。`accounts_ledger`、`accounts_diagnostics`|[账户手册](accounts.md)。核对账号绑定和水位，撤权后不得用历史账本绕过。日志独立保留，不能用来重建持仓|
|账户绑定 · 两条执行命令的 `--subaccounts` 模式|[子账户协调与换绑](subaccount-execution.md)，`runtime/account_{execution,authority,strategies,signals,gateway}` 复用活跃绑定、已核验输入、`subaccount_coordinator` 和专用委托网关|核对 `test_accounts_execution`、[ADR-0386](adr/ADR-0386-account-strategy-execution.md)。未授权只观察，先核对回执时间、修订号、持仓与未决再处理|
|需另行授权 · `finance-execute`、`finance-execute-live`|[执行分离](target-execution.md)，`runtime/live_execution` 必须专有通道和独立临时批准。`IB_ACCOUNT_MODE` 默认 paper，受管 live Gateway 只读。`live_execution` 仅用离线替身|未经批准始终停用。身份、风险、租约或状态不明先停止核对，禁止重发。研究、回测、阅读和 Paper 无权授予 Live|

```mermaid
sequenceDiagram
    participant F as F8 审核人
    participant B as 离线回测
    participant P as 已获独立批准的 Paper
    participant A as 回放及对账
    F->>F: 定义、协议、样本外 IC、观察、审批
    F->>B: 仅传已准入因子定义
    B-->>F: 独立回测报告
    P->>A: 同一追踪号的目标、订单、成交
    A->>A: 固定数据版本核对摩擦与缺口
    A-->>F: 受保护核对摘要
```

## 构建与维护

- `Cargo.lock`、`uv.lock`、`toolchain.env` 和 `rust-toolchain.toml` 固定依赖。`scripts/{build,native-build,smoke,setup-llvm,nautilus-audit,nautilus-wheel-ci}.sh`、`nautilus_*.py`、`sync-toolchain`、`verify-source` 负责构建身份和验收。[Nautilus](nautilus.md) 仅按已合入的公开嵌套指针构建，补丁登记见 `patches/nautilus.json`。[Rust ibapi 补丁](adr/ADR-0038-ibapi-market-data.md) 在公开仓库 viramoon/rust-ibapi 维护，workspace 以完整 Git 提交锁定。上游变更独立评审。禁止在研究 PR 修改 vendor、认证或手工改生成文件。
- [配置](../config/README.md)、[策略](../strategies/README.md) 及 [研究数据](../catalog/README.md) 分开。历史月频动量的 `inputs,signals,ledger,metrics,run` 只维护原研究和注册，不作为运行策略。`adapters/mm_api`、`nodes` 中只含说明的条目仍为计划。`scripts/finance-*` 提供实有 CLI，私有探针和故障演练仅在独立获准环境执行。
- [Finance CI](ci.md) 在 `.github/workflows/ci.yml` 的同一作业检查文档、数据防护、静态、单测及相关契约。准备 bumpversion 时手动运行 full.yml 汇总 API、源码与上游审计，独立运行 nautilus-wheel.yml。`scripts/data_guard.py`、`export-*-review-*.sh`、`generate_synthetic_fixtures.py` 及 `.data-guard` 只核准来源可复现的合成文件。另跑 `scripts/check_python_static.py format` 和 `types`。API 契约由 `finance-api export-openapi` 与 `export-read-stream` 导出。上游合入后生成 Web 客户端，再更新 Frontend 与总仓指针。检查需用真实匹配版本，不能从未合入分支生成正式下游快照。
