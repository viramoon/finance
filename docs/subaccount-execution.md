# 多虚拟子账户委托协调、安全换绑与联合对账

[首单与聚合保护](market-contracts.md)在预留和发送前核对资产。非股票成交不可按股票全款入账。可选持仓字段区分原生数量、乘数和报价金额。

[账户与内部账本](accounts.md) · [目标仓位执行](target-execution.md) · [分钟 Paper 策略库](paper-strategies.md) · [HTTP API](api.md)

本手册说明单实体账户内多策略虚拟子账户委托协调器（[subaccount_coordinator.py](../python/fertile_finance/runtime/subaccount_coordinator.py)）、Paper 与 Live 联合对账模块（[subaccount_reconcile.py](../python/fertile_finance/runtime/accounts/subaccount_reconcile.py)）以及供已认证本机 Web 网关调用的回环查询与控制接口（[subaccounts.rs](../crates/finance-api/src/accounts/subaccounts.rs)）。全链路金额、股数、分配比例、手续费、滑点、损益与风控边界均采用精确 `Decimal`、`int` 或 `MoneyText` 十进制文本，严禁 `float`、`f32` 或 `f64`。

主机通过[受管双通道](accounts.md#生产机双通道)核对 IBKR 身份并登记实体。首次建账不授予任何执行许可。已核验的原始身份（如 `DU***`、`U***`）映射到稳定的匿名别名。不满足美元现金建账条件（如 Margin 保证金账户）或快照证据不足时，实体以 `verified_capital = "0"` 占位建账，同时在 `entity_broker_snapshots` 独立持久化券商只读估值快照与未核验原因，绝不把 Margin `NetLiquidation`、`AvailableFunds` 或 `ExcessLiquidity` 计入策略可分配本金。再次登录或只读刷新不覆盖既有分配、风控或持仓，也不开启交易。Live 首次执行预检需要持有者另外核对实体、策略、资金、合约和报价授权。

- **独立券商只读估值（`EntityBrokerValuationView`）**：按实体与 `paper | live` 通道严格隔离输出 `freshness`（`fresh | stale | missing`，显式区分快照缺失、快照过期与真实零值 `"0"`）、`complete` 与 `missing_fields`、账户类型 `account_type`、基币 `base_currency`、`net_liquidation`（支持正值、`"0"` 与负净值）、`cash_balance`（`TotalCashValue`，支持 Margin 负现金）、`settled_cash`、`available_funds`、`excess_liquidity`、`unrealized_pnl`、持仓数、挂单数及 UTC `as_of_ms` / `max_age_ms`。`finance-api` 读取实体时会将 `subaccounts.sqlite3` 与 `private-accounts/ledger.sqlite3` 中同别名且 `mode == environment` 的更新活动 IBKR 快照只读合并，跨通道快照绝不串用。
- **初始资金核验与双状态分离（`EntityFundingVerificationView` / `EntityReconciliationView`）**：`initial_funding` 明确给出 `status`（`verified | unverified`）、`verified`、原因码 `reason`（如 `account_type_not_cash`、`snapshot_missing`、`snapshot_incomplete`、`snapshot_stale`、`non_usd_base_currency`、`zero_cash_balance` 等）及说明 `message`。`reconciliation` 将内部资金树守恒（`invariant_holds` 与 `internal_tree_status`：`balanced | zero_capital_placeholder | imbalanced`）同券商对账状态（`broker_reconciled` 与 `broker_status`：`reconciled | unverified_funding | pending_broker_snapshot | stale_broker_snapshot | discrepancy | quarantined`）显式分离；零本金未核验实体在 `EntityAccountView.block_reasons` 与 `SubAccountRiskEngine.evaluate_and_reserve` 中以 `initial_funding_unverified` 阻断发单，不会被 `0 == 0` 误判为已与券商对齐，也不会混报为无原因的 `entity_reconciliation_conflict`。

## 从账户绑定运行

[原执行命令的账户模式](../python/fertile_finance/runtime/account_execution.py)由主机监督。主机和 Web 共用 `$FERTILE_DATA_ROOT/private-subaccounts/subaccounts.sqlite3`。每次按通道筛选实体，从其各子账户读取 `strategy_id`、`strategy_version`、`strategy_digest` 和 `binding_revision`。同一通道内相同本地报价只读一次，提交前独立复核。无需在 Paper 配置中为每个标的另建策略。

| 来源 | 可绑定摘要 | 复算和新增数据 |
| --- | --- | --- |
| [实验室](strategy-lab.md) | 持有者选定的回测 `run_id` | 按确切登记范围、因子顺序、参数、校准期和获准模型重算。受控数据域沿用已审批的 `stage_extension` 与 `apply_binding`。旧私有面板须由操作人核准标的、数据使用和本地信号，只能消费已经复算的面板，独立 `next.json` 不能更新账户输入 |
| [跨源声明](unified-research.md) | 本机复现完整路径并独立批准的 `research-replay.v1` 规范字节摘要 | 复核声明、验证成交、收益路径证明、来源和实际可见时钟。按原目标和所有依赖重算声明图。保留每个输入的许可、投影、最大年龄、时间粒度和起点。只接受经审批的完整追加向量，拒绝换源、历史修订、回退和缺失必要依赖 |
| [分钟角色计划](paper-strategies.md) | 已固定且历史证据匹配的 v2 运行绑定 SHA-256 | 通过原编译器复验。目标和每个参考角色均须为美股或 ETF，含指数的绑定在账户审批前以 `unsupported_execution_asset` 阻断。按角色从同一获准的本机 EQUS.MINI 分钟账本读取当日连续已收盘前缀。核对身份、场所、资产类别和可见时钟，按原分钟评估器预热，执行计划的持有、退出、冷却、限额和尾盘规则 |

实验室只切换当前预览时，其他标的已选回测仍按原登记复核。新增数据的审核请求按确切输入标的选择已核准的来源，只能追加该来源的连续前缀。重新登记同一交易标的（含 NYSE 与 XNYS、NASDAQ 与 XNAS、ARCA 与 ARCX 等场所别名）会使该标的的旧登记失效。别名只用于识别需要撤销的旧登记，不能替换输入、路由和合约键。登记另一标的不能恢复此前未选定或已撤销的版本。

跨源声明先在目标机独立复算。操作人核对冻结声明原始字节的 SHA-256，把文件放到私有工作区的 `compiled/<sha256>.json`，按原版本镜像所有获准输入，执行下列命令。

```sh
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.unified --root "$FERTILE_LAB_ROOT" replay-candidate --approved-sha256 "$CANDIDATE_SHA"
```

成功时仅留下 SDK 的 `replayed/<sha256>.json` 复算回执。输出 `status=verified`、声明与回执摘要、`eligible_for_approval` 和 `reason`。复现成功仍可能没有审批资格。该命令不会审批、选择、绑定或开启账户。复算失败、审批受阻时，命令以 2 退出，在标准错误写入仅有 `action`、`status=blocked`、`reason` 的 JSON。请按原因处理后重新核验。

| 原因 | 操作 |
| --- | --- |
| `invalid_candidate_digest`、`candidate_missing`、`candidate_mismatch` | 核实已审核的完整小写摘要和本机声明原始字节。不可改写冻结文件 |
| `source_unavailable`、`source_license_required`、`source_not_eligible` | 核对固定输入的版本、许可、清洗证据和执行用途，不切换数据源 |
| `replay_required` | 审批前在目标机运行上述独立复算 |
| `recorded_clock_required`、`future_input` | 核实每个输入的实际可见时钟。`public` 允许回放，不能审批。未来数据不能执行 |
| `no_validation_trades`、`undefined_validation_sharpe` | 检查验证段成交与指标。缺失的证据不能用零代替 |
| `binding_changed`、`verification_failed` | 重新核对冻结声明、完整收益路径与证明，保持停用 |

在私有运行环境中另行确认审批。下列前两行按来源择一。审批不启动账户。第三行的 `PRIVATE_INPUTS` 是本用户 0600 的 JSON，只含 `strategy_digest` 与 `inputs`。前者为原声明摘要，后者按原输入别名映射到每个已获批本机查询的完整 `Query.pin()`。独立核对 UTF-8、按键排序、紧凑编码、尾随一个换行的规范 JSON 的 SHA-256 后传给 `UPDATE_SHA`。第四行撤销指定摘要，保留已发生的成交和持仓。

```sh
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution approve --kind declaration --approved-sha256 "$CANDIDATE_SHA"
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution approve --kind minute --approved-sha256 "$PLAN_SHA"
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution extend --input "$PRIVATE_INPUTS" --approved-sha256 "$UPDATE_SHA"
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution revoke --approved-sha256 "$STRATEGY_DIGEST"
```

1. 仅持有者可查询 `strategy_lab account-strategies`。请求为空对象，返回可绑定选项及按通道投影的最近回执。策略模板、目录登记、裸研究输出、任意 Python、后验观测、未选中的回测和原始模型没有发单权。选定后在实体下绑定或安全换绑。任何自动监听都不会扩大行情产品和订阅范围。
2. 主机设置 `FERTILE_ENABLE_ACCOUNTS=1`、绝对路径 `FERTILE_DATA_ROOT` 和 `FERTILE_LAB_ROOT`，分别运行 `scripts/finance-execute --subaccounts` 和 `scripts/finance-execute-live --subaccounts`。必须追加 `--watch` 或 `--execute`，主机全程保留匿名 stdin 管道。`--watch` 只读本机获准行情并登记假设目标，不接收凭据、不加载委托 SDK、不连接券商。关闭子账户后不再计算该策略目标。实体存在其他委托时，风控仍可读取已许可且具备合约路由的剩余持仓估值。此时不运行停用策略、不读取其额外依赖，也不扩大订阅。缺少必要估值仍阻断委托。
3. 账户模式的可写适配器支持 IBKR SMART 的美元美股和 ETF 整股多头，按受审合约逐项核对，不限制股票名称。确认非展示执行用途后，使用已有 `$FERTILE_LAB_ROOT/execution-grant.json` 的 [EQUS.MINI mbp-1 许可](target-execution.md)。主机在 `private-subaccounts` 写入 0600 的 `routes-paper.json` 或 `routes-live.json`，字段为 `schema=account-routes.v1`、`channel`、`account_id`、`contracts` 及许可原始字节摘要 `quote_sha256`。合约按完整交易标的映射到唯一正整数 `conId`。缺少适配、参考、合法行情或路由时阻断，没有其他来源兜底。报价和历史收盘的授权不能相互代替。独立的 [Web3 适配器](../python/fertile_finance/runtime/web3_venues.py)沿用策略组、账户槽位和自己的风控与场所权限，不使用上述 IBKR 路由和许可。
4. `--execute` 由主机在独立预检和授权后传入单次 `account-worker.v1`，范围限本通道和该实体。Live 通道的 `live_grant` 同时支持持久授权（`persistent: true`，无固定到期上限，重启重连后仍可沿用）与向后兼容的旧短期许可（最长 8 小时）。进程重新核对目标、账户绑定（`ibkr_entity_bindings.subject`）、风险、路由和许可，并独占原账户委托账本（存在 `pending` 委托时以 `reconcile_required` 阻断），成功后才返回 `ready`。断管、额外输入、目标、账户绑定或授权变化时立即停发。重启先恢复观察，恢复执行前必须重新核验身份、持仓、未决订单、资金、策略绑定与风控。Paper 仅用本机 4003，Live 仅用 4004。4001 和 4002 始终只读。同通道只要已在双通道核验建账或已有子账户策略绑定，旧目标跟随和单次窗口即停止新单，停用或仅观察期间仍然有效。原独立委托可以继续只读检查和核对。
5. 日线只在最后一个完整会话后下一正式交易日的首分钟入场。声明分钟信号按已知收盘边界进入下一分钟，跨休市等待下一会话。策略决定是否入场、预算、止损和持有期。凯利只观察训练段内完整结束的模拟交易。预算基于子账户可用资金，计入约定费用后按实际卖一价向下取整。止损按实际成交均价核定，触发时按当时买一价尝试退出。日线持有期含成交当日，最后一个交易日尾盘一分钟发出退出目标。分钟声明按正常时段累计已持分钟，跨休市不累计，遇最后一根收盘柱在收市前五秒尝试退出。流动性、停牌、信号和限额可能影响成交，退出目标不保证成交。
6. 持有者回执在 `account-receipts/{paper,live}.json` 按通道原子更新。只按相符的通道、两级别名、三元组和修订号查看。`at_ns` 和 `signal_ns` 为十进制 UTC 纳秒文本，过期快照不证明进程在线。`target` 是目标，`held` 为内部实际持仓，无法确定单一止损时 `stop_price` 为空。停用和撤销不会额外发平仓单。提交后缺回报或断线时执行进程退出，观察只展示待对账。经重新授权后先按父单引用、终态、成交和费用核对，未确定时保留预留，不盲目重发。当前余额、持仓和已确认逐笔以原账本为准。

### IBKR 成交确认与最近委托

Paper 与 Live 在各自的独立会话中使用同一套限价 IOC 提交、成交校验、费用匹配和恢复逻辑。Live 须持有显式的持久交易授权（或向后兼容的短期许可）。模拟撮合的价格、流动性和回报顺序不能预测实盘。

- `execDetails` 的标准四段成交编号以最后一段数字区分更正版本。仅采用同笔成交的最高版本，按完整编号匹配 `commissionAndFeesReport`。旧版本的股数和费用均不累加。已入账记录与恢复结果冲突时暂停核对，不能叠加更正额。成交时间接受 `YYYYMMDD-HH:MM:SS`（UTC）和带明确 IANA 时区的日期时间。独立委托会话由持有者准备，请配置 UTC 格式或显式时区。两段式无时区本地时间、未知时区和夏令时歧义一律暂停核对，不能套用只读网关的时区。
- `orderStatus` 可能缺失。按账户、客户端、订单引用、合约、方向及委托身份核验成交，核对累计量、限价和实际费用。全部股数已获证实即可确认全成。部分成交或零成交仍须终态证据。恢复时先查在途委托，再按会话查询成交和已完成委托。查询窗口外、证据缺失或冲突时保留预留并暂停新增委托，持有者须核对券商流水。空历史和仓位相符都不能证明已撤单。
- 回执 `status` 表示本轮状态，`last_order` 记录该绑定最近一次已结算的子单，包括方向 `side`、申请股数 `requested`、实成股数 `filled` 和账本更新时间 `at_ns`。每条子单独立区分 `filled`、`partially_filled_cancelled` 和 `cancelled`。后续观察轮和重启仍可查看，同一父单下的子账户可能有不同结果。旧版回执可缺少该字段。

### 重新启用、佣金与对账

- 实体重新启用时推进其所有子账户的信号截止时刻。单独启用子账户只推进该子账户。重新选定策略摘要或重新核准声明时，从新生效时刻开始，重复确认相同有效选择不会改变时刻。即使撤销和恢复发生在合约预检期间，也不会补发旧目标。持仓仍可按重新生效后的新鲜报价触发止损。
- 原委托入口在提交前再次核对全账户实际持仓及盘口。分钟计划比对目标当日 EQUS.MINI 分钟记录与盘口的供应商标识，IBKR 合约号只用于券商路由。报价价格未变但时刻、序列、代次或标识变化，已消费的信号均不会重发。
- 股票和 ETF 共用券商路由。策略选定的资产类别随风险预留持久化，成交和重启后补记均按该类别入账。同一标的的持仓或在途预留若与新指令的类别不同，会在送单前以 `instrument_asset_mismatch` 阻断。风险引擎首次打开旧账本时为旧预留保留原来的 `stock` 结算规则。历史持仓不自动改写，若有分类差异应先核对。
- 每笔子账户买入预留策略费用估计、1 美元和每股 0.01 美元三者中的较高值。后两项是可调整的本机预算假设，不能作为券商费用上限。持有者可在私有目录 `$FERTILE_LAB_ROOT` 用权限 0600 的 `account-fee-reserve.json` 指定两个正十进制字符串，例如 `{"minimum_usd":"1.00","per_share_usd":"0.01"}`。无效设置暂停新增买入，卖出仍按原风控检查。可用资金不足时向下调整整股数量或拒绝委托。
- 成交以券商实际股数和费用为准。没有佣金字段时保留待核对，只有明确回报零费用才能记为零。实际买入佣金超过预留但现金足够时，记入成交、费用和持仓，并以 `commission_over_reserve` 暂停该实体新增风险。实际费用超过全部可用现金时，账本禁止透支，保留在途与 `coordinator_conflicts` 中的实际成交证据。操作人须核实券商原始回报、费用和资金分配，再通过原协调器按同一成交身份补记并显式对账。不能将此类成交当作未送达，也不能重发订单。

| 常见原因 | 处置 |
| --- | --- |
| `unknown_strategy`、`approval_required`、`binding_changed` | 检查已选定摘要、审批、登记范围、修订和来源，不自动改用其他版本 |
| `source_unavailable`、`waiting_for_bar`、`stale_input` | 核对目标和全部参考输入的采集范围、时点、历史连续性及新数据审批 |
| `quote_not_authorized`、`local_quote_unavailable`、`stale_quote` | 核对非展示用途、本机许可和新鲜的双边价量，禁止补订或换源 |
| `unsupported_execution_asset`、`contract_not_approved`、`contract_mismatch` | 核对实际交易品种、场所、币种及该实体批准的合约编号 |
| `authorization_required`、`expired` | 核对账户许可、授权时限和开关，不能补发授权前的入场信号 |
| `wrong_quote_source`、`quote_changed`、`quote_changed_before_send` | 核实供应商标识与最新盘口。只等待新的合法信号 |
| `invalid_fee_reserve`、`insufficient_cash` | 检查私有预留参数、策略成本与子账户可用资金 |
| `commission_over_reserve` | 实际佣金超过预留。重启观察后仍须先核对成交、费用和资金，再重新授权 |
| `position_changed`、`position_mismatch`、`reconcile_required` | 暂停新单，先核对全部真实持仓、未知委托、成交、费用和内部归属 |

在有[锁定 SDK](../scripts/requirements-paper.txt)的测试环境运行 `PYTHONPATH=python:tests python -B -m unittest test_accounts_execution`。使用合成数据、本地行情套接字和内存券商替身，包含两个原启动命令的独立进程验收。提供相同提交编译出的 `FINANCE_STRATEGY_BIN` 绝对路径时，还会通过 Rust 编译器注册、同步、绑定并复核分钟模板。仅有 SDK 的环境使用相同规范输入及编译结果替身。设计取舍见 [ADR-0386](adr/ADR-0386-account-strategy-execution.md)。

## 配置、信号与发单三层分离及 Paper / Live 物理隔离

1. **默认关闭、持久交易授权与重启恢复门禁**：所有新建实体账户、虚拟子账户与策略绑定默认处于关闭状态（`disabled` 或 `signal_only`，`execution_enabled = False`，`live_authorized = False`）。处于 `signal_only` 时，协调器仅记录目标信号与 `signal_hypothetical` 观察快照，向场所适配器发出的委托数恒为 `0`。进程重启、崩溃恢复、策略目录同步（`sync_strategy_catalog`）或券商网关重连（`handle_broker_reconnect`）绝不自动跳过核验直接发单；持久 Live 授权（`entity_live_grants.persistent = 1` 且 `revoked = 0`）在重启与重连后保留操作人的持久开关选择，但恢复执行前仍须重新核验账户绑定、持仓、未决订单、资金对账、策略绑定、父子风控与停单围栏。历史数据库中的旧短期许可（`persistent = 0`）绝不静默升级为持久授权，重启或到期后照旧失效。
2. **Paper 与 Live 完全隔离并行**：Paper 与 Live 分别持有独立的实体账户别名、隔离的场所适配器、按实体分区的账本记录与授权状态，严禁共享适配器或跨环境复用会话。
   - 受管行情网关始终保持只读（`ReadOnlyApi=yes`）。
   - Live 通道除绑定父子双层 `RiskProfile` 并通过离线/只读预检（`preflight_passed = True`）外，支持两种互斥且严格区分的授权形态并落盘 `entity_live_grant_history` 审计：
     - **持久交易授权（`persistent = true`）**：绑定具体 `account_id`、`ibkr_entity_bindings.subject` 与父级 `parent_profile_digest`，取消 8 小时固定到期与续期要求（`live_grant_persistent = true`、`live_grant_mode = "persistent"`、`live_grant_expires_ns = null`），登录会话过期不改变授权状态；重复开启与重复关闭均保持幂等；关闭后立即置 `revoked = 1` 阻止新增委托并在重启/重连后保持关闭；换绑账号或变更父级风控摘要时自动阻断/撤销（`live_authorization_account_changed` / `live_authorization_profile_changed`），严禁将许可转移至其他账户。
     - **向后兼容的短期许可（`persistent = false`）**：沿用最长 8 小时（`MAX_LIVE_AUTH_TTL_NS` / `MAX_LIVE_TTL_NS`）墙钟与单调时钟双校验，到期或重启/重连自动失效，绝不静默升级。
   - 仅开启 Paper 执行而关闭 Live 时，Live 通道发单数严格为 `0`；两套通道并行运行时信号、追踪号、预留与成交互不串扰。

```mermaid
flowchart TD
    S["子账户策略信号意图"] --> M{"执行模式与换绑状态"}
    M -->|"disabled"| D0["停止该绑定监听"]
    M -->|"signal_only"| H["记录 signal_hypothetical（0 委托）"]
    M -->|"execution_enabled 且 steady"| C{"同周期同标的冲突检查"}
    C -->|"存在反向买卖冲突"| D["暂缓并记 opposite_direction_conflict_deferred"]
    C -->|"全部同向"| R["子层 + 父层双层风控原子预检与预留"]
    R --> P["聚合父单并落盘 parent_tracking_id"]
    P --> V["发送前复核报价、围栏、授权与绑定修订"]
    V -->|"复核通过"| B["提交至隔离场所适配器"]
    V -->|"复核失败"| N["释放预留为 not_sent（0 委托）"]
```

## 同标的净额、反向冲突暂缓与成交佣金精确分摊

- **独立内部持仓差额**：每个虚拟子账户仅按自身内部有效持仓计算整股目标差额（`delta_shares = target_shares - active_held_shares`），绝不借用或挪用同实体其他子账户的持仓。
- **反向买卖冲突暂缓**：同一协调周期内，若同一标的同时出现买入子账户（`delta_shares > 0`）与卖出子账户（`delta_shares < 0`），协调器严禁在内部伪造对敲成交，也严禁让一个策略卖出另一策略的持仓；该标的全部冲突意图统一以 `"opposite_direction_conflict_deferred"` 暂缓并落盘审计，本周期对该标的发出 `0` 笔券商委托。同周期其他无冲突标的正常推进。
- **同向聚合与发送前持久化 `tracking_id`**：同周期同标的的同向合规子单按 `(-priority, sub_account_id)` 确定性排序，逐笔通过 [subaccount_risk.py](../python/fertile_finance/runtime/subaccount_risk.py) 的子层与父层原子预检并锁定预留后，聚合为单笔实体父委托 `CoordinatedParentOrder`。调用适配器发送前先将 `parent_tracking_id` 持久化至本地 SQLite（`WAL` + `synchronous=FULL`），并在发送前最后一刻复核盘口报价未变、风控摘要一致、围栏未触发、绑定修订号未变及 Live 临时授权未过期。
- **整股部分成交分摊与分币/亚分佣金守恒**：
  - 部分成交按各子腿剩余未成交股数做精确整股比例向下取整（`floor(fill_qty * rem_i / total_rem)`），余股按最大余数及 `(-priority, sub_account_id)` 确定性分配，确保 `0 <= alloc_i <= rem_i` 且 `sum(alloc_i) == fill_qty`。
  - 券商佣金与规费以分币 `0.01`（或当券商规费含亚分小数位时取其精确最小单位 `10^exponent`）为最小量子做整数单位分摊，余数单位按相同确定性优先级分配并写入 `fee_remainder_log_json`，严格保证 `sum(child_fees) == broker_fee`，账本逐分无漂移。

信号按实体、子账户和标的分别维护已消费时刻，换绑时刻对所有标的生效。升级保留原来的公共截止时刻。预留与父单一起提交，预留时复查持仓、在途、乘数及绑定版本；聚合后的实体单笔金额超过上限时不发送并释放预留。仅限减仓的围栏要求现有持仓可覆盖全部在途卖单，任一禁止减仓的围栏仍阻断发送。

## 外部手工单隔离、幂等去重与断线恢复

- **外部手工成交与未知挂单隔离**：缺少已知协调器 `parent_tracking_id` 的券商成交或未结挂单自动路由至实体账本的 `external_unassigned` 隔离桶，绝不污染任何策略虚拟子账户的持仓批次或损益；同时激活受影响标的（`symbol_quarantine_fences`）或账户级隔离标记，仅阻断受影响作用域的新委托，其他未受影响的标的和独立实体账户继续正常运转。
- **重复回调幂等与撤单竞态防护**：成交回执按 `(account_id, broker_fill_id)` 幂等去重；相同内容重复回调直接忽略，要素矛盾的重复回调立即标记对账冲突并停发新单。处理撤单确认（`handle_order_cancelled`）时核对券商累计成交股数与本地已入账股数，若存在未入账在途成交则以 `cancel_race_unsettled_fills` 阻断释放，防止漏记迟到成交。
- **断线先查后试（Read-Before-Retry）**：发送期间若遇传输中断且券商受理状态未知，父单标记为 `uncertain_disconnected` 并保持子账户资金/仓位预留锁定，禁止盲目重发。恢复连接后必须先执行 `reconcile_open_orders` 查询券商未结挂单与近期成交：已受理挂单转入 `submitted_open`，仅在适配器明确确认未送达后释放为 `not_sent`。只查不到挂单或成交时保留预留。恢复也检查尚未收到发送确认的 `reserved` 订单。迟到的确认不得回退已成交状态。若确认号与先到的成交冲突，周期标记为待核对，已成交身份保持不变。全成后即使无未结单可查，也会解除该笔断线提示。撤单回执须提供累计成交量，缺失时保持预留并阻断新单；部分成交后的余单拒绝按撤余量处理，保留已成交金额和订单次数。

成交、子账、父单、费用、归因和去重回执在同一 SQLite 写事务中提交。中断后可重放原回执。重读时核对追踪号、券商订单号、时间、价格、数量和费用。迟到的佣金补充、同号不同内容、超量、超限价成交或不一致的未结单均在 `coordinator_conflicts` 留证，暂停该实体新单。核实原始券商记录、修正并复核账本后再显式确认对账。现金一致不能自动解除冲突。

## 安全策略换绑状态机（Safe Strategy Switch FSM）

对已有策略绑定的虚拟子账户切换策略版本时，禁止直接覆盖绑定，必须经过显式三阶段状态机：

1. **暂停旧绑定新单（`begin_strategy_switch`）**：立即将该虚拟子账户置为 `execution_enabled = False`、`execution_mode = "pausing_old_binding"`，阻断旧绑定的后续新单；不静默撤单、不强平既有仓位、不干扰兄弟子账户，并完整返回当前在途未结委托（`in_flight_orders`）、剩余持仓（`residual_positions`）以及当日已消耗订单数与买入名义额。
2. **在途结清守卫**：只要该子账户仍有未结在途委托，`complete_strategy_switch` 一律以 `in_flight_orders_pending` 拒绝交接。
3. **显式余仓交接（`complete_strategy_switch`）**：在途委托全部到达终态后，操作人必须显式选择余仓处理模式：
   - `retain_legacy`：余仓继续保留在原策略归因快照（`legacy_positions`）下，新策略从 `0` 主动持仓起步，且在带留存旧仓的标的上禁止重复开仓或越权卖股。
   - `transfer_to_new_binding`：余仓显式移交为新绑定的主动持仓，新策略按 `target_shares - transferred_shares` 计算差额，避免对已有目标仓位重复开仓。
   - 换绑完成后递增 `binding_revision`，将 `last_consumed_signal_ns` 推进至不早于换绑完成时刻（彻底阻断旧时间戳信号重放），**原样保留当日已用订单数、买入额度与日初/峰值权益基线**（绝不重置日内风控配额），并回到 `signal_only` 等待人工显式开启。

重复提交完全相同的初始绑定不清除待交接信息。连续保留同一份余仓时，归属沿用最初策略。若又积累了其他策略的持仓，单一旧仓字段不能表示多个归属，此时拒绝保留，须核实后再选择显式移交或中止切换。实体和连接状态在一个事务中注册。

策略 ID 最长 79 字符，版本最长 32 字符；组合引用 `ID@v版本` 逐段验证，最长 113 字符，旧有长引用也可重载。成交保留券商的原编号，子腿编号使用成交号和腿序号的稳定摘要。

## Paper / Live 与虚拟子账户联合对账及五口径归因

[subaccount_reconcile.py](../python/fertile_finance/runtime/accounts/subaccount_reconcile.py) 同时核对：

- 独立通道执行库 `paper-<摘要>.sqlite3` 与 `live-<摘要>.sqlite3`（通过 [paper.py](../python/fertile_finance/runtime/accounts/paper.py) 的 `mode="paper" | "live"` 只读对账钩子核对 `decisions.sqlite3` 目标、委托终态、成交与持仓）。
- `$FERTILE_DATA_ROOT/private-subaccounts/subaccounts.sqlite3` 中的虚拟子账户守恒式：`sum(sub.available_cash + sub.reserved_cash + sub.cost_basis) + unallocated_cash + external_unassigned.cash + external_unassigned.cost_basis == entity_cash + entity_cost_basis`，并逐分比对券商现金、成本与汇总持仓。
- **五口径严格隔离归因**：分别统计 `signal_hypothetical`、`backtest`、`simulation`、`paper` 与 `live`。其中 `signal_hypothetical` 的 `counts_toward_realized_pnl` 恒为 `false`，未成交信号绝不计入已实现损益；任一执行口径若存在缺失手续费（`missing_fee`）、缺失持仓盯市价（`missing_quote`）或处于未完成对账状态（`unreconciled_state`），其 `completeness_status` 显式标记为 `"unknown"`，对应净损益或浮动盈亏不伪造零值。

离线归因写入只接受 `simulation` 和 `backtest`，其他来源按实际回执处理。已成交但缺少已实现收益时明确返回 `missing_realized_pnl`。多个缺失原因并列返回，任何 `unknown` 状态下的已实现净收益均为空。

## 本机回环查询与控制 HTTP 接口

仅在 `FERTILE_ENABLE_ACCOUNTS=1` 且监听本机回环地址时启用，所有接口拒绝带 `Origin` 或 `Sec-Fetch-Mode` 的浏览器直连请求（返回 `403 account_private`），仅由完成管理员鉴权的本机 Web 服务调用，且不提供任何手工单笔委托路由：

| 方法与路径 | `operationId` | 职责与安全约束 |
| --- | --- | --- |
| `GET /api/v1/accounts/subaccounts` | `subaccount_overview` | 按账户别名升序返回符合过滤条件的全部实体，查询全局 `stop_new_orders` 围栏及实体账户与虚拟子账户总览（连接状态、独立券商只读估值 `broker_valuation`、初始资金核验 `initial_funding`、资金分配、风控版本与占用率、最新信号、分离的授权状态 `live_authorized` / `live_grant_persistent` / `live_grant_mode` / `live_grant_expires_ns` 与实际执行状态 `execution_mode` / `execution_enabled` 及阻断原因 `block_reasons`、分离的内部资金树与券商对账状态） |
| `GET /api/v1/accounts/subaccounts/{account_id}` | `subaccount_entity_detail` | 从同一快照查询指定实体账户的全部在途协调父单和活跃预留、近期分摊成交明细、风控与冲突暂缓审计历史，以及五口径归因拆解 |
| `POST /api/v1/accounts/subaccounts/entities` | `subaccount_upsert_entity` | 创建或更新实体账户核实资金、连接预检摘要、可选初始资金核验原因与初始券商只读估值快照，新建始终默认 `execution_enabled = false`，拒绝低于已分配总额的缩资 |
| `POST /api/v1/accounts/subaccounts/{account_id}/broker-valuation` | `subaccount_record_broker_valuation` | 为已存在实体更新只读券商估值快照（保留负 `NetLiquidation` 与负现金，拒绝回退时间戳与 JSON 浮点数），不修改 `verified_capital`、子账户分配或执行开关 |
| `POST /api/v1/accounts/subaccounts/{account_id}/allocations` | `subaccount_allocate` | 创建虚拟子账户并执行固定金额（`fixed`）或精确比例（`ratios`）分配，超额分配返回 `409 over_allocation`，调减时核对可用现金，调减后低于在途预留加持仓成本返回 `409 allocation_below_committed` |
| `POST /api/v1/accounts/subaccounts/{account_id}/bindings` | `subaccount_bind_profile_or_strategy` | 支持 `dry_run` 无副作用预览或正式绑定父/子 `RiskProfile`（严格校验父子支配关系）与初始策略版本（默认进入 `signal_only`） |
| `POST /api/v1/execution/subaccounts/{account_id}/mode` | `subaccount_set_execution_mode` | 切换 `disabled` / `signal_only` / `execution_enabled`；开启 Live 必须具备通过的预检、只读行情网关确认及有效 `live_grant`（支持 `persistent: true` 无到期持久开关与向后兼容的 `ttl_ns <= 8h` 短期许可）；Live 实体切至 `disabled` 立即幂等撤销授权并阻断新单，切至 `signal_only` 仅暂停执行而保留持久授权选择 |
| `POST /api/v1/execution/subaccounts/{account_id}/strategy-switch` | `subaccount_strategy_switch` | 驱动 `begin` / `complete` / `abort` 安全换绑状态机，强制在途清零与显式余仓交接 |
| `POST /api/v1/execution/stop-new-orders` | `execution_stop_new_orders` | 一键触发或解除 `sub_account` / `entity` / `global` 三级停发新单围栏，持久化落盘并同步返回作用域内全部未结挂单与剩余持仓 |

子账户以已实现收益再投资后，持仓成本可能超过最初分配额。维持或增加该子账户的分配额不会触发撤资检查，实体总额、净值和风控约束仍然生效。全量替换分配时，遗漏的已有子账户按调至零处理。

持仓按独立观测时刻更新。迟到的成交保留原成交时间，不能覆盖更新的盯市价。仅记信号或持仓不变也刷新净值峰值与日初基线。HTTP 风控预览、正式绑定和持仓详情均将未成交买入预留计入总敞口，预览和绑定检查当前回撤。实体出入金等额调整日初和峰值基线，调减前核对已分配资本及父子风控档案。

### 绑定和换绑确认

- 初次保存策略必须给出 `strategy_id`、`strategy_version` 和 `strategy_digest`。只有完整三元组相同时才允许幂等重试，已绑定的同版本不同参数必须走换绑。
- 启用虚拟子账户时，`mode` 请求顶层需带 `strategy_version_ref`（`<id>@v<version>`）、`strategy_digest`（64 位小写十六进制）和 `binding_revision`（当前正整数）。账本在同一事务内核验并打开开关。缺失或陈旧的确认返回 `409 confirmation_mismatch`。实体级启用不接受这三项。关闭或降为仅观察无需以上字段，也不能夹带签发许可的 `live_grant`，独立停发围栏始终可用。
- `strategy-switch` 的三种动作均需提交当前 `binding_revision` 和目标三元组 `new_strategy`。`begin` 仅允许从已有稳定绑定发起，不覆盖已开始的交接。完整目标可从原切换回执和子账户的 `pending_strategy_ref`、`pending_strategy_digest` 重新核对。`complete`、`abort` 必须复述该目标。修订或目标变化时返回 `409 switch_state_changed_read_first`，请重新读取、确认后再请求，切勿自动重试另一目标。
- 完成和中止均递增修订，清除上次信号并保持开关关闭。完成后新策略仅观察。中止时保留原绑定并仅观察，旧账本缺少原绑定时保持禁用。恢复原策略也须以新修订重新确认。

## 离线合成验收

```sh
PYTHONPATH=python:tests python3 -B -m unittest \
  tests/test_subaccount_coordinator_and_reconcile.py \
  tests/test_subaccount_ledger_and_risk.py \
  tests/test_accounts_persistent_authorization.py -v
cargo test --locked -p finance-api --test subaccount_execution_api
```
