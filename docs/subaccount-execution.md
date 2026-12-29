# 多虚拟子账户委托协调、安全换绑与联合对账

[账户与内部账本](accounts.md) · [目标仓位执行](target-execution.md) · [分钟 Paper 策略库](paper-strategies.md) · [HTTP API](api.md)

本手册说明单实体账户内多策略虚拟子账户委托协调器（[subaccount_coordinator.py](../python/fertile_finance/runtime/subaccount_coordinator.py)）、Paper 与 Live 联合对账模块（[subaccount_reconcile.py](../python/fertile_finance/runtime/accounts/subaccount_reconcile.py)）以及供已认证本机 Web 网关调用的回环查询与控制接口（[subaccounts.rs](../crates/finance-api/src/accounts/subaccounts.rs)）。全链路金额、股数、分配比例、手续费、滑点、损益与风控边界均采用精确 `Decimal`、`int` 或 `MoneyText` 十进制文本，严禁 `float`、`f32` 或 `f64`。

## 配置、信号与发单三层分离及 Paper / Live 物理隔离

1. **默认关闭与重启去武装**：所有新建实体账户、虚拟子账户与策略绑定默认处于 `disabled` 或 `signal_only`（`execution_enabled = False`）。处于 `signal_only` 时，协调器仅记录目标信号与 `signal_hypothetical` 观察快照，向场所适配器发出的委托数恒为 `0`。进程重启、崩溃恢复、策略目录同步（`sync_strategy_catalog`）或券商网关重连（`handle_broker_reconnect`）绝不自动开启委托执行。
2. **Paper 与 Live 完全隔离并行**：Paper 与 Live 分别持有独立的实体账户别名、隔离的场所适配器、本机 SQLite 账本与授权状态，严禁共享适配器或跨环境复用会话。
   - 受管行情网关始终保持只读（`ReadOnlyApi=yes`）。
   - Live 通道除绑定父子双层 `RiskProfile` 并通过离线/只读预检（`preflight_passed = True`）外，还必须持有带操作人、签发时刻、父风控摘要绑定且未过期的短期授权（`LiveExecutionGrant`，最长 8 小时，同时校验墙钟与单调时钟）。
   - 仅开启 Paper 执行而关闭 Live 时，Live 通道发单数严格为 `0`；两套通道并行运行时信号、追踪号、预留与成交互不串扰。

```mermaid
flowchart TD
    S["子账户策略信号意图"] --> M{"执行模式与换绑状态"}
    M -->|"disabled / signal_only"| H["记录 signal_hypothetical（0 委托）"]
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
| `GET /api/v1/accounts/subaccounts` | `subaccount_overview` | 按账户别名升序返回符合过滤条件的全部实体，查询全局 `stop_new_orders` 围栏及实体账户与虚拟子账户总览（连接状态、资金分配、风控版本与占用率、最新信号、执行模式与阻断原因、对账状态） |
| `GET /api/v1/accounts/subaccounts/{account_id}` | `subaccount_entity_detail` | 从同一快照查询指定实体账户的全部在途协调父单和活跃预留、近期分摊成交明细、风控与冲突暂缓审计历史，以及五口径归因拆解 |
| `POST /api/v1/accounts/subaccounts/entities` | `subaccount_upsert_entity` | 创建或更新实体账户核实资金与连接预检摘要，新建始终默认 `execution_enabled = false`，拒绝低于已分配总额的缩资 |
| `POST /api/v1/accounts/subaccounts/{account_id}/allocations` | `subaccount_allocate` | 创建虚拟子账户并执行固定金额（`fixed`）或精确比例（`ratios`）分配，超额分配返回 `409 over_allocation`，跌破在途预留加持仓占用返回 `409 allocation_below_committed` |
| `POST /api/v1/accounts/subaccounts/{account_id}/bindings` | `subaccount_bind_profile_or_strategy` | 支持 `dry_run` 无副作用预览或正式绑定父/子 `RiskProfile`（严格校验父子支配关系）与初始策略版本（默认进入 `signal_only`） |
| `POST /api/v1/execution/subaccounts/{account_id}/mode` | `subaccount_set_execution_mode` | 切换 `disabled` / `signal_only` / `execution_enabled`；开启 Live 必须具备通过的预检、只读行情网关确认及未过期的 `live_grant` |
| `POST /api/v1/execution/subaccounts/{account_id}/strategy-switch` | `subaccount_strategy_switch` | 驱动 `begin` / `complete` / `abort` 安全换绑状态机，强制在途清零与显式余仓交接 |
| `POST /api/v1/execution/stop-new-orders` | `execution_stop_new_orders` | 一键触发或解除 `sub_account` / `entity` / `global` 三级停发新单围栏，持久化落盘并同步返回作用域内全部未结挂单与剩余持仓 |

持仓按独立观测时刻更新。迟到的成交保留原成交时间，不能覆盖更新的盯市价。仅记信号或持仓不变也刷新净值峰值与日初基线。HTTP 风控预览、正式绑定和持仓详情均将未成交买入预留计入总敞口，预览和绑定检查当前回撤。实体出入金等额调整日初和峰值基线，调减前核对已分配资本及父子风控档案。

## 离线合成验收

```sh
PYTHONPATH=python:tests python3 -B -m unittest \
  tests/test_subaccount_coordinator_and_reconcile.py \
  tests/test_subaccount_ledger_and_risk.py -v
cargo test --locked -p finance-api --test subaccount_execution_api
```
