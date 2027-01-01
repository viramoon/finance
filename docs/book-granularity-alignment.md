# 盘口粒度预检、MBO 重建与双源对照

回测依赖盘口深度或逐单信息的因子前，先分别回答三个问题：

1. 哪些标的和时段的历史数据足以重建原因子？
2. 目标实时源能否按相同定义计算？
3. 在满足输入要求的前提下，换源是否改变了交易信号？

本页描述已实现的离线能力：`core/book_granularity` 声明需求与来源能力，`domain/granularity_preflight` 做预检，`domain/order_book_reconstruction` 做 MBO→MBP-N 重建和五档失衡回放，`domain/signal_consistency` 做共同决策时点的双源对照。这些模块只接受调用方传入的冻结输入，不订阅、不估价、不购买，也不读取真实账户。回归全部使用合成数据，见 `tests/test_book_granularity_alignment.py`。

来源能力沿用[分钟来源能力矩阵](integrations/minute-source-plan.md#能力矩阵)，时点口径沿用[因子定义与真实可见时间](factor-research.md#因子定义与真实可见时间)，实时盘口指标见[盘口与配对](market-analytics.md#盘口与配对)。接入真实来源前，能力声明仍需在获权环境逐项验收；本页的预检只判断声明与需求是否匹配。

## 需求与来源能力

因子 DAG 的每个节点可声明 `Requirement`：

- `book`：`bar`、`l1`、`mbp`（按价位聚合，需 `levels` 表示双边最少不同价位数）或 `mbo`（逐委托）。
- `cadence`：`event`（每次盘口变化一条）或 `snapshot`（定时快照，可能跳过变化）。
- `venue`：要求的单一交易场所；空值表示不限范围。
- `order_ids`、`cancels`：逐单因子需要订单身份和撤单事件，只能由 `mbo` 提供。
- `fields`、`max_latency_ns`、`max_staleness_ns`、`warmup_events`、`basis`（`raw` 或 `split_adjusted`）、`volume_scope`（`venue` 或 `consolidated`）。
- `missing`：未声明按 `reject` 处理；只有显式 `exclude` 才允许把缺覆盖的时段排除出样本。

`collect` 沿 DAG 取最严格的合并结果，场所、复权或成交量范围冲突直接报错，环路报错。代理因子（例如用 L1 近似五档因子）必须作为独立节点，以 `proxy_of` 指向原因子并使用不同版本号，否则拒绝。

每个绑定来源声明 `Capability`：来源、产品、版本、粒度、档数、推送节奏、场所、订单身份、撤单事件、字段、用途许可（`display` / `non_display`）、实测延迟、复权口径、成交量范围、`distinct_levels`、是否已配置和实际覆盖窗口。`distinct_levels=false` 表示返回的是位置而非价位，同价可能占多行，例如 [IBKR 场所深度](integrations/ib.md#nasdaq-totalview-场所深度)。

## 预检

`preflight(target, nodes, requirements, bindings, segments, strict=True)` 对信号、成交模拟、估值三个用途分别检查历史源和目标实时源。`bindings` 以 `(用途, 角色)` 为键，每个用途只读取自己的绑定：撮合可见的更深盘口不会流入信号，信号源缺档时报告失败，不从成交源补足。

逐项检查并给出原因代码和处理建议：

| 代码 | 含义 |
| --- | --- |
| `unbound` / `not_configured` | 该用途未绑定来源，或产品未配置 |
| `non_display_not_licensed` | 仅展示许可，不能用于计算 |
| `insufficient_granularity` / `book_kind_mismatch` | 粒度不足（分钟线、L1 不能反推盘口），或数据类型不符 |
| `insufficient_depth` / `duplicate_price_rows` | 档数不足，或返回位置可能同价 |
| `snapshot_not_event` | 定时快照冒充逐事件 |
| `missing_order_ids` / `missing_cancel_events` | 逐单因子缺订单身份或撤单事件；价位净变化不能当成逐单撤销 |
| `venue_mismatch` / `missing_fields` | 场所不符或字段缺失 |
| `latency_unknown` / `latency_exceeded` | 仅实时角色检查 |
| `basis_unknown` / `basis_conflict` | 复权口径未知或冲突 |
| `volume_scope_unknown` / `volume_scope_conflict` | 成交量覆盖范围未确认或冲突 |
| `no_coverage` | 历史段缺覆盖 |

只允许有证据支持的转换，报告的 `steps` 会逐条列出：同场所完整 MBO 按订单重建后聚合为 MBP-N；MBP-M 截取为 MBP-N（M ≥ N 且价位不重复）；逐事件按决策时点取最后可见状态得到快照；更细盘口取最优档得到 L1。反向转换（分钟线或 L1 推深度、快照推逐事件）一律作为失败报告。

历史角色按 `Segment(标的, 起, 止)` 逐段输出状态与原因，`denominator` 始终是原始段数。需求声明 `exclude` 时缺覆盖的段标为 `excluded`，仍计入分母。严格模式下任一用途的历史检查不合格即 `blocked`，非严格模式只给出报告。报告包含 `historical_backtestable` 与 `live_applicable` 两个独立结论，并返回按规范 JSON 计算的 SHA-256 摘要；同一冻结输入与段顺序无关，结果逐字节一致。

预检报告示例（历史 MBO、实时 L1，五档失衡因子，节选）：

```json
{
  "factor": {"name": "imbalance5", "version": "v1", "proxy_of": null},
  "historical_backtestable": true,
  "live_applicable": false,
  "blocked": false,
  "purposes": {
    "signal": {
      "requirement": {"label": "mbp-5", "cadence": "event", "venue": "XNAS"},
      "historical": {
        "source": "synthetic-a", "version": "v1", "passed": true,
        "steps": ["mbo -> mbp-5: replay orders, aggregate by price, keep the first 5 distinct prices per side"],
        "findings": [], "denominator": 2, "usable": 2
      },
      "live": {
        "passed": false,
        "findings": [{"code": "insufficient_granularity", "detail": "l1 cannot rebuild mbp-5",
                      "advice": "换用更细粒度的来源，或另行版本化代理因子"}]
      }
    }
  }
}
```

反向组合（历史 L1、实时 MBP-5）得到 `historical_backtestable=false`、`blocked=true`，历史角色报告 `insufficient_granularity`，即缺少历史深度。

## MBO 重建与五档失衡

`OrderBook` 按订单事件（`add`、`cancel`、`modify`、`clear`）维护单一场所的全深度盘口；`trade`、`fill` 只记录，不直接改盘口。`mbo_to_mbp` 聚合同价订单后截取两侧前 N 个不同价位，保留序号、交易所时间 `ts_event` 和首次可用时间 `ts_recv`。断序后盘口作废，直到收到 `clear`（有效快照）并完成 `warmup` 个事件的重新预热，期间不插值、不输出记录。

五档失衡为（买方五档总量 − 卖方五档总量）÷（两者之和），用 `RESEARCH_CONTEXT` 的 `Decimal` 计算，按银行家舍入保留 12 位小数，与 Rust 侧比值精度一致。`replay_mbo` 与 `replay_mbp(mbo_to_mbp(...))` 对同一完整 MBO 逐条给出相同结果。

`replay_mbp` 要求逐事件记录和足够的记录档数：`levels=1` 的 L1 报 `top_of_book_only`，定时快照报 `snapshot_not_event`，分钟线等非盘口记录报 `not_book_event`。单侧不足五档、五行仅四个价位或盘口交叉时，该条输出空值而不是按更少档位计算。断序后从下一条重新计数预热。

## 双源对照

`compare(a, a_obs, b, b_obs, decisions, policy)` 在共同决策时点比较两个来源的同一因子。`Source` 记录来源版本、覆盖窗口、交易时段、数量单位、复权口径和成交量范围；`Policy` 由策略预先声明最小共同样本、容差和信号阈值（默认 0）。

- 先核对交易时段、数量单位、复权口径和成交量范围。冲突或成交量范围未知时直接标为 `unverified`，不计算偏差。无重叠区间同样为 `unverified`。
- 每个决策时点 T 只取 `visible_ns ≤ T` 的最新观测。晚到更新和迟到更正只影响之后的决策，不回写原决策。
- 值为空（断序、预热中、档位不足）记为该侧缺失。计数分为共同样本、一致、翻转、A 缺失、B 缺失和双方缺失；双方缺失不计为一致。
- 报告最大偏差和首次分歧（符号翻转或偏差超过容差）。共同样本不足为 `unverified`，有分歧为 `diverged`，否则为 `verified`。
- 两侧观测各自独立，不拼接、不自动切源；换源边界须另起分段并重新预热。

双源对照示例：五档买卖总量初始为 150 和 100，失衡为 0.2；随后买量降至 50，失衡为 −0.333333333333。来源 A 在 99 ns 收到该更新，来源 B 在 101 ns 收到，决策时点为 50、100、150 ns：

```json
{
  "status": "diverged",
  "counts": {"decisions": 3, "common": 3, "agree": 2, "flips": 1,
             "missing_a": 0, "missing_b": 0, "both_missing": 0, "outside_overlap": 0},
  "max_deviation": "0.533333333333",
  "first_divergence": {"decision_ns": 100, "a": "-0.333333333333", "b": "0.200000000000",
                       "a_signal": -1, "b_signal": 1, "deviation": "0.533333333333", "state": "flip"}
}
```

B 在 101 ns 收到的更新只体现在 150 ns 的决策中，100 ns 的决策仍为正。报告同样附带 SHA-256 摘要，重复运行或决策时点顺序不同时结果一致。

## 边界

- 真实来源的能力声明、覆盖与许可需在获权环境验收，本模块不替代采集或采购流程。当前登记的 Databento 美股种子为未复权 OHLCV-1m，IBKR 历史 TRADES 为拆股调整口径，二者成交量覆盖均未确认，预检会分别报告 `basis_conflict` 与 `volume_scope_unknown`。
- 合约选择、成交和资金路径差异由后续分析负责，本页只提供可复算的输入与信号差异证据。
