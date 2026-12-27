# 同一评价期内的窗口重叠和逐笔剔除

[归因账本](../python/fertile_finance/domain/attribution_ledger.py) 和 [窗口统计](../python/fertile_finance/domain/window_attribution.py)
只做固定计划的事后敏感性分析。先冻结开发快照、日历和全部计划。屏蔽入场的结果不得用于选择开仓日、筛选盲测结果或承诺未来表现。

按同一组决策分开检查行情与执行假设，参见[配对回放与差额核对](paired-replay-attribution.md)。

## 输入和账户规则

- `Study` 绑定已获准的快照摘要、有序交易所会话、逐日计划、初始可用美元和可选的最大美元回撤停算阈值。
  由上游按交易所日历提供完整会话，含半日市。不能从有成交的日期反推日历。
  `Day` 必须明确给出入场列表、不交易原因、或数据缺口。少一天就停止该资金路径，保留其余日期的阻断状态。
  重复日期、跨会话计划、重复交易 ID 和重叠持仓都拒绝。
- `Entry` 给出稳定入场 ID、决策与退出时刻、数量规则和交易假设。期权复用 [受限现金回放](option-quote-replay.md)
  的标准美股或 ETF 单腿多头、延迟、卖一买入、买一卖出、显示张数、限价、手续费及未决状态。
  每次从当前现金开始，初始现金字段由连续账本覆盖。每个交易日同一合约只接受一条往返计划，
  防止重设盘口消耗量。ETF 使用上游已核实的模拟成交价、买入限价、费用和证据摘要，
  只重算整股数量、现金及费用，不从分钟收盘外推盘口。
- `Sizing(maximum)` 固定数量。`Sizing(maximum, fraction)` 用决策限价、乘数、可用现金比例及每单最低佣金求可负担的最大整数，
  不用未来成交价倒推张数。拒单和预算不足留下记录，未成交不收费。已入场的卖单按实际持仓模拟。
- 每个账户独立跟踪已知峰值与最大美元回撤。期权用可变现权益事件，ETF 只在费用和给定的成交端点计量。
  已知峰值回撤达到阈值时完成该次退出后停止新入场，后续保留现金。
  若持仓中无法核对全量变现，最大回撤留空并保留已知下界。无法确定是否触发停算时停止推演。
  入场缺乏必要的行情证据、退出有余量或日历记录缺失时，连续账户均不跨缺口重启。
  未平张数、现金和最早阻断日保留，最终损益留空。恢复后的单一存量合约可另用 #274 逐事件回放。
- `run(study)` 为一次连续本金，`attribute` 另为每个窗口给相同起始本金。
  `remove=("id-a","id-b")` 产生两个各删一笔的独立情景，分别从头重放。
  仅跳过指定的买入及对应退出，其余同日计划、原始日历和成本规则保留。
  每条路径的摘要绑定快照、会话、假设、盘口、交易、区间和删除项。

## 如何读报告

报告区间和窗口均左闭右开。输入 `first, stop` 描述完整日历的覆盖边界。
`quarter` 按自然季度分段，边界不完整的季度带 `partial`，单列且不算可评价盈利窗口。
`rolling_months` 从每个交易日向后推指定日历月数，目标日不存在时取该月最后一日，例如闰年 1 月 31 日至 2 月 29 日之前。
`trading_sessions` 按有序交易日历取固定长度完整窗口。缺数据的日期仍占一个时段。

`date_counts`、`common_days`、`distinct_dates` 描述计划覆盖，`shared_observations` 标记共享。
`plan_counts` 和 `entry_counts` 区分计划出现次数与实际模拟入场次数。分别报告跨窗结清和未决的出现次数、
去重交易 ID、实际入场总去重数及完整往返日。相同 ID 在不同本金路径中可能分别结清或未决，集合允许交叠。
`profitable` 的分母是 `evaluable`，同时查看全部窗口数和 `blocked_on`。
重叠窗口数无法直接作为独立样本量，交易 ID 去重也不证明统计独立。

## 合成复算

```sh
PYTHONPATH=python:tests python -B -S -m unittest test_window_attribution -v
```

```python
from test_window_attribution import five, report

pair = report(five(), remove=("extra",), length=3)
before = pair.baseline.family("trading_sessions")
after = pair.removals[0].family("trading_sessions")
assert list(before.date_counts.values()) == [1, 2, 3, 2, 1]
assert [w.path.net for w in before.windows] == [2, 2, 2]
assert [w.path.net for w in after.windows] == [-3, -3, -3]
```

五天的基础 ETF 每天亏 1，第三天额外期权盈利 5。连续净额为 0，剔除后为 −5，第三天 ETF 仍结清。
另一个例子起始 199 美元，首日净赚 5，次日每张需 100，单边最低收费 1。
原账户买 2 张，最终 222。剔除后只能买 1 张，最终 207。试图直接扣 5 会误报为 217。
测试还用 96 个合成会话展示了 36 个 61 会话窗口共享 26 天的情形。
