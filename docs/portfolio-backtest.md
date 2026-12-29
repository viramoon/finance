# 多标的组合回测

实际合约用[独立的合约组合入口](market-contracts.md)锁定时点规格、成交和组合保证金。以下股票入口保留原有计价规则，不能接收衍生品。

`fertile_finance.portfolio_backtest` 用 Nautilus 的多标的能力运行目标权重和横截面组合。一个 `BacktestEngine` 接收全部标的和日线，按 XNYS 的会话时钟模拟 USD 权益交易。接口供 Python 研究脚本和 notebook 调用，HTTP 作业由 [注册策略](backtest-jobs.md) 提供。

单腿期权按独立报价限制容量、跨会话保留未决持仓的离线示例见[按可见一档回放长仓期权](option-quote-replay.md)。

## 输入与再平衡

- `run_portfolio_backtest(*, assets, universe, start, end, config=PortfolioConfig(), targets=None, factors=None, top_n=None, rf=None)` 返回 `PortfolioResult`。起止为包含边界的 `date`，至少覆盖两个 XNYS 交易会话，支持 1970 年起的日线。输入价格、数量、净值和权重使用 Nautilus 精确类型或 `Decimal`。标的 ID 使用完整字符串，例如 `IBM.XNYS`。
- `PortfolioAsset(instrument, bars, raw_split_free_reviewed=True)` 接收至少两个不同的、按美分报价且一股一手的 USD 权益标的。外部 `1-DAY-LAST` 日线必须唯一并在官方收盘时可用，`ts_event` 和 `ts_init` 均等于收盘 UTC 纳秒。调用方需核实原始价格未经复权且区间无拆股，因子也需保持原始的当时可得数据口径。现金分红不入账。
- `UniverseSnapshot(date, available_ts, members)` 是从该交易日开盘起生效的完整成员表，必须在该次开盘前或同时已知。每次成员变化提供新的完整快照，表会持续生效到下一次变更。首个回测会话开盘必须已有生效快照，仅提供期末快照会报错。新成员从生效日起参与排名。退出后，现金账户撤销该标的的待执行意图，若仍持仓则保留头寸并报告净值缺口。保证金账户以当日有效行情继续估值这些头寸，并可以按当日有效执行价减仓，限于实际持仓数量。调用方可用较早的目标指示，在退出前最后一个可交易会话完成减仓。
- `TargetWeights(date, available_ts, weights)` 与 `factors` 二选一。目标权重必须在所标会话的收盘前或同时可得，使用该信号日或此前最近的目标表。现金账户权重非负，总和至多为 `1`，余额为现金。保证金账户使用正权重表达多头、负权重表达空头。排除成员资格或数据不满足的标的后，剩余权重保持原值。新加入或重新加入的成员需要其当前成员期内的目标表。
- `FactorValue(date, available_ts, instrument_id, value)` 必须在所标会话的收盘前或同时可得。对当次合格标的按因子值从高到低排序，同值按完整标的 ID 排序，最多取 `top_n` 个等权持有。因子计算和数据的发布日期由调用方提供。
- `PortfolioConfig` 默认用 `initial_cash=Decimal("100000.00")`、`rebalance_every=1` 和 `weight_drift_threshold=Decimal("0")`。再平衡从第一个交易会话开始，每隔配置的会话数生成信号。每个标的只在当前权重与目标权重的绝对差超过阈值时调整。`Decimal("0.05")` 表示差值须大于 5 个百分点。漂移判断与股数换算使用精确分数，最后向下取整股。横截面等权在计算中为精确的 `1 / 入选标的数`，循环小数仅在 `rebalances[].targets` 审计中以 28 位有效数字的 `Decimal` 向下舍入展示。

组合运行、原生对象转换及 RF 和窗口计算使用独立的 34 位 Decimal 上下文。持仓估值、现金与名义金额要求精确运算，净值超出可精确表示范围会报 `valuation_precision`。收益率和波动等统计计算使用固定的四舍六入五成双规则。调用结束后，调用方的精度、舍入方式和状态标志均保持原值。

## 账户与保证金

`PortfolioConfig.account_type` 默认 `cash`，复现原有现金、长仓路径。用 `PortfolioConfig(account_type="margin", margin=MarginParameters(...))` 选择保证金账户。`MarginParameters` 使用有限 `Decimal`，也可向 `margin` 传入包含全部字段的映射，字段值使用 `Decimal` 或精确十进制字符串。缺项会报 `missing_margin_parameters` 并列出字段名。比例和年费率使用小数，`max_leverage` 使用倍数。

| `MarginParameters` 字段 | 用途 |
| --- | --- |
| `initial_margin_rate` | 新增风险的初始保证金比例，范围为 `(0, 1]` |
| `maintenance_margin_rate` | 按收盘标记的维持保证金比例，非负且不超过初始比例 |
| `financing_annual_rate` | 对负现金余额计提的非负融资年费率 |
| `short_borrow_annual_rate` | 对空头名义金额计提的非负借券年费率 |
| `max_leverage` | 成交准入时允许的总敞口／权益倍数，为正 |

权益等于现金加各标的带符号的持仓市值，总敞口为各标的持仓市值绝对值之和。新增风险按试算成交后的权益核对初始保证金和总杠杆。拒绝原因通过 `gaps` 记录 `insufficient_initial_margin` 或 `max_leverage_exceeded`。按执行时点价格计算，单笔纯减仓满足维持要求或严格缩小维持保证金缺口时可成交。收盘用当时标记核对维持保证金，低于要求时以 `margin_maintenance_breach` 结束。融资和借券成本按相邻交易会话之间的实际日历天数除以 365 计提，基于前一会话收盘的负现金余额和空头市值分别计算。每项按 `ROUND_HALF_UP` 舍入到美分，首个会话无计提。`PortfolioResult.account` 记录账户类型和所用保证金参数。`margin_carry` 按 `session` 记录 `costs.financing` 和 `costs.short_borrow`。[账户口径决策](adr/ADR-0095-backtest-margin-accounts.md)

## 历史数据与组合输入

[组合研究入口](../python/README.md#只读回放入口)接收由数据层绑定的 `ReplaySession`。股票和 ETF 使用 `asset` 角色，要求原始美元价格、无拆股审核、XNYS 会话、精确美分与整股。不要变更上市场所或将指数标为股票。历史记录已复权、未来拆股可能影响早期报价、价格口径缺证据时停止准入。现金分红不计入价格收益。`benchmark` 可选择独立的美元指数、股票或 ETF，缺日只影响基准本身。`risk_free` 指向已冻结的日简单收益率或有效年利率，显式零利率无需该角色。

对于已审核的本机研究目录，由数据准备方调用 `fertile_finance.data_layer.replay_session.catalog_session(root, instruments, start, end, benchmark=benchmark, rates=rates, history_start=warmup_start, visibility="public")`。股票与 ETF 使用各自目录，独立指数和利率传入相应角色的 `FrozenSeries`。首次运行保存 `session.manifest`，恢复时将它作为 `expected` 传回原入口。历史 CSV 的首次收录时间来自实际导入，若模拟时刻早于收录则不能用于 recorded 回放。目录缺口、摘要变化、撤权或身份不符先返回数据准备方，策略不接收目录或补数权限。

清单分别记录输入类别、原始 CSV 摘要、完整 `dataset.json` 的字节摘要和 Parquet 分区摘要。即使行情一样，只要换了来源证据或目录清单，原绑定就不能复用。日历摘要覆盖每个交易日的开盘和收盘，包括预热期。只有 `data_kind=fixture` 的合成样本可启用 `fixture_zero_volume`，许可名称不能授予这个特例。

配置快照交给 `run_config_strategy_backtest` 时，传入解码得到的资产、成分、预热起点与回放区间。入口在撮合前复核原生柱、成分与可得时刻、日历和授权，禁止拼接其他快照。结果的 `input_manifest` 可与解码时保存的清单比对。异步任务参见[配置策略作业](backtest-jobs.md#配置策略作业)。

`PortfolioAsset.from_session(session, instrument_id, raw_split_free_reviewed=True)` 读取每个官方收盘时刻已闭合且可见的版本，构造 Nautilus 原生 `Equity` 与日线。晚到更正不改写早期信号。`recorded` 还要求本机首次接收时间不晚于模拟时钟。经核准的稀疏快照保留缺口，零量保留为零，次开盘价只进入执行序列。原生内存合成输入通过相同的价格、时点及清单核验。已转换的资产保留原始绑定，直接传给 `run_portfolio_backtest` 时逐项复核原生柱和冻结时钟，拒绝更换价格或混用不同区间。`run_portfolio_backtest` 返回的 `input_manifest` 和 `run_backtest` 的 `metadata.input_manifest` 可供复核。复跑前用原清单作为 `ReplaySession(..., expected=原清单)` 的参数。

会话包含 `membership_sha256` 时，`run_backtest` 在模拟前核对完整成分表（含预热记录）。可重排快照及成员，但更换成员、生效日期或可得时间会返回 `binding_mismatch`，追加无风险利率也保留这一约束。未绑定成分表的会话允许自行指定成分。

`RiskFreeSeries.from_french(batch, available_ts=release_ns_by_date)` 接收 `load_ken_french_rf(...)` 的返回值或 `HistoricalCatalog.read_french(...)` 的因子记录，直接使用已转换为日收益率小数的 `rf`。值缺失的记录会被略过。每个保留的观测日都必须由调用方提供该版本可得的 UTC 纳秒，缺少时间证据时报错。French 的 `session` 和 catalog 的午夜时间戳表示观察日，归档 `available_on` 为空。单独用这些字段无法确定当时可得的 RF。

FRED 读取结果保留 `value` 的源单位。CSV 无版本信息，JSON 的 `realtime_start` 和 `realtime_end` 仅有日期。`DGS10` 是十年期美国国债收益率报价。若使用适合所选 RF 口径的 FRED 序列，须先根据供应商单位换算成日简单收益率或有效年利率的小数，并核实具体版本的准确发布时间，再构造 `RiskFreeRate(observation_date, available_ts, rate)`。在没有可靠证据时可省略 RF，从而使用显式披露的 `rf=0`。

## 时点与数据缺口

每次在官方收盘生成信号，含当日有效收盘价和在该时点已知的宇宙、权重、因子。`PortfolioConfig.fill_timing` 可选 `next_open`（默认）和 `next_close`，分别按下一 XNYS 会话的开盘价和收盘价模拟成交。周末、休市、夏令时和提前收盘按 XNYS 日历处理。末日信号没有后续执行会话。

开盘模型将有实际成交的日线开盘价视作开盘时可得的成交价，零成交量日没有可用成交价。保证金账户先执行纯减仓，其余意图按先卖后买排列，组内按标的 ID 排序。现金账户先卖后买，现金不足时买入缩减为可负担的整股。模拟价直接来自日线，佣金和滑点均为零。

保证金账户按执行日成员资格和成交量上限裁剪后的股数判断纯减仓。例如持有 10 股并计划卖出 15 股，当天仅可卖出 10 股时，先平掉这 10 股，再检查其他开仓的保证金。成交量审计保留裁剪前申请的 15 股。

`PortfolioConfig(enforce_volume=True, fill_timing="next_close")` 启用执行会话的实际日线成交量上限。模型先按可用整股裁剪意图，再用 `IOC` 模拟成交并核对已接受数量。`PortfolioResult.volume_audit` 用 `insufficient_volume` 记录会话、标的、请求数量、日线容量允许的股数 `volume_limit`、实际成交和最终未成交股数。未成交量仍遵循该次意图的有效期。开盘时当日整日成交量尚不可用，因此此成交量选项只支持 `next_close`。`liquidity_model` 用 `bar_volume` 标识该上限，默认模型为 `unlimited`。成交量上限是按日线单位的模拟容量约束，分段成交 fixture 提供事件归并的测试输入。结果的 `impact_model` 为 `none`。

初始现金必须能由 Nautilus USD `Money` 精确表示到分。每笔模拟买卖在提交原生订单前，以执行价乘整股数量计算精确金额，并逐分核对 Nautilus 的名义金额及其现金金额转换，同时检查预计余额可由原生账户表示。若原生计算有分差或金额超界，整次回测以 `ResearchError(code="native_cash_precision")` 结束，错误包含标的、日期及相关金额。成功回测仍逐分核对期末现金。

默认遇到必要的信号价格或因子缺失时排除该标的，并通过 `gaps` 报告。现金账户持仓缺少可用收盘标记时，该会话的净值为 `None`，当次跳过按权重下单。保证金账户必须能取得完整持仓的估值，无法核验收盘标记时报 `margin_mark_unavailable`。整日只有现金且所有当期成员均无有效日线时，净值为 `None`。意图仅对指定的下一会话有效。缺少成交价格或成交量为零时丢弃当次意图。退出成分的当次意图仍按账户口径处理，保证金账户可以执行符合条件的减仓部分。

显式设置 `PortfolioConfig(fill_missing=True)` 可在同一个连续成员期内用更早的已知因子或回测区间内的收盘价补充信号，收盘价也可用于持仓估值。`PortfolioResult.fill_missing` 和 `DataGap.filled_from` 披露启用状态及所用日期。零成交量标的仍从当期信号选股排除。执行价始终要求当次会话的真实输入。

`PortfolioResult.equity` 按交易日给出净值，`positions` 是期末带符号的原生头寸，`cash` 是核对后的期末现金余额。`rebalances` 记录每个计划再平衡日和当时解析出的目标。`fills` 记录实际原生成交的标的、买卖方向、`Decimal` 数量和价格、订单与成交 ID、`signal_date`、`fill_date` 以及 UTC 纳秒 `signal_ts`、`fill_ts`。每笔逻辑成交均核对原生成交，且满足 `signal_ts < fill_ts`。

## 窗口与无风险利率

`PortfolioResult.windows` 使用统一的 [日线窗口合同](../python/README.md#日线窗口)，依次返回 `50y`、`10y`、`5y`、`longest_sample` 四行。`result.longest_sample` 可读取第四行。有效观测要求正的净值及当日有效行情。行情通常来自成交量大于零的原始成分日线，保证金账户仍持有的退出成分也可用当日有效行情标记。零净值保留在 `PortfolioResult.equity` 中并记为窗口覆盖缺口。借用历史收盘价估值的会话仍计入 `missing_sessions`，补全后的净值保留在 `PortfolioResult.equity` 中。固定窗口以回测末交易会话为终点。最长样本从首个有效观测算到同一终点，尾部缺失计入覆盖，`actual_end` 仍报告最后一个有效观测日。

覆盖不足时整行 `metrics` 为 `None`。满窗报告 `return_pct`、`cagr_pct`、`max_drawdown_pct`、`volatility_pct`、`turnover_pct` 和 `sharpe`，可计算的指标使用十进制字符串。`turnover_pct` 是窗口起始净值之后各笔买卖名义金额除以各自信号日净值的累计百分比，期间无交易的会话换手为零。

`risk_free` 在结果中披露来源与频率，每个窗口的 `rf_source` 披露所用来源。默认来源为 `rf=0`。外部加载器可构造 `fertile_finance.research_metrics.RiskFreeSeries(source, basis, rates)`，其中 `basis` 取 `daily` 或 `annual`，`rates` 是 `RiskFreeRate(observation_date, available_ts, rate)` 序列。利率为 `Decimal` 小数，`available_ts` 为发布或修订可得的 UTC 纳秒。`annual` 表示有效年利率，以 252 个交易日折为日利率。

对每段收盘到收盘收益，以区间**起始收盘**为截止时点，先找最新已发布的观测日期，再取该日期届时已知的最新修订。较晚发布或修订的数据仅影响随后适用的区间。`daily_risk_free(closes, rf)` 将这些利率对齐到收益终止日，提供给统一窗口 API。当显式 RF 序列在某区间尚不可得，或窗口内的超额收益不足两段或波动为零时，该窗口的 `sharpe` 为 `None`。其余窗口按每日超额收益的均值除以样本标准差再乘 `sqrt(252)` 计算。`excess_returns(equity, rf=None)` 和 `sharpe_ratio(returns)` 可在其它研究报表中复用，`equity` 接受逐会话的 `(date, close_ts, Decimal | None)`。

## 本地 fixture

从仓库根目录设置 `PYTHONPATH=python`，在源码构建的 Python 环境运行下例。所有价格和利率均由示例在内存中生成。

```python
from datetime import date
from decimal import Decimal

from nautilus_trader.model.data import Bar
from nautilus_trader.model.objects import Price, Quantity

from fertile_finance.portfolio_backtest import (
    PortfolioAsset, PortfolioConfig, TargetWeights, UniverseSnapshot, run_portfolio_backtest,
)
from fertile_finance.research_catalog import bar_type, cash_equity, nyse, sessions
from fertile_finance.research_metrics import RiskFreeRate, RiskFreeSeries

start, end = date(2024, 11, 27), date(2024, 12, 3)
closes = sessions(start, end)
first_open = int(nyse().schedule.loc[str(start), "open"].value)
ids = ("ALPHA.XNYS", "BETA.XNYS")

def asset(symbol, prices):
    bars = []
    for when, value in zip(closes.values(), prices, strict=True):
        price = Price.from_str(value)
        bars.append(Bar(bar_type(symbol), price, price, price, price,
                        Quantity.from_int(100_000), when, when))
    return PortfolioAsset(cash_equity(symbol), bars, raw_split_free_reviewed=True)

result = run_portfolio_backtest(
    assets=(asset(ids[0], ["100.00", "104.00", "102.00", "107.00"]),
            asset(ids[1], ["110.00", "109.00", "113.00", "111.00"])),
    universe=(UniverseSnapshot(start, first_open, ids),),
    targets=(TargetWeights(start, closes[start], dict.fromkeys(ids, Decimal("0.45"))),),
    start=start, end=end, config=PortfolioConfig(fill_timing="next_open"),
    rf=RiskFreeSeries("deterministic fixture", "daily", (
        RiskFreeRate(start, closes[start], Decimal("0.0001")),
    )),
)
print(result.total_orders, result.positions)
print([(row["window"], row["coverage"]) for row in result.windows])
print(result.risk_free, result.longest_sample["metrics"])
```

## 因子收益研究的边界

此入口使用权益标的、整股和逐日价格估值。零成本因子的名义敞口、按收益结算和抵押现金采用独立输入合同。[时序因子动量研究](../strategies/2026-11-25-factor-momentum/README.md) 使用月频结算账本，复用研究窗口的命名与日历回推。结果区分原始观测数和月收益观测数，并记录目录及引擎执行状态。
