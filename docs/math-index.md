# 数学工具索引与复算边界

从 [模块地图](agent-map.md) 找调用方、权限和恢复入口。下文 Python 文件以 [fertile_finance](../python/fertile_finance/) 为根。`n` 表示窗口长度，`T` 表示会话或事件数，`A` 表示资产数，`K` 表示候选数。复杂度按固定精度的算术操作计，未计网络与任意精度整数的位长成本。示例和回归均用合成输入。

## 先确认实现和计量单位

- 先在 [Rust 注册表](../crates/finance-api/src/indicators/registry.rs) 找版本、参数、预热、价格基准、缺测、重置与输出。行情 API 和策略走同一核心，Python 的 `domain/strategy_indicators.py::RustIndicatorEvaluator.value` 通过 `finance-strategy` 使用闭合 bar。展示值不能作为递推状态或委托价格。
- 核对 [Nautilus 边界](nautilus.md)、[依赖锁](../uv.lock) 和 Python 版本。Nautilus 的价格、数量、仓位和回测撮合有独立精度与事件语义。不要把不同种子、复权、日界或费率的同名指标互换。新事件研究需要固定可见版本、可重放的 Decimal 指标和不依赖第三方包的隔离执行。日历与归档解码留在编译端，计算包不带 Nautilus、可执行策略、网络配置或许可。
- Rust 指标用精确输入、整数窗口矩和内部定点递推，普通输出最多 12 位小数、半数取偶。输入绝对值上限、64 位小数中间状态、RSI 衰减取整和根号舍入详见 [v1 行情指标](indicators.md)。研究计算 `core/research_decimal.py` 为 34 位有效数字、半数取偶。原始汇率、价格、数量、费率以定点或十进制文本传递。收益率和 IV 为小数比率，百分数与 bp 分别除以 100 和 10000 才能参加同单位运算。
- 展示指标与策略的 `trading_day` 由序列提供。交易日历用锁定的 `exchange_calendars`。事件层按 UTC 纳秒整数排序，`America/New_York` 只用于本地日及时间段认定。日频 PIT 接受带时区时间，行情和事件更高精度的筛选必须在转成低精度日频行前完成。原始事件纳秒不可经浮点时间戳往返。

## 行情、估值和策略

|算法与生产消费者|公式及预热|反例、成本与验证|
|---|---|---|
|SMA、EMA、成交量均线，图表和策略闭合序列|首 n 根均值，EMA 以后 `α=2/(n+1)`。价与量各保留原单位|每根常数次更新，窗口和存 n 根。1 周期直通。缺 bar 不补值，比较 `indicators` 和 `indicator_recursive_precision`|
|Wilder RSI、MACD，同一注册表|前 n 次涨跌分别均值，此后 `α=1/n`，`100G/(G+L)`。MACD 为快 EMA 减慢 EMA，信号是差的 EMA，柱是差减信号|分别需 n+1 根和慢周期加信号周期减一根。无涨跌分母无定义。每根 O(1)，`indicator_rsi_precision`|
|布林、ATR|均值加减两倍总体标准差。TR 取高低差、高或低距前收绝对差三者最大，首根用高低差。首 n 项均值后按 Wilder 递推 ATR|均需 n 根。常价通道宽度 0，跳空计入 TR。维护窗口矩或平滑量，每根 O(1)，`indicator_statistics`|
|VWAP、区间收益、实际波动率|典型价为高低收均值，成交量加权，同交易日累加。`R=C_t/C_(t−n)−1`。最近 n 个一根简单收益的样本标准差，不年化|无量或零分母无定义，后两者需 n+1 根，波动率 n≥2。窗口矩更新 O(1)。`indicator_weighted_precision`、`indicator_statistics`|
|价格和数量扩展，`indicators/price`、`volume`|[价格表](indicators-price.md) 覆盖动量、趋势、区间与震荡，包括共享口径的 TSI 和 SMI Ergodic。[量价表](indicators-volume.md) 给出方向、资金流与归一方法|各版本的窗口及缺测见注册表。新算法先比较批量、单步、断点恢复和极端量级。`price_momentum`、`price_trend`、`volume_indicators`|
|分钟 Paper，`domain/minute_strategy.py::factors,MinuteEvaluator`|各因子取 n+1 根，使用基点。`drawdown_bps` 为 `(末收/窗内峰收−1)×10000`，`rsi_bps` 为有限窗口涨幅和占绝对变化和的万分比，平盘为 5000。`slope_bps` 是相对均价的 OLS 每根斜率|窗口重算 O(n)，强制时段与缺口检查。价格突破、成交量比只看前 n 根基准，区间无宽度或 VWAP 分母为零返回缺测。与递推 Wilder 分开。`test_minute_strategy.py`、`test_minute_replay.py`|
|`domain/strategy_allocation.py::allocate` 与 `strategy_fee_search.py`，规则回放与目标|同优先级以有理数分配，在共享上限先耗尽处冻结，整数约束另算。`largest_fee_ratio_quantity`、`largest_cash_feasible_fee_total` 处理费率、分段和离散舍入|限制更新使用堆，工作量随请求与限制交点增长，费用可行域用取整和及二分，不能假设每笔取整后比例单调。`test_strategy_allocation.py`、`test_strategy_fee_regressions.py`|
|`domain/accounting.py::match_book`，账户核对|按标的、方向、乘数和时间处理成交，队列匹配现有批次，分摊费用和资金。`Match.net` 以已配对腿核算净额。持仓快照用于对账|依赖排序及匹配数，缺期初、汇率或归属证据不得补造盈利。与 [回测](portfolio-backtest.md)、[账户](accounts.md) 及 `test_account*.py` 对照|

取收盘 1、2、3，SMA(3)=2，EMA(3) 的下一个收盘为 5 时得到 3.5。三个相同收盘得到零标准差和未定义的 Wilder RSI。相同典型价零成交量不会给出可成交的 VWAP。

## 时点、分组和绩效

|入口与用途|算法与边界|复杂度及验证|
|---|---|---|
|`domain/research_factors.py::PointInTimeFactor`、`validate_factor_snapshot`|先按资产索引观测和成员版本。只读决策时点已公布的成员和得分。`observation_ts ≤ first_available_ts ≤ decision_ts`。未来目标期单存，预期形成后可先于实际值可见。预热不足、缺值和退市成分按冻结口径处理|建索引按历史排序。逐资产查可用记录，禁止跳过未知值找未来补齐。`test_factor_pit.py`、`test_research_factors.py`|
|`domain/research_stats.py::rank_correlation`|取成对可用值，平均秩处理并列，用两倍秩的整数协方差除以方差乘积平方根。少于两对或任一常量返回 `None`|O(A log A)，`test_factor_evaluation.py`。同分组顺序与 IC 并列规则分开处理|
|`domain/factor_evaluation.py::evaluate_factor`|对每窗每会话，标的当时得分与 1、5、20 个会话的前向简单收益做截面 Rank IC。禁止跨窗标签。冗余用同一时点本因子与同类得分的配对秩相关。报告有效对数、可评分覆盖及缺失|令同类数为 P，排序主项 O(T·(P+1)·A log A)，预先给定快照。`_quantile_weights` 按分数、资产代号排序，余数优先前组，人数不足留现金。`test_factor_evaluation.py`|
|`domain/factor_horizons.py::evaluate_factor`、`domain/factor_approvals.py`|本地评价可自选多个正整数会话期限。`h` 会话收益用同窗第 `i` 与第 `i+h` 期价格配对。人工审批仅核对登记时固定的一个期限及该截面的有效配对数。|额外 H 个期限的排序主项 O(T·H·A log A)。`test_factor_horizons.py`、`test_factor_approval_horizon.py`|
|`_portfolio_period`、`_drifted_weights`|等权组与当时有价格的合格成员等权基准分别从现金起算。换手 `Σ abs(目标权重−漂移后权重)`，费率 `换手×bp/10000`，费后 `(1+毛收益)(1−费率)−1`。单窗口末不虚构一次清仓|每期 O(A log A) 上界。缺持有资产的下一期价会中断收益及漂移链。费率耗尽权益拒绝。`test_factor_read.py` 复核读回|
|`domain/research_metrics.py::daily_risk_free,excess_returns` 及 `research_stats.sharpe_ratio`|相邻收盘简单收益减区间起点已发布的最近利率。有效年化转日 `(1+r)^(1/252)−1`，日频原值直用。Sharpe 为日超额均值除以样本标准差再乘 √252|发布排序后顺序对齐。少于两点、缺值或零方差不报告。显式无 RF 与有 RF 但缺发布记录分开。`test_research_metrics.py`、`test_research_precision.py`|
|`domain/research_windows.py::coverage_windows`、`domain/factor_analysis.py::analyze_factors`|按日历而非实际记录数核对覆盖，在完整窗口比较收益、回撤、超额和换手。French 因子时间序列回归按共同交易日对齐，统计库估计另列|窗口扫描按样本和窗口数增长。`statsmodels`、`scipy` 为锁定研究组，仅离线统计诊断。`test_research_windows.py`、`test_factor_analysis.py`|

## 事件、预测和修订

输入示例、上下界、模板标识与分段字段见 [研究输入字典](study-evidence.md#投影字典)。隔离运行器 `runtime/research/isolated_events.py` 与评价者都调用 `domain/event_trial.evaluate_events`。原始单条核验调用 `domain/event_windows.observation`。可见版本按证据选择，价格和信号留在不同时间列。

有成交价格的事件共用 [净额计算](../python/fertile_finance/domain/event_returns.py)。设入场价为 A，退出价为 B，方向为 d，整窗总成本为 c 个基点。先精确算出 `N = d × (B − A) − A × c / 10000`。仅 `N > 0` 命中，打平不命中。基准独立代入同一公式。最后用 `N / A` 给出净回报，按研究上下文取 34 位有效数字，同距取偶。单笔净额最多需 19 位整数和 36 位小数，后者来自价格 16 位、基点 16 位及单位换算 4 位。计算净额时若损失精度就中止。

例如正向从 `99.9999999999999999` 到 `100.9999999999999999`，成本 `100.0000000000000001` 基点。净额是 `1E-36`，净回报约 `1E-38`。先舍入价格比会掩盖正利润。同费率从 `10000` 到 `10100.0000000000000001` 恰好打平。

每段的 `mean_net_return` 取 `Σ(Nᵢ / Aᵢ) / n`，其中 n 是有效成交笔数。各笔按原始净额和入场价等权参与，均值最后才取 34 位。单笔显示值不参与聚合。例如费用 `7.0000000000000001` 基点，两笔做多分别从 `97.2434412272374133` 到 `103.5706307716630117`、从 `96.6796101291487950` 到 `90.5244579704550274`。逐笔显示的回报相加为零，实际均值为正，报告值是 `1.101915831071513440342514760699997E-37`。

`ReturnMean` 流式验证舍入结果。将每笔精确比例乘以 `S = 10^128` 后做整数除法，负数也向下取整。设整数商之和为 L，有非零余数的笔数为 k。精确均值落在 `[L / (nS), (L+k) / (nS)]`。两端按同距取偶舍入后相等，就确定了结果。若不同，按分母分组合并余数，用有理数还原总和再除以 `nS`。缩放位数不构成判零容差。

每段至多一百万笔。净额和入场价化为分数后，前者分母最多为 `10^36`，后者分子小于 `10^34`，所以单笔除数小于 `10^70`。最多保存 256 个不同除数的余数和，超过即只维护上下界，不再扩展分母表。若此时两端舍入不同，或复算后的非零均值超出回执三位指数范围，返回 `unresolved_mean` 并停止该次计算。无有效成交返回 `null`。独立有理数、精确打平、舍入中点及百万笔对照见[费用与均值回归](../tests/test_event_returns.py)。

[预测配对与滚动统计](../python/fertile_finance/domain/event_windows.py)在判断前保留精确值。价格最多 18 位整数、16 位小数。等宽基准比较 `2 × abs(close − center) ≤ high − low`，最多需要 35 位有效数字。收盘价落在任一端点都命中，超出半个最小单位也不命中。回撤按 `100 × spot ≤ 90 × peak` 归入深档，否则按 `100 × spot ≤ 95 × peak` 归入中档，余下归入浅档。乘积最多 36 位，避免先舍入比例。

概率 p 和二元结果 y 的损失 `(p − y)²` 位于 [0, 1]，至多 32 位小数。记每条基准损失减预测损失为 dᵢ。设有效观察数为 N，窗长为 L，完整窗数为 `W = max(0, N − L + 1)`。当 W > 0 时，从 1 开始编号的第 i 条出现在 `min(i, N − i + 1, L, W)` 个完整窗里。将每条 dᵢ 乘上这个次数后求和，再除以 `L × W` 即得 `score`。两项 Brier 均值各按 N 条等权计算，不能用它们的显示值相减代替滚动评分。

每次先把新的一项加入窗内总和，再减去滑出的一项。L 最多 252，移出前至多 253 项。每段至多一百万条，单项差的绝对值至多 1。两侧损失总和、各窗总和及所有完整窗的累计值，绝对值均小于 `10^9`，因此 9 位整数加 32 位小数足够。中间运算丢失精度即报错，最后的除法才取 34 位有效数字，同距取偶。非零滚动分数的绝对值至少为 `10^-32 / (252 × 10^6)`，在回执指数范围内。候选按回执里的验证分数比较，相等仍取短窗。

例如结果均为 0，前 52 条的预测与基准为 0 和 1，中间一条为 0 和 `10^-16`，后 52 条为 1 和 0。两条一窗时，对称部分抵消，中间一条参加两窗，得分为 `2 × 10^-32 / 208`，报告为 `9.615384615384615384615384615384615E-35`。[预测回归](../tests/test_event_predictions.py)按整数刻度和完整窗覆盖次数独立复算，另核对最大窗、百万条、舍入中点和非默认十进制环境。

|入口|计算方法与样本|边界及独立对照|
|---|---|---|
|`core/macro_event.visible_time`，`data_layer/macro_archive.MacroArchive.read`|锁定检查点后以来源、序列、指标和期间查询。`public` 以已核实可见时间比较，`recorded` 用可见和收录两者较晚者。不能用计划日期、目标期或行顺序作为首发|按索引筛选再核实版本。缺报停止前填，修订留历史。`test_macro*.py` 验证时区、重复、前后 1 ns 和回放。`historical_factors.load_fred` 仍只消费单一时点解析结果|
|`domain/macro_events.evaluate_surprise`、`runtime/research/macro_projection.join`|同一口径最早可证首报减严格在公开首报前已可见的预期。按初始时间和可见证据选预测，断报优先阻断。再选满足延迟的首个可交易点及达到窗宽后的首点。新闻按批准时点和标的独立核对|单一公告的版本与标记数为 M 时顺扫 O(M)。首报 3、事前 2 得 +1。事后共识、发行人冲突、单位不同、非点值或不齐的窗口不给分。`test_event_projection.py` 复验旧检查点不受后来修订影响|
|`domain/decision_window.decision_history,decision_signal`、`event_windows._decision_pair`|同源利率序列只纳入已公布的当次决定和事前可见的最后同指标记录。核实当次前值等于前次点值，方向为 −sign(当次−前次)。利率从 80 降到 79 基点为 +1。达到延迟后的首点至满窗后的首点，与基准共用价格和费用|单次编译扫至多 60,000 条记录，最多 32 个指标。缺口阻断前填，同纳秒两侧方向不一致、货币或单位不同、未变化均不计分。`test_distributed_evidence.py` 和 `test_event_projection.py` 对照乱序、上下界、迟到和归档重读|
|`post_pair`、`Window.add`|区间闭端点命中，基准同宽并居中于当时已知价格。概率组回撤 `1−spot/peak`，阈值 5%、10% 含下界。二元命中按 p≥0.5 判正，Brier 为 `(p−y)²`。共同失效计两个预测同时未命中的行|两种预测必须共用目标和样本。0.75 与 0.5 预测 y=1，分数依次为 0.0625 和 0.25。原帖及修订时间不合格拒绝，自报不计分。每条 O(1)|
|`european_value`、`_expiry`|T 为剩余纳秒除以一年 365 日的纳秒数，零股息，连续复利 r。`d1=[ln(S/K)+(r+σ²/2)T]/(σ√T)`、`d2=d1−σ√T`。s 为看涨 +1 或看跌 −1，价值 `s[SΦ(sd1)−K exp(−rT)Φ(sd2)]`。期权按 ask 买入，退出值为 `max(s(结算−K),0)`。基准按方向从标的现价到结算价，两者分别扣一次整窗费用|正态 CDF 用正项级数、对称性、14σ 尾截及 512 步上限，固定精度有界。一天、S=K=100、年化 IV=0.2、r=0 的欧式看涨约 0.41762995960262。超过盘口一跳、过期、倒挂、无深度均不能作为有效成交。此口径不验证多腿组合成交|
|`_prices`、`observation`|按精确净额判断方向命中。基准用相同成交点和摩擦。公告意外值的正负决定方向，零意外单列。盘中半小时按美东 11 点前、11 至 14 点前、14 点起分段。消息撤回单列|入场不早于决策加延迟，严格晚于决策。利润严格为正才算命中。离线编译端核验提前收市，隔离端不从互联网取日历。仅为给定数据带的描述性计算|
|`Window.result`、`best_event`|按决策时刻、引用排序。接纳首个有效区间后，起点早于上次终点的观察记重叠，首尾相接允许。方向差为两命中指示量之差，概率差为基准损失减预测损失。用 n 个有效观察滑窗求均值，再对全部完整窗等权平均。按验证段最大值、短窗优先冻结|每个候选时间 O(T)、滑窗内存 O(n)，流式读一个分片。各段重新预热。缺满窗得 `null`，无合法候选不揭示留出。滚动窗间仍相关，不报告显著性。`test_distributed_evidence.py` 同时核对超限、分片、退化、交易成本和延迟|

```bash
PYTHONPATH=python python -B -S - <<'PY'
from decimal import Decimal as D
from fertile_finance.domain.research_stats import rank_correlation
from fertile_finance.domain.event_windows import Window, Pair, european_value
assert rank_correlation([D(1), D(1)], [D(1), D(2)]) is None
w = Window(2)
w.add(1, 3, Pair(True, False, "original"))
w.add(2, 4, Pair(False, True, "original"))
w.add(3, 4, Pair(False, False, "original"))
assert w.result()["score"] == "0.5" and w.result()["joint_misses"] == 1
print(european_value(D(100), D(100), D(".2"), D(0), 86400000000000, "call"))
PY
```

指标名按分隔词、数字边界和常见申报标签核对。利率步长 `rate_steps` 和误差项 `epsilon` 不能仅凭三个字母判断为财报。`Q1EPS`、`EPSFY1`、`E.P.S.`、`diluted_eps` 和 `EarningsPerShareDiluted` 都需要发行人和财期等完整证据。明确的财报类别、发行人字段或 `USD/share` 等每股货币单位同样触发核对。投影与配对共用 [每股单位规则](../python/fertile_finance/core/macro_event.py)，例如 `EUR/share` 和 `USD per share`。财报的每股单位所指币种、单列的三位字母单位转为大写后必须与声明币种一致。利率复合单位按不区分大小写的词表检查可用性，保留原文和摘要。前后两期的单位文本即使只差一个字母的大小写也不合并。

## 搜索、冻结及只供诊断的算法

- **实际日线模板**。`domain/daily_ridge.py::fit` 用滞后 n 根、1 根的收益预测下一根收益。特征及目标按每百万份离散、半数取偶并裁到 ±1,000,000。两列无截距岭回归，`(XᵀX+10000·样本数·I)⁻¹Xᵀy`，对角线正则是每样本 1 bp 的平方。按历史成员构造 T×A 的样本，主要成本为成员排序和逐项整型积。最终估值用原价格，以最大候选窗共同预热。CPU 重算与授权设备的整数积对照，`winner` 取验证段 1 期 Rank IC 较高者，平手取短窗。
- **实际有界搜索**。`domain/research_search.freeze_round` 校验全部先前批次后再扩展。网格按序号等距，单点靠左取中。随机按种子无放回。Sobol 一维 Gray 码移位后离散去重。贝叶斯先以 Sobol 热身，再用一维指数核、相邻观测的条件矩与均值加两倍标准差，批内暂填均值。只接受有界的显式候选集，当前最多 12 个。普通排序 O(K log K)，贝叶斯逐次重估扫描候选，整轮重放成本随批次增长。`selection_diagnostics` 记录并列数、边界和试过的邻点，不能把未试的邻点插值当证据。
- **合成审计**。`domain/research_search_audit.py` 在不接触最终留出的开发分区做滚动训练和验证，按成本、延迟、基准和成员变动重算。`domain/research_search_statistics.py::excess_diagnostics,holm,cscv` 用折内循环块共享重采样位置。B 次采样按 O(BKT) 量级，Holm 将升序的 p 值乘剩余比较数再取累计最大并截到 1。CSCV 在偶数 F 折枚举 `C(F,F/2)` 个分割，验胜者在互补半区的表现，低于或等于中位数计入 PBO。退化、同质、缺完整矩阵或有效块不足时按各自条件不给出估计。见 [搜索对照](research-search.md) 和 `test_research_search*.py`。这些诊断未自动加入真实事件报告。
- **独立审批**。`FactorResearchCatalog.register` 首次登记时固定唯一的 `approval_horizon`，缺省及旧登记为 1 个会话。后两次晋级须提供同定义、同数据的样本外证据。验收期限为 `h` 时，决策和第 `h` 个后续会话都须在同一窗口内。进入可回测还要求至少一个截面在该期限有有效 IC 且配对超过九个。单资产事件模板没有截面 IC，不能越过该条件。见[评价和人工审核](factor-research.md#因子版本与状态)。

## 对照与故障定位

```bash
cargo test --locked -p finance-api --test indicators --test indicator_statistics
cargo test --locked -p finance-api --test indicator_recursive_precision --test indicator_rsi_precision --test indicator_weighted_precision
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_factor*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_research*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_distributed*.py'
```

先用独立小样核对单位、切点、日历、并列、标的覆盖和成本，之后再增加数据。指标越界保留最近完成状态并从同一版本重放。不要用不同价基修复精度或缺测。核对日历依赖的测试须在锁定环境执行。轻节点可单独验证上一节标准库小样，不能据此判定所有交易时段都可接单。
