# 在内部数据上验证一个想法

研究者提出能证伪的问题、输入域、中间步骤和判据。[统一研究入口](../python/fertile_finance/runtime/unified/__init__.py)负责取数、校验、计算、对照与留证。外部浏览仅用于形成思路。研究数据来自已审核、清洗和验证的 Drive 开发分区。研究进程不需要券商连接、网络凭据或独立留出权限。

首次使用先跑合成链路。以下命令在 Finance 根目录使用已安装研究依赖的解释器。它们在临时目录生成数据，不连接 Drive、托管平台或券商。

```sh
PYTHONPATH=python:tests python -B -m unittest -v \
  test_unified_data test_unified_ideas test_unified_forecasts test_unified_workflow
```

在隔离目录验证 Web 读取时，可生成含四个课题的合成工作区。以下命令只写新建的临时目录，使用本机控制器完成隔离的神经训练模拟，不投递真实补采、不启用信号。保持目录私有。

```sh
export FERTILE_LAB_ROOT="$(mktemp -d)/lab"
PYTHONPATH=python:tests python -B tests/unified_fixture.py --extended "$FERTILE_LAB_ROOT"
printf '{}\n' | PYTHONPATH=python python -B -m fertile_finance.runtime.strategy_lab studies
```

`dense-research` 覆盖两个源、9 个试验、两类搜索、21 和 121 行附表及可按试验读取的 1500 点净值曲线。合成主源允许展示基准，次源只参与计算。`minute-research` 演示稀疏分钟，主源没有展示许可，返回策略净值与阅读副本摘要。`late-observation` 演示仅事后观察，`network-explanation` 演示三类预测输出。读取时使用服务端返回的实际轮次摘要和序号。`test_unified_workflow.ExtendedWorkspace` 会经独立 Python 进程逐项校验，包含 9 条单独曲线及直接回测。`test_unified_workflow.DisplayPermissions` 核对本机与接收端的授权、撤回和旧轮次。所有数据与进度均为合成测试，授权状态与实际账户无关。

## 用一个数据域做一次试验

使用工作树外的绝对私有目录，权限 0700，文件 0600。示例域和标的是占位符，按实际审核清单替换。默认时钟为实际收录，日期按 UTC。同一域与标的存在日线和分钟线时，`ws.source` 可用 `frequency="1d"` 或 `frequency="1m"` 筛选。若仍有多版本，须指定原生版本或完整对象摘要。筛选结果不唯一、频率与摘要冲突都会停止解析。

```python
import os
from pathlib import Path
from fertile_finance.runtime.unified import Workspace, Idea, Evaluation, indicator, strategy

ws = Workspace(Path(os.environ["FERTILE_LAB_ROOT"]))
print(ws.datasets())
src = ws.source("examples/daily", "EXAMPLE", version="1")
print(ws.query(src).estimate())
print(ws.audit(src, require_cleaning=True))

idea = Idea(
    id="trend-control", title="趋势与波动",
    question="趋势能否在高波动后维持？",
    hypothesis="扣除波动后能减少高波动日的失误。",
    expected="分段对照扣费收益、入场次数和回撤。少交易本身不能证明预测有效。",
    data={"asset": src},
    steps=[indicator("trend", "return", "asset.close", period=10),
           indicator("risk", "volatility", "asset.close", period=10),
           indicator("net", "difference", "trend", "risk")],
    evaluate=Evaluation("net", horizons=(1, 5), folds=3, cost_bps="5",
        focus="过滤", costs=("0", "5", "10"),
        strategies=(strategy("过滤", {"net":"1"}, stop_loss="0.02"),
                    strategy("原始", {"trend":"1"}, stop_loss="0.02"))),
)
r = ws.test(idea)
print(r.round["data"], r.metrics["horizons"], r.compare("过滤", "原始", segments=3))
print(r.cost_table("原始"))
```

- [内置指标](../python/fertile_finance/domain/indicators.py)包括滞后、变化、收益、分位、波动、回撤、ATR、成交量加权、相关和线性组合。窗口按主源的 K 线计，部分指标还要读取一根起始价格。需要自定义计算时可用下文的 `expression` 或 `Step`。
- 首个数据源决定交易日历、价格与标签，也允许因子只依赖次源。`r.metrics` 包括覆盖、到期样本、相关性、五组表现、组合分数分组、扣费、分段和同日比较。`r.round["trials"]` 给出参数、漏斗、止损、净值、分组、回撤 P95、最大回撤、年化和夏普。原始因子分组按 `primary_factor` 指定，缺省为该方案首项。组合分组另看 `score_groups`。
- 默认用前 70% 收益期校准。指定 `validation_start` 可以固定首次验证结算日，`folds=2` 至 `8` 可按扩展窗口复测。连续市场日线默认年化 365，股票日线 252。验证期第一笔决策使用训练末根的收盘信号。预测试验没有调仓时，验证起点为首个独立预测信号日。日线给出适用的 `first_signal`、`first_settlement` 和 `first_target`。
- `r.series` 保存本机完整派生路径。中间变量可能包含原始价格，`r.intermediate` 只留内存。用 `ws.study(idea.id).result(1).recompute(idea)` 校验原声明、输入、日期后恢复。按名称比较可用 `r.compare(label, previous_label, other=previous, segments=2)`。配对检查输入版本、信号和结算日期。稀疏因子的均值检验和高低组差异区间按原始 K 线距离计算滞后，样本数只计有效配对。Bartlett HAC 近似区间未校正多次选择偏差，反复查看的开发样本只作探索。

### 试算前核对字段和日期

用 `ws.audit(src, require_cleaning=True)["verified_slice"]` 检查所选标的、日期、可见时钟和截止时点下的实际事件。复验只读取所需开发分区，不创建课题或补采申请。要单独检查一列，可在获准的观察用途下缩小字段范围。

```python
from dataclasses import replace
from fertile_finance.runtime.unified import EmptySlice

amount = replace(src, fields=("amount_notional",))
try:
    check = ws.audit(amount, require_cleaning=True, observations=True)
except EmptySlice:
    print("该范围和时钟下没有可见记录")
else:
    sample = check["verified_slice"]
    print(sample["field_counts"], sample["gap_summary"], sample["range_coverage"])
```

- `field_counts` 按规范列名统计选中的价格、数量、成交额、乘数、行权价、持仓量和数值列，不含身份或时钟元数据。`available` 计入真实零值，排除空值和带非 `bar` 缺口标志的记录。`missing` 等于 `rows - available`，其中 `null` 表示实际空值数。无缺口字段的对象按非空值计数。
- 需要同一条记录同时具备收盘价和成交额时，调用 `ws.audit(src, require_cleaning=True, coverage_fields=("close_px", "amount_notional"))`。切片中的 `joint_counts` 按声明顺序列出 `fields`，并统计同时可用的 `available` 和其余的 `missing`。各列可能在不同行缺失，不能用最小的单列计数推算交集。只接受源投影中不重复的规范数值列名，省略或传空序列时返回 `None`。统计不会扩展投影，也不会省略完整行情的时钟、日历和价格检查。跨源对齐后的信号要另行核对。
- `gap_summary` 是本次切片中各缺口标志的记录数。整个对象的汇总仍在 `ws.datasets()` 对应条目的 `gaps`，发布方的清洗总数仍在 `check["cleaning"]`。旧 SDK 缺少 `field_counts` 和 `range_coverage` 时，切片里的缺口汇总也可能采用整个对象的口径。
- `range_coverage` 将请求的 UTC 日期 `requested_start`、`requested_end` 与首末可见事件日期 `event_start`、`event_end` 比较。`starts_after_request` 和 `ends_before_request` 提示端点差异，周末或休市也可能出现差异。交易日历和完整行情检查见 `checks`，单列观察不能替代完整审核。
- 读完所选范围且无可见事件时抛出 `EmptySlice`，它是 `ValueError` 的子类。许可、时间、清洗凭据及分区完整性异常仍会中止复验。事件计数不保证足够的有效信号。实际信号覆盖要经过时效、主次源对齐和预热检查，再查看 `r.metrics["coverage"]`。

### 按交付回执复查期权

三源请求交付的期权链或希腊值使用完整期权根，例如 `option:TEMP:OPRA`。开发目录列出含到期日、行权价和权利方向的具体合约。对市场发布的 `dataset_options`，可以按回执重开同一根，也可以精确选择一份已列出的合约。使用回执中的域、日期和摘要。下面的 `item` 来自已核实的交付结果 `sources`。

```python
src = ws.source(item["domain"], item["instrument"], start=item["start"], end=item["end"],
                digest=item["digest"], frequency=item["frequency"])
print(ws.query(src).estimate())
# 确认许可和预算后，按原清洗凭据复验。
sample = ws.audit(src, observations=True, require_cleaning=True,
                  expected_cleaning=item["cleaning_sha256"])["verified_slice"]
```

仅匹配本机索引中同一发布对象下的完整根和场地。例如 SPX 不会选中 SPXW。缺少分区应先核对原交付范围，多版本仍需消歧。这里的事件数可能包含多个合约，不代表交易日数、可用信号或交易授权。

在 `ws.datasets()` 中按域和摘要查找该对象。目录的 `fields` 只列物理列。对已识别的市场期权事件，`option_dataset` 是产品名，`option_fields` 是从 `payload_json` 可以核对的候选数值。列目录无需读取分区，候选名不能保证本次有值。历史普通事件不推断产品。期权价格 `option_ohlc` 仍通过物理行情列和原有行情检查复验。市场期权单独审计也标记为 `observations_only`。

| 产品 | 除行权价 `strike` 外的候选数值 |
| --- | --- |
| `option_chain` | 仅行权价 |
| `option_oi` | 公布的 `open_interest` |
| `option_greeks`、`option_greeks_second_order` | `spot`、`gamma`、`iv`、`delta`、`theta`、`rho`、`vega`、`vanna`、`charm`、`vomma`、`veta`、`iv_error`、`bid`、`ask`。只有每日 `option_greeks` 支持 `volume` |
| `option_trade_quote` | `price`、`size`、`bid`、`ask`、`bid_size`、`ask_size`、`dealer`。报价必须严格早于成交，`dealer` 是估计值 |

```python
entry = next(d for d in ws.datasets()
             if d["domain"] == src.domain and d["digest"] == src.digest)
if "gamma" in entry.get("option_fields", ()):
    fields = ("gamma", "theta")
    sample = ws.audit(src, require_cleaning=True,
                      expected_cleaning=item["cleaning_sha256"],
                      coverage_fields=fields)["verified_slice"]
    print(sample["option_dataset"], sample["joint_counts"])
    events = ws.query(src).option_observations(fields)
```

源投影保留 `payload_json` 且同一对象的清洗凭据通过后，`field_counts` 默认核对该产品全部候选数值。用 `coverage_fields` 指定要在同一条合约记录上同时具备的数值。缺键与显式空值都计入 `missing`，只有显式空值计入 `null`，实际零值可用。缺少凭据或没有投影载荷时，不提供嵌套计数，显式请求这些数值会失败。

`option_observations(fields)` 再按原时钟、许可和分区读取，只返回指定数值和已投影的 `instrument_id`、`record_id`、`exchange_ts_ns`、`first_available_ts_ns`、`recorded_ts_ns`。默认保留全部身份与纳秒时钟。数值为 `Decimal`，空值为 `None`，未提供的键保持缺失。仅投影 `payload_json` 仍可核对数值，同刻多条记录需保留身份和时钟再对齐。不要把嵌套名填入 `Source.fields`。

## 多源因子、预测目标与持仓期

下例接续 `ws` 和 `src`。将占位域换成获准、已核验的次源。两个数据域可用独立原生版本。先核对每个源的时钟和有效覆盖。

```python
from dataclasses import replace
from fertile_finance.runtime.unified import Search, Step, expression

peer = ws.source("examples/peer", "PEER", version="1", max_age_days=3)
print(ws.audit(peer, require_cleaning=True))
pair = Idea(
    id="relative-move", title="跨市场相对变化",
    question="次源变化能否改善主标的风险判断？",
    hypothesis="次源相对变化越大，主标的未来波动越高。",
    expected="比较秩相关、扣费净收益和回撤，检查缺口与不足期数。",
    data={"asset": src, "peer": peer},
    steps=[
        indicator("r", "return", "asset.close", period=7),
        indicator("other", "return", "peer.close", period=7),
        expression("gap", ("sub", "other", ("mul", "r", "0.5")), unit="ratio"),
    ],
    evaluate=Evaluation(
        "gap", horizons=(2, 7, 13, 37), target="volatility",
        holding_bars=3, cost_bps="5", stop_loss="0.02", focus="短期",
        strategies=(strategy("短期", {"gap": "-1"}, holding_bars=2),
                    strategy("长期", {"gap": "-1"}, holding_bars=9)),
    ),
)
comparison = ws.test(pair)
print(comparison.metrics["target_horizons"]["7"])
print(comparison.metrics["horizons"]["7"])
print(comparison.compare("短期", "长期", segments=3))
print(comparison.metrics["trade_stats"])
```

- `expression` 接受有界嵌套列表或元组。叶子是字段、先前步骤或精确常数。支持 `add/sub/mul/div/min/max`、`abs/neg/log/sqrt`、`gt/ge/lt/le/eq`、`where` 和 `clip`。用 `("where", ("eq", "r", "0"), "0", ("div", "other", "r"))` 显式处理零除。上限为 16 层、256 个节点和 64 个不同输入。窗口由前置指标声明，声明式图可异机复算。
- 本机自由函数可写成 `Step("twist", lambda h: h["gap"][-1] - h["gap"][0], ["gap"], 4)`。只向函数交付声明的当前和过去窗口。禁止通过全局变量、文件或网络读取未来值。SDK 记录声明和函数摘要，无法为任意 Python 提供沙箱或证明其纯度。不要运行下载物、文档或模型提供的代码。任意函数不交接执行。数值用整数、普通十进制字符串或 `Decimal`，禁用浮点。
- `horizons` 一次声明 1 至 12 个期限，每个按 1 至 100000 根 K 线计。普通试验另给 1 期收益对照。信号收盘后，收益标签从下一根开盘到第 h 根收盘。尾部未到期数见 `unpriced_tail`。多期标签重叠，禁止把重叠收益连续复利。收益指标和逐个配对读 `metrics["horizons"]` 与 `series["labels_7"]`。
- `target` 默认 `"return"`，还可用 `"volatility"`（首根开收盘及其后相邻收盘的简单收益平方和开根，未年化）、`"adverse_excursion"`（相对下一开盘的最大不利跌幅，按最低价）、`"drawdown"`（从下一开盘起按收盘路径计算最大回撤）或本机 `target(bars)`。函数只收到未来 h 根只读 OHLC 字典组成的元组，值为 Decimal。它在信号图之外评价。非收益目标另读 `metrics["target_horizons"]` 和 `series["target_labels_7"]`，单位按目标解释。
- `holding_bars` 独立控制持有上限，取 1 至 100000。策略默认继承 `Evaluation` 设置，也可逐个覆盖。高值、低值与到期再入场对照沿用公共设置。下一开盘入场，不重叠加仓，逐根盯市，到期收盘或止损退出。止损跳空按更低的开盘价成交。开、平仓各扣一次单边费用。训练与验证各自末尾不足整个持有窗时不入场，止损可能提前退出也不放宽这一条件。凯利估计只用训练段完结样本。查看 `series["daily"]`、`metrics["trade_stats"]` 和 `r.equity(label)` 核对实际占用、止损、跳空、资金路径和剔除次数。

## 分开选择因子和策略参数

先声明目标与对照，再看验证段。以下独立例子复用上面的定义，保留相同因子方向。仅用因子搜索或仅用策略搜索都可以。

```python
factors = Search(
    space={"period.r": (2, 7, 13), "parameter.gap.0": ("0.25", "0.5", "1"),
           "horizon": (2, 7, 13)},
    method="bayes", seed=17, budget=16, objective="rank_ic", min_pairs=30)
rules = Search(
    space={"threshold": ("-0.01", "0", "0.01"), "holding_bars": (2, 7, 13),
           "stop_loss": ("0", "0.02")},
    method="bayes", seed=37, budget=12, objective="sharpe",
    min_trades=5, max_drawdown="0.3")
selection = replace(pair, id="relative-selection",
                    evaluate=replace(pair.evaluate, factor_search=factors, search=rules))
chosen = ws.test(selection)
fit = chosen.metrics["factor_search"]
print(fit["state"], fit["common_pairs"], fit["last_signal"])
if fit["selected"]:
    print(fit["selected"]["parameters"], fit["horizon"], fit["validation"])
    print(chosen.metrics["search"]["selected"])
    print(chosen.metrics["search"]["validation_metrics"])
```

- `Search` 提供 `grid`、`random` 和默认 `bayes`。默认预算 16、种子 17。离散空间最多 12 维、每维最多 256 个不同值，预算 1 至 1024 次，不重复抽取。网格按维度名排序并保持各维取值顺序。贝叶斯近似采用分类 TPE，预热后按训练高分组和其余样本的平滑概率比选点，每五次保留一次随机探索。相同输入、配置与种子可复现，分数并列取先测方案。没有全局最优保证。
- `factor_search` 只改所选因子的上游。`period.<步骤>` 调指标窗口，`parameter.<步骤>.<序号>` 调已有指标参数或表达式常数，序号从 0 起，表达式按从左到右深度优先计数。`lookback.<步骤>` 调本机函数窗口。`horizon` 指定预测期，未搜索期限时只用 `horizons` 首项。整个搜索固定同一 `target`。最长预热后对齐训练信号，按最长预测期统一截尾，信号不完整的候选不参与排名。默认至少 20 对，`min_pairs` 不低于 3。
- 因子目标为 `rank_ic`（默认）、`ic`、`abs_rank_ic`、`abs_ic` 或本机 `objective(pairs)`，每项是因子和目标两个 Decimal。只有胜出的定义与一个期限进入验证。不同期限的相关性可以比较，但经济含义与重叠程度不同。比较自定义分数前先确认量纲。没有合格因子时保存 `no_eligible`，不进入验证或交易。
- `search` 只选择 `focus` 或第一个命名策略的参数。没有命名策略会产生“参数搜索”方案。可调 `threshold`、`stop_loss`、`holding_bars`、与仓位方式相符的 `percent` 或 `amount`、与模式相符的 `weights.<因子>` 或 `gates.<因子>`。可加最少交易数和最大回撤约束。训练目标为 `sharpe`（默认）、`total_return`、`annual_return`、`max_drawdown`、`p95_drawdown`、`calmar` 或本机 `objective(metrics)`，例如 `lambda m: m["total_return"] - 2 * m["max_drawdown"]`。没有合格配置时仍检验登记过的原方案。
- 两类回调返回精确数字或 `None` 表示未定义。两个回撤目标默认最小化，其余默认最大化，可指定 `direction="min"` 或 `"max"`。顺序尝试、状态与训练分数见 `series["factor_search"]` 和 `series["search"]`。独立验证读 `metrics` 同名项。反复看过的验证区间不可再声称独立。每个示例结果都需单独复核。

## 分钟、缺口、事后观察与多标的

- `ws.source(domain, instrument, version=..., frequency="1m", start=..., end=...)` 按 UTC 日期选取分钟序列，`ws.query(src).sessions(minute=True)` 核对连续市场、美股实际交易时段或 CMES。分钟研究用每根 K 线计期，`validation_start` 可给 UTC 时间戳，`start_at`、`end_at` 和 `validation_start_at` 保留精确时刻。短样本年化会严重放大误差，超出精确表示范围时留空。
- 次源按主收盘时刻向后找可见版本。`max_age_days` 和 `max_age_seconds` 二选一，限制沿用旧值。默认只裁缺失的预热期，中段缺信号会报错。显式 `sparse=True` 保留主源日历，缺信号不入场，已持仓继续按价格管理。核对 `missing_signals`、`missing_labels` 和 `coverage`。该设置不能修复缺失的成交价。
- 同一次源有多列时，先选同一条当时可见的记录，再按各步骤声明的依赖判断缺失。例如在 `sparse=True` 下新增依赖成交额的对照，成交额缺失时仍可使用这条记录的收盘价。不会从旧记录补入成交额。过期或标记为缺口的记录对所有列失效。查看 `r.metrics["coverage"][别名]["field_counts"]` 或「次源字段覆盖」核对各列有效期数。`observations` 仍统计所有所选列都齐全的期数。
- 新的次源多列声明在 `evaluation` 固定 `secondary_missing="field"`。旧多列声明没有此标志，恢复未完成意向、重算中间值和复算已冻结候选时仍按原来的规则处理，任一所选列缺失则整行失效。复核旧轮再发起新轮可比较影响，不能把两种定义混在同一横截面。旧版 SDK 需要升级后才能复算新声明。
- 迟到和补录的历史只能在获准后用 `ws.audit(src, observations=True)`、`ws.mirror(..., observations=True)` 和 `Evaluation(..., observations=True)` 做事后观察。该模式按事件时间对齐截至时点可见的最新修订，不模拟交易、训练选参或生成交易候选。不得把事后观察称为当时可执行。
- `p = ws.panel({"left": idea_a, "right": idea_b, "other": idea_c})` 也接收本机原始 `Result`，按摘要重读。新声明各自保存轮次，课题与主标的须互异。使用相同固定图、目标、频率、时钟和期限。仅比较验证段信号、各中间收盘和结算时刻都匹配的窗口。读 `p["metrics"]["horizons"]["7"]` 看匹配、未匹配数与平均差异，读 `p["series"]["7"]` 查逐个截面。并列最高或最低值按组平均，至少三个标的才给横截面相关性。逐个复核 `p["results"]`。面板汇总只留本机，不合并交易。

自动跨轮对照见 `r.metrics["paired"]`。先核对主输入、可见时钟、信号和结算日，再配对三个固定对照。每个命名方案按名称和有序输入因子分别匹配，允许调整设置或变更方案排列。新增、移除或输入顺序不同的方案列在 `skipped` 和 Web 表格说明中。可用 `current_index` 和 `prior_index` 定位两轮的原试验。可配对只表示日历与对应关系已核对，仍须检查参数、因子版本和本轮改动。

若两轮各自至少有一个次源被读取多列，且两份冻结声明采用不同的缺值规则，配对结果会附带 `secondary_missing_change`。其中 `prior` 指对照轮，`current` 指本轮，`joint` 表示按整行判断，`field` 表示逐列判断。手动调用 `r.compare(label, reference, other=prior)` 以实际选中的两轮为准。单列扩为多列不会触发这项提示。即使两轮数据均完整，规则也可能不同。应先核对各列覆盖、缺失信号和入场分歧，再用同一规则复核策略差异。旧轮次的归档不变。

在获准阅读的 Web 副本中，查看「同日配对复核」说明。若预览未能展示这张表，规则变化会标在「附表展示范围」。未配对清单过长时，说明只列出能完整显示的条目和省略项数，原工作区保留完整的 `r.metrics["paired"]["skipped"]`。

### 按原方案核对缺失信号

在原工作区显式调用 `r.signal_gaps(label)`。名称取自 `r.metrics["labels"]`，可选固定对照或命名方案。SDK 复核原登记、当前许可和已留存路径，以原图、冻结选项和原先的可见时钟重新对齐输入。只复算声明中的信号，不执行交易、搜索、附表回调或写回。结果只返回计数，不含行情或逐日路径。

```python
r = ws.study(study_id).result(3)
gaps = r.signal_gaps("成交额变化")
if gaps["status"] == "checked":
    print(gaps["checked"], gaps["usable"], gaps["missing"])
    print(gaps["current_missing"], gaps["lookback_missing"], gaps["both_missing"])
    print(gaps["warmup"], gaps["unexplained"])
else:
    print(gaps["reason"])
```

- `checked` 计入所有验证时段，`usable` 表示方案所需的因子齐全。未通过门槛、已持仓、持有期越过边界或标签尚未到期都不会单独造成信号缺失。逐期按归档的 `signal_date` 核对 `missing_signal`。结算日相差一根 K 线，直接取复算序列最后若干项也会错位。
- `missing` 是以下五项之和。窗口尚未预热计入 `warmup`。已预热的窗口按所选方案依赖的全部上游步骤核对，仅当期不可用计入 `current_missing`，仅回看期不可用计入 `lookback_missing`，两者都有计入 `both_missing`。多个因子、多个字段或多个回看点同时缺失也只计一个时段。无法进一步归到输入窗口的计入 `unexplained`。原试验仍要求验证开始前已有完整的训练因子。
- 输入不可用按当时可见的版本、时效、缺口标记、空值和原声明的多列规则判断，不能由此断定源表某格为空。例如，成交额变化依赖当期和前一期。若只有前一期的成交额不可用，就计入仅回看期缺失。
- `status="unavailable"` 时只给原因。方案名不匹配为 `unknown_label`，缺失标志或合计与复算不符为 `signal_mismatch`。失权、输入或路径不完整、只接收到副本、事后观察以及计算依赖本机函数时都无法给出确切归因，不能按零缺失处理。只缺少附表函数时仍可核对。

### 验证日历复用与分折持仓空间

在原工作区打开已出结果的轮次。用 `r.validation_overlap()` 核对本课题更早的轮次，包含结论被否决的试验。需要纳入其他课题时，在 `others` 列表中明确给出同工作区更早登记的结果。只核对已留存的验证路径，不重跑试验、不加载额外附表、不拼接收益，不改变 `r.compare` 的严格配对要求。

```python
r = ws.study(study_id).result()
check = r.validation_overlap(others=[ws.study(other_id).result(1)])
print(check["status"], check["checked"], check["excluded"])
print(check["sessions"], check["horizons"].get("7"))
for fold in r.fold_capacity()["folds"]:
    for trial in fold["strategies"]:
        if not trial["fits"]:
            print(fold["start"], fold["periods"], trial["label"], trial["holding_bars"])
```

- 每轮按归档声明复核全部输入和当前许可。主数据须为同一标的、版本、摘要、频率、可见时钟及截止时点。允许移动样本边界。重复指定同一轮只计一次。接收副本、事后观察、缺失路径、旧归档缺少完整信号时点或失权等情况均不能确认重叠。
- `sessions` 按信号和结算时点成对去重。未评分、未成交和持仓被边界拦截的日期仍在验证日历中。`horizons` 只列实际评估的期限，按信号和到期时点另算，去掉尾端尚未到期的窗口。`scored` 和 `missing` 分别是本轮已评分和缺分的成熟窗口数。历史轮次没有评估该期限或缺少完整的到期证据时，该期限单独标明缺口。
- `current` 是本轮窗口数，`prior_total` 和 `prior_unique` 分别是已核对历史的总数和去重数，`seen` 与 `unseen` 只回答本轮有多少窗口在指定历史中出现过或没出现过。例如三轮各 42 期且日期相同，历史总数为 126，去重后仍为 42。未见不能证明样本独立，也无法排除在其他课题、训练或选参中使用过这些时段。
- 顶层 `status` 描述结算日历，每个期限有自己的状态。`checked` 表示所选历史可核对，`partial` 表示仅核对了一部分，此时只列已确认的正数重叠，`unseen` 为空。`no_history` 表示未指定或没有更早轮次，`unavailable` 表示证据不足。用 `reason` 或 `excluded` 看原因。遇到 `permission_denied` 先核对许可，`source_unavailable` 表示原始输入无法定位。空值不表示零重叠。
- `r.fold_capacity()` 按原有扩展窗口的首末结算时点核对每折实际期数 `periods`。每个方案保留当时的持有期 `holding_bars` 和成交数 `trades`。`possible_starts` 只计算能在折内完成整笔持仓的起点数，尚未考虑信号、资金和已持仓约束。14 期的折放不下 15 期持仓，此时 `fits=False`。若 `fits=True` 但零成交，还须检查入场条件。未做分折或证据不足时返回 `status="unavailable"` 和原因。

### 同日费率对照与极端交易日

`Evaluation.focus` 指定主方案名称。省略时选第一个自定义方案，没有自定义方案时选高值入场。一次 `ws.test(idea)` 复用成本敏感性试算，按每档单边基点对所有方案执行完整模拟，含止损、仓位、费用和资金路径。各方案原先单独设置的费用只在这组对照里统一。选定对照前写明证伪条件。

- `r.cost_table()` 返回各档的主方案与全部对照。`r.cost_table("原始")` 只返回对该方案的比较。每行有双方的累计净收益、同日日均净收益差、样本数和滞后 5 期的 HAC 近似 95% 区间。方向始终是主方案减对照。样本过短时界限为空。旧轮次没有记录费率配对时需明确复测。
- `row["extremes"]["largest"]` 按日差绝对值降序列出前五个结算日，同值按时间先后。每项保留信号日、带符号的日差及它对全段日均差的贡献。`row["extremes"]["without"]["3"]` 表示去除前三天后剩余日期的日均差。也能去除 1 天或 5 天。没有剩余观测时返回空值。`r.compare(...)` 对跨轮和模型调仓路径提供相同的极端日检查。
- 剔除只改变统计样本，历史入场与资金路径保持原样。此诊断用于寻找反例，无法证明择时能力。查看 Web 的「不同成本下的同日收益差」即可复核。若自定义证据已用满 24 项，完整配对数据仍在本机 SDK 中。导出的摘要不含逐日价格和模型权重。

## 完整结果与附表

内置表的信号依赖和步骤输入超过 512 字时，按完整字段名分行，读同一别名或步骤的连续行即可还原顺序。自动生成的指标说明过长时，按序号在「指标参数表」中查完整参数。两处都沿用附表的预览上限，全部行可在原工作区用 `r.appendix` 读取。自定义说明和文本格仍须遵守长度限制。

SDK 先保存指标与完整派生序列，原子提交轮次，再调用可选的展示函数。单个回调失败会在 `r.metrics["presentation"]["failures"]` 记下位置，不保存错误原文或原始行情，不计为计算失败。渲染被中断时，重新打开 `r = ws.study(idea.id).result()`，按待复核轮次处理。超过单块容量的私有结果按 4 MiB 分块，校验各块、顺序、总字节与整份摘要。旧版单块仍可读。

```python
from fertile_finance.runtime.unified import exhibit
from dataclasses import replace

def extra(metrics, series):
    return exhibit(title="每日影响", description="对照同日的策略回报。", kind="table",
                   columns=[("日期", "date"), ("回报", "percent")],
                   rows=[[x["date"], x["net_return"]] for x in series["daily"][0]])

r = ws.test(replace(idea, id="trend-appendix", evaluate=replace(idea.evaluate, reports=(extra,))))
page = r.appendix(0, offset=120, limit=120)
views = r.preview()
```

回调返回单张表或列表。21 行可全显，121 行保留完整私有表，列宽或体积超限时报告缩减。也可在回调外用 `appendix(...)` 构造长表传给 `run.run(exhibits=[...])`。自定义表在前，标准表随后。完整有效表在私有工作区，交接预览最多 24 项、每项最多 120 行 10 列，按字节预算进一步缩减。线图和条形图保留两端等距采样。表过长、过宽、多表或回调故障时有独立提示。只传已核准的派生数据，带原始行情的中间函数结果不得作为附表。

`r.render(extra)` 只生成本机结果。要在复核前补交表，用 `r.attach(extra)` 写入新展示修订。依赖临时中间值时先用同一声明 `r.recompute(idea)`。已复核结果不能改写，`r.preview()` 可在本机按保存的附表重建受限视图。直接调用 `exhibit` 仍校验单个发布展项的边界。

实验室净值覆盖训练和验证，首个收盘从零开始，基准为同一起点买入持有的累计毛收益。直接回测读 `LabResult.equity_curve`，研究试验读 `LabTrial.curve` 和 `result.validation_start`。两份曲线同时存在时必须相同。旧轮次无分界信息时仍按验证期路径解释。每条阅读曲线最多 1500 点，多策略超预算时按实际大小缩减，保留首尾及切点两侧并注明原始点数和显示点数。`r.equity(label)` 读完整本机路径。`r.equity(label, limit=1500)` 读单条增强曲线。

### 基准展示与证据核验

逐点 `benchmark_return` 能还原主源的相对收盘价。持有者登录后在策略实验室查看研究轮次或回测时，[本机读桥](../python/fertile_finance/runtime/strategy_lab.py)按用途分别核验权限。游客无权读取实验室。浏览、复核和交接都不会新增许可。

| 用途 | 核验与读取结果 |
| --- | --- |
| 本机研究 | 原工作区凭有效的 `derive_allowed` 计算，按原输入重新核验后用 `r.equity` 读取完整路径。复核、重放和交接使用原始证据。 |
| 私有交接 | 发送和接收双方核对每项输入的固定引用、开发分区、清单和有效跨机许可。增强曲线另行审批，接收方读取时仍按本机发布状态核对原交接包与输入。 |
| 持有者展示 | `studies`、`ws.studies()`、`study-curve` 与直接回测使用阅读副本。所有相关输入须可复核并仍获准计算。仅实际提供基准收盘价的主源还须有当前 `display_allowed`。主源按原声明与窗口核对，接收端按原包内的数据域、版本、摘要、标的、时钟、字段、频率和覆盖期定位，不能按别名排序或借用当前绑定。 |

仅缺少展示许可时，所有曲线副本都省略 `benchmark_return`，保留日期或分钟时间戳、精确策略收益、回撤和验证起点。旧面板没有可核验的展示授权时也按此处理。输入过期、撤销、缺失或无法核验时，历史摘要仍可读，继续保留复核文字、反馈、原关联和策略净值，停止读取增强曲线及基于失效输入的新计算。丢失增强文件不影响原摘要。离线副本只能反映本机已同步的状态。

[轮次读取](../python/fertile_finance/runtime/unified/ledger.py)先按原文验证 `digest`，[增强读取](../python/fertile_finance/runtime/unified/curves.py)还核对 `curve_digest`、原预览点和验证边界。实际省略基准时，返回的轮次或增强响应各自附加 `projection_digest`。按 [lab_files.encode](../python/fertile_finance/runtime/lab_files.py) 将该对象仅去掉 `projection_digest`，保留原始 `digest`、`curve_digest` 等全部字段，以排序键、紧凑 UTF-8 JSON 和末尾换行计算 SHA-256，取 64 位小写十六进制。原摘要、父轮链接、试验索引和跳转参数始终指向原证据。阅读副本不能再作交接原件，也不能作为授权依据。获准原件与原本就无基准的旧轮次沿用原有核验。读者更新时应丢弃旧的明文基准，按本次响应核对摘要及明细，无法核对则退回当前摘要。

## 复核、修改和恢复

研究者决定保留、拒用、证据不足或改动一个条件，填写发现、反例、下一步，分别记录实际观察到的框架与数据问题。确认无问题时写具体检查项。发现问题用 `issue(观察, 影响, 后续行动, blocked=True或False)`，任一阻断不允许保留。

```python
r.review(verdict=decision, finding=finding, counterexample=counterexample,
         next_step=next_step, framework=tool_checks, data=source_checks)
```

用 `dataclasses.replace` 更新原声明的假设、预期与 `change`，再调用 `ws.test`。保持问题与文档版本，下一轮会引用前一轮摘要。先检查 `ws.recoverable()`。待计算时按原声明恢复或用 `study.abort` 说明原因、反例、下一步和两项反馈。待复核时直接读 `study.result()`，避免重复拟合。登记前的输入校验错误不会进入执行失败计数，也应写入下轮反馈。

### 首次登记与失败恢复

首次调用 `ws.test(idea)` 或 `ws.plan_neural` 时，SDK 先核对声明和数据，再一起发布课题表头与首轮意向。错误版本、主源时钟与基础窗口不兼容、假设为空或训练场地不支持时，修正后可沿用编号并修改题名。明确调用 `ws.study(id, title=..., question=...)` 会立即保留表头。已有表头、待办和历史轮不能被覆盖。预检期间其他操作改变了课题时，先重读待办。

固定步骤按声明的回看长度和依赖关系预检可用行数上限。实际信号的预热、次源对齐、搜索共同窗口、回调、拟合和评分均在登记后执行。执行故障保留原意向和失败记录。训练登记已存在但请求索引写入中断时，重提完全相同的声明可找回原意向。已有材料冲突、出现旧对象却找不到账本指针时，保留现场交由操作者核查。

### 从本机原始声明继续

只有登记研究的私有工作区保有原始声明和完整路径。先确认数据许可、研究任务锁和原有处理范围。读取、恢复和重建中间值均不创建新意向、不重新搜索或训练，不产生候选授权。

```python
from dataclasses import replace

s = ws.study(study_id)
plan = s.declaration(1)                 # 原始登记，含输入固定版本和搜索范围
prior = s.result(1)
chosen = prior.metrics.get("factor_search", {}).get("selected")
values = prior.recompute()             # 按已选参数和原对齐日期重建，只留在内存
base = s.idea(1)                       # 本例全部使用内置计算
variant = replace(base, change="只改变默认持有期",
                  evaluate=replace(base.evaluate, holding_bars=3))
```

- `s.declaration()`、`s.idea()` 默认选择最近完成的轮次，含待评议、拒用和证据不足的历史。先看 `s.status()`。已登记但未完成时单独用 `pending=True`，不能同时给轮号。撤回的轮次可核对声明，没有可复算的完成结果。只接收交接文件时，声明只含数据引用和样本描述。比较、预测和交接登记都不能转换成 `Idea`。
- `plan["graph"]` 是原设计。训练胜者见 `prior.metrics` 和适用时的 `prior.series["frozen_graph"]`。读回会重新检查登记、父轮、固定输入、清洗凭据和许可。观察用途、旧缺值处理、真实输入与模型仍须在执行时通过完整复核。复算与中断续跑沿用原缺值处理。恢复出的设计作为新轮提交时采用当期规则。
- 原图有本机函数时，按登记的算法摘要提供自己的原函数，例如 `s.idea(1, functions={key: original_step})`。步骤用 `algorithm`，本机目标和评分用 `local`，附表用 `reports` 中的指纹。未提供或指纹不符即停止。不会从记录加载代码。指纹不能保证外部依赖和运行环境一致。
- `prior.recompute(functions=...)` 只重建中间值，不需要附表回调，不改写已有报告。也可显式传入原声明 `prior.recompute(original_idea)`。只有派生新设计且明确舍弃旧附表时用 `s.idea(1, omit_reports=True)`，不能借此更改中断的登记。历史中没有可核验指纹的附表不能按函数表找回。
- 恢复的是已解析的 `Source`。加列需显式核对字段投影和许可。检查 `plan_digests`、`transfer_requests` 是否仍适用，不能将旧引用当作新批准。

#### 调整共同参数前核对继承

本机新登记的 Idea 在私有意向中保留三项共同参数的来源和原费用梯度。意向摘要包含这些依据，作用域仍按生效计算图和原输入核验。重开后用 `s.evaluation_defaults(1)` 核对，未决意向用 `s.evaluation_defaults(pending=True)`。读取沿用原声明的权限和版本检查，不运行回调。交接副本不含这些信息。

- `strategies` 中每个命名方案的 `inherited` 列出随公共设置变化的字段，包括 `cost_bps`、`stop_loss` 和 `percent`。未列出的逐项设置保持原值，即使它与当时公共值相同。核对持有期时仍看方案的 `holding_bars`。
- `costs` 为空列表表示自动生成费用档位，非空表示原先明确给出的档位。两者都另计当前费用并去重。首轮费用为 5 时，自动、明确给出 0 和 10、明确给出 0、5 和 10，效果完全相同。改为 12 后分别得到 0/12/24、0/10/12 和 0/5/10/12。
- 返回 `None` 表示旧登记没有此依据。`s.idea(1)` 保留原生效的方案设置和原有梯度恢复规则。旧记录已包含 11 档时按原约定从中取出当前费用再重建 10 档。无法由旧值相等判断继承，须找到原 Idea 或明确重设各个方案和档位。历史不会自动补写。

```python
from dataclasses import replace

defaults = s.evaluation_defaults(1)
if defaults is None:
    raise ValueError("先核对旧声明中各方案的参数来源和压力梯度")
base = s.idea(1)
edited = replace(base.evaluate, cost_bps="12", percent="0.5")
preview = edited.spec()  # 看 costs 以及各 strategies 中的 settings，尚未登记
variant = replace(base, change="统一调整费用与仓位", evaluate=edited)
```

派生前先评议上一轮。中断后按原意向恢复，不能把继承改为明示或改动原梯度，即使当前生效值相同。训练搜索仍核对原声明，胜者和各试验的实际参数另查结果。
- 确认前一轮已复核、没有未决登记、假设和预算仍适用，才显式调用 `ws.test(variant)`。这会登记新一轮，包含搜索时会按新声明再次运行。相同开发样本的重复验证不增加独立证据。

## 神经网络和调仓

### 登记前核对训练规模

在私有开发镜像用同一份参数调用 `ws.preview_neural` 和 `ws.plan_neural`。预览读取获准的日线，核对声明、数据、窗口和已有待办，返回与相同条件下 `plan.estimate` 一致的字典。它不创建课题、意向、会话、审批或回执，也不拟合模型。两个方法的帮助列出相同的声明参数。正式登记会再次校验。恢复原意向时须保留原先声明的 `plan_digests` 和 `transfer_requests`，旧版缺少的自动关联不会补写。以下示例沿用上文已审核的 `src`。

```python
options = dict(
    id="volatility-check", title="波动率误差", question="能否降低预测误差？",
    hypothesis="短期波动有持续性", expected="独立评分期的绝对误差下降",
    method="与历史均值比较", change="首次对照", target="volatility",
    train_bars=86, purge_bars=5, validation_bars=30, horizon=5,
    warmup=8, hidden_dims=(4, 3, 2, 1, 5), epochs=2, venue="local_worker",
)
estimate = ws.preview_neural(src, **options)
print(estimate)
```

- `source_ref` 保留输入清单的原始版本。核对 `instrument`、`clock`、`frequency` 和实际可见的 `observations`。`rows`、`bytes`、`recommended_venue` 是数据分区扫描估计与建议，不能作为训练场地或授权依据。
- `train_start` 至 `train_end` 为训练窗口，隔开 `purge_bars` 后是 `selection_start` 至 `selection_end`。`training_samples` 和 `selection_samples` 分别计入可训练、可选模的样本。选模使用 Huber 损失。独立评分从 `first_signal` 到 `last_scored_signal`，到期日在 `first_target` 至 `last_outcome` 之间。`scoring_samples` 不含末尾 `unpriced_tail` 个未到期信号。
- `candidate_epochs` 为候选数乘每个候选的训练轮数。`training_scale` 将[逐候选规模](../python/fertile_finance/domain/hosted_neural.py)相加，等于 `prefix * sum(hidden_dims) * epochs`。示例前缀 121 根，5 个宽度共 10 轮，规模 3630。它不估计秒数、费用或实际重试次数。
- 两种场地的 `execution_scope` 都是 `local_cpu`。`local_worker` 无委托分片。改用 `venue="simulated_colab"` 可在登记前核对演练的 `shard_count`，示例为 4 片。`requires_operator_confirmation` 提醒研究员在登记后等待操作者确认。

决定继续时调用 `plan = ws.plan_neural(src, **options)`。已登记的任务用 `ws.neural_status(plan.key)` 核对进度，预览不能证明审批、回执或执行是否就绪。核对后用 `ws.test_neural(plan.key)`。候选排序与后续评分分开，基准只利用已完全到期的目标。技术门槛通过不代表交易有价值。

| 研究问题 | 内部入口 |
| --- | --- |
| 预测收益、实现波动或最大回撤 | `target` 指定 `forecast_return`、`volatility`、`drawdown` 或元组。看 `metrics["targets"]` 的全段与前后半段误差和未到期数 |
| 影响分数、敞口、入场 | `effects` 分别用 `score` 乘系数、`risk_cap` 在超限时乘以限额除以预测、`risk_filter` 在预测严格超过限额时否决。对照网络、简单基准、每日入场与现金，零交易单列 |
| 固定模型，只改费用或风险设置 | 完成复核后 `ws.replay_neural(study_id, number, hypothesis=..., method=..., change=..., expected=..., cost_bps="0")`。不拟合。可用于解释被拒方案，不能据此激活 |
| 复用预测作中间变量 | 把 `ws.forecast(study_id, number, "volatility", name="risk")` 放进 `Idea.steps`。历史对照另设 `component="baseline"`。同一主源、区间和时钟，按信号日复用选择段之后的预测，不向因子提供未来实测、误差或退出日。拒用、阻断、撤销及仅接收摘要的模型不可复用 |

`r.metrics["candidate_scores"]` 记录本机重新选模时每个候选宽度及其训练、选择损失。只有真实的托管模拟计划才自动关联其规范 `plan_digests`。轮次 `models` 中提供具有来源证明的可选读数，原始网络、行情和账户权限不随摘要转移。

- `loss_curve` 是每轮更新后按原始单位计算的 Huber 损失，阈值为一个百分点。`validation_loss` 来自选择段。训练不访问该段，验真时按原始 CPU 步骤确定性复算，并校对最终权重和损失。
- `feature_importance` 是逐个将输入替换为训练均值后，独立评分段各输出平均绝对误差的增量。正值表示该项被移除后误差增大。相关输入可能相互替代，贡献不能解释为因果关系。
- `calibration_bins` 按输出分别在独立评分段的已到期预测中分组。按预测值从小到大，最多 20 组，相同预测值留在同组，常量只给一组。数值为该组预测和实测的原单位均值，不假设它们是概率。
- 重用模型不重新拟合。旧版没有这些证据时保持缺省。活动模型汇总随每页重复，超过 384 KiB 时可省略扩展序列，详情看对应的训练课题。新模型使用固定版本和内容摘要作 `model_artifact` 引用，旧版非标准版本继续使用原标识。

本机默认 `local_worker`。显式 `simulated_colab` 等待操作者本机执行并验证回执。真实托管另走[生产机受控任务](hosted-neural.md)，只有预算和许可符合的较大计算才申请。试算不会自动提交托管任务、选择交易策略或批准订单。

### 按登记查询神经网络进度

研究员在登记时的私有开发工作区调用 `ws.neural_status(plan.key)`。遗失登记摘要时，可从 `ws.study(id).status()["intent"]` 找回当前待办。已复核的历史轮应保留原 `plan.key`，用它查原轮。命令行也能读同一状态。

```sh
python -I -B -m fertile_finance.runtime.unified \
  --root "$FERTILE_LAB_ROOT" neural-status "$INTENT_SHA256"
```

返回的 `scope=local_workspace` 限于本机。核对 `id`、`number`、`intent`、`venue`、`failure_count`、`state` 和 `next_step`。模拟时 `plan_digest` 是本机 v4 计划摘要，纯本机训练没有该摘要。意向、计划和轮次摘要不可互换。

| `state` | 研究员下一步 |
|---|---|
| `local_ready` | 按原意向调用 `ws.test_neural(plan.key)` 在本机训练或完成冻结回放 |
| `awaiting_receipt` | 尚无本机模拟回执，向操作者核对原意向及[演练步骤](colab-research.md#演练一次研究委托) |
| `receipt_ready` | 原计划、许可、审批、模型、所有分片和正常释放证明已核对，调用 `ws.test_neural(plan.key)` 做本地评估 |
| `review`、`reviewed` | 按返回的 `digest` 和 `verdict` 核对该轮。用 `ws.study(id).result(number)` 重读结果，前者还需复核 |
| `aborted`、`expired` | 原意向已撤回或计划已过期，停止重试，复核原记录 |
| `interrupted` | 有失败记录且缺少可接收的回执，先读 `study.pending()` 核对原因，按原意向恢复或撤回。后续收到有效回执时保留失败次数 |
| `unverified` | 工作区忙或会话日志尚未归并，稍后重查。此时无法判断执行成败 |
| `invalid_evidence` | 登记、许可或证据核对失败，请操作者查原件，禁止清除凭证强制重跑 |

查询不发起会话、不消费回执、不训练或评分，也不返回输入、权重或文件路径。它核对已保存的证明，实际评估仍会重新检查数据。模拟完成与正式研究采信分别核实。真实托管另按[投递托管计算](colab-research.md#投递托管计算)核验，不能把已登记队列或模拟回执当成远端计算。

## 取数与跨机交接

1. 发布方在开发区发布含原生索引、清单和压缩分区的已验证对象，可用 `publish_cleaning` 附输入摘要、规则、剔除原因与计数。操作者将 `RcloneScopedDriveTransport` 限定到获准的 `research/development` 文件夹。用 `remote = Workspace(root, transport=transport)` 和 `remote.source(...)` 选定精确对象，在本机 `ws.mirror(transport, [source], require_cleaning=True)`。传输前用 `ws.estimate_mirror(transport, [source])` 核对分区并集。`transfer_bytes` 是扣除已缓存分区后的压缩载荷，`scan_bytes` 是本次切片涉及的分区总字节，`full_object_bytes` 是去重后整对象大小。元数据、清洗凭据和索引另计。只传与时间和标的相交的分区，缓存命中仍校验字节、清单、许可和行数。先在临时目录验收，再合并写入本地索引。分批同步后，`datasets()` 的 `partial`、`partitions` 与 `object_partitions` 标明可用范围，缺任一需要的分区会停止查询。离线副本无法感知远端撤回，交接前须重新核实当前发布状态。
2. `q.estimate()` 中行数是候选分区扫描上限，超过 50 万行或 128 MiB 结合许可建议托管或缩小范围。`ws.audit(source)` 的 `verified_slice` 为实际切片，区别于发布方全量清洗计数。新数据优先使用 `recorded`。仅有获准的历史假设时才选 `public`。补录、仅研究数据和模拟模型不能用来打开信号。
3. `ws.export_round(id, number)` 在私有 `study-outbox` 生成有序的复核记录。经审核后，操作者把该记录按批准摘要放到接收方 `study-inbox/<sha>.json`。接收方先镜像所需数据，再用 `ws.receive_round(sha)` 校验每个主次源、许可、摘要、结构、父轮次和顺序。相同记录可重试。原件可能含受限的相对价格路径，只能在获准的私有工作区之间交接。浏览器仅接收[按当前许可核验的副本](#基准展示与证据核验)。交接包不携带原始行情分区、权重、Python、交易开关或完整私有序列库。
4. `ws.propose(id, number, label=..., strategy_id=..., version=..., title=...)` 为已保留的单源内置日线规则生成候选，按引用保存公式和参数。操作者单独审核并通过 Agent 的 `strategy_registry.py include-recipe` 和 `project` 更新主机目录。任意回调不会被解释执行。已核验的冻结模型可由操作者经 [models](../python/fertile_finance/runtime/unified/models.py) 登记再明确映射到特征或风险控制。
5. 主机用 `ws.stage_binding(source, strategies=[strategy_id], approved_recipes=[sha])` 预览待绑定的数据域、公式、模型和配置，默认禁用信号。复核摘要后用 `ws.apply_binding("bind", request_sha)`。既有锁、持仓或待对账须先处理。目录或版本变化会拒绝旧请求。相同行情前缀只追加新会话用 `ws.stage_extension(source)` 和 `"extend"`，修订、换源、回退要重新研究。已绑定目录也可用 `study.register(ws.active_query(), trials=[ws.trial(strategy_id)], ...)` 对照同一 Web 回测。
6. Web 管理员看研究、调参并重新回测。回测最优、选用参数、交易授权各有边界。研究摘要不会自动导入可执行配置。实验室列出持有者已选定的精确回测版本。不同标的分别保留核准来源和已审核的追加记录。同一标的重新登记会撤销该标的旧范围，切换其他标的不会替换已绑定的输入。持有者在[账户绑定](subaccount-execution.md)中选择版本，Paper 与 Live 按相同输入和参数计算目标，各自检查场所、合约、行情、账户开关与授权。详见[信号与执行](strategy-lab.md)。

有 `curve_digest` 时，先接收已复核的原轮次，再从原工作区用 `ws.export_curve(id, number, trial)` 按零起始试验索引逐条导出。操作者另行批准后将 `study-outbox/<name>` 放入另一私有工作区的 `study-inbox/<sha256>.json`，再调用 `ws.receive_curve(sha256)`。持有者按课题、轮次、整轮摘要和试验索引读取。原轮、许可、试验标签、内容或分界不一致均拒绝增强证据。未交接时仍可读原摘要。该流程只增加阅读证据。

对保留的多源、表达式、自定义持仓、分钟、调参等声明式试验，`ws.propose(...)` 产生 `research-replay.v1`。也可显式加 `replay=True`。只冻结入选定义和设置，不移交搜索函数。操作者核验并复制 `compiled/<sha256>.json` 到另一私有工作区，按相同固定输入镜像，调用 `ws.replay_candidate(sha256)`。SDK 核对当前许可、步骤、配置、完整路径和指标，成功后另存 `replayed/<sha256>.json`。复现回执只供复核，不能交给 `include-recipe`，也不会启动执行。需要用于账户的声明须在目标机独立批准摘要，重新核对可见时钟、每个来源与路径。通过后才列入[账户选择](subaccount-execution.md)，仍须持有者明确绑定并另行授权。课题可另用 `plan_digests`、`transfer_requests` 数组引用实际的计划或数据请求摘要，每项为裸 64 位小写十六进制，不改变原计划。

安装版操作命令以 `python -I -B -m fertile_finance.runtime.unified --root "$FERTILE_LAB_ROOT"` 开头。只读子命令为 `datasets`、`studies`、`study ID`、`recoverable`、`pending ID`、`neural-status KEY`。操作者可用 `replay-candidate --approved-sha256 SHA` 在目标机独立复算冻结声明。成功时核对回执摘要和 `eligible_for_approval`，审批、撤销与受限错误码见[账户操作说明](subaccount-execution.md)。其余受管命令包括 `export-round ID N`、`receive-round --approved-sha256 SHA`、`export-curve ID N TRIAL`、`receive-curve --approved-sha256 SHA`、`bind --approved-sha256 SHA` 或 `extend --approved-sha256 SHA`。模拟须显式 `simulate-neural KEY --confirm-local-simulation`。私有工作区的写权限本身是信任边界，不能让研究身份有权改写生产机目录、审批和选择状态。

## 缺数与研究恢复

用三个相互独立、持有方已配置的 Drive 传输对象。收件仅供投递，回执和开发数据只读。无需 Colab。下面的 `ws` 是本机私有工作区，`inbox`、`outbox`、`development` 是预配置的传输实例。

```python
desk = ws.data_requests(inbox=inbox, outbox=outbox, development=development)
ticket = desk.ensure("study-a", start_date="2024-01-02", end_date="2024-06-28",
                     priority=3, requirements=[
                         dict(instrument_id="etf:SPY:ARCX", dataset="etf_bars", frequency="1d"),
                         dict(instrument_id="option:SPXW:OPRA", dataset="option_oi", frequency="1d"),
                     ])
```

`desk.list()` 列出本地课题和请求，`desk.resume(ticket["ticket"])` 重启后复验并继续。同一原生采集作业跨请求复用，显式清单按课题分开登记。用 `desk.cancel(key)` 仅撤销该请求，由持有机回执确认。可并发 `await desk.wait(key, timeout=300, interval=15)`，其他研究协程继续执行。超时保留等待状态。已过期或阻断的请求在排除原因后显式用 `renew=True` 重新提交。校验通过后遍历 `result["sources"]`，用 `Source(**item)` 读取固定版本。单项也返回 `result["source"]`。用 `ws.query(src).rows()` 核对期权合约与原始字段。观察用途见 `usage`，回测前还须 `ws.audit(src, require_cleaning=True)`。[持有机的发布、许可和时点边界](integrations/research-market-requirements.md) 仍适用。

多源请求本次复验成功时，按顺序对照 `result["sources"]` 和 `result["source_checks"]`，逐项核对 `digest`。每项有本次实测的 `rows`、`usage`、晚于事件收录的 `received_after_event`，以及按日线或分钟线检查的 `late_for_next_open`。期权观察项没有下一开盘判断，该项为 `None`。总行数是各源行数之和，不能用于推断对齐样本量。任一来源仅可观察时整体也仅可观察，各源自己的结论保留。单源回执沿用原格式。逐项统计不写入票据，`desk.list()`、离线或未完成复验时须等后续复验，不能将缺少的统计视作零。

另有显式的研究声明入口。仅在已获准补采时，将对应的 `Source` 换成 `Demand("etf:SPY:ARCX", "2024-01-02", "2024-06-28", frequency="1d")`，调用 `ws.test(idea, requests=desk)`。等待或阻断时返回带 `state` 和按别名列出 `requests` 的字典，值为 `waiting` 或 `blocked`。排除原因后按相同声明续做，全部就绪返回 `Result`。普通 `Source` 缺失或拼写错误不会投递。研究回放只重开固定交付。没有获准补采时记录数据缺口和影响。

## 研究反馈

补采摘要的 `verified / required` 统计核验项。同一标的、数据集、来源、产品、频率和版本在同一交易日只计一项。一个期权根在同一天申请合约链和希腊值，需核验两项。四项全部发布后，还要按原票据在研究端复验数据和用途。

只读 `feedback` 为多标的、混合频率、事件或期权进度返回 `coverage_unit="partition"`。它依据已核对的范围生成这一字段，不写回进度文件和交付回执。旧的仅总量记录和常规单标的行情保持原格式。缺少范围时不要推断来源，也不能把计数当作不同交易日的数量。来源小计逐项相加须与总量相同，每个来源至少对应一个标的。

每轮分别检查框架与数据，明确通过依据或描述问题、影响和后续措施。SDK 轮次仍由实验记录核验。使用 `runtime.unified.feedback.record` 可补充 `code`、`reproduce`、`workaround`，或单独记录描述性研究与中断。格式为 `research-feedback.v1`，包含 `study`、正整数 `round`、`kind`（sdk、descriptive 或 interruption）、`failure_count` 以及 `feedback.framework` 和 `feedback.data`。每项含 `status`、`observation`、`impact`、`follow_up`。状态为 clear、issue、blocked，只有中断才可使用待查 pending。遇到阻断立即反馈，结束时仍须报告两项。

默认只在私有工作区保存。明确允许同步时，仅把筛选过的记录投递到独立收件区 `market/feedback/`，持有机用 `receive` 导入。不得传输原始日志、行情、外部链接、凭证或模型。无自动报障或交易动作。管理端 `feedback` 只读接口按课题、轮次、类型去重，本地 SDK 记录优先，按问题码或归一化观察合并。优先展示阻断、重复、单发和待查，保留总计，最多展示 100 组、每组 12 个来源和 100 项补采进度。只有能核验本机研究记录的来源有可跳转标志。

旧式补采回执中，分钟线的 `late_for_next_open` 为 null。分钟审计另按实际下一分钟开盘检查，迟到样本只可观察。两种频率均提供实际晚于事件收录的行数 `received_after_event`。反馈中心中 `rounds` 按课题与轮次去重，`records` 保留中断和终态两份证据。此前阻断的同一项在终态明确通过或仍有一般问题时，历史阻断计入 `resumed`，表示课题已能继续，原问题是否修复仍须复验。

启用私有进度后，持有机会在写入终态前记下回执摘要。若实验室暂时不可写，下次检查在原通道和实验室核对同一请求及终态回执，仅重试进度同步。不会重发采集或改写终态。关闭反馈时不补传到其他实验室。

读取已经写入的补采进度时，反馈接口直接核对状态、原因码、来源和计数。它与持有机共用同一份原因码表，读取进度不加载行情处理库或交易日历。此处的「已发布」只说明持有机已交付，研究端仍须按原编号复验清洗、时钟和数据许可。
