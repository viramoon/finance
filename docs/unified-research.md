# 在内部数据上验证一个想法

研究者提出能证伪的问题、输入域、中间步骤和判据。[统一研究入口](../python/fertile_finance/runtime/unified/__init__.py)负责取数、校验、计算、对照与留证。外部浏览仅用于形成思路。研究数据来自已审核、清洗和验证的 Drive 开发分区。研究进程不需要券商连接、网络凭据或独立留出权限。

首次使用先跑合成链路。以下命令在 Finance 根目录使用已安装研究依赖的解释器。它们在临时目录生成数据，不连接 Drive、托管平台或券商。

```sh
PYTHONPATH=python:tests python -B -m unittest -v \
  test_unified_data test_unified_ideas test_unified_forecasts test_unified_workflow
```

## 用一个数据域做一次试验

使用工作树外的绝对私有目录，权限 0700，文件 0600。示例域和标的是占位符，按实际审核清单替换。默认时钟为实际收录，日期按 UTC。多版本时要明确原生版本类型或完整对象摘要。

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

- [内置指标](../python/fertile_finance/domain/indicators.py)包括滞后、变化、收益、分位、波动、回撤、ATR、成交量加权、相关和线性组合。窗口以主源会话计。只有缺少相应原语时，才加 `Step("curve", fn, ["trend"], 3)`。纯函数只能读取所声明的当前及过去窗口，例如 `h["trend"][-1]`。自定义函数在可信的研究进程内运行，Python 进程不提供安全沙箱，禁止执行文档、下载物或模型提供的代码。
- 首个源提供日历、交易与标签，可只引用次源做因子。次源按主收盘时刻向后找可见版本，`max_age_days` 限制沿用。缺失预热可裁去，信号中段缺失会报错。主源支持单标的日线和连续日历、美股实际交易日与收盘检查。更一般的数据可经 `query.rows()` 和已登记的定制分析使用，不能冒充已验证的日线成交。
- `r.metrics` 包括覆盖、标签到期、相关性、五组表现、组合分数分组、扣费与压力对照、分段和同日比较。`r.round["trials"]` 是 Web 可读的参数、成交漏斗、止损、曲线、五组、回撤 P95、最大回撤、年化和夏普。原始因子分组按 `primary_factor` 指定，缺省为该方案首项。组合分组另看 `score_groups`。高值、低值与每日入场是默认对照。
- 默认前 70% 收益期校准。指定 `validation_start` 可固定首次验证结算日，`folds` 做扩展窗口复测。连续市场默认年化 365，股票 252。策略按信号日收盘生成决策，下一交易日开盘到收盘，遇止损按[回测约定](strategy-lab.md)退出。多期因子标签、收盘到收盘的预测和下一日开盘到收盘的策略收益分别解释。
- 有策略时 `validation_start` 是首次结算日，否则为首个独立预测信号日。新轮次分别给 `first_signal`、适用时的 `first_settlement` 和 `first_target`。末尾未到期标签保留为空。分段日均差为当前减对照，使用 Bartlett HAC 近似 95% 区间，不含多重试验校正。已反复查看的开发样本只能作探索。
- `r.series` 是本机派生路径。Web 曲线最多显示 120 个点，统计按完整路径计算。中间函数可能直接返回原始价格，`r.intermediate` 只留内存。重开后用 `ws.study(idea.id).result(1).recompute(idea)` 验证声明、输入和日期后重新计算。按轮次比较可用 `r.compare(label, previous_label, other=previous, segments=2)`。按名称匹配并检查输入版本、信号日、结算日，禁止静默缩短日期。

自动跨轮对照见 `r.metrics["paired"]`。先核对主输入、可见时钟、信号和结算日，再配对三个固定对照。每个命名方案按名称和有序输入因子分别匹配，允许调整设置或变更方案排列。新增、移除或输入顺序不同的方案列在 `skipped` 和 Web 表格说明中。可用 `current_index` 和 `prior_index` 定位两轮的原试验。可配对只表示日历与对应关系已核对，仍须检查参数、因子版本和本轮改动。

### 同日费率对照与极端交易日

`Evaluation.focus` 指定主方案名称。省略时选第一个自定义方案，没有自定义方案时选高值入场。一次 `ws.test(idea)` 复用成本敏感性试算，按每档单边基点对所有方案执行完整模拟，含止损、仓位、费用和资金路径。各方案原先单独设置的费用只在这组对照里统一。选定对照前写明证伪条件。

- `r.cost_table()` 返回各档的主方案与全部对照。`r.cost_table("原始")` 只返回对该方案的比较。每行有双方的累计净收益、同日日均净收益差、样本数和滞后 5 期的 HAC 近似 95% 区间。方向始终是主方案减对照。样本过短时界限为空。旧轮次没有记录费率配对时需明确复测。
- `row["extremes"]["largest"]` 按日差绝对值降序列出前五个结算日，同值按时间先后。每项保留信号日、带符号的日差及它对全段日均差的贡献。`row["extremes"]["without"]["3"]` 表示去除前三天后剩余日期的日均差。也能去除 1 天或 5 天。没有剩余观测时返回空值。`r.compare(...)` 对跨轮和模型调仓路径提供相同的极端日检查。
- 剔除只改变统计样本，历史入场与资金路径保持原样。此诊断用于寻找反例，无法证明择时能力。查看 Web 的「不同成本下的同日收益差」即可复核。若自定义证据已用满 24 项，完整配对数据仍在本机 SDK 中。导出的摘要不含逐日价格和模型权重。

## 完整结果与附表

SDK 先保存指标与完整派生序列，原子提交轮次，再调用可选的展示函数。单个回调失败会在 `r.metrics["presentation"]["failures"]` 记下位置，不保存错误原文或原始行情，不计为计算失败。渲染被中断时，重新打开 `r = ws.study(idea.id).result()`，按待复核轮次处理。超过单块容量的私有结果按 4 MiB 分块，校验各块、顺序、总字节与整份摘要。旧版单块仍可读。

```python
from fertile_finance.runtime.unified import exhibit
from dataclasses import replace

def extra(metrics, series):
    return exhibit(title="每日影响", description="对照同日的策略回报。", kind="table",
                   columns=[("日期", "date"), ("回报", "percent")],
                   rows=[[x["date"], x["net_return"]] for x in series["daily"][0]])

r = ws.test(replace(idea, evaluate=replace(idea.evaluate, reports=(extra,))))
page = r.appendix(0, offset=120, limit=120)
views = r.preview()
```

回调返回单张表或列表。也可在回调外用 `appendix(...)` 构造长表传给 `run.run(exhibits=[...])`。自定义表在前，标准表随后。完整有效表在私有工作区，交接预览最多 24 项、每项最多 120 行 10 列，按字节预算进一步缩减。线图和条形图保留两端等距采样。表过长、过宽、多表或回调故障时有独立提示。只传已核准的派生数据，带原始行情的中间函数结果不得作为附表。

`r.render(extra)` 只生成本机结果。要在复核前补交表，用 `r.attach(extra)` 写入新展示修订。依赖临时中间值时先用同一声明 `r.recompute(idea)`。已复核结果不能改写，`r.preview()` 可在本机按保存的附表重建受限视图。直接调用 `exhibit` 仍校验单个发布展项的边界。

## 复核、修改和恢复

研究者决定保留、拒用、证据不足或改动一个条件，填写发现、反例、下一步，分别记录实际观察到的框架与数据问题。确认无问题时写具体检查项。发现问题用 `issue(观察, 影响, 后续行动, blocked=True或False)`，任一阻断不允许保留。

```python
r.review(verdict=decision, finding=finding, counterexample=counterexample,
         next_step=next_step, framework=tool_checks, data=source_checks)
```

用 `dataclasses.replace` 更新原声明的假设、预期与 `change`，再调用 `ws.test`。保持问题与文档版本，下一轮会引用前一轮摘要。先检查 `ws.recoverable()`。待计算时按原声明恢复或用 `study.abort` 说明原因、反例、下一步和两项反馈。待复核时直接读 `study.result()`，避免重复拟合。登记前的输入校验错误不会进入执行失败计数，也应写入下轮反馈。

## 神经网络和调仓

`ws.plan_neural(src, id=..., title=..., question=..., hypothesis=..., method=..., change=..., expected=..., target="volatility", train_bars=600, purge_bars=1, validation_bars=150, hidden_dims=(4,8), effects={"volatility":("risk_cap","0.02")})` 登记训练前缀、隔离段、选模段与技术门槛。先查返回的 `plan.estimate`，再用 `ws.test_neural(plan.key)`。候选用选择段 Huber 损失排序，后续评分区间独立于本次拟合与选模。基准只利用已完全到期的目标。技术门槛通过不代表交易有价值。

| 研究问题 | 内部入口 |
| --- | --- |
| 预测收益、实现波动或最大回撤 | `target` 指定 `forecast_return`、`volatility`、`drawdown` 或元组。看 `metrics["targets"]` 的全段与前后半段误差和未到期数 |
| 影响分数、敞口、入场 | `effects` 分别用 `score` 乘系数、`risk_cap` 在超限时乘以限额除以预测、`risk_filter` 在预测严格超过限额时否决。对照网络、简单基准、每日入场与现金，零交易单列 |
| 固定模型，只改费用或风险设置 | 完成复核后 `ws.replay_neural(study_id, number, hypothesis=..., method=..., change=..., expected=..., cost_bps="0")`。不拟合。可用于解释被拒方案，不能据此激活 |
| 复用预测作中间变量 | 把 `ws.forecast(study_id, number, "volatility", name="risk")` 放进 `Idea.steps`。历史对照另设 `component="baseline"`。同一主源、区间和时钟，按信号日复用选择段之后的预测，不向因子提供未来实测、误差或退出日。拒用、阻断、撤销及仅接收摘要的模型不可复用 |

本机默认 `local_worker`。显式 `simulated_colab` 等待操作者本机执行并验证回执。真实托管另走[生产机受控任务](hosted-neural.md)，只有预算和许可符合的较大计算才申请。试算不会自动提交托管任务、选择交易策略或批准订单。

## 取数与跨机交接

1. 发布方在开发区发布含原生索引、清单和压缩分区的已验证对象，可用 `publish_cleaning` 附输入摘要、规则、剔除原因与计数。操作者将 `RcloneScopedDriveTransport` 限定到获准的 `research/development` 文件夹。用 `remote = Workspace(root, transport=transport)` 和 `remote.source(...)` 选定精确对象，在本机 `ws.mirror(transport, [source], require_cleaning=True)`。传输前用 `ws.estimate_mirror(transport, [source])` 核对分区并集。`transfer_bytes` 是扣除已缓存分区后的压缩载荷，`scan_bytes` 是本次切片涉及的分区总字节，`full_object_bytes` 是去重后整对象大小。元数据、清洗凭据和索引另计。只传与时间和标的相交的分区，缓存命中仍校验字节、清单、许可和行数。先在临时目录验收，再合并写入本地索引。分批同步后，`datasets()` 的 `partial`、`partitions` 与 `object_partitions` 标明可用范围，缺任一需要的分区会停止查询。离线副本无法感知远端撤回，交接前须重新核实当前发布状态。
2. `q.estimate()` 中行数是候选分区扫描上限，超过 50 万行或 128 MiB 结合许可建议托管或缩小范围。`ws.audit(source)` 的 `verified_slice` 为实际切片，区别于发布方全量清洗计数。新数据优先使用 `recorded`。仅有获准的历史假设时才选 `public`。补录、仅研究数据和模拟模型不能用来打开信号。
3. `ws.export_round(id, number)` 在私有 `study-outbox` 生成有序的复核记录。经审核后，操作者把该记录按批准摘要放到接收方 `study-inbox/<sha>.json`。接收方先镜像所需数据，再用 `ws.receive_round(sha)` 校验每个主次源、许可、摘要、结构、父轮次和顺序。相同记录可重试。只交接结论、引用和受限汇总，不携带行情、权重、Python、交易开关或逐日私有路径。
4. `ws.propose(id, number, label=..., strategy_id=..., version=..., title=...)` 为已保留的单源内置日线规则生成候选，按引用保存公式和参数。操作者单独审核并通过 Agent 的 `strategy_registry.py include-recipe` 和 `project` 更新主机目录。任意回调不会被解释执行。已核验的冻结模型可由操作者经 [models](../python/fertile_finance/runtime/unified/models.py) 登记再明确映射到特征或风险控制。
5. 主机用 `ws.stage_binding(source, strategies=[strategy_id], approved_recipes=[sha])` 预览待绑定的数据域、公式、模型和配置，默认禁用信号。复核摘要后用 `ws.apply_binding("bind", request_sha)`。既有锁、持仓或待对账须先处理。目录或版本变化会拒绝旧请求。相同行情前缀只追加新会话用 `ws.stage_extension(source)` 和 `"extend"`，修订、换源、回退要重新研究。已绑定目录也可用 `study.register(ws.active_query(), trials=[ws.trial(strategy_id)], ...)` 对照同一 Web 回测。
6. Web 管理员看研究、调参并重新回测。回测最优、选用参数、交易授权各有边界。研究摘要不会自动导入可执行配置。见[信号与执行](strategy-lab.md)。

安装版操作命令以 `python -I -B -m fertile_finance.runtime.unified --root "$FERTILE_LAB_ROOT"` 开头。只读子命令为 `datasets`、`studies`、`study ID`、`recoverable`、`pending ID`。操作者可用 `export-round ID N`、`receive-round --approved-sha256 SHA`、`bind --approved-sha256 SHA` 或 `extend --approved-sha256 SHA`。模拟须显式 `simulate-neural KEY --confirm-local-simulation`。私有工作区的写权限本身是信任边界，不能让研究身份有权改写生产机目录、审批和选择状态。

## 缺数与研究恢复

用三个相互独立、持有方已配置的 Drive 传输对象。收件仅供投递，回执和开发数据只读。无需 Colab。下面的 `ws` 是本机私有工作区，`inbox`、`outbox`、`development` 是预配置的传输实例。

```python
desk = ws.data_requests(inbox=inbox, outbox=outbox, development=development)
ticket = desk.ensure("study-a", instrument_id="etf:SPY:ARCX",
                     start_date="2024-01-02", end_date="2024-06-28",
                     frequency="1d", priority=3)
```

`desk.list()` 列出本地课题和请求，`desk.resume(ticket["ticket"])` 重启后复验并继续。同一范围内相同需求跨课题合并。可并发 `await desk.wait(key, timeout=300, interval=15)`，其他研究协程继续执行。超时保留等待状态。已过期或阻断的请求在排除原因后显式用 `renew=True` 重新提交。校验通过后使用 `Source(**result["source"])`，只消费固定版本。观察用途见 `usage`，回测前还须 `ws.audit(src, require_cleaning=True)`。[持有机的发布、许可和时点边界](integrations/research-market-requirements.md) 仍适用。

## 研究反馈

每轮分别检查框架与数据，明确通过依据或描述问题、影响和后续措施。SDK 轮次仍由实验记录核验。使用 `runtime.unified.feedback.record` 可补充 `code`、`reproduce`、`workaround`，或单独记录描述性研究与中断。格式为 `research-feedback.v1`，包含 `study`、正整数 `round`、`kind`（sdk、descriptive 或 interruption）、`failure_count` 以及 `feedback.framework` 和 `feedback.data`。每项含 `status`、`observation`、`impact`、`follow_up`。状态为 clear、issue、blocked，只有中断才可使用待查 pending。遇到阻断立即反馈，结束时仍须报告两项。

默认只在私有工作区保存。明确允许同步时，仅把筛选过的记录投递到独立收件区 `data-only/feedback/`，持有机用 `receive` 导入。不得传输原始日志、行情、外部链接、凭证或模型。无自动报障或交易动作。管理端 `feedback` 只读接口按课题、轮次、类型去重，本地 SDK 记录优先，按问题码或归一化观察合并。优先展示阻断、重复、单发和待查，保留总计，最多展示 100 组、每组 12 个来源和 100 项补采进度。只有能核验本机研究记录的来源有可跳转标志。

分钟线的 `late_for_next_open` 为 null，下一开盘口径仅适用于日线。两种频率均提供实际晚于事件收录的行数 `received_after_event`。反馈中心中 `rounds` 按课题与轮次去重，`records` 保留中断和终态两份证据。此前阻断的同一项在终态明确通过或仍有一般问题时，历史阻断计入 `resumed`，表示课题已能继续，原问题是否修复仍须复验。

启用私有进度后，持有机会在写入终态前记下回执摘要。若实验室暂时不可写，下次检查在原通道和实验室核对同一请求及终态回执，仅重试进度同步。不会重发采集或改写终态。关闭反馈时不补传到其他实验室。
