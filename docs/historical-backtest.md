# 单标的历史回测

历史作业使用与示例相同的 SQLite 队列、worker 超时和崩溃恢复，通过源码构建的 Nautilus BacktestEngine 读取独立的日线 Parquet catalog。策略名为 `SmaCrossover`。运行仅发生在本地模拟账户。

## 账户与成交口径

本页的官方单标的 `SmaCrossover` 使用原有现金账户和足额成交模型。旧作业及其研究快照继续按原口径解释。多标的 Python 回测和 `StrategyBundle` 配置策略作业另提供显式保证金账户，允许在初始保证金、维持保证金和杠杆规则允许的范围内融资和持有空头。保证金参数、费率和账户口径随新结果记录。[多标的组合回测](portfolio-backtest.md#账户与保证金) · [配置策略作业](backtest-jobs.md#配置策略作业) · [账户口径决策](adr/ADR-0095-backtest-margin-accounts.md)

## 准备数据

管理员准备获准本机研究的 XNYS 上市美元股票或 ETF 日线。保留真实上市地和资产类型。其他交易所、指数、跨拆股区间及事后统一复权序列不进入此引擎。要求原始未调整 OHLCV，无拆股，且有证据证明每一行在该交易日收盘时已公开可见。不满足的记录先隔离，补数和核验由独立任务处理。不要以交易所收盘时间代替本机首次收录时间。

Python 与 Rust 均拒绝把项目已登记的参考指数（SPX、VIX、VVIX、XSP、NDX、RUT）加上 `.XNYS` 作为股票导入或提交新回测。独立基准保留 `.INDEX` 身份。这里仍需管理员凭标的主档核实实际上市地。读取时核对日线的原始标的、周期、修订标志、美分精度、成交量精度及一股交易单位，避免在构造原生对象时掩盖输入差异。

UTF-8 CSV 列名依次为 `date`、`open`、`high`、`low`、`close`、`volume`。日期为交易所当地日期，成交量为整股。精确美分报价可直接导入。需要审计美分残留时，在独立目录运行通用转换器，先审核 CSV 的来源和原始口径。转换器用 Decimal 按最近美分取偶，允许的绝对差上限为 0.00002 USD。核对输出的输入和输出摘要、`normalized_price_count`、覆盖首尾及缺口。转换不会让输入自动获得研究许可。

~~~sh
export PYTHONPATH=python
export FINANCE_PYTHON=/path/to/source-built/venv/bin/python
export FERTILE_RESEARCH_ROOT=/path/to/isolated/research

"$FINANCE_PYTHON" -m fertile_finance.convert_research_csv /path/to/approved.csv \
  --instrument IBM.XNYS --asset-type stock --raw-split-free-reviewed \
  --source "Reviewed source" --output /path/to/cent.csv > /path/to/cent.lineage.json

"$FINANCE_PYTHON" -m fertile_finance.research_catalog /path/to/cent.csv \
  --instrument IBM.XNYS --asset-type stock --kind historical \
  --source "Reviewed source" --raw-split-free-reviewed \
  --available-at-close-reviewed --license-id "${RESEARCH_LICENSE_ID:?approved license}"
~~~

上面两条命令应使用实际核实的脱敏来源名。有到期时间时必须用 `--license-expires-ns` 指定 UTC 纳秒整数，到期即停用。只有明确获准鉴权后的私有工作台展示时才可加 `--review-bars-allowed`。仅合成测试用 `--kind fixture`，默认许可标识为 `synthetic-local`。没有展示许可时保留逐会话净值和成交证据，复盘 K 线返回 `source_not_allowed`。

### 研究快照和覆盖检查

API 和 worker 使用相同的绝对路径 `FERTILE_RESEARCH_ROOT`。导入器先写临时 Nautilus Parquet，再以完整目录发布。每个标的的目录不可覆盖。`dataset.json` 记录原 CSV 摘要、来源、许可、`reviewed_at_close` 公开可得性、实际写入时间 `recorded_ns`、资产、口径与覆盖。按相对路径排序，将每个 Parquet 文件的 UTF-8 相对路径、一个零字节及文件原始 SHA-256 摘要依次送入 SHA-256，得到涵盖标的定义和行情的 `partition_sha256`。清单不超过 64 KiB，Parquet 合计不超过 32 MiB 且不超过 256 个文件。不允许链接或混入无关文件。

HTTP 入队事务固定该清单及原件摘要、分区摘要、角色、通道、周期、请求区间、预热、冻结时刻和可见性。worker 每次尝试在读取前后核对同一份清单和许可。直接调用在读取开始时固定。单标的作业使用公开可见性，独立记录本机收录时间。请求区间存在交易日缺口时任务失败，已报告零量日保留供执行审计。无风险利率固定为零。

目录中的原始交易代码须与标的 ID 的代码部分一致。清单首末日必须是交易日，观测总数必须能容纳实读区间及区间外声明的首末日，且不能超过覆盖范围内的交易日数。读取子区间时只查询所需的日线，整段读取时核对全部交易日和观测总数。

### 升级与回退

先停接单、排空任务并备份队列、许可和原研究根。旧清单缺授权、时点或摘要时须离线重审，在独立研究根重新导入，无可靠证据的旧数据只保留审计。未绑定旧任务不会在重试时解析到新根。新版本在独立根发布并验证后同时切换 API 与 worker。撤权后应暂停调度、取消相关在途作业并隔离快照。回退前用新版完成恢复和排空，再整套恢复旧程序、旧队列和匹配的已授权目录，保持退役来源关闭。不得将新队列交给旧 worker。历史结果仍可查阅，禁止就地改标签重跑。

## 信号、执行和绩效

- NYSE 日历使用锁定版本的 exchange-calendars。Bar 事件时间为官方交易日收盘，正常冬令时为 21:00 UTC、美东夏令时为 20:00 UTC，半日市依日历提早。交易日按日历验证，包括缺失和休市。日线区间从 Unix epoch 起，拒绝负数纳秒和早于 1970-01-01 的日期。导入器在调用 Nautilus 构造器之前验证。
- 请求起止日期包含边界。快慢均线使用截至当次收盘的窗口。快线大于慢线则目标为配置的整股数，否则为空仓。先加载慢线天数作 warmup，最后一个 warmup 收盘为绩效净值基线，随后才有机会成交。
- 信号最早在下一交易日收盘执行。研究引擎先消化上一日意图，再使用本日收盘更新信号。成交模拟使用当日收盘加减 5 bp，滑点金额向上对齐到一美分，买价再向上、卖价向下对齐到美分，单价至少一美分。用精确收盘价生成信号和标记净值，持仓和成交量上限按整股核对。每个完整成交收 1.00 USD。初始现金 100000.00 USD，无杠杆、无借钱和做空。真实收盘盘口和可成交性需要更高分辨率数据。
- 零量日保留在输入和审计中。零量、量不足或现金不足的意图不会提交给模拟撮合。单个订单只允许一次足额成交，并核对原生订单、时间、数量、价格、佣金及成交标识。末日持仓按收盘标记，末日的新信号不强制成交。
- 汇总返回净损益、净值变动率和最大回撤。满窗计算 CAGR、Sharpe、波动、最大回撤和换手。官方 HTTP 作业四窗口的 Sharpe 使用 `rf=0`，无需读取 Ken French 日 RF。会话换手按实际成交名义金额除以前一会话收盘净值计，零成交日为零。
- 相对实际最后一个绩效日分别回看 50、10、5 个日历年，并独立报告 `longest_sample`。每行包含请求起点、实际首尾、跨度、观测数、应有和缺失交易日及缺失比例。初始边界最多缺五个交易日，内部及末端须完整且至少两条观测才标记 `full`。请求起点早于 epoch 时保留原始日期，从 `calendar_start=1970-01-01` 统计交易日并将整窗标记不足。覆盖不足时 `metrics` 为 `null`。详见 [日线窗口](../python/README.md#日线窗口)。

从独立数据根和研究根通过 HTTP 验收四窗口，见 [隔离验收官方历史作业](../RUNBOOK.md#隔离验收官方历史作业)。接口、鉴权与超时确认见 [API](api.md) 和 [作业手册](backtest-jobs.md)。

复盘查询保留全量成交和未执行意图。旧页面继续读取 `recent_fills` 和 `recent_blocked`。单笔快照包含当时用于比较的快慢均线，展示值按 34 位十进制精度表示。信号继续通过比较定点整数累计值得出。现金不足的 `cash_shortfall` 是该次请求总成本与可用模拟现金的差额。无基准、未记录字段和日线来源未获准的状态见 [作业手册](backtest-jobs.md#审计后的复盘证据)。

## 现金分红研究前置条件

单标的研究快照仅接受 `raw_unadjusted` 与 `cash_dividends_excluded_split_free_reviewed`。配置策略和组合回测也按价格收益计算，现金分红不入账。

增加分红前需要独立定义以下规则。

- 确认宣告、除息、登记和支付日期及其时区，明确版本的可得时点、结算和持仓快照何时确定分红权益，以及同日成交、迟到、更正和取消的处理顺序。
- 核对分红币种、每股金额、拆股前后的股份单位、税费和舍入。多头现金收入和空头的代付分别记账，说明净值何时确认应收应付及现金真正支付的时点。
- 如增加再投资，单独记录执行时点、价格、整股／零股和余款规则。说明如何防止用包含分红调整的价格重复计算现金分红，并为此口径记录来源、规则版本和缺失处理。

## 公开因子研究

[时序因子动量](../strategies/2026-11-25-factor-momentum/README.md) 使用 Ken French 月收益和抵押现金进行离线研究。其日频档案只用于核验来源覆盖与标记信号、执行的收盘时点。1970 年以前的月收益单列为非系统补充。
