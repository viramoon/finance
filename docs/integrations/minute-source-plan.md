# 分钟历史的来源能力与分区计划

[ADR-0255](../adr/ADR-0255-minute-source-plan.md) · [采集与恢复](market-ingest.md) · [历史归档](../history-archive.md) · [研究数据契约](../research-data-contracts.md)

## 入口与边界

原调用由 `ingest_archive.read_sessions` 读取交接日，按日期选择整日种子或经纪商，读取本机账本或通过 `History.lease` 按原授权取回归档。旧接口保留这一行为。无种子初始化的交接日本身没有种子数据。

新调用先用 `source_plan.Request` 描述需要的稳定标的或序列、时间范围、口径、用途和可见截止时刻。美股和 ETF 的 `ingest_archive.plan_minutes` 读取本地账本、缓存签名与原内容摘要，沿用同一交接策略。独立候选可交给纯函数 `resolve`。之后调用 `coverage` 和 `plan_backfill` 查看缺口，确认可用后调用 `read_sessions(..., plan=plan, access=rights)`。绑定读取使用清单中的系列，重新检查当前许可、标的身份、精确版本、口径、回执和内容。它只可读取本地内容，不获取供应商数据或远端副本。

`Request.from_f1` 可从已有 F1 标的与闭合柱能力取得源、产品和供应商代码，拒绝无对应映射的标的。代码能力由下表登记，主机配置来自 `Access.configured`，有效许可来自 `Access.policy` 及获准操作 `operations`，实际覆盖来自逐段可见的 `Candidate`。四项相互独立。应从可信目录与授权快照构造候选和权限，读取时重新提供当前权限。请求的模拟时点与许可校验时点分开传入。

## 能力矩阵

| 来源与产品 | 流与口径 | 时段、频率、操作与用途 | 状态 |
| --- | --- | --- | --- |
| Databento underlying | ohlcv-1m，未复权，成交量覆盖未知 | 股票、ETF 正常时段 1m，历史研究和回测 | 只读既有种子 |
| IBKR underlying | TRADES，拆股调整，成交量覆盖未知 | 股票、ETF 正常时段 1m，历史研究和回测，独立补录 | 已有读取和采集 |
| IBKR underlying | L1，原始报价 | 股票、ETF 正常时段逐事件实时展示 | 原订阅通道 |
| ThetaData options | open_interest、chain，原始口径 | 期权正常时段按日历史，研究和回测 | 复用已实现的期权采集与归档 |
| ThetaData options | trade_quote、observed_trades，实收 | 正常时段逐事件采集和历史，实收成交 1m 历史 | 复用期权写入器，断流保持缺口 |
| ThetaData options | ohlc、greeks_eod、greeks_second_order | 历史 1m OHLC、日终与分钟 Greeks | 原 Terminal 写入器，独立授权 |
| ThetaData stocks | nqb、utp_cta，未复权 | 股票、ETF 正常时段 1m 历史研究和回测，分别验证 Nasdaq Basic 和综合量 | 仅合成历史适配器 |
| ThetaData stocks | nasdaq_basic，未复权 | 股票、ETF 正常时段 1m 实时展示 | 未实现 |
| Databento GLBX.MDP3 | ohlcv-1m，场内成交量，未复权 | 指定 ES、NQ 月合约跨夜 1m，历史、实时、费用预估、采购补录逐项独立 | 仅合成历史，实时与采购需独立付费批准，估价未实现 |
| macro / macro-seed.v1 | macro.v1，原始口径 | 按事件日期的历史研究和回测 | 保留 MacroArchive 与独立写入器 |

表中流名是内部能力标识。拟接产品的覆盖和许可仍需获权环境验收。未实现的来源只有在候选与授权均明确为合成、操作为历史时才可由 `read_synthetic` 验证内存字节。未知组合直接拒绝。规划不会订阅、估价或购买。Binance、Hyperliquid 和现有回放入口保持原行为。

## 真实行情切换前的核对清单

以下是获权环境的验收步骤。合成测试无法证明已开通订阅或供应商实际覆盖。按标的、产品、数据流和用途逐项保留核对日期、许可版本、证据引用、核验结果与复核人。未通过的用途保持关闭。

### 美股与 ETF

- [ ] 核对当日挂牌场所、有效名录和供应商代码，分开记录上市、改名、转板与退市日期。按 [ThetaData 订阅说明](https://thetadata.net/docs/Articles/Getting-Started/Subscriptions.html)的历史起点分别检查 UTP（2012-06-01）与仅 CTA 覆盖的标的（2020-01-01，例为 SPY）。在切换日重查说明，逐标的、端点和市场范围核对首个真实可用会话及窗口内缺口。不得将产品起点直接记作个券起点。
- [ ] 分别确认 Stocks Pro 与 Options 的订阅、实时和历史权限，以及本机保存、归档、研究、展示权限。共用同一 Terminal 时按[单连接规则](https://thetadata.net/docs/Streaming/Getting-Started.html)复用一条流连接，分产品维护订阅确认和断线回执。核对另一产品撤权、到期或重连时仍能正确隔离数据。
- [ ] 分开审计实时 Nasdaq Basic、历史 `nqb` 与 `utp_cta`。按[股票 OHLC 端点](https://thetadata.net/docs/operations/stock_history_ohlc.html)核对各流的成交场所和成交量范围。需要全市场综合量时，仅有 Basic 的会话继续报告覆盖不符。不同流的同一分钟不得相加。
- [ ] 与原 IBKR 和获权种子在共同可用窗口并行对账。逐日比对开收盘、夏令时、半日市、停牌、零量、分钟边界、OHLCV 精确值及修订到达时间。另查[拆股](https://thetadata.net/docs/operations/corporate_action_split.html)与[分红](https://thetadata.net/docs/operations/corporate_action_dividend.html)证据，核实当时可得的价格口径。记录并复核差异，再按展示、研究、回放分别决定是否切换。长样本缺口需独立迁移、核验和重新绑定，原任务继续使用原清单。

### 美股与指数期权

- [ ] 复用 ThetaData Options 已有的合约目录、成交与报价、OI、分钟、Greeks 和历史写入器。逐合约核对原挂牌根、到期日、行权价、认购认沽方向和乘数。为实收逐笔、配对报价、独立报价流及后补记录分别核实流身份、序号、可见与首次收录时间。配对报价不能证明独立报价流完整。
- [ ] 抽查断线、重放、撤销及更正的证据，核实缺口未被覆盖。按真实公布时点检查 T+1 的 OI 在 T 日不可见。IBKR OPRA 的独立复核职责和许可单列，不代替 ThetaData 历史采集。

### 股指期货与参考指数

- [ ] 从 [GLBX.MDP3](https://databento.com/datasets/GLBX.MDP3) 获取获准的 ES、NQ 指定交割月合约定义，核对稳定 ID、原码、完整合约年月、挂牌区间、到期、乘数、最小跳动与币种。按有效交易所日历验证夜盘跨日、节假日和维护时段归属。分钟终点区间换成供应商的起始时间范围时逐段核对，休市不计缺口。
- [ ] 实时订阅和付费历史分别授权。按[独立补数任务 #258](https://github.com/viramoon/finance/issues/258)及[提案 PR #263](https://github.com/viramoon/finance/pull/263)核对获权研究快照、历史副本和本机证据，优先恢复可用副本。只有真实缺口才按账户、具体合约、schema 和起止时刻另行估价。绑定估价、预算上限和明确批准后才能采购，保存请求及回执，超时先对账。普通读取、回测、页面刷新和提高研究任务优先级均不得触发采购。
- [ ] 连续合约仅能由已核验的逐月分区派生。固定换月规则版本、所用信号的可见时间、切换时刻和价差调整口径，逐日留存真实合约及输入版本映射。禁止用连续代码替代真实月合约订阅或计价。
- [ ] 对 IBKR 现货 SPX、NDX、VIX 和指定到期日的 CFE VX 分别核对身份、权限、时段及覆盖。禁止用 SPY 或 ES 冒充 SPX，禁止把 VX 归入 CME。IBKR 账户、执行及交易前核价继续沿用原边界。任何必需分区不合格时报告缺口，不自动切源。

## 合成计划与缺口

以下最小例子可用 `PYTHONPATH=python python -B` 离线运行。只有 Nasdaq Basic 的 SPY.ARCA 半日市不能满足综合量需求。

```python
from datetime import date
from hashlib import sha256
from fertile_finance.core.market_protocol import AssetKind
from fertile_finance.core.object_ref import LicensePolicy, ObjectRef
from fertile_finance.data_layer.history_partitions import Series
from fertile_finance.data_layer.source_plan import (
    Access, Candidate, NQB, Request, coverage, equity_windows, resolve,
)

day = date(2025, 7, 3)
window, = equity_windows(day, day)
close = window.spans[-1][1]
request = Request("SPY.ARCA", AssetKind.ETF, day, day, close,
                  basis="raw_unadjusted", volume="consolidated")
policy = LicensePolicy("fixture", False, False, False, True)
rights = [Access(NQB, policy, configured=True, synthetic=True)]
series = Series(NQB.source, NQB.product, "bars.1m", "fixture", "v1",
                None, "raw_unadjusted")
ref = ObjectRef("dataset_bars", "test/nqb", 1,
                "sha256:" + sha256(b"synthetic").hexdigest())
part = Candidate(series, NQB.stream, request.key, "SPY", request.asset,
                 window, ref, close, close, synthetic=True)
plan = resolve(request, [part], rights, checked_ns=close)
assert window.expected_minutes == 210
assert coverage(plan)[0].gap == "coverage_mismatch"
```

若明确接受 Nasdaq Basic 并选择 nqb，计划选择该日、该来源和该版本并保留许可与摘要。次日才收录的综合量只能推进次日的 `recorded` 查询。公开可见性检查 `available_ns`，收录可见性另检查 `recorded_ns`。迟到更正保留独立版本。明确版本和来源优先于可选默认值，不能将两个流的成交量相加。相同时刻的冲突版本要求复核。

| 计划缺口 | 后续动作 |
| --- | --- |
| `restore_archive` | 账本保有归档回执，本机副本已释放。独立授权恢复后重新核对原绑定 |
| `retryable_missing` | 可申请补数，计划到此结束 |
| `not_visible`、`coverage_mismatch`、`ambiguous_source` | 保留截止时间、量口径或多来源歧义，等待数据或另提需求 |
| `sparse_not_approved`、`incompatible_basis` | 按策略复核，只有明确批准才接受已核验的稀疏会话或逐段口径 |
| `disabled`、`unauthorized`、`payment_required`、`unsupported` | 复核配置、授权、费用或实现范围。无供应商调用 |

## 日历、快照和回滚

- `minute-task.v2` 的内存键覆盖稳定 ID、供应商代码、合约 ID、资产、源、产品、流、通道、价格口径、许可、交易日和版本化区间。内容由单独的 `ObjectRef` 固定，原始系列版本仍保留在 `Series`。同一日可以有多个采集键，同一键可以有多个内容版本。
- 美股仍用 `xnys-history-v1`。跨夜使用获准的 `xcme-*` 交易日区间，`session_date` 按左开右闭的分钟终点归属，维护时间没有归属。合成区间覆盖 1,380 分钟。旧写入器拒绝新版流和超长会话。事件序列使用 `event-utc-v1` 日期，不生成股票交易日。T+1 公布的 OI 在 T 日不可见。
- 分钟研究转换只通过 `ingest_projection.project_minutes` 读取已核验的双副本回执和对应本地内容。`publish_minutes` 在显式授权后复用研究快照发布器，按来源和交易日独立写入 `feeds/{source}/{job_key}`，保留输入依赖。仅准入成功并有清单的研究对象可交给后续回放准备。供应商拆股调整无法证明当时可见，禁止作为时点调整输入。未确认缺口不填零。
- `progress(plan)` 分别返回采集时间、双副本回执和研究快照引用。将发布返回的候选纳入新目录快照才能推进新计划的发布水位。旧计划保持不变。统计有效性需另有清洗回执。
- 回滚时停用新规划和发布调用，恢复旧版调用方。无生产账本迁移，不重写既有分区、回执和签名。保留新研究对象与原始证据，旧程序不得把新对象并入旧水位或降级重放。
- 当前 HTTP 接口不变。后续对外发布需版本化来源、产品、流、模式、成交量与价格口径、交易日历、采集键、可见性、分区引用、分层水位、缺口与动作，按 Finance 导出、Web 同步、Frontend 生成、Fertile 集成的顺序推进。

合成回归位于 [test_ingest_source_plan.py](../../tests/test_ingest_source_plan.py)。运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p "test_*ingest*.py"` 时使用源码树外的隔离数据目录。
