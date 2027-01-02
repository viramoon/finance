# 分钟历史的来源能力与分区计划

按[实际合约](../market-contracts.md)逐合约、账户、交易所、用途及 `intent.json` 分类启停与历史起止日核准 IB 参考分钟。常驻名单、历史登记、请求节流和研究授权独立判定。

新研究草稿可声明[逐标的行情需求](research-market-requirements.md)。在数据持有机核验覆盖和口径，齐备后按原有 v4 协议冻结引用。

[ADR-0255](../adr/ADR-0255-minute-source-plan.md) · [采集与恢复](market-ingest.md) · [历史归档](../history-archive.md) · [研究数据契约](../research-data-contracts.md)

## 入口与边界

遵循 [ADR-0298](../adr/ADR-0298-three-source-l1.md)。新股票分钟请求用 `source_plan.Request` 明确 `feed=MINI`、`basis="raw_unadjusted"` 和截止时间。将同一授权的 `access` 与 `checked_ns` 交给 `ingest_archive.plan_minutes`，按本地签名回执固定 `ObjectRef`。将同一 `plan` 和授权传入 `read_sessions`。无绑定或缺本地证据时不得偷偷联网或跨流补齐。旧 `seed`、`broker` 参数仅用于已落盘分段账本。未指定 feed 的旧计划可描述通用缺口，不代表授予 IB 股票下载权。

`Request.from_f1` 可从已有 F1 标的与闭合柱能力取得源、产品和供应商代码，拒绝无对应映射的标的。代码能力由下表登记，主机配置来自 `Access.configured`，有效许可来自 `Access.policy` 及获准操作 `operations`，实际覆盖来自逐段可见的 `Candidate`。四项相互独立。应从可信目录与授权快照构造候选和权限，读取时重新提供当前权限。请求的模拟时点与许可校验时点分开传入。

## 能力矩阵

| 来源与产品 | 流与口径 | 时段、频率、操作与用途 | 状态 |
| --- | --- | --- | --- |
| Databento underlying | ohlcv-1m，未复权，成交量覆盖未知 | 股票、ETF 正常时段 1m，历史研究和回测 | 只读既有种子 |
| Databento equs.summary | 仅 ohlcv-1d，未复权综合量 | T+1，价格限常规时段，成交量含盘前盘后（`volume_hours=extended`） | 2018 起，按授权回补和研究 |
| Databento equs.mini | ohlcv-1m，未复权观测量 | 常规时段 1m | 2023-03-28 起，实盘和日内回测同源 |
| Databento equs.mini | mbp-1、tbbo、trades | 活跃标的实时流及本地 `hot_cache`；远程历史适配器仅支持 OHLCV | 实时按需（退市/空清单 fail-closed），远程历史 Tick 不可用并在 `request_plan` 显式标明 |
| Databento equs.mini | ohlcv-1s | 受限本地历史 | hot_cache，禁止远端和默认回测 |
| IBKR underlying | TRADES，拆股调整 | 股票与 ETF 旧分区 | 仅读取 |
| IBKR underlying | L1、TRADES，native | 期货跨夜、参考指数常规时段 | 显式授权、独立交易日历，按类别/用途与历史起止日裁剪 |
| ThetaData options | open_interest、chain，原始口径 | 期权正常时段按日历史，研究和回测 | 复用已实现的期权采集与归档 |
| ThetaData options | trade_quote、observed_trades，实收 | 正常时段逐事件采集和历史，实收成交 1m 历史 | 复用期权写入器，断流保持缺口 |
| ThetaData options | ohlc、greeks_eod、greeks_second_order | 历史 1m OHLC、日终与分钟 Greeks | 原 Terminal 写入器，独立授权 |
| ThetaData stocks | nqb、utp_cta、nasdaq_basic | 全部冻结 | 无股票客户端，仅保留旧回放 |
| Databento GLBX.MDP3 | ohlcv-1m，场内成交量，未复权 | 指定 ES、NQ 月合约跨夜 1m，历史、实时、费用预估、采购补录逐项独立 | 仅合成历史，实时与采购需独立付费批准，估价未实现 |
| macro / macro-seed.v1 | macro.v1，原始口径 | 按事件日期的历史研究和回测 | 保留 MacroArchive 与独立写入器 |

表中流名是内部能力标识。拟接产品的覆盖和许可仍需获权环境验收。未实现的来源只有在候选与授权均明确为合成、操作为历史时才可由 `read_synthetic` 验证内存字节。未知组合直接拒绝。规划不会订阅、估价或购买。独立加密入口同样禁用多档。因子依赖盘口深度或逐单信息时，回测前按[盘口粒度预检](../book-granularity-alignment.md)分别核对历史源与目标实时源。

## 真实行情切换前的核对清单

以下是获权环境的验收步骤。合成测试无法证明已开通订阅或供应商实际覆盖。按标的、产品、数据流和用途逐项保留核对日期、许可版本、证据引用、核验结果与复核人。未通过的用途保持关闭。

### 美股与 ETF

- [ ] 核对数据集、授权、当时的 Definitions、版本化公司行动、可见时刻与实际起点。固定 1e-9 价格直接转十进制文本。
- [ ] 在半日市、停牌和退市日按独立源验证。确认日内策略只用 MINI，综合量只用 SUMMARY，不能混合两者或旧 IB 价格。确认 L2/L3、全量 1s 和远端细粒度归档均被拒绝。

### 美股与指数期权

- [ ] 仅 Theta Options Pro，核对实收配对、迟到、撤销、断线、日链、T+1 OI、分钟和 Greeks。禁止从期权推断股票许可。

### 股指期货与参考指数

- [ ] 逐合约核对场所、到期日、乘数、交易日、维护窗口和提前收盘。验证宽度分量、不连续量和跨夜 1380 根。到期超两年仅显式种子。

## ThetaData 期权需求与验收

使用 `option:SPXW:OPRA` 这样的上市根身份，来源为 `thetadata`，产品为 `options`。审批同时核对历史读取、补采、交付目标、版本、许可、历史起止日和适用的 Terminal 流开关。允许全根时，临时需求不要求把根加入长期焦点 CSV。已知上市区间仍生效。

`option_history.store.Settings.load` 同时兼容旧版 `options.json` 与新版 7 项独立开关（`chain`、`daily_oi`、`minute_ohlcv`、`historical_trades_quotes` / `trade_quotes`、`eod_greeks` / `daily_greeks`、`minute_greeks` / `minutes`、`live_trades`），支持按 `tier`（`value` / `standard` / `pro`）校验权限与最早历史起点（Pro 档位关闭 `live_trades` 后保留获准历史能力），以及共享或按项覆盖的 `history_start` / `history_end` / `history_end_mode`（`fixed` 含截止当日，`continuous` 持续更新）。固定截止日真实截断历史回补队列、日常调度与按需补数请求，绝不套用于 `live_trades`。

| dataset | frequency | 原生证据 |
| --- | --- | --- |
| `option_ohlc` | `1m`、`1d` | 收盘批次历史 OHLC，日线仅在允许聚合时生成 |
| `option_chain` | `1d` | 当日有报价的合约目录，仅证明目录成员身份 |
| `option_oi` | `1d` | 按公布日请求，另保留上一交易日 `business_date` 和公布时点 |
| `option_greeks` | `1d` | 日终 Greeks |
| `option_greeks_second_order` | `1m` | 分钟二阶 Greeks |
| `option_trade_quote` | `event` | 历史逐笔和严格早于该笔的配对报价 |

两个入口共用同一写入器。先查已有发布和签名归档，目录、持仓量还复用同许可、同版本的原生日快照，合并归档只取请求的上市根。缺失时按日期、根、原生流和任务登记有限期优先级，同一工作共享重试、限流和拆片。撤销只删除该任务的兴趣。实时连续性优先，保留后台进度。历史 OHLC、实收成交聚合、成交配对报价、独立报价互不替代。

验收要覆盖完整原生窗口的所有末级切片，行数、身份、可见时间和接收时间均须可核对。空响应不会转换为零值。严格配对缺失和冲突、无有效 gamma 的 Greeks 均保留缺口。非 OHLC 发布为 `dataset_options`，主键由合约 `instrument_id`、`exchange_ts_ns` 和 `record_id` 组成，配对记录用序号、交易所、条件区分。同一行的 `payload_json` 保留流名、到期日、执行价、方向和原生字段，价格和希腊值按十进制字符串传递。

## 合成计划与缺口

以下最小例子可用 `PYTHONPATH=python python -B` 离线运行。只有 MINI 的 SPY.ARCA 半日市不能满足综合量需求。

```python
from datetime import date
from hashlib import sha256
from fertile_finance.core.market_protocol import AssetKind
from fertile_finance.core.object_ref import LicensePolicy, ObjectRef
from fertile_finance.data_layer.history_partitions import Series
from fertile_finance.data_layer.source_plan import (
    Access, Candidate, MINI, Request, coverage, equity_windows, resolve,
)

day = date(2025, 7, 3)
window, = equity_windows(day, day)
close = window.spans[-1][1]
request = Request("SPY.ARCA", AssetKind.ETF, day, day, close,
                  basis="raw_unadjusted", volume="consolidated")
policy = LicensePolicy("fixture", False, False, False, True)
rights = [Access(MINI, policy, configured=True, synthetic=True)]
series = Series(MINI.source, MINI.product, "bars.1m", "fixture", "v1",
                None, "raw_unadjusted")
ref = ObjectRef("dataset_bars", "test/mini", 1,
                "sha256:" + sha256(b"synthetic").hexdigest())
part = Candidate(series, MINI.stream, request.key, "SPY", request.asset,
                 window, ref, close, close, synthetic=True)
plan = resolve(request, [part], rights, checked_ns=close)
assert window.expected_minutes == 210
assert coverage(plan)[0].gap == "coverage_mismatch"
```

若明确接受 MINI 并选择 MINI，计划选择该日、该来源和该版本并保留许可与摘要。次日才收录的综合量只能推进次日的 `recorded` 查询。公开可见性检查 `available_ns`，收录可见性另检查 `recorded_ns`。迟到更正保留独立版本。明确版本和来源优先于可选默认值，不能将两个流的成交量相加。相同时刻的冲突版本要求复核。

| 计划缺口 | 后续动作 |
| --- | --- |
| `restore_archive` | 账本保有归档回执，本机副本已释放。独立授权恢复后重新核对原绑定 |
| `retryable_missing` | 可申请补数，计划到此结束 |
| `not_visible`、`coverage_mismatch`、`ambiguous_source` | 保留截止时间、量口径或多来源歧义，等待数据或另提需求 |
| `sparse_not_approved`、`incompatible_basis` | 按策略复核，只有明确批准才接受已核验的稀疏会话或逐段口径 |
| `disabled`、`unauthorized`、`payment_required`、`unsupported` | 复核配置、授权、费用或实现范围。无供应商调用 |

## 日历、快照和回滚

- `minute-task.v2` 的内存键覆盖稳定 ID、供应商代码、合约 ID、资产、源、产品、流、通道、价格口径、许可、交易日和版本化区间。内容由单独的 `ObjectRef` 固定，原始系列版本仍保留在 `Series`。同一日可以有多个采集键，同一键可以有多个内容版本。
- 美股仍用 `xnys-history-v1`。跨夜使用获准的 `xcme-*` 交易日区间，`session_date` 按左开右闭的分钟终点归属，维护时间没有归属。合成区间覆盖 1,380 分钟。旧股票格式仍拒绝超长会话，参考期货队列单独处理。事件序列使用 `event-utc-v1` 日期，不生成股票交易日。T+1 公布的 OI 在 T 日不可见。
- 分钟研究转换只通过 `ingest_projection.project_minutes` 读取已核验的双副本回执和对应本地内容。`publish_minutes` 在显式授权后复用研究快照发布器，按来源和交易日独立写入 `feeds/{source}/{job_key}`，保留输入依赖。仅准入成功并有清单的研究对象可交给后续回放准备。供应商拆股调整无法证明当时可见，禁止作为时点调整输入。未确认缺口不填零。
- `progress(plan)` 分别返回采集时间、双副本回执和研究快照引用。将发布返回的候选纳入新目录快照才能推进新计划的发布水位。旧计划保持不变。统计有效性需另有清洗回执。
- 回滚时停用新规划和发布调用，恢复旧版调用方。无生产账本迁移，不重写既有分区、回执和签名。保留新研究对象与原始证据，旧程序不得把新对象并入旧水位或降级重放。
- 当前 HTTP 接口不变。后续对外发布需版本化来源、产品、流、模式、成交量与价格口径、交易日历、采集键、可见性、分区引用、分层水位、缺口与动作，按 Finance 导出、Web 同步、Frontend 生成、Fertile 集成的顺序推进。

合成回归位于 [test_ingest_source_plan.py](../../tests/test_ingest_source_plan.py)。运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p "test_*ingest*.py"` 时使用源码树外的隔离数据目录。

股票出口在提供资产类型的账本上只读取股票和 ETF。开发投影复用须与接收账本中的场所、资产、定义版本和归档回执一致。未获当前用途授权的原生日线配置不阻止已授权且允许聚合的同口径分钟路径。
