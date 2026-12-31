# 统一行情需求与补采

[Finance #431](https://github.com/viramoon/finance/issues/431) · [来源能力](minute-source-plan.md) · [研究 SDK](../unified-research.md#缺数与研究恢复) · [托管计算](../research-v4-protocol.md)

研究员在私有开发工作区用 SDK 提交需求。持有者在生产机 Web 的「数据需求与补采」选择是否接收、是否允许新增历史采集、独立的收件与回执目录、默认优先级和期限。持有机的快照服务读取受保护设置，用原有采集器和账本处理缺口。研究计算关闭时，已授权的数据请求可独立处理。

## 请求

纯数据请求和 [v4 草稿](../research-v4-protocol.md) 的 `market_requirements` 共用同一行定义。研究草稿的每行自带起止日期，SDK 提取市场字段送出，计算代码、课题名、程序、凭证、路径和授权不进入收件区。以下为 `market-request.v2` 字段示例。真实请求由 `runtime.research.data_request.MarketRequest.encode()` 生成规范 JSON，日期、授权、身份和时钟以实际目录为准。

```json
{
  "schema": "market-request.v2",
  "priority": 8,
  "created_at": 1767225600,
  "expires_at": 1767312000,
  "as_of_ns": "1767225600000000000",
  "start_date": "2025-11-03",
  "end_date": "2025-11-28",
  "requirements": [
    {"instrument_id":"stock:NVDA:XNAS","frequency":"1m","dataset":"stock_bars","source":"databento","product":"mini"},
    {"instrument_id":"index:SPX:CBOE","frequency":"1m","dataset":"index_bars","source":"ibkr"},
    {"instrument_id":"option:SPXW:OPRA","frequency":"1m","dataset":"option_ohlc","source":"thetadata"},
    {"instrument_id":"option:SPXW:OPRA","frequency":"1d","dataset":"option_greeks","source":"thetadata"}
  ]
}
```

- 每行必填规范的 `instrument_id` 和 `frequency`。可用 `start_date`、`end_date` 缩小范围。日期含两端，按美国交易日历和具体期货交易日展开。同一口径的重叠交易日去重。最多 500 行、展开前合计 10 万个交易日分区、64 组输入、每组 50 万条投影记录。单行日期跨度日线最多 7305 天，其他粒度最多 1080 天。
- `dataset` 缺省为对应资产的价格序列，期权默认历史 OHLC。`source`、`product`、`version` 可限制来源、产品与核准的原生版本。省略版本时要求能唯一选源。任一显式约束与名录、许可、最低粒度或因子要求冲突即阻断。不得把参考指数替换为基金，或用连续合约代替期货实际合约。
- `created_at`、`expires_at` 是 UTC 秒，有效期最长七天。优先级为 0 到 9 的整数，数值越高越优先。缺省时持有机在首次受理时固定默认值，默认优先级 1、有效期一天。可选的 `request_id` 为 64 位小写十六进制随机标记，区分同秒独立提交。请求身份是规范字节的 SHA-256。
- `as_of_ns` 为正整数的十进制字符串，按 UTC 纳秒计。指定时只能缩短开发可见窗口。草稿使用 v4 自身的截止时间、优先级和预算到期时间。

| 数据源和产品 | 数据集 | 频率和约束 |
| --- | --- | --- |
| Databento `summary` | `stock_bars`、`etf_bars` | `1d` 的默认原生日线。常规时段价格、含盘前盘后的综合量，T+1 可见。拒绝 SUMMARY 分钟 |
| Databento `mini` | `stock_bars`、`etf_bars` | `1m` 的默认来源，保留观测场所成交量。只有未固定产品且因子显式要求观测量并允许聚合时，才可用完整 MINI 分钟生成日线。缺许可、缺数据均不换源 |
| IBKR `underlying` | `index_bars`、`future_bars` | `1m`，也允许从完整分钟生成 `1d`。现金指数成交量为空。期货用 `future:ES-20250321:CME` 这样的到期身份 |
| ThetaData `options` | `option_ohlc` | 历史 OHLC `1m`，可按精确合约聚合成 `1d` |
| ThetaData `options` | `option_chain`、`option_oi`、`option_greeks` | `1d`。持仓量按实际公布日核验 |
| ThetaData `options` | `option_greeks_second_order` | `1m`，核对独立订阅 |
| ThetaData `options` | `option_trade_quote` | `event`，逐笔成交及严格配对的先前报价 |

期权按精确根请求，SPX 和 SPXW 分开，输出标明到期、行权价和权利方向。期权非 OHLC 交付为 `dataset_options`，保留 `record_id` 和含原生流标识的 `payload_json`。独立报价、实时逐笔聚合、历史 OHLC 和成交配对报价各自独立，不静默替换。

## 数据持有机

1. 用 `Sources`、按用途核准的 `Access` 与可选的期权根生效区间构造 `data_layer.market_requirements.Catalog`。用 `identities(day, as_of_ns)` 查询当日可验证的标的。股票与 ETF 依赖按可见时间核验签名的名录。IBKR 核准的历史范围可先提升登记优先级，再提升实际采集优先级。期权开启全根历史授权时，允许临时请求未写入焦点 CSV 的合法根。请求不改变常驻 CSV 和实时订阅。
2. 将独立的开发与留出发布器、私有日志目录、健康信号、批准的开发截止时间和目录交给 `runtime.research.market_inputs.MarketPreparer`。仅持有者能绑定 `factor_rule(request, part)`。每次重试重核许可和名录。先验证已有开发对象，再核对本地与双副本归档，已采集的数据直接清洗发布。缺口需要额外的 `backfill` 操作许可，仍受未计费范围、供应商配额、健康信号和实时任务约束。
3. `task_demands` 只登记有限期的提级，执行由各自原生采集器负责。相同合约、原生流、版本、交易日和口径共享实际作业。实时连续性优先，其次为显式紧急需求（8 和 9）、常规研究与纯数据请求（0 至 7）、常驻重点和长尾历史维护。后台保留轮次。取消、过期或完成只撤销本请求的优先级，已有存档保留。
4. 行情证据按原始事件时刻与首次可见时刻验收，不回填、补零或插值。开发与留出目标物理隔离。只有未指定历史截止时间且持有者另行开启新增历史时，才可在确证缺失后预留新采观测值。已有记录不得重分类，晚到样本保留真实时钟。历史研究严格按截止验收。发布后核对不可变快照、清洗摘要和分区。
5. 数据请求调用 `runtime.research.market_requests.process_requests`。每轮默认轮询 16 项，最多 128。某一路被拒绝时，其余获准来源仍可采集与交付。存在待处理分区时整体保持等待，所有可处理项完成后按剩余阻断原因返回。研究计划需所有必选数据通过验收才能冻结。

## 只读状态与跨仓对接

收件区写 `market/requests/<key>.json`。独立回执区的 `market/progress/<key>.json` 保存等待状态，`market/receipts/<key>.json` 保存不可变终态。`market-receipt.v2` 的 `datasets` 含逐组来源、版本、已核验数、需求总数、状态、原因码、核准口径与已交付的对象引用、清单摘要和清洗摘要。只有获准的接收方读取。Web 管理端只投影获准字段。SDK 取消写 `market/cancellations/<key>.json`，持有机本地取消由同一处理函数核实。

本机 SDK 在多源交付复验成功后按 `sources` 的顺序返回临时的 `source_checks`。每项以对象摘要绑定观测行数、用途、事件后收录数和适用的下一开盘迟到数。原回执和本地登记格式保持不变。期权始终只供观察，价格列沿用原行情审计。合约链、持仓量、希腊值和逐笔配对的产品内数值见[按交付回执复查期权](../unified-research.md#按交付回执复查期权)。

研究员可调用 `progress, frozen = desk.prepare_study(draft)`，仅投递市场需求。继续使用原草稿重试。返回的 `frozen` 是已逐项复核托管许可和截止时间的 v4 计划，未就绪时为空。受信任的本机控制端也可直接 `preparer.prepare(draft)`，或用 `ResearchAgentSDK.submit(draft, market_preparer=preparer, mode="draft")`。已有冻结引用不可替换。数据就绪不授权计算或交易。核对计算内核支持的粒度和输入数量，再按原有流程提交。`Prepared.status` 仅含覆盖统计、按数据集去标识的进度及稳定缺口码。旧回执的只读摘要可用 `legacy_market_status` 查询。

## 一次迁移

停止旧收件器的新认领。旧 Colab 主机只执行 [收尾](../colab-research.md#旧版-drive-任务包)，核对在途结果、释放、回执和提级撤销。对未过期、未结算的历史数据需求，`migrate_requests` 将旧请求转换为新收件区的不可变清单。读取旧回执只用于判断终态，旧对象和原生账本不覆盖。只有获准同步研究反馈时才调用 `migrate_feedback`。断线按相同键重试，确认迁移完成后停止旧入口。

## 离线回归

```sh
PYTHONPATH=python:tests python3 -B -m unittest test_market_requests test_research_market_inputs test_unified_data_only test_option_requests test_ingest_reference_demand test_ingest_drive_colab
```

使用私有临时目录、合成合约名录和本地 Drive 替身。不连接供应商、账户或真实计算环境。
