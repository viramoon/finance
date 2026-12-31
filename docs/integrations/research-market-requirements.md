# 研究任务的逐标的行情需求

适用 [Finance #309](https://github.com/viramoon/finance/issues/309)。计算和投递协议沿用 [research.v4](../research-v4-protocol.md)。所有代码入口均在获准的数据持有机运行。研究者在草稿中将空的 `dataset_refs` 替换为以下字段。

```json
{
  "market_requirements": [
    {"instrument_id":"etf:SPY:ARCX","start_date":"2024-01-01","end_date":"2025-12-31","frequency":"1m"},
    {"instrument_id":"etf:QQQ:XNAS","start_date":"2020-01-01","end_date":"2025-12-31","frequency":"1d"}
  ]
}
```

示例中的场所和类别须以当时名录为准。日期为含两端的交易日范围，允许重叠。最多 500 条、拆分前累计 10 万个交易日分区。同标的同粒度按交易日去重，日线和分钟线各自保留。优先级、过期时间、窗口和计算约束来自 v4 原计划。供应商、行情产品、授权、路径或原生下载参数不得写入需求。已冻结的输入不能再指定需求。

## 数据持有机

1. 用已获准的 `Sources`、按用途批准的 `Access` 和经审核的期权根生效区间构造 `data_layer.market_requirements.Catalog`。在受控环境用 `identities(day, as_of_ns)` 取当日可选 ID。股票和 ETF 来自按可见时间核验签名的名录，现金指数和到期期货来自参考合约范围，期权根还需通过授权的日内合约范围校验。不得从最新成分或已观测的成交反推目录。缺少历史名录就停止。日期和时段沿用美国市场日历及具体期货交易日。期权按根提出需求，输出依到期、执行价、方向分别计算。
2. 用同一数据目录、独立的 dev 与 holdout 发布器、私有本地日志目录、健康信号文件和已批准的开发截止时间构造 `runtime.research.market_inputs.MarketPreparer`。由持有机绑定 `factor_rule(request, part)`，按已批准的研究约束指定最低粒度、价格基准、成交量口径及日线聚合许可。不得接受研究草稿自授权限。通用股票研究默认选未复权的综合成交量，观测成交量仅对明确要求相同口径的任务启用。参见[分钟来源契约](minute-source-plan.md)。
3. 在控制端调用 `preparer.prepare(draft)`。每次重试重核权限和范围，只在所有需求就绪时返回 `plan`。可通过 `ResearchAgentSDK.submit(draft, market_preparer=preparer)` 接入既有提交验证，使用相同的 dev 目录。继续执行 v4 的授权、时间点及引用检查。将冻结后的计划按原路径投递至 Drive，计算端不接触数据持有机、原生行情凭据或预检草稿。新入口不依赖旧 ZIP 及旧数据池。原 `colab-task.v1` 回执恢复和冻结计划读取流程不变。
4. 先核验可复用的 dev 引用、双副本归档及本地证据。实际研究截止时间取批准开发截止和计划 `as_of_ns` 的较早值。任务状态中的“已登记”仅表示本地优先级意向。无授权、采集压力过高、未来时段、未核验的归档或不完整证据不得触发直接下载。重试使用同一草稿和日志目录，其他计划可共享同一原生缺口。采集器继续落实授权范围、节流、实时让行、费用硬限制、回传校验。股票意向不晚于预算到期时间失效。控制端在到期时对原草稿再核验一次，回收三类意向。
5. 股票优先使用已批准的原生日线。只有口径匹配、允许聚合且分钟覆盖完整时，才可从更细数据合成日线。不会反向展开日线，不会用分钟线满足逐笔或盘口要求。索引成交量保留空值，价格和数量使用十进制定点。相同来源、版本、资产类型、粒度的分区一起冻结。单组最多 50 万行，任务最多 64 个输入引用。无法唯一确定来源、版本冲突、时点不可见、粒度不足、超范围均停止，不拼接替代源。

## 复用、重试和授权

总仓 [#176](https://github.com/viramoon/fertile/issues/176) 现有 dev 分钟快照按已核验的 manifest 和唯一上游分区引用匹配。`minute_history` 主题、原生价格口径、来源、有效许可、交易日范围和逐分钟内容必须一致。有本地签名回执时还会复核依赖摘要。单段或分段对象 ID 不影响匹配。缺口确认前不登记下载。若历史在计划截止之后才首次可知，必须报告时点不可见，不能向过去回填。

`private_dir` 使用仓库外本机独立 0700 目录。配置仅由持有机提供，`grants` 必须明确授权本地研究和托管使用，缺口还须授权 `backfill`。`health` 复用原有采集健康信号。示例中的参数由获准的控制端持有，不能透传研究侧输入。

```python
catalog = Catalog(sources, grants, option_roots=dated_roots)
preparer = MarketPreparer(
    catalog, publisher, private_dir=private_dir, health=health,
    dev_cutoff_ns=approved_cutoff_ns, factor_rule=approved_rule,
)
outcome = sdk.submit(draft, market_preparer=preparer, mode="draft")
```

缺口状态下沿用原草稿按现有调度重试。已验证数据不会自动授权研究任务或改变计算内核选择输入的方式。获准的任务仍须使用支持所选输入粒度和数量的内核。冻结到同一草稿的选源不能在重试时更改。

## 只读状态与跨仓对接

`Prepared.status` 只含 `schema=market-coverage.v1`、标的数 `instrument_count`、按粒度统计的交易日分区数 `partitions`、`required`、`verified`、`ready`、`state` 和 `gaps`。每个缺口仅包含稳定代码、中文原因、计数。状态为 `pending`、`blocked` 或 `ready`。只有 `ready=true` 且通过原有任务检查才可提交。核验数据完成但冻结失败时仍不能启动计算。

旧只读摘要及进度用 `legacy_market_status(summary, progress)` 映射。旧单源、多源采集状态均转换为等待补数，未知原因不展示原始字符串。总仓负责持有机接线、调度重试及已有 Drive 权限隔离。[frontend #182](https://github.com/viramoon/frontend/issues/182) 可复用聚合字段。只转发上述白名单，不转发标的清单、日志、对象标识、供应商、原生命令和精确产品版本，网页不提交计划、不管理采集器。

## 离线回归

使用合成名录、短交易日、私有临时目录和本地 Drive 替身运行 `PYTHONPATH=python:tests python3 -B -m unittest test_research_market_inputs test_ingest_databento test_ingest_drive_colab`。测试不连接供应商或真实账户。

## 纯数据计划

研究者声明一个确切标的、自然日期区间和 `1d` 或 `1m`。开发镜像缺数时，使用 [统一 SDK](../unified-research.md) 的 `Workspace.data_requests`。它先检查获准开发区的完整对象，能复用就直接校验和导入，不能复用才提交。该入口没有模型、代码、路径、凭证、授权或计算目标。现有 v4 托管计划仍要求独立授权。

- 请求在独立收件区的 `data-only/requests/<sha256>.json`。用 `DataPlan.encode()` 得到规范字节和键。协议为 `market-request.v1`，类型为 `data_only`，字段仅含 `instrument_id`、`start_date`、`end_date`、`frequency`、`priority`（0 到 9）、`created_at` 和 `expires_at`（UTC 秒，最长七天）。一个请求只对应一条可唯一确定口径的价格序列，不接收期权根或合约链。
- 持有机串行调用 `runtime.research.data_only.process_requests`。收件、回执、开发、留出目标必须各自独立。按游标公平轮询，有效请求经原有名录、来源、开发边界、费用、归档和许可检查。只有实际缺口才写入采集需求，沿用原优先级和健康退让。单次最多处理 16 个请求（可设至 128），过期撤销该任务兴趣。重试沿用原来的数据口径。
- 等待期间在独立回执区写 `data-only/progress/<sha256>.json`。终态为不可变的 `data-only/receipts/<sha256>.json`。回执 `market-receipt.v1` 只回传绑定键、状态、原因码、所需与核验交易日数。通过时附上对象引用、清单与清洗摘要。永久缺权、不可见、身份歧义或质量异常返回阻断原因。临时离线、采集退让与同步延迟可重试。
- 发布前统一核对标的、原始分区证据、交易所日历（含半日市）、逐根时间、开高低收和成交量。任何缺口都不得补零、插值或静默删行。清洗输入行数指原生数据按既定规则投影出的标准行情行。发布后核对不可变对象、分区、清洗凭据并回读回执。研究端再按所声明区间逐根核对。
- 研究端从 `ws.datasets()` 读取行情标的时，使用完整的类型、代码和场所，例如 `etf:EXAMPLE:XNYS`。分区检索用的大写键不改变原标的身份，旧查询仍可复验。新需求按标的名录与许可独立审核。
- 纯数据接收端按请求核验交易日历，期货用 CMES，美股接受 XNYS、XNAS、NYSE 和 NASDAQ。日线按各自日历查下一次实际开盘，包含冬夏令时、短市、周末和休市。期货下一交易日可在当前 UTC 日期内开盘。收录时间必须严格早于开盘，恰在开盘或更晚只可观察。分钟线按下一根开盘判断。收盘后至下一交易日开盘之间的收录只可能赶上当日最后一根的下一开盘。
- 纯数据回执的 `received_after_event` 与错过开盘的数量分开，分钟的 `late_for_next_open` 由 SDK 复验提供。使用 `observations=True` 做完整行情的审核或镜像导入时，仍需通过日历、行情完整性及修订一致性校验，结果标为 `observations_only`。只投影部分字段时仅核对时钟，不证明整组行情可交易。
- 默认仍按原始可见时间执行开发截止。持有方可单独授权 `reserve_new_history`。仅对日期处于开发期、本地和归档均无数据、预先登记的全新 Databento 补采分区，在登记有效期内允许按真实到达时间发布为开发观察数据。普通分钟发布器必须调用 `market_quality.reserved` 对同一持有机登记簿排重。已有或部分收录的分区不可重分类，原留出不可提升。到达时间晚于下一开盘的日线不能用于该开盘模拟，分钟线须用适用的逐时点验证。严禁把事后补采改写为历史已知。
