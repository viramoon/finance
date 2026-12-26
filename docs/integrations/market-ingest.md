# 美股分钟补录和期权长期采集

股票及 ETF 的历史覆盖范围由独立名录决定。获准使用的 Databento 一分钟文件只在初始化时读入。交接日之后的分钟线全部走现有 IB Gateway 只读会话。期权使用本机 Theta Terminal 的全市场成交订阅，日链和未平仓量另走本机 HTTP 接口。各路默认关闭，可分别启用。

[分钟历史来源与分区计划](minute-source-plan.md)说明本机只读解析、恢复与独立补录的边界。

| 要查的范围 | 依据 | 查询入口 |
| --- | --- | --- |
| 实时关注、已订阅和行情新鲜度 | 雷达的候选、额度、实际 L1 回报 | [市场雷达接口](market-radar.md) |
| 股票和 ETF 每天应采集的分钟线 | 有效名录、交易日历和已落盘的真实分钟 | `scripts/finance-ingest ... status` |
| 期权实收逐笔与报价 | 已确认订阅后的消息、断线及重放记录 | 同一状态命令的 `options` |
| 已发布的历史分区 | 每个来源的许可、版本及校验回执 | [历史仓库](../history-archive.md) |

## 生产机的自动路径

生产机由总仓的本机管理页接收授权。下面是服务实际使用的子命令，便于定位故障。首次安装无需准备证券 CSV、Databento 文件或自行调用这些命令。

1. 仅在有归档授权时，先按来源运行 `finance-ingest --data-root … resume --config … --series … --recover-legacy`。本地账本存在就校验归属和 SQLite 完整性，保留采集进度。缺库时核对双副本连续索引，再原子装入缺失的账本。两端无索引时可扫描旧 History 回执，逐个验证签名、版本、许可、分区键和两份内容，最多同时暂存一个原件。旧回执能还原有证据的完整分钟、日链、OI 和实收逐笔，不能推断以前的全量名录、未发布的任务和断线次数。旧股票归档会重新加载当前名录。不能访问存储或副本冲突会报错，不能视为空盘。
2. IBKR 授权对应 `finance-ingest --data-root … automatic --approved --ib-license …`。直接下载 Nasdaq Trader 的 [Nasdaq](https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt) 和 [其他市场](https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt) 目录。沿用下方分类和交易所规则。校验两份生成日期、页尾、范围、重复及缩减保护。只有缺库时才无种子初始化，交接日取现有调度器下界 2007-01-01。该日期不代表证券上市、获得授权或保证可用的日期。历史任务保留实际拒绝、空缺和已验证覆盖。官方目录不能还原已退市证券的完整历史。
3. 再次刷新不会重新交接。保留同场所同类型已确认的合约身份，新增、改名、迁移和移除只在未排程的日期生效。下载失败或同日目录冲突时保留最近可靠版本。索引和期货仍由下方已授权的独立参考合约范围决定。
4. 普通分区仍通过下方 `archive` 异步发布。另设 `ingest.rows` 系列，沿用每个来源的许可、来源名、产品和四项归档权利。用 `finance-ingest --data-root … checkpoint --config … --series … --release` 分批保存名录、已尝试任务、原始回执、非股票参考行情、未完整分钟及期权研究证据。只有两份索引和内容都验证后才能按热窗口释放已完成的参考行情和期权原始明细。可继续合并的局部分钟、报告、待处理工作和远端历史保留。未尝试的 IB 任务在重建时由原调度器按历史有效名录幂等补排。报价与委托通道相互独立。
5. 读取逐笔、Greeks、OHLCV 或参考行情证据时，用 `finance-history --config … study --series … --kind study --instrument SYN --day 2025-11-28 --table pairs --output …`。按日期和根取一个经过校验的分区，可重复指定 `--table`，默认保温一小时，`--refresh` 检查较新索引。输出应放入私有目录的新文件。参考行情用 `--kind minutes`。面向策略的 F1 读取仍按原始价格口径和首次可用时间检查。

## 高级运维中的无种子初始化

新建账本时可以只用 IBKR。先用小名单、短日期验证权限、磁盘和缺口。下列参数从 2025-12-01 这个交易日开始请求。交接日本身不采集。

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" init \
  --universe /private/ref/approved.csv --approved --no-seed \
  --through 2025-11-28 --ib-license private-underlying
```

再按下文启用 `ib.full_market`。交接日下限为 2007-01-01，次日临时休市，首个可排程交易日为 2007-01-03。交接一经提交不可原地倒改。要更早开始，应在停止写入并保留旧库后，使用独立数据根和当时有效的名录初始化。按生效日依次装入各版名录，再启动大范围排程。今天的成分股会漏掉退市和换代码的标的，亦可能对上市前日期发起无效请求。

[IBKR 最早记录接口](https://www.interactivebrokers.com/docs/tws-api/doc/md/earliest-data-point)按确切合约、数据类别与时段返回首个可用时间。可单独使用 `reqHeadTimeStamp(TRADES, useRTH=1)` 查证并取消请求。服务不会对名单逐个自动探测，首条记录也无法证明中间每分钟都存在。[历史限制](https://www.interactivebrokers.com/docs/tws-api/doc/md/market-data-limitations)中的半年限制适用于 30 秒及以下的柱。退市、换交易所前的记录、已到期期权及过期超过两年的期货另有限制。盘中延迟、历史无成交和权限拒绝均不会靠延长运行时间自动消除。

按默认间隔估算，100 个代码 × 252 个交易日 × 1.5 秒约 10.5 小时，1 万个代码约 44 天。还需计入新交易日、实时请求、慢响应及重试。日期跨度很大时优先给今天建任务，分批推进的 `planned_through` 仍代表连续排程位置。今日任务开始后名录更新须晚于最新已排期日。

## 准备名录与一次性交接

在私有数据根运行。示例路径、日期和许可标识均须换成实际值。不要把原始数据、账户、授权文件或密钥放入代码仓库。先核实行情、非展示计算、本地记录、参考数据和备份的使用权。只有明确核准本地用途后才使用 `--approved`。云端另行核准。

```sh
export FINANCE_PYTHON=/private/build/venv/bin/python
export FERTILE_DATA_ROOT=/private/data
export FERTILE_MARKET_SOURCE=ib
export FINANCE_MARKET_RADAR_FILE=/private/radar.yaml
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" init \
  --listed /private/ref/nasdaqlisted.txt --other-listed /private/ref/otherlisted.txt \
  --through 2025-11-28 --ib-license private-underlying \
  --databento-license private-seed --price-format decimal \
  --input /private/seed/*.csv.zst --approved
```

- 名录可用同一批次的两份 [Nasdaq Trader 代码目录](https://www.nasdaqtrader.com/trader.aspx?id=SymbolDirDefs)。要求两份文件的结束标记中有相同且有效的生成日期，生成时刻可以不同。官方八列 `otherlisted.txt` 的生成时间尾行可省略最后一个空字段。证券行仍须与表头等宽。缺失或重复结束标记、时间戳旁夹带内容或结束标记后出现其他记录均会拒绝导入，保留原文件并重新取得同一批次。依据 ETF、测试标记、证券名称和交易所识别股票和 ETF，过滤测试品种、权证、优先股、票据及无法分类的项目。查看 `stocks`、`etfs`、`test_issues`、`other_or_unclassified` 和 `unsupported`。名称过滤可能漏选，需复核。没有内置固定股票池，也不需要逐只加入 watch。
- 有已审定的精确名单时，将两个目录参数替换为 `--universe /private/ref/approved.csv`。表头为 `symbol,venue,asset`，可加 `con_id` 列。使用大写代码、点号表示股类、IBKR 主交易所和 `stock` 或 `etf`。每个代码唯一，至多 5 万项。指数、期货和其它资产的实时监控仍由雷达处理。交接前导出的历史如含已退市代码，需预先核对当时的代码映射。当前名录不能还原历史成分股。
- 提供一次性本地 [Databento OHLCV-1m](https://databento.com/docs/schemas-and-data-formats/ohlcv) 导出，支持普通 CSV、gzip 和 Zstd。文件须含 `ts_event,symbol,open,high,low,close,volume`。需要完成 symbol 映射，时间为 UTC 分钟起始的整数纳秒或带 UTC 偏移的 ISO 时间。若提供 `rtype`，只接受 `33` 或 `ohlcv-1m`。原始 10⁻⁹ 定点整数用 `--price-format fixed-1e9`，实际美元十进制用 `decimal`。按未复权、同一数据集导入，拒绝重复分钟。导出含 `publisher_id` 或 `instrument_id` 时，同一标的在同一交易日的各分片必须使用一致的来源和合约标识。缺少这些列时只能核对代码映射，须在导出时审定。只保留 XNYS 常规时段。名录外记录默认拒绝，核实后用 `--skip-unlisted` 跳过并计数。
- 将最后一个已完成的种子日填入 `--through`，该日包含在交接前。可一次传入多个分片。在私有数据根下预留外部排序和数据库空间，导入完成并校验原文件后才原子发布。源文件摘要、格式、名录摘要、日期和许可共同确定交接。完全相同的输入重跑只核验，不重复导入。修改输入或日期会被拒绝。没有获准的历史文件时可省略输入、价格格式和种子许可，显式使用 `--no-seed`，仅从交接日之后开始。
- 工具不访问 Databento 网络接口，不读取 API 密钥，也不会消耗免费额度。空缺的种子日或稀疏分区不会触发第二次下载。种子日的统计仅覆盖导出中实际出现的标的。只将逐分钟齐全的分区发布为完整股票历史。

导入后检查 `minutes.seed` 的 `first_day`、`last_day` 和 `absent_sessions`。最后一项列出从首个观测日到交接日之间完全没有数据的交易日，不把周末、休市日或个别标的的无成交分钟算作缺整日。种子资料最早在全部文件验证完成时可用。

升级后先看 `minutes.seed_validation_required`。若为 `true`，暂停采集写入，保留账本备份，使用原名录、原分片及原参数重跑一次 `init`。工具在私有临时目录重建对照数据，校验摘要、合约标识、覆盖及尚在本地的原始分钟，仅登记验证结果，保留已有分钟、时间戳与归档标记。原文件缺失或校验失败时，交接工具暂停读出及发布该种子，交接日后的 IBKR 队列仍可独立运行。已发布的历史需要另行核对来源，复核不会改写远端。`archive --follow` 跳过待复核种子并计入错误，继续处理其他来源。

若旧 Nasdaq 目录因票据过滤规则更新而生成不同摘要，先在账本只读副本核对交接日名录。下面的查询可还原当时的四列名单，包括后来退出的标的。经人工审定后，在私有目录用含列名的 CSV 保存结果，改用 `--universe` 指定该文件，其余初始化参数不变。只有得到相同的交接摘要才能通过。若名单中有误分类且影响种子内容，先停用该数据集并核查，不能直接修改账本。后续名录通过 `roster` 单独更正。

```sql
SELECT symbol, venue, asset, coalesce(con_id, '') AS con_id
FROM listings CROSS JOIN handoff
WHERE since <= through_day AND (until_day IS NULL OR until_day >= through_day)
ORDER BY symbol
```

名录新增、退出或合约变更时，提交完整的新一版名录。生效日要晚于已排程的最后日期和上一版生效日。已排程的旧任务使用原身份，后续交易日采用新版名录。相同日期和内容可重复提交。单次缩减超过 10% 要检查文件是否截断，确认后再加 `--accept-shrink`。

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" roster \
  --universe /private/ref/approved.csv --as-of 2025-12-01 --approved
```

## 指数和按到期日指定的波动率期货

如已获许可，可在下方 `ib.full_market` 中加入 `references`。映射值是每个代码独立的起始交易日（含），可以早于股票交接日。仅支持 SPX、XSP、RUT、VIX、VVIX、NDX 以及 `VX-YYYYMMDD`，至多 64 个。VX 使用 CFE、精确到期日和 1000 乘数，不自动换月。到期日上午停止，指数不提供股票成交量。使用美股现金时段对照，不含期货夜盘。历史数据使用同一只读会话和节流，单独保留在私有分钟库，股票归档与回测不会把它们当股票。撤掉对应代码后重启会停止该代码的历史排程，保留原有记录、实际拒权与交易所绑定。

```yaml
references:
  VIX: "2025-11-28"
  SPX: "2025-11-28"
  VX-20251217: "2025-12-01"
```

历史名单不会自动占用实时行情线。需要盘中约每分钟刷新的底层还应在雷达的 `core`、锁定列表或经筛选后实际订阅，且当日名录或参考合约与确认的合约相符才能长期写入。60 秒为单标的请求冷却下限，排队、重连和限速可使有效间隔更长。配套[期权分钟与覆盖查询](option-history.md#分钟行情和缺口)单独授权。

## 启用实时与后台采集

在安装目录之外创建属主为服务用户的 0600 私有文件 `/private/radar.yaml`。以下可与已有的雷达字段合并。每路的 `access` 仅代表已核实的许可，填入真实的非敏感标识。IBKR 的标识必须与交接记录一致。单独使用 Theta 时可省略整个 IB 段和股票初始化。

```yaml
budget:
  lines: 100
  reserve: 5
ib:
  client_id: 96
  backfill: 0
  full_market:
    interval_ms: 1500
    max_in_flight: 3
  access:
    source: ibkr
    product: underlying
    license: private-underlying
    display_live: true
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
theta:
  stream_port: 25520
  http_port: 25503
  capture_trades: true
  access:
    source: thetadata
    product: options
    license: private-options
    display_live: true
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
```

先用目标版本的 `finance-api check-market-radar` 做只读预检。核对 [IBKR 模式与防写保护](ib.md)、回环监听、唯一 client ID 和独占数据目录。仅在获准环境按原方式启动 `finance-api`。不要同时启用 `api.subscription_owner`。每个数据根只有一个雷达写入者，启用历史队列不会新开 IB 连接或订阅额外实时线。默认 paper，禁止通过历史采集下单。

### IBKR 处理顺序

1. 以纽约日历为准，完整常规交易日有 390 根，常见半日市有 210 根。处理夏令时和特殊休市。未来临时休市或提前收盘可在雷达 `sessions` 覆盖。修改日历前先核实历史仓库 XNYS 日历与队列的收盘时间一致。
2. 在订阅切换、选中标的的分钟刷新和旧 `backfill` 复盘之外，利用剩余历史请求容量。持续有 L1 价格更新也可以使用空闲历史通道。先唯一确认 USD、SMART、主交易所及已知的合约 ID，再按目标日期发出有限的 `TRADES / 1 min / 1 D / RTH` 请求。不会把全市场加入常驻候选或由补录触发实时交易信号。
3. 09:31:03 起可补当天已闭合的分钟。同一标的盘中通常间隔 15 分钟，前台已抓到的匹配分页可直接复用。收盘约 3 秒后核对完整交易日。只按实际收到的分钟合并，不填零，不用未收盘的柱。停牌、无成交和权限限制可能造成长期缺口。
4. 先选已到期的 `task_demands`，按优先级降序、创建毫秒、作业到期毫秒、交易日和代码升序。无匹配时才对最近一次收盘和最早到期的工作约按 3 比 1 分配机会，空队列可让出容量。夜间、周末、跨日和恢复运行后继续。旧 `ib.backfill` 的收盘后三分钟至 20 点限制只影响原有候选复盘。
5. 所有历史请求共用节奏，同时在途最多 3 个。实时监控时后台最多占 1 个，盘后可用至配置上限。后台 `interval_ms` 可取 400 至 60000，`max_in_flight` 可取 1 至 3。限速通知暂停至少 60 秒。进程丢失的租约 180 秒后可重试。收盘后的单次空页、局部页或超时依次退避 1 分钟、5 分钟、30 分钟、2 小时、1 天，之后逐次加倍，最长 256 天。拒权、身份不明或非法请求须复核，不能靠缩短间隔解决。
6. **收盘后稀疏无成交复核结算（严禁填零）**：IBKR `TRADES` 历史接口对无成交分钟省略记录而不返回显式零量行。盘中局部页、收盘后单次未复核缺口、传输/限速错误或非空后的异常空页一律保持 `waiting` / `retry`（`partial` / `empty`）。仅当常规收盘截止时刻之后，连续至少两轮无错误的后台全时段请求返回完全一致的分钟集合（且无跨纽约日或价量修订）时，队列才会将该会话沉淀为已结算稀疏终态 `state='sparse'`（有实测成交柱时 `cause='settled_sparse'`，全天确认零成交时 `cause='no_trade_confirmed'`，`due_ms=NULL`），并在 `daily` 字段持久化 `settled-sparse.v1` 分钟存在位图（`'b'` 为实测有效 OHLCV 柱、`'n'` 为确认无成交省略）与仅基于实测柱的精确 `Decimal` 汇总（全天零成交为 `null`），绝不伪造零量价格柱，也避免低流动性股票/ETF 陷入 256 天无效重试。

按默认间隔，1 万次请求仅启动间隔就需要约 250 分钟。连接维护、合约确认、其它请求、重试和按账户实施的限制都会增加时间。以实际完成量评估能否当天补齐。

节流按合约确认后的请求时刻计算。共用退避截止时间写入本机账本，重连后继续生效。前台从独立只读连接检查节流和拒权记录。拒权待写入时先拦截同日匹配合约，若尚未排到当天则在排程时再次比对合约。写队列过载时暂停派发新的历史请求，保留实时订阅处理能力。请求超时会按原请求编号取消，无法确认取消写入时重连。分数成交量保留原始十进制值，缺成交量的股票和 ETF 回报不能补成零。

`TRADES` 按请求时点处理拆股。不同纽约采集日的局部页或同一时刻价格、成交量有修订的分页会以新页重新核对覆盖并重置稀疏复核计数，`revision` 表示仍有缺口。未达结算条件的空页不会改变旧数据的采集日。

### Drive 任务按需补数

[研究协调器](../colab-research.md) 先核对受限明文池，再核对已授权的 History 和本地证据。股票、ETF 按当日有效上市区间及交接日后范围建单，指数和 VX 仅使用雷达已批准的 `reference_scope` 与到期边界。仅补齐指定作业，绝不推进 `planned_through`。同一代码和日期的多份需求共用租约、实收行和限流记录。按需发布不消费常规归档游标。连续规划重启时重新核对整份当日名录。

生产服务通过 `FINANCE_BACKFILL_HEALTH` 指定 0600 的 `production-backfill.v1` 采样文件。`observed` 至 `valid_until` 不超过 30 秒。CPU 不超过 7500 基点，负载不超过 8500 基点，可用内存至少 1 GiB，已用 Swap 不超过 512 MiB，数据盘和缓存盘各剩余至少 2 GiB，fsync 不超过 50 毫秒，时差不超过 1 秒，另查各自的 `ibkr_ready` 或 `theta_ready`。过期、缺失、异常或负载过高时暂缓，前台行情独立。未启用此部署功能的单机保留常规采集。

IBKR 行情订阅不越过 `lines - reserve`。遇到通道触顶退避、前台确认、写队列压力、Pacing 或持久化的 `history_gate` 冷却均让出后台槽位。合约确认后发请求前再次核对。达到五次收盘尝试仍有传输错误或稀疏批次仍未确认时，任务停止等待并写回缺失原因，不抹掉共享作业的记录。终态与取消仅清理本任务关联。期权按[独立写者规则](option-history.md)补数，禁止调用 IBKR OPRA 作为历史替代。

### 统一显式缺口与会话终态分类

跨 IBKR 底层与 ThetaData 期权的所有分钟掩码与日级/分片状态共享同一套零填零（Zero-Fill-Free）分类语义（Rust `finance_collector::radar::bars::GapClass` 与 Python `fertile_finance.data_layer.ingest_archive.classify_session_gap` / `classify_minute_code`）：

| 统一分类 | 代表状态 / 分钟掩码 | 口径边界 |
| --- | --- | --- |
| `regular_bar` | `complete`、`archived`、`seed`、`done`；分钟 `b`、`p`、`a`、`s` | 观测到有效正价格 OHLCV 柱或已核验归档释放柱 |
| `explicit_zero_trade` | 期权分钟 `z`、`q` | 源端明确回报 `volume=0, trades=0`，OHLC 保持 `NULL`，绝不伪造价格 |
| `settled_sparse` | IBKR `settled_sparse` / `no_trade_confirmed`、期权 `checked` / `empty`；已结算会话中的 `n` | 收盘后经多轮一致性复核或完整切片查询确认的无成交省略，不生成假零柱 |
| `market_closed` | `closed`（含节假日、周末及半日市提前收盘边界） | 交易所计划休市时段 |
| `unlisted` / `outside_lifecycle` | `unlisted`、`outside` | 标的不在当日有效名录，或期权/早盘结算指数及 `VX` 期货已过最后交易窗口 |
| `unreported` | `retry` + `unreported`（如 Theta HTTP 472） | 供应商尚未发布当日 OI/EOD 或晚到批次，按退避重试，绝不推断为零 |
| `unauthorized` | `blocked` + `not_entitled` / `denied` | 缺少对应市场或档位订阅授权，须人工复核恢复后再重排 |
| `unsupported` | `blocked` + `parameters` / `oversized` / `contract` / `invalid` | 合约未确认、最小分片仍超限或请求参数不受支持 |
| `retryable_missing` / `isolated` | `pending`、`waiting`、`retry`（`partial`/`timeout`/`pacing` 等）与 `calendar`/`damaged`/`unselected`/`paused` | 盘中待采或待重试缺口，以及日历/损坏/范围变更隔离项 |

### ThetaData 成交、日快照与起点自动回补

[Options Pro 全市场成交流](https://thetadata.net/docs/Streaming/US-Options/Full-Trade-Stream.html) 需要本机已登录的 Theta Terminal。复用雷达的单条 WebSocket，在匹配订阅确认后记录。只要启用 `capture_trades`，小额、迟到、取消和更正也保留。行情权限失效、断线、队列写入异常均需检查。断线的成交无法由重新订阅自动恢复。

- 按相同纽约日、合约及成交前已观测到的最近 NBBO 配对，保存原时刻、价量、场所、条件码和有符号序列号。配对缓存保留最近更新的 10 万份合约，满载时先移除最久未更新的盘口。重连或日期切换清空盘口。每份合约另记至多四个乱序更新和失效时刻，按成交时刻向前查找。缺边的更新和被替换的盘口都能阻止沿用更早的报价。不能确认时缺报价写 `missing` 和空字段，缺规模写 `incomplete`，不使用事后报价。保留成交及相应盘口，不单独保存每次盘口跳动。
- 同一日期、底层、毫秒、合约、序列、场所和条件码只计一次。重发保留首见报价和接收时间。价格或数量冲突单独留证并暂停该底层该日的归档。观察区间、异常退出、无效消息和断线次数保留在本机，收到的逐笔数量不能证明全日无漏单。
- 另行运行下列命令，通过本机 v3 HTTP 串行获取[当日有报价的合约目录](https://thetadata.net/docs/operations/option_list_contracts.html)和[发布的未平仓量](https://thetadata.net/docs/operations/option_history_open_interest.html)。前提是该数据根已有获准的逐笔采集库。目录不含所有静默挂牌合约。常规收盘一小时后可采当日。OI 通常在美东 06:30 左右公布，业务日为上一交易日，保留发布时间和实际采集时间。空回报或 OI 的 HTTP 472 标为未报告，不推断为零。

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" snapshots \
  --http-port 25503 --interval-ms 500 --limit 1000 --follow
```

`--follow` 从最近可用日开始，后续从最早已有记录起检查漏日，处理未完成的 OI。异常目录单日退避 10 分钟，期间继续处理其他日期与待补 OI。合约已在目录日前过期或 OI 缺有效发布时间时保留待核查状态。按底层汇总不同挂牌根，例如 SPX 与 SPXW 同日归入同一分区，合约字段保留原根。归档 OI 时等同组各根都得到结果再发布。

[期权历史与分钟研究写者](option-history.md#分钟行情和缺口) `finance-options sync --follow` 在配置 `history_start` 后会自动向起点渐进回补：首次启动先规划最近两个交易日，随后按有界批窗口 `backfill_batch_days`（默认每次 `2` 个有新增任务的历史交易日，可配 `1..30`）自动跳过已排期日期并向 `history_start` 递推建队；当盘中/近两日到期任务暂时排空时立即续补下一批历史交易日而不空等，当未完成历史分片（含退避中的 `retry`）达到 `50,000` 上限时暂停扩展，同时 `next_job` 保持每 5 轮优先分配 4 轮给盘中实时与最新交易日，重启后由 `schedules` 游标与 `work` 主键幂等续跑，无需手工停写执行 `plan`。

旧版已按挂牌根分别发布的日链和 OI 保留原有分区。继续使用原系列版本，逐份核验双副本后可用 `--release` 释放暂存数据。读取这些日期需分别指定当时的挂牌根，例如同时读取 `SPX` 和 `SPXW`，只读 `SPX` 不能代表旧版整组。更换系列别名不会重写原回执。新归档按 SPX、VIX、NDX、RUT 底层分组，保留 SPXW、SPXPM、SPXQ、VIXW、NDXP、RUTW 等原根标识。单次补指定日期时替换为 `--day 2025-11-28`，按批次重复运行直到没有待处理项。不会增加 WebSocket 连接。策略分析或 AI 结论仍由本地消费方生成。

## 核对覆盖与处理异常

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" status \
  --start 2025-11-28 --end 2025-12-02 --symbol TEST
# 仅在核实权限恢复后执行
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" retry-blocked \
  --day 2025-12-01 --reason not_entitled
```

`status` 默认当天，最多 367 个自然日。报告不输出逐笔或价格。对照 `through_day`、`planned_through`、`roster_date`、名录和导入摘要。检查最近一小时完成量 `completed_last_hour`、最早待补日 `oldest_pending` 和每天的报表。

| 字段 | 解释 |
| --- | --- |
| `symbols / complete / bars` | 当日任务数、完整标的数和真实分钟总数 |
| `missing_minutes / missing_closed_minutes` | 全天尚缺和截至当前已闭合但尚缺的分钟数 |
| `waiting / running / retry / blocked / causes` | 待处理、租用中、退避、需人工复核及按原因计数 |
| `requests / seed_sparse / archived` | 已领取的后台尝试次数、种子稀疏分区和已校验归档数 |
| `options` | 逐笔数、未配对数、更正、重发、冲突、连接区间计数及最后落盘时刻 |
| `option_days` | 有报价的根和合约数、OI 行数、待处理、未报告及已归档数 |

`--symbol` 增加该股票或 ETF 各日的状态，`due_ms` 是 UTC 毫秒重试时间或租约到期时间。复核 `contract`、`not_entitled` 或 `invalid` 后，可按交易日和原因重新排队。若处于日历或损坏隔离时又收到拒权，先复核拒权，原有日历和局部页在后续请求中重新检查。不要抹除账本来绕过拒权或重新初始化。

- `calendar` 表示已排程的未完成任务与当前交易日历冲突。确认并调整日历、重启后，对有交易的日期用 `retry-blocked --day YYYY-MM-DD --reason calendar`。收盘时刻变更时将原局部页留在私有 `retired_pages` 表，从空页重新采集。确认整日休市的任务保持隔离。若已按整日休市跳过一个实际开市日，同一命令会在交接日之后、已排程范围内，对没有任务的 XNYS 交易日按当日有效名录重建任务。已归档的历史需要单独复核。
- `damaged` 表示暂存的局部页无法解析或与覆盖记录不一致。先排查磁盘与数据库，保留备份。损坏原件已独立留存，复核后用 `retry-blocked --day YYYY-MM-DD --reason damaged` 从头重取该日对应的标的。

## 长期归档与策略读取

三个独立库位于 `$FERTILE_DATA_ROOT/market-radar/`。分钟、期权逐笔、目录及 OI 分别保存在 `minutes-v1.sqlite`、`tape-v1.sqlite`、`option-days-v1.sqlite`。账本不随期权到期或短期告警日志清理。停止采集不会删除历史。

按[历史归档手册](../history-archive.md)配置两份独立副本、私有缓存和逐系列授权。为每个已获许可的系列复制手册中的完整配置块，使用下表身份，版本和保护窗口按需设置。许可标识必须与导入或采集记录一致。仅授权本地采集时不要启动归档。

| 示例别名 | source | product | channel | basis |
| --- | --- | --- | --- | --- |
| seed | databento | underlying | bars.1m | raw_unadjusted |
| broker | ibkr | underlying | bars.1m | split_adjusted |
| prints | thetadata | options | option.trade_quote | native |
| options | thetadata | options | option.1m | native |
| chain | thetadata | options | option.chain | native |
| oi | thetadata | options | option.oi | native |

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" archive \
  --config /private/history.json --series seed broker options prints chain oi \
  --limit 100 --follow
```

- 只列出配置且已启用的系列。每批每个系列最多发布 `--limit` 个分区。期权分钟新归档与缺失重建共用该额度。首次尝试写入远端前即占用名额，写入或后续记账失败也留到下一批重试。旧版同一标的下的独立挂牌根按批次轮换，单一损坏副本不会持续占用其他根的名额。额度用尽时保留逐笔，后续批次再做重建与释放。省略 `--follow` 执行单批。可用 `--start`、`--end` 限制日期。退出码 1 代表运行错误，2 代表有失败项。归档限速或存储异常时保留原数据，检查可用空间和失败数。连续运行遇到数据库短时锁冲突会退避，批次按上次处理位置轮转，失败分区在后续轮次重试。
- 完整股票分区与收盘后已通过两轮以上一致性复核的 IBKR 稀疏分区（`state='sparse'` 且 `cause` 为 `settled_sparse` 或 `no_trade_confirmed`）均可在收盘后发布；未复核的 Databento 稀疏种子日（`missing_minutes`）与待重试局部页（`retry`）不会进入 `bars.1m` 归档。封存已复核稀疏分区时，实测成交分钟写入 `bar_closed` 事件，确认无成交分钟写入显式 `gap`（`reason="no_trade_confirmed"`）事件，保持协议序号严格连续且零填零。`--release` 在双副本读回校验通过后仅清空 `jobs.bars`，保留 `daily` 中的 `settled-sparse.v1` 分钟存在位图，使 `/api/v1/market/radar/coverage` 仍可不读冷归档直接渲染精确的 `'a'` / `'n'` 分钟掩码。期权逐笔到下一纽约日并且结束写入后才封存。期权分钟由实收非取消、更正成交按合约聚合，只含有成交的分钟，不追溯冲销原单。同一合约同毫秒的成交优先按连接起点与接收顺序确定开收价，缺少顺序信息的旧数据沿用序列号、场所和条件码。已按旧顺序发布的分钟只能按原回执摘要恢复。报告断线的日期仍可保存实收证据，不能据此宣称全量覆盖。
- 默认保留采集副本。显式 `--release` 且双副本内容与索引均已读回验证才释放对应本地负载。只发布期权分钟无法释放原逐笔。每个来源和通道一次只能选一个版本。同批指定分钟和逐笔时，还需核验选定分钟版本的两份远端回执及内容。若分钟生成或核验失败，逐笔仍可独立归档并保留本地原件。更换存储或丢失两份索引时，尚有暂存数据和原始标记的分区按原标记校验后才可重新上传。如果原始数据与旧标记不符，空白目的地也会拒收。两份期权分钟索引均确认缺失时，合并指定分钟和逐笔的 `--release` 可以用尚未释放的逐笔恢复与旧标记完全一致的分钟，再读回验证。单份副本损坏或目的地不可达时保留逐笔，先排查存储。归档期间若账本版本或标记已变更，本批不释放原件。SQLite 释放的页可复用，文件大小可能暂不下降。来源文件、缺口、冲突与覆盖记录不清理。历史仓库缓存另按热窗口及磁盘水位回收。

长周期策略可按交易日分别读取两种来源。`read_sessions` 默认只加载逐分钟完整的会话；传入 `allow_sparse=True` 时可同时读取并校验已复核的 IBKR 稀疏会话（用 `decode_session_frames` 还原实测分钟映射与 `'b'`/`'n'` 存在位图，不造零柱）。已归档的分区先检查本地缓存，未命中按需取回并校验。未归档的合格会话从采集库读取。缺日、授权不匹配、不同版本、资产类别或已知合约身份变更、判断时刻尚不可知的数据都会中止读取。

```python
from datetime import date
from pathlib import Path
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.ingest_archive import decode_session_frames, read_sessions
from fertile_finance.data_layer.ingest_minutes import radar_root

history = History(Path("/private/history.json"))
for part, rows in read_sessions(
    radar_root(Path("/private/data")), history, "TEST.NASDAQ",
    date(2025, 11, 28), date(2025, 12, 1),
    seed="seed", broker="broker", allow_sparse=True,
):
    bars_by_minute, presence = decode_session_frames(rows)
    print(part.session.day, part.series.source, len(bars_by_minute), len(presence))
```

IBKR `TRADES` 按查询时的拆股调整，不含股息调整。每个交易日保留当时的版本和许可，跨拆股或跨数据源须先核对价格口径和公司行动。单源 SMA 的连续性检查仍然生效（默认 `allow_sparse=False` 拒绝缺分钟会话）。期权使用 `history.read` 按配置的底层和日期提取。将 `as_of` 设为策略判断的 UTC 纳秒可限制实际可用时刻。
