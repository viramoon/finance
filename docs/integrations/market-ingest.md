# 三源采集与生产切换

[ADR-0298](../adr/ADR-0298-three-source-l1.md) · [雷达配置](market-radar.md) · [分区计划](minute-source-plan.md) · [历史归档](../history-archive.md)

## 生产机的自动路径

总仓发布包含本版本并备妥私有授权后，生产机仍只执行一次。

```sh
sudo ./install.sh production
```

- 正式发布通过锁文件携带 Databento SDK。生产机不现场装包、不拉源码。已有总仓用 IB 或 Theta 授权启动 `finance-api serve-radar`。支持三源独立运行的总仓可按持有者授权单独启动 EQUS 写者，无需开启 IBKR 或 ThetaData。避免同时为雷达配置相同的 EQUS 写者。
- `automatic` 首次建立空的参考账本。后续只读核对许可，即使宿主持有目录锁也可执行。不下载股票名录，不从 2007 年排股票。旧库原地保留，先备份并为旧表约束迁移留足临时空间。
- 雷达独占 `$FERTILE_DATA_ROOT/market-radar` 目录锁、私有 socket、Theta 逐笔和参考分钟。既有 checkpoint、archive 继续运行。不要并行开第二个宿主、删锁、杀进程或把 SQLite 直接上传网盘。以下独立命令仅用于离线验收、历史移交或诊断。
- 宿主启动时若发现目录下的 `databento.json`（可用 `FINANCE_DATABENTO_FILE` 指定），以发行包的 `FINANCE_PYTHON` 启动独立 EQUS 写者。只持有 `databento.lock`，账本为 `databento-v1.sqlite`。异常退出等 60 秒再试，撤销授权或修改密钥触发停流，删除配置后不重启。冷启增加配置需走受控发布。服务账户私有目录 0700，授权、历史配置及密钥文件 0600，使用仓库外绝对路径，不接受链接。

## Databento 股票与 ETF

历史配置沿用 [History 格式](../history-archive.md#先核对许可和存储)，逐系列确认全部四项权限。以下别名须先在 history.json 登记，使用各自实际许可及不可变版本，均为 `source=databento`、`basis=raw_unadjusted`。

| 别名 | product / channel | 用途 |
| --- | --- | --- |
| daily | equs.summary / bars.1d | 2018 起，T+1 原生日线。价格限常规时段，综合量含盘前盘后 |
| mini | equs.mini / bars.1m | 2023-03-28 起，盘中与同源日内回测，仅含观测场所的量 |

最小私有文件只读本地授权输入。下例路径和别名均为占位。

```json
{
  "version": 1,
  "history": "/private/history.json",
  "series": ["daily", "mini"],
  "definitions": "/private/definitions.csv",
  "actions": "/private/actions.csv",
  "files": [{"series":"mini","path":"/private/mini.dbn.zst"}]
}
```

- Definitions 使用审核过的规范化 CSV，列为 `symbol,venue,asset,since,until,available_ns,version`。保留历史退市区间，未终止的 until 留空。行动与因子用 `symbol,day,action,factor,available_ns,version`。按原始公开时间和版本查询，不改写 OHLC。由授权数据准备端更新文件并原子替换，写者持续重读。未提供历史名录时不能把今天的成分外推到过去。
- 支持映射完整的 DBN、DBN.ZST 或 CSV。分钟 CSV 必备 `ts_event,symbol,instrument_id,open,high,low,close,volume`。并须保留 dataset 或 publisher_id（SUMMARY 为 90，MINI 为 95）。使用 UTC 起始纳秒、整数纳美元、整数数量。官方 SDK 导出 CSV 时指定 `pretty_px=False`、`pretty_ts=False`、`map_symbols=True`，保留原始 rtype。避免任何多档字段，即使只需第一档也不能输入深度文件。输入须与指定产品、schema、供应商标识和有效名录相符。保留原始精度和真实缺口。仅完整常规交易时段或完整日线进入 History 并核验双副本。缺柱留在暂存库，不合成无成交柱，不用另一个产品补齐。
- 启用外部请求前，核实实际产品、许可和供应商端硬费用限制。将以下获准字段合并到同一私有对象。省略不用的部分。历史逐批询价，只有明确批准免计量且报价为零才下载。不会用研究优先级扩大已批历史范围。实际可用日随授权和发布进度变化。每批最多 128 只。
- 询价前按产品、交易日和标的在 `received` 登记应收数量。零回执的 `actual` 为 0，首条有效记录才绑定供应商合约。查询 `reconciliation` 可区分请求中、询价或下载失败、零记录（`missing`）、缺柱（`incomplete`）和映射异常（`partial`、`not_found`）。其他产品成功不清除这些缺口。缺柱可能源于无成交，缺少独立证据时仍为未知，禁止填零或封存。
- 历史 DBN 映射异常时隔离对应标的，其余有效标的继续入库。已收齐的标的跳过重取，未齐的在本次请求 15 分钟后可重新询价。主机在报价后暂停时让出调度，恢复后重新询价。升级时写者按名录逐项复核旧批次和整日完成标记，保留原始回执与归档。可用[合成 DBN 用例](../../tests/test_ingest_databento_reconciliation.py)离线验证。

```json
{
  "credential": "/private/databento-key",
  "unmetered_only": true,
  "mini_mode": "live_and_history",
  "history_start": {"daily":"2018-01-01","mini":"2023-03-28"},
  "history_end": {"mini":"2025-12-31"},
  "ticks": {"trades":"live","mbp1":"off"},
  "live": {"series":"mini","symbols":["ALL_SYMBOLS"],"schemas":["ohlcv-1m","trades"]},
  "hot": {"symbols":["TEST"],"hot_sessions":2,"max_bytes":536870912,"protected":[]}
}
```

若只回补日线，将 MINI 设为 `live_only` 并在 `history_start` 中只保留 `daily`，仍可用 `live` 订阅 MINI 实时分钟且绝不生成 MINI 历史回补请求，完整分钟分区照常封存。`history_end`（及可选 `history_end_mode`：`fixed` / `continuous`）按产品分别截断历史回补上限（含截止当日，缺省或 `null` 表示持续更新），仅限制该产品的历史回补，绝不关闭 MINI 实时流。实时信号匹配兼容 XNYS/NYSE、XNAS/NASDAQ、ARCX/ARCA 的双向别名，名录和分区保留原场所。

实时订阅支持 `ohlcv-1m`、`trades` 以及 `mbp-1` / `tbbo`（后二者互斥），可经 `ticks`（`trades` / `mbp1` 独立设为 `off`、`live`、`history`、`live_and_history`，亦兼容 `trades_live` / `mbp1_live` / `l1` 等平铺开关）或直接在 `live.schemas` 中声明。`Trades` 与 `MBP-1` 严格独立、互不替代；仅启用 `Trades` 实时时，实时订阅请求计划中真实包含 `trades` schema（无需强绑 `ohlcv-1m`）。活跃实时标的按时点版本从 `definitions.csv` 解析并严格区分「历史已有定义」与「当前允许实时采集」：全部标的退市、未到上市生效日、名录为空或文件读取失败时均 fail-closed 为空集，绝不回退历史代码或扩大为 `ALL_SYMBOLS`，同时完整保留既有历史 OHLCV 回补计划；新增有效上市标的后仅对活跃标的建流。历史适配器当前仅支持 OHLCV（`ohlcv-1m` / `ohlcv-1d`）回补，不支持远程历史 `trades` / `mbp-1` 请求；可用 `data_layer.databento.request_plan(base, config)` 离线检查 `active_live_symbols`、`live`、`history`、`tick_capabilities` 与 `unsupported_history_ticks`。全市场实时范围不授予全市场细粒度落盘权限。保留供应商原生 side。启用 live 后可通过私有 `databento-l1.sock` 调用 `data_layer.databento.latest(base, history.series["mini"], "TEST", "tbbo", max_age_ms=5000)`。最多保留十万条各标的各流的最新值。重连清空，接收或事件过期、系列不符均无可用值。研究回放通过 `equity_dataset` 固定产品，旧 IB 拆股调整数据只读。

实时分钟写入先校验价格和数量，单帧失败回滚身份写入。封存遇到已退市、定义冲突或上市记录不唯一的分区时，将原因记入本机 `archive_review`，其余标的继续封存。修订对应定义后该分区重新进入核验，未通过时继续保留本机原始数据。

`hot` 默认关闭。至多 32 只白名单、5 个近期交易日、16 GiB。写入目录 `databento-hot-v1` 为本机列式缓存。授权文件的 files 项可为 mini 加 `schema`，允许 ohlcv-1s、mbp-1、tbbo、trades。超窗清理，超预算按访问顺序回收非保护项，空间不足拒写。不得在 History 注册 bars.1s 或把热层推入研究快照。MINI 近 12 个月 L1 的计划边界不扩大本地窗口。同一标的、会话和类型内按事件时间归并秒柱，逐笔与盘口额外按序号区分。同一键内容冲突时拒绝读取。主动再次提交文件时重查热块是否驻留，已回收的数据仍须符合当前窗口、保护项和预算。

## 指数和按到期日指定的波动率期货

受管 IB 从[独立队列](../market-contracts.md)领取有限窗口。`reference_owner.refresh` 解析 `intent.json` 中的 `live_roots`、`history_roots` 及按 `index` / `futures` 分类的 `live`、`history`、`history_start` / `start`、`history_end` / `end`、`end_mode`（缺省时向后兼容旧版 `intent.json`）：仅实时模式不生成历史窗口，仅历史模式不占用常驻实时行情线（同时保留确有需要的已有持仓监控线），固定截止日真实裁剪最终历史回补窗口且绝不越界请求。旧版从 `ib.full_market.references` 逐合约起始日生成任务。许可、交易所、实际到期及乘数必须匹配。指数按 XNYS。期货用扩展时段，按收盘交易日分区，常规窗口从纽约前日 18 时到当日 17 时，提前收盘按期货日历。各到期月独立，不以自动换月填空。历史截止到期日前，到期超过 24 个月返回 `outside_lifecycle`。

一次性离线交接示例（仅限已获授权的旧合约）。CSV 用 `symbol,ts_event,open,high,low,close,volume` 和 UTC 起始纳秒。DBN 或 DBN.ZST 须另传 `--dbn-symbol`、`--instrument-id` 并使用 fixed-1e9。

```sh
scripts/finance-ingest --data-root "$FERTILE_DATA_ROOT" seed-future --approved \
  --seed-license approved-example --symbol ES-20230915 --day 2023-09-13 \
  --input /private/contract.csv --price-format decimal
```

独立存入 `future-seed-v1`，按 `read_future_seed` 和原许可读取。保留原文件及内容摘要、日期、交易所和口径。不改变 IB 的游标或来源。

## 启用实时与后台采集

`theta.capture_trades` 独立启用 Options Pro。IB 行情线、历史配速和拒权记录与 Theta、Databento 彼此独立。没有股票扫描、动态池或盘后股票轮询。

### 历史请求何时出站

持有者仍在「采集与存储」设定来源、许可和范围。生产监管器独立采样，采集器在每次历史请求前复核。盘中有余量可补，盘后忙时也会暂停。未接入监管器的独立命令缺少有效的 `FINANCE_BACKFILL_HEALTH` 时只能处理本地资料和时效性工作。详见[调度条件、各源入口和验证方法](history-dispatch.md)。

### Drive 任务按需补数

持有者在生产机启用接收，并单独允许新增历史采集。研究计划与纯数据请求通过[同一需求清单](research-market-requirements.md)登记。生产机先查已验收投影、双份归档及本地收数。只有确认的缺口才能在许可范围内提级。许可、报价、历史服务健康度和实时负载仍由各自写者核对。已完成、取消或过期后撤销该请求的权重，保留其他请求、重试时钟和已收数据。

- 美股和 ETF 按产品、版本、许可、交易日和标的合并，使用 `databento-v1.sqlite` 的 `interest`。SUMMARY 仅申请日线，最早在纽约下一日申请。MINI 分钟可在当日常规时段闭合后申请，实时订阅独立运行。仅下载已授权且费用预估为零的历史批次。同组已收齐的标的跳过下载，优先封存。每五个成功历史批次中有一批优先处理最早的普通缺口，每轮最多封存 100 个分区，持续提级时仍安排 20 个普通位置。
- IBKR 只受理许可有效的指数和实际到期月。见[合约登记与执行](../market-contracts.md)及[身份核验](../../python/fertile_finance/data_layer/reference_demand.py)。`minutes-v1.sqlite` 中的 `task_demands` 与 `reference_terms` 一起记录临时优先级、规格摘要、conId 与期限。新任务无权扩大历史授权或变更常驻实时范围。归档读取再次核对当前授权、交易所、合约编号和数据版本。许可到期、缺证据或同名冲突时停止使用该项。基础订阅不授予跨设备发布权。
- ThetaData 由期权写者接收独立的分产品需求。缺许可、未配置和未覆盖须保留原因。任何来源都不能靠补零或静默换源通过验收。

### 统一显式缺口与会话终态分类

跨 IBKR 底层与 ThetaData 期权的所有分钟掩码与日级/分片状态共享同一套零填零（Zero-Fill-Free）分类语义（Rust `finance_collector::radar::bars::GapClass` 与 Python `fertile_finance.data_layer.ingest_archive.classify_session_gap` / `classify_minute_code`）：

| 统一分类 | 代表状态 / 分钟掩码 | 口径边界 |
| --- | --- | --- |
| `regular_bar` | `complete`、`archived`、`seed`、`done`；分钟 `b`、`p`、`a`、`s` | 观测到合法价格（TICK 允许零及负值）的 OHLCV 柱或已核验归档释放柱 |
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
- 未受总仓托管时可运行下列命令，通过本机 v3 HTTP 串行获取[当日有报价的合约目录](https://thetadata.net/docs/operations/option_list_contracts.html)和[发布的未平仓量](https://thetadata.net/docs/operations/option_history_open_interest.html)。前提是该数据根已有获准的逐笔采集库。目录不含所有静默挂牌合约。常规收盘一小时后可采当日。OI 通常在美东 06:30 左右公布，业务日为上一交易日，保留发布时间和实际采集时间。空回报或 OI 的 HTTP 472 标为未报告，不推断为零。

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

`--symbol` 增加该参考合约或旧账本标的各日状态，`due_ms` 是 UTC 毫秒重试时间或租约到期时间。复核 `contract`、`not_entitled` 或 `invalid` 后，可按交易日和原因重新排队。若处于日历或损坏隔离时又收到拒权，先复核拒权，原有日历和局部页在后续请求中重新检查。不要抹除账本来绕过拒权或重新初始化。

- `calendar` 表示已排程的未完成任务与当前交易日历冲突。确认并调整日历、重启后，对有交易的日期用 `retry-blocked --day YYYY-MM-DD --reason calendar`。收盘时刻变更时将原局部页留在私有 `retired_pages` 表，从空页重新采集。确认整日休市的任务保持隔离。若已按整日休市跳过一个实际开市日，同一命令会在交接日之后、已排程范围内，对没有任务的 XNYS 交易日按当日有效名录重建任务。已归档的历史需要单独复核。
- `damaged` 表示暂存的局部页无法解析或与覆盖记录不一致。先排查磁盘与数据库，保留备份。损坏原件已独立留存，复核后用 `retry-blocked --day YYYY-MM-DD --reason damaged` 从头重取该日对应的标的。

## 长期归档与策略读取

以下旧版兼容库位于 `$FERTILE_DATA_ROOT/market-radar/`。分钟、期权逐笔、目录及 OI 分别保存在 `minutes-v1.sqlite`、`tape-v1.sqlite`、`option-days-v1.sqlite`。账本不随期权到期或短期告警日志清理。停止采集不会删除历史。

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

以下仅用于旧版已落盘账本的逐日核验。新研究请按上文绑定单一产品。`read_sessions` 默认只加载逐分钟完整的会话；传入 `allow_sparse=True` 时可同时读取并校验已复核的 IBKR 稀疏会话（用 `decode_session_frames` 还原实测分钟映射与 `'b'`/`'n'` 存在位图，不造零柱）。已归档的分区先检查本地缓存，未命中按需取回并校验。未归档的合格会话从采集库读取。缺日、授权不匹配、不同版本、资产类别或已知合约身份变更、判断时刻尚不可知的数据都会中止读取。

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
