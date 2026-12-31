# 期权链、逐笔证据与实收对账

这套只读研究服务从 [ThetaData v3](https://thetadata.net/docs/) 和[原始实收账本](market-ingest.md)取数。看板查询只打开已落地数据。期权记录、许可、登录和私有配置都留在部署目录之外。研究输出不发单，也不改变 IBKR 行情池。

## Drive 期权历史需求

[Drive 清单](../colab-research.md) 按精确期权根和 XNYS 交易日取 ThetaData 的 `history/ohlc`，包括一分和由其逐合约汇总的日频。使用现有 `history_start`、`ohlc`、`focus`、开始分钟与各根延长时间。IBKR OPRA、盘中临时柱和实收逐笔聚合都不作为该请求的历史证明。

协调器只写 `option-demands-v1.sqlite`，采集写者只读附加该库，在 `options-v1.sqlite` 中按需补建收盘批次。已排工作保留退避和拆分状态，两个连续调度游标不变。优先保留盘中热点槽与当日不可回放的顺序证据，再按任务优先级降序、创建时间、到期时间、日期、根和区间升序选历史任务。无到期需求时沿用原有轮转。无论是否启用研究，都按[历史调度条件](history-dispatch.md)复核每次 Terminal 历史请求，包括目录、拆分子区间和按需报价。信号失效、主机忙或 Theta 未就绪时停止历史派发。当前日的盘中热点和不可回放顺序证据仍执行原有授权、可用空间与 Terminal 限制。

HTTP 570 只重试可拆的子区间。429 或终端不可用的 60 秒暂停持久化到 `terminal_pause`。历史 OHLC 的 472 按尚未报告处理，不能作零行结算。只有成功响应的全部叶区间无重叠、无空洞地覆盖收盘窗口，并核对历史实测行数后才放行。正常返回零行的收盘会话保留空分区。遇拒绝、无效参数、不可再拆的超限或达到重试上限则回写缺口，不转向其他来源。研究只使用 History 的 `ingest.rows` 研究证据和已提交的双副本索引。

## 数据范围与许可

| 范围 | 入口与最低产品档位 | 何时有用 |
| --- | --- | --- |
| 开合约目录与每日 OI | [按日目录](https://thetadata.net/docs/operations/option_list_contracts.html) 与 [OI](https://thetadata.net/docs/operations/option_history_open_interest.html)，Value | 构建市场基础面。公布日的 OI 对应上一个交易日的清算结果 |
| 日终 Greeks 与成交量 | [EOD Greeks](https://thetadata.net/docs/operations/option_history_greeks_eod.html)，Standard | 收盘后约 17:15 ET 生成，默认使用标的收盘价。只使用实际返回的 Gamma 和 IV |
| 重点根逐笔与 NBBO | [Trade Quote](https://thetadata.net/docs/operations/option_history_trade_quote.html)，Standard | 系统运行前的成交、当日补录与次日两种时间配对 |
| 重点根一分钟 Greeks | [Second Order](https://thetadata.net/docs/operations/option_history_greeks_second_order.html)，Pro | 用已完成分钟的流量估算当日 GEX。附带标的价格与时刻，不含完整正股 OHLCV |
| 全市场实时逐笔 | [Full Trade Stream](https://thetadata.net/docs/Streaming/US-Options/Full-Trade-Stream.html)，Pro | 复用雷达唯一连接，保存阈值以下的成交和此前收到的报价 |

开通前复核最新产品目录、历史年限、当地许可与交易所权限。期权根精确匹配。SPX、SPXW 与 VIX、VIXW 独立处理。VIX 期权和 VX 期货分开采集。这里不获取 CFE 期货、订单簿深度、券商成交回报或做市商真实账户。公开成交也无法识别开平仓。任何外部带参与者身份或开平标记的审计数据都需另行授权并核对场所覆盖。

## 分钟行情和缺口

按 [ThetaData 订阅表](https://thetadata.net/docs/Articles/Getting-Started/Subscriptions.html)，期权 Value、Standard、Pro 标示的历史最早可访问日分别为 2020-01-01、2016-01-01、2012-06-01。以当前账号授权、产品实际记录和合约挂牌时间为准。Stocks、Indices 按独立产品授权。这里仅使用 Options，不从 Greeks 附带的底层中间价合成股票 OHLCV。

生产机自动配置按已确认档位设置 `history_start`，在最近交易日之外，每分钟最多向前扩展一个交易日，积压过多时暂停扩展。持久化游标和原工作表共同恢复，不重复消费已完成分片。启用 `all_roots` 后可加 `all_details`，对每日目录发现的根复用已获权的逐笔配对、分钟 Greeks 和历史 OHLC 采集。降档或缩小范围会冻结越界任务。实际可用起点和缺口以提供方响应为准。

可选的 `archive_config` 指向与本机许可匹配的私有 History 配置。历史对账遇到已释放的实收分区时核验原始逐笔回执。已迁移的研究明细在再次计算或补录前按需读回。没有原始连接记录时断线数保持未知。[生产恢复和按需读取](market-ingest.md)介绍了冷分区的读取条件。

在下方配置中选择以下开关。原有配置默认 `ohlc="off"`、`intraday_ohlc=[]`、`trade_quotes=true`。只订 Options Value 时，可将以下字段合并进配置。雷达授权同时用 `theta.history_only: true`，关闭 `capture_trades`。

```json
{
  "ohlc": "focus",
  "intraday_ohlc": ["SPY", "SPXW"],
  "trade_quotes": false,
  "daily_greeks": false,
  "minutes": false
}
```

- [OHLC](https://thetadata.net/docs/operations/option_history_ohlc.html) 直取一分钟成交柱。每个根按全部到期日、行权价、两侧查询，保留精确价格、成交量、笔数和本地可见时间。`minutes` 仍只表示二阶 Greeks，`trade_quotes` 控制历史逐笔配对。OI 仍是日级发布。
- `focus` 对重点根安排全日复核。`ohlc="all"` 要求 `all_roots=true`，按两份每日目录并集扩展，先评估磁盘和时间。`plan --daily-only` 不创建新分钟计划。切换权限会暂停越界任务，历史区间需重新 `plan`。未配置 `history_start` 的旧跟随模式首次只排最近两个交易日。
- `intraday_ohlc` 须是 `focus` 的子集。盘中从闭合后约 3 秒开始请求，按最近一次覆盖轮转，繁忙时每五次优先分三次给热点，另两次给当日与深历史。超过五分钟的过时请求由盘后复核接管。全日请求在收市后约五分钟到期，响应过大按整分钟递归分片。频率是目标，根越多、响应越慢越容易落后。
- 商品时间戳是分钟起点，收盘整点不另建柱。已收到的盘中柱在复核前标为临时。盘后漏掉盘中有成交的分钟会再查一次，仍缺时保留临时标识。也可运行 `option_study retry --start 2025-11-28 --end 2025-11-28 --recheck-ohlc SPY`，再执行同步。相同记录保留首次可见时间，单次响应内重复、已确认值冲突或未闭合柱整批拒绝。明确返回零量零笔只记状态，不造价格。

只读接口 `GET /api/v1/market/radar/coverage` 需要 `symbol,start,end`，最多 93 个自然日。期权须同时提交 `expiry,strike,right`（C 或 P）。`detail` 可指定区间内一天返回真实分钟柱。使用纽约交易日和分钟起点。底层读取 [IBKR 分钟队列](market-ingest.md)，期权读取独立 OHLC 表。每个交易日从 `start_minute` 起，每字符一分钟。休市及到期后返回空序列。授权不匹配或缺少私有账本会拒绝读取，不发起采集。

| 编码 | 含义 |
| --- | --- |
| b / p | 已有柱 / 盘中临时柱 |
| z / q | 明确零成交 / 临时零成交 |
| n / l | 已查询未给柱 / 盘中已查未给柱，均不能据此认定零成交 |
| u / w / r / x | 未排程 / 等待 / 重试 / 已阻断或暂停，另查当日状态和原因 |
| a / s / f | 已归档释放 / 独立种子未展示 / 分钟尚未结束 |

## 初次设置

1. 使用与 finance 一致的 Python 3.12 环境及已登录的本机 v3 Terminal。启用雷达时配置 `theta.access`，产品为 `thetadata/options`，`backup_personal_drive` 关闭。只有 Standard 时可设 `theta.history_only: true`，防止启动 Full Trade Stream 与自动到期日轮询。此模式与 `capture_trades: true` 互斥。Pro 实收设置见[长期采集](market-ingest.md)。
2. 在仓库外建立所有者专用配置文件，权限 0600。以下是小规模 Standard 示例，只有实际明确获得相应许可时才可使用。许可标识与雷达、实收库、可选归档必须相同。

```json
{
  "license": "private-options",
  "record_local": true,
  "derive_non_display": true,
  "display_live": true,
  "focus": ["SPY", "QQQ", "SPXW", "VIX", "VIXW"],
  "http_port": 25503,
  "interval_ms": 500,
  "premium": "100000",
  "all_roots": false,
  "ohlc": "focus",
  "intraday_ohlc": ["SPY"],
  "trade_quotes": true,
  "minutes": false,
  "daily_greeks": true,
  "slice_minutes": 10,
  "min_free_mb": 2048
}
```

3. 先小范围评估响应大小、占盘和处理速度。按需将 `all_roots` 打开，以每日有报价或成交的期权目录并集为全市场范围，默认补 OI 和按需启用的日终 Greeks。目录本身未出现的合约没有覆盖保证。所有重点根按全部到期日和行权价分片，不设近月或虚实值截断。分钟 Greeks 需显式开启 `minutes`。缩小重点列表或降档后重启，旧任务会暂停，恢复配置后可继续。若调整行权乘数、阈值或时间窗口，另建数据根重新计算，以免拼接不同口径。
4. 默认从 09:30 ET 起，按交易日历取常规收盘，含收盘毫秒，处理提前收市。支持 `start_minute` 与按根的 `extra_minutes`，例如有许可且合约适用时给特定根增加 15 分钟。此窗口不跨午夜，不保证含全部延长时段。文件配置采用[逐合约时点条款](../market-contracts.md)，包括普通字母根。根级 multipliers 只兼容旧回放。未核准时仍保留价量和方向，不报金额和 GEX。

## 初始化与持续运行

```sh
export FINANCE_PYTHON=/private/build/venv/bin/python
export FERTILE_DATA_ROOT=/private/data
option_study() {
  scripts/finance-options --data-root "$FERTILE_DATA_ROOT" --config /private/options.json "$@"
}
option_study plan --start 2025-10-01 --end 2025-11-28 --daily-only
option_study plan --start 2025-11-24 --end 2025-11-28
option_study sync --limit 50
option_study status --root SPY --start 2025-11-24 --end 2025-11-28
```

- `plan` 只写可重入队列，不访问供应商。`listings` 会请求尚未过期的重点根到期日及各到期日历史成交日期，按根对日期取并集后排队，可用于系统启动前的历史重建。它无法发现只有报价的日期。用显式日期区间补充历史已到期合约、只报价日和首日的前一交易日。
- `sync --follow` 会前台持续运行。首次规划最近两个交易日，重启从上次交易日续排。早上 06:45 后取 OI，盘中同步实收、请求已完成的时段，盘后规划全市场，17:20 后取 EOD。次日 01:30 后分别请求历史严格和含同毫秒配对。每五个任务保留一次给较早日期。默认两次 Terminal 请求至少相隔 500 毫秒，服务端与客户端负载都会造成延迟。查看每小时完成量和最早积压日决定覆盖规模。
- 仅允许一个研究写者，独立于实收采集。一次性操作前先停同一数据根的跟随任务。`status` 和 API 可并发只读。数据库位于 `market-radar/options-v1.sqlite`，以 WAL 提交分片，断电后未完成分片会重试。先保留实收盘空间，跌破水位时跟随任务退避，检查 `storage_low`。不要在线复制单个 SQLite 主文件。研究库不自动同步个人网盘。
- 总仓受管模式通过服务计划锁定两份授权文件的身份。启动、低盘重试重新载入、后续请求和心跳都会复核，文件被替换后应重建服务计划。研究库主文件和可能存在的 WAL、共享内存与回滚日志须为同一用户的独占普通文件，禁止组或其他用户访问。写锁和可写主库使用 0600。写者同时持有独立的 0700 子目录锁，移动锁文件也不能并发启动第二个写者。预检只检查已存在文件的元数据与账本归属，不抢写者锁。
- 跟随任务约每 30 秒在研究库 `option_health` 更新一行本地心跳。只含进程号、时间、最低空闲空间和计数，各项计数上限为 10000。只统计当前范围内阻塞及异常重试，未到期任务不算到期积压。尚未发布的重试不算异常，排队和待投影数量不等于缺失成交数。低盘时停止写入，运维需同时检查心跳时效和剩余空间。
- 429、断网、截断或未发布按退避重试。570 或超大交易、分钟请求按整分钟拆分，最小分片仍失败会阻塞。权限或参数错误需先修复。用 `retry --root SPY --start ... --end ...` 重排该根失败和空片，`--root '*'` 只选市场目录。`--all-denied` 可在明确恢复许可后重排这一日期范围的全部拒绝任务。已错过的当日顺序片保留过期记录。
- `project --root SPY --start ... --end ...` 重新扫描指定日期实收记录并发布读模型。正常同步通过各分钟修订号捕获迟到记录，旧库首次读取会扫描原始分区。当日新增实收若缺同键补录，会重开对应分片。每次读取最多十分钟的实收记录，分页共用同一份数据库快照。若读取前已按归档回执释放整组原件，保留尚未读入的修订状态并继续同步。没有归档标记的记录短缺仍会报错。实收已释放且此前未进入研究库时，使用下列命令通过[双副本历史库](../history-archive.md)本机核验回执并还原，按闭市交易日逐日执行。只接受同一许可的原生 `option.trade_quote`。缺归档、回执变更或同键异值都会中止。已恢复的根和日期固定到首次核验的分区回执。新机只有逐笔归档而无对应实收连接记录时，中断次数未知，涉及 live 的验收返回 unknown_interruptions。

```sh
option_study restore --root SPY --archive-config /private/history.json --series prints --start 2025-11-28 --end 2025-11-28
option_study sync --follow
```

一次性 `sync` 遇到中断、拒绝、限流或未发布等失败时输出分类计数并返回 2。`sync --follow` 收到正常停机请求会保留失败计数并正常退出，避免将先前发生的可恢复错误误判为停机故障。用心跳、任务状态和逐日对账核查数据是否完整。

## 配对与估算口径

同一笔由纽约交易日、实际根、到期日、千分位行权价、Call/Put、成交毫秒、有符号序号、场所和条件共同定位。保留原始序号的符号，不按序号猜测跨场所到达顺序。以下四份证据分别落地，重复请求不改变第一次可用时刻。

| 证据 | 配对规则 |
| --- | --- |
| `live` | 每次连接内记录开始时刻、报价和成交先后顺序。只配对该合约已送达且时钟不晚于成交的报价。重连不沿用旧盘口 |
| `ordered` | 当日全到期日请求使用供应商交付顺序。设 `use_time_based_trade_quote=false`，当日通配请求的 `exclusive` 不生效 |
| `strict` | 过去交易日设 `exclusive=true`，只允许早于成交毫秒的报价 |
| `inclusive` | 过去交易日设 `exclusive=false`，允许同毫秒报价，可能与当时顺序不同 |

实收优先，其次当日顺序、历史严格、历史含同毫秒。冲突和更正留作核查，不计入可用成交。更正不会逆推或抹掉另一笔原始成交，故逐笔汇总可能偏离供应商日终量。缺报、报价陈旧超过 1500 毫秒、单边量为零、非正常报价、锁盘、倒挂、超出价差、中间区域、条件受限、单份时间配对或来源相互矛盾均不计入有方向流量。仅凭历史配对无法恢复严格的当时消息顺序。

合约日报、热力图和合约历史的 `volume` 固定等于去重后的逐笔累计量 `tape_volume`。供应商日终量单列为 `eod_volume`。只有日终量时，前两项均为空。两种量不相加，也不互补。旧报表曾优先使用日终量，Finance API 读取旧卡片时以独立字段为准，原始证据保持不变。直接读取旧表时应使用对应的独立字段。

有效成交的偏移 `w = (2 × 成交价 − bid − ask) ÷ (ask − bid)`。绝对值达到 0.5 才推断主动侧。对侧等效张数为 `−w × 张数`，保留六位小数。异常大单按单笔美元权利金或同合约同向 500 毫秒内跨场所组合的总权利金触发。组合是线索，不重复计入成交，也无法确认来自同一张委托。

- OI 变化仅比较完全相同合约的相邻两次公布。任意一边缺失时不补零。
- 每 1% 变动的美元敞口为 `Gamma × 标的价² × 乘数 × 张数 ÷ 100`。按非负 OI 得到绝对值，Call 正 Put 负是方向情景。流量 GEX 使用当日截至估值之前已结束分钟的有方向对侧等效张数，与 OI 分开。不会把历年成交累积视为当前持仓。
- 标的报价与估值参考相差过久或晚于原始 Greeks 时禁用。EOD 报告使用常规收盘和原始报告时刻中较早者截断流量与 OI，并分别披露首次可用时刻。不同来源、估值时刻、价格或缺失输入的合约不混入同一情景。历史读数可含以后才取得的回补，回测还须按首次可用时间过滤。
- Gamma Flip 仅为重点根重估有正 OI、相同参考价与时钟、IV 可用的适格合约。用零利率、零股息、按自然时间至到期收盘的冻结 IV 欧式模型。现价上下 10% 每 1% 一点，增补最多 80 个近期 0DTE 行权价。返回所有采样反号区间，不外推唯一点位。AM 结算、到期后的合约或不足以重估时不生成曲线。使用近似模型，可能遗漏网格内窄穿越。供应商 Second Order 的 latest 算法把剩余时间下限设为一小时，本地曲线按实际剩余时间重估。0DTE 临近收盘时，原始 Gamma 和情景曲线会有差异。

## Paper 验收

只用历史的 Standard 配置从试跑首日设置 `theta.history_only: true` 和总仓的 `paper_theta=false`。每日探针和月报均跳过实时成交流覆盖，仍可用历史两种盘口配对核验补录。Pro 实收试跑从首日设置 `capture_trades: true`、`history_only: false` 和 `paper_theta=true`。中途更换模式应重新开始观察窗口，不要据此放行缺失的实收。

```sh
option_study audit --root SPY --start 2025-11-03 --end 2025-11-28 \
  --pair live_ordered --min-signed 100 --coverage 0.95 --agreement 0.90 --weighted 0.90
```

运行时选已结束的日期区间。命令只读，默认每日至少 1 笔双侧可判向样本，阈值分别为 0.95、0.90、0.90。示例提高到 100 笔，正式使用按流动性设定。可改用 `live_strict`、`live_inclusive`、`ordered_strict`、`ordered_inclusive` 或 `strict_inclusive`。日历内无报告、待发布、中断、冲突、拒收、未完成分片、样本不足或比率未达标时输出原因并返回 2。0 表示所选核验通过，1 表示运行错误。它不验证券商成交质量、策略收益或系统全部触发器。检查其他任务时继续执行 Paper 运行手册。

覆盖率为价格和数量相同的匹配笔数除以右侧来源的可比成交数。命令同时返回以左侧为分母的 `reverse_coverage` 和双方未匹配笔数，两侧都须达到 `--coverage`。实收 2 笔、当日顺序只返回其中 1 笔时，两个比例分别是 100% 和 50%。补录首次非空却不全时，保留有效结果并在 60 秒后再核一次。新实收抵达后可重新打开已完成的分片。报价一致率只比较双方有有效报价时的买一卖一价格。方向一致率分母为双方均能判向的成交，权利金加权按成交额加权。验收按原始分子和分母精确比较，显示值舍入到门槛并不代表通过。没有分母时返回空且不通过。跨日先汇总分子、分母再算比率。另报最大单笔权重与有效样本数 `(Σ金额)² ÷ Σ金额²`。方向高度一致不能证明对侧就是做市商。


### 异常数据与时钟

- 非更正交易若价格或数量为零，按来源与成交键隔离并计入拒收。重复投递不累加，同片合规成交仍可用。其他格式错误回滚整片。实收的可用时刻取接收与交易所时刻中较晚者，原始接收时间仍留在实收库。OI 在参考时刻之后才公布会禁用该笔 OI 敞口，已确认的盘中流量 GEX 可以独立计算。
- 全市场行情连接的无效消息数 `stream_invalid` 无法分摊到某个期权根。对账使用实收时，存在无效消息、连接未闭合或状态未知均不能通过。次日先运行同步或对指定根重新 `project`，确认最新断线记录已入账。外机仅恢复原始逐笔可能缺少连接状态。
- 周期内的合约历史按当天有 OI、Greeks 或逐笔的日期计数。仅保留上次公布值的空档仍可查询，但不延长实际观测区间。手动投影和恢复优先发布指定根与交易日，不消耗全局积压队列的发布限额。

## 独立期权报价按需回放（#273）

ThetaData Options Pro 可申请[独立历史报价](https://thetadata.net/docs/operations/option_history_quote.html)。逐笔使用单日、精确合约和 `interval=tick`。REST 行权价是美元，例 100.125，[独立实时流](https://thetadata.net/docs/Streaming/US-Options/Quote-Stream.html)和本地采集器用 100125。历史报价时间为纽约毫秒。双边价、量、场所和条件都变成独立的 `nbbo` 证据。此接口没有源序号、本机接收时刻、订单队列、深度或成交保证。不能按 CSV 行号打破同刻异态，也不能证明毫秒内订单与更新的先后。需要更保守的时序可以提高可见延迟并重跑。

| 入口 | 可验证范围 |
| --- | --- |
| `QuoteWindow` | 指定挂牌根、到期日、千分之一美元行权价、C/P 和窗口内独立变化，含无成交的更新 |
| 原 `quotes` | 有报价的合约目录 |
| 原 `strict/inclusive/ordered` | [成交关联报价](https://thetadata.net/docs/operations/option_history_trade_quote.html)，配对时钟依入口而异 |
| 原 OHLC、分钟报价或全成交实时流 | 分别保留柱、采样或成交语义，不能推断两次成交之间的盘口 |

沿用 Terminal 的请求观测接口。接入 #269 的版本只在实际向 ThetaData 发出 HTTP 请求时产生一次请求观测，复用、本机拒绝与未挂牌预检不增加请求数。472 记录为 `not_found`，是否属于未覆盖、无更新或断流仍取决于以上证据。运行正常或传输字节数非零均不能证明覆盖或成交。

### 使用与检查

1. 只在有权留存的本机，向 `data_layer.option_history.nbbo.NbboHistory` 传入专用私有 SQLite 连接、现有 Terminal 和受信 `authorize(job)`。逐次核对该来源、精确合约、日期范围、授权版本、保留期限和派生许可，跨设备另查。配置中的历史起日、会话和乘数仍生效。缺许可即停。计划名和[产品宣传](https://www.thetadata.net/pricing)都不能证明具体合约有历史、允许传往 Drive/Colab 或包含股票许可。任务结束或授权到期按授权方要求销毁临时库。
2. 生成 `windows(contract, day, lo, hi, source_version="1.0.0", multiplier=100, delay_ns=1_000_000)`。示例延迟是模型假设。纽约日内毫秒左闭右开，发给 Terminal 的结束点减一毫秒。默认每片 60 秒，单片最多 10 分钟或 10 万行，超限再拆。固定源版本和修订，变更另开版本。先取少量合约和预热窗口验证端点，再按同一规则补整个持仓路径。
3. 单次执行 `read(job)`。也可在既有 `runner.drain` 显式传入本地 `quote_demand(terminal)` 回调，每次用共享 Terminal 处理一个获准窗口，空队列返回 None。沿用负载门控、实时和 OHLC 优先级、后台保留槽、请求间隔和持久冷却。调用者保留逐窗回执，按退避重新提交缺口，不循环重放失败请求。没有默认回调、全链订阅、网络触发写入或跨机发送。
4. 受信 `coverage(job)` 传入独立核实的挂牌状态和从窗口起点连续覆盖到的排他毫秒水位，内部有缺口就止于缺口。没有该水位时，对非空文件最多读到最后一条的时间戳，不把其后静默当成价格不变。无连续性证据时不能宣称完整回放。完整响应按任务和许可标识原子入库，复用前复核摘要、权限、水位与质量，断点重启只需重交同一计划。只保存规范化所需的原字段和取得时间。
5. 回执可用时配置 `quality=lambda p: ledger.flags(actor, Partition(**p), rule, rule_version)`，其中 `ledger` 是 #245 的独立清洗账本。这里仅允许对原始分区本身的批准，原始和批准产物的摘要都要匹配。新清洗产物单独发布。未评价默认不可用于回放，隔离合成演练可显式设置 `allow_unevaluated=True`。撤销、无效或待核对不能作为可执行证据。
6. 用 `QuoteTimeline(contract.contract_id, spans, clock="public")` 建索引，`at(arrival_ns, max_age_ns=1_000_000_000)` 返回当时观察和拒绝原因。公开时钟按历史报价时间加显式延迟建模。两种时钟均不得早于该行交易所事件时间。数值相同、仅小数位数不同的重复行选用一致的编码来核验恢复日志，经济状态不一致时仍须有可证的顺序。索引摘要含 `event-clock.v2`，旧版索引和回放检查点需重建。`recorded` 还要等到取得文件，事后下载不会倒填当日实收。只从同会话连续、质量通过的前片继承前态。无前态、过期、零量、异常条件与无序同刻异态都不能向前回捞好价。

[错误码](https://thetadata.net/docs/Articles/Errors-Exchanges-Conditions/Error-Codes.html) 429、471、472、474 分别回报限流、无权限、未报告和断连。`unlisted` 需要挂牌证据。`empty` 是空响应，只有已核对覆盖才报告 `no_updates`。`gap` 保留可用前缀，不会确认全窗。完整 CSV 的封账只指该本地版本可复核，供应商以后仍可修订。来源样本未覆盖、窗口尾部断流和无序同毫秒异态必须分别计数，不能外推付费库缺失率。

离线复核运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_nbbo_history.py`。只用虚构合约和内存替身。

### 实时成交与单合约报价

同一连接的 QUOTE 请求超时后报价不可用，迟到和重复回执只在该连接内处理。未确认退订前保留对应席位。TRADE 订阅拒绝和整条流静默超时仍按原规则重连。实时判向要求两侧均有正数量、买价小于卖价、报价距成交不超过 1500 毫秒，已提供的条件码仅接受 0、1、50。无效更新会清除旧盘口，实际成交仍保留，但不进入方向、对侧估算或跨场所组合。
