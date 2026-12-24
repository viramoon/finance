# 盘前候选、期权雷达与盘后复盘

[决策](../adr/ADR-0156-event-driven-radar.md) · [旧有 IBKR 行情线和两日 OI](ib-line-budget.md)

需要覆盖未追踪股票和 ETF、整日后台补录或长期留存期权逐笔时，按[美股分钟补录和期权长期采集](market-ingest.md)启用 `ib.full_market` 和 `theta.capture_trades`。两项默认关闭。下文候选池、告警与复盘统计仍按雷达自身的范围计算。

## 生产机的只读入口

总仓的生产机服务使用 `finance-api serve-radar <私有目录>/radar.sock`。主机按已确认的许可生成下文的数据源配置，保留核心 API 的回放路径、账户和任务库，分别管理两个进程。实时数据使用独立的非回放根目录。即使只启用 ThetaData，这个进程也使用正式数据目录标记 `FERTILE_MARKET_SOURCE=ib`，没有 IB 配置时不会连接 Gateway。

此入口只在当前服务用户拥有的私有绝对目录绑定 Unix socket，仅提供已有雷达概览、覆盖、热图、成交、对账、告警与关注读接口。目录权限控制本地访问，Web 负责浏览器鉴权。它不接收账户、订单、回测或订阅控制请求。服务停止后由宿主确认旧进程退出再清理 socket。未配置、权限不足或没有连接时，不以模拟数据填充实时结果。

## 启用和权限

默认关闭。在私有 profile 覆盖配置中添加 `api.market_radar`。只允许回环地址和私有管理端读取。示例给出可独立删减的三个来源，每个开启的来源均须确认允许当前用途。下列 license 值只是占位的授权标识，请用已核实的非敏感标识替换，切勿填入密钥、账户或用户名。配置不会购买权限。未获授权的源应整段省略，至少保留一个已获授权的源。数据根必须已存在，仅服务账户可读写。

```yaml
api:
  bind_host: 127.0.0.1
  market_radar:
    budget:
      lines: 100
      reserve: 5
      core: 20
      locked: 10
      premarket: 30
      expiring: 15
      flow: 20
      hold_minutes: 15
      replacement_margin: 10
    # 省略 core 时常驻清单为空。预算中的 core 仅是配额。
    core: []
    locked: []
    watch: []
    # 特殊休市填 0，提前收盘填美东午夜起算的分钟
    sessions: {}
    local:
      source: local
      product: ohlcv
      license: private-history
      display_live: true
      record_local: true
      derive_non_display: true
      backup_personal_drive: false
    theta:
      stream_port: 25520
      http_port: 25503
      premium: "100000"
      multipliers: {}
      access:
        source: thetadata
        product: options
        license: private-options
        display_live: true
        record_local: true
        derive_non_display: true
        backup_personal_drive: false
    ib:
      client_id: 96
      protect_positions: false
      venues: {}
      backfill: 500
      access:
        source: ibkr
        product: underlying
        license: private-underlying
        display_live: true
        record_local: true
        derive_non_display: true
        backup_personal_drive: false
```

托管环境也可保持 release 只读，通过 `FINANCE_MARKET_RADAR_FILE` 指向安装目录之外的绝对路径。文件顶层只填以上 `market_radar` 下的字段，如 `core`、`local`、`theta`、`ib`。文件限 1 MiB、属主为服务用户、权限 0600，不可为链接，不可同时在 profile 和独立文件中配置。在 `FERTILE_MARKET_SOURCE=replay` 时只接受本机数据源。服务对数据根下的 `market-radar` 目录加独占锁，不同授权组合也不允许并行启动。切换进程时，候选健康检查不得加载雷达，正式启动前应等待旧所有者退出。独立数据目录之间仍需由部署者保证只分配一次 Terminal 连接与行情额度。

升级前把所需常驻根写入外置的私有文件。历史目录、预算上限和策略参考的存在都不会自动创建订阅。若配置只有预算，常驻清单为空。持仓保护、行情权限、暂停、重连和 API 配速仍会影响可用性。将 TWS、其他客户端、交易报价与 IB 采集器的实际用量纳入同一账户的 `reserve`，只把余额分给雷达。到期日合约须明确换月。交易所与品种许可逐项核对，不能从代码是否存在或是否有期权推断。

正式启动会以 0700 创建 `$FERTILE_DATA_ROOT/market-radar`，对已有目录校验属主与 0700 权限，不自动改权限。先导入 CSV 时也请按此方式建目录。使用目标版本的 `finance-api check-market-radar` 在相同运行环境中校验设置、来源授权、IB client ID 和已有目录，即使旧进程持有写锁也可检查。命令只读，不开监听端口、不申请订阅、不创建数据库。返回成功仅代表配置检查通过。实际数据可用性要看正式接口返回的来源状态、有效行情线数与最近更新。

- IBKR 沿用 [Gateway 模式、账户校验与防写保护](ib.md)。单独指定正数 client ID，避开 probe、collector、trader 及其它已占用的 ID。启用 `ib` 时移除 `api.subscription_owner`。传统模式的期权链和 OPRA 观测仅在原所有者运行时可用。雷达的期权权限来自 Theta。不要在多进程之间重复分配同一份预算。
- `protect_positions: true` 时每 30 秒读取 `$FERTILE_DATA_ROOT/market-radar/held.txt`，每行一个大写底层代码。文件缺失或格式错误时标记离线，同一交易日内保留上一次有效清单。空文件会清空清单。只读 SDK 禁止账户持仓查询。此处没有自动持仓同步，不填写账户、张数或成本。静态 `locked` 也会获得优先保护，`watch` 只加分。
- Theta Terminal v3 在本机独立运行，单一 WebSocket 连接使用 [Options Pro 全市场逐笔](https://thetadata.net/docs/Streaming/US-Options/Full-Trade-Stream.html) 和 [请求确认](https://thetadata.net/docs/Streaming/Verify-Stream-Requests.html)。已有另一个 WebSocket 消费者时先解决单连接冲突。HTTP 从本机请求 [到期目录](https://thetadata.net/docs/operations/option_list_expirations.html) 和 [OI](https://thetadata.net/docs/operations/option_history_open_interest.html)。API 不持有 Theta 登录凭证。
- 股票合约须唯一确认 USD、SMART 和主交易所，重名用 `venues` 指定。SPX、RUT、XSP、VIX、VVIX、NDX 按指数处理。用 `VX-YYYYMMDD` 显式指定 CFE VIX 期货，要求合约到期日完全一致、乘数为 1000。指数和期货需分别核实行情权限。VIX 期权不代表 VIX 期货行情。没有自动换月。

## IBKR 市场扫描

在上面同一个已获授权的 `ib` 内增加 `scanner: {}`，启用默认十榜。省略 `scanner` 时原来的分配逻辑不变。若其它程序也在用 Scanner，须减少本进程的榜单数。这里没有额外的行情购买、账户查询或交易操作。确认授权包括榜单展示、派生计算与本机保存。示例只列可选子段，按需替换默认组合。

```yaml
scanner:
  rows: 50
  codes:
    - TOP_PERC_GAIN
    - TOP_PERC_LOSE
    - HOT_BY_VOLUME
    - MOST_ACTIVE
    - TOP_OPEN_PERC_GAIN
    - TOP_OPEN_PERC_LOSE
    - TOP_TRADE_RATE
    - TOP_VOLUME_RATE
    - HOT_BY_OPT_VOLUME
    - TOP_OPT_IMP_VOLAT_GAIN
```

| 方向 | 可选代码 | 解释 |
| --- | --- | --- |
| 日内涨跌、开盘以来涨跌 | `TOP_PERC_GAIN`、`TOP_PERC_LOSE`、`TOP_OPEN_PERC_GAIN`、`TOP_OPEN_PERC_LOSE` | 前收盘与当日开盘是两种比较基准 |
| 股票量能 | `HOT_BY_VOLUME`、`MOST_ACTIVE`、`MOST_ACTIVE_USD` | 相对量、股数、美元成交额各有不同排序 |
| 近期交易 | `TOP_TRADE_RATE`、`TOP_VOLUME_RATE`、`HIGH_STVOLUME_5MIN` | 成交笔数速率、量速率、近期五分钟成交量，均不表达涨跌方向 |
| 开盘跳空 | `HIGH_OPEN_GAP`、`LOW_OPEN_GAP` | 前收盘至开盘向上或向下跳空 |
| 区间位置 | `HIGH_VS_13W_HL`、`LOW_VS_13W_HL` | 接近区间高低端，也可将 13 换为 26 或 52 |
| 期权相对成交量、波动率 | `HOT_BY_OPT_VOLUME`、`TOP_OPT_IMP_VOLAT_GAIN`、`TOP_OPT_IMP_VOLAT_LOSE`、`HIGH_OPT_IMP_VOLAT_OVER_HIST` | 按底层股票发现异动。IB 的 IV 排名不能推断做市商方向 |
| 期权量 Put/Call 比 | `HIGH_OPT_VOLUME_PUT_CALL_RATIO`、`LOW_OPT_VOLUME_PUT_CALL_RATIO` | 不含分到期日、逐笔大单或持仓信息 |

- [扫描器上限及字段](https://www.interactivebrokers.com/docs/tws-api/doc/market-scanner/understanding-market-scanners)限定 1 至 10 个不同代码，每个 1 至 50 行。仅请求 STK 的 STK.US.MAJOR，运行时逐项核对[参数目录](https://www.interactivebrokers.com/docs/tws-api/doc/market-scanner/parameters)，以实际返回为准。[榜单含义](https://www.ibkrguides.com/traderworkstation/market-scanner-types.htm)依券商定义。某些 TWS 项目未开放给 API，新增过滤条件也可能要求行情订阅。本实现不发额外过滤条件。接口只提供合约与本批名次，时效和覆盖均不同于全市场逐笔。
- 仅美股常规时段运行。每批覆盖旧排行，空批清榜。排名从 1 开始。前一批缺席、身份变化、中断、换日后连续次数重新算。每榜分别显示等候、接收中、目录不支持、拒绝、离线、超时、限频或时段外暂停。180 秒无新批失效，临时故障至少等待 60 秒再试。拒绝和不支持项等新会话。全局限频先冷却。取消写入故障使该连接失效，重新核验再建立新会话。
- 按底层合并同名命中，排除不同合约身份冲突。每个候选的榜单分数为 51 减最佳排名，第二和第三张榜各加 12，最佳榜连续出现每增加一次加 3（最多 12），最佳榜名次上升每位加 1（最多 10）。持仓、锁定、常驻优先，期权异动和到期组保留原有分组优先级。扫描发现可为它们额外加分。开盘和重连收到第一批后的 30 秒，扫描组暂时不享受保留期及替换加分。退榜即撤销该榜加分。到收盘清榜，已入选的扫描标的保留原有两分钟收尾窗口。
- 开启后沿用 100 条预算时，默认预留 5、常驻 20、锁定 10、盘前 15、到期 15、期权异动 15、扫描 20。空位可借，出现扫描候选时超出本组份额的临时席位重新竞争。自定义 `budget.scanner` 时请一并设置 `premarket` 和 `flow`，配额为偏好，保护名单、实际权限和总上限优先。未显式指定时从盘前和期权异动份额依次划出最多 15 和 5 个。配置 `budget.scanner` 但未启用扫描会拒绝启动。100 条与扫描数量独立，不因十个榜就多出 500 条实时线。
- 本地急涨急跌监控使用当前实时且有四个连续闭合收盘价的标的。3 分钟变化百分比等于末价除以三分钟前收盘价减一再乘 100，向零保留最多六位，达到正负 1% 归入相应列表。末柱结束须在 2 至 90 秒前，延迟、过期、断柱和盘外不参与。入池后按已有分钟快照预热。没有覆盖时无法扫描全市场三分钟收益或 RSI。
- 当日最优名次和入池时主要命中在原有私有账本保存。重启只恢复当日范围、历史切换与复盘，等新批次再上榜。盘后补录先按已有候选，再按其余上榜标的的最佳名次，最后处理剩余标的。复盘的 `via_scanner` 只按信号发出时的原始入池组计算。切回不识别 scanner 枚举的旧版前先停机，在原许可下隔离账本或恢复升级前副本，禁止两个版本同时写。

## 本地数据与时钟

不发起新的 Databento 下载。将已授权的普通 CSV 放在数据根的 `market-radar` 目录，通过同目录的临时文件原子替换。目录和文件均不接受符号链接。原始 DBN 应先导出含 symbol 映射、实际美元价格的 OHLCV。不要传原始定点整数或混用拆分复权口径。

| 相对路径 | CSV 字段 | 时间语义 |
| --- | --- | --- |
| `daily.csv` | `symbol`、`date`、`open`、`high`、`low`、`close`、`volume` | ISO 交易日，只用严格早于当前美东日期的值 |
| `minutes/YYYY-MM-DD.csv` | `symbol`、`minute`、`open`、`high`、`low`、`close`、`volume` | 收盘后读取，minute 是美东结束分钟，首根为 571 |

两者可分别以 `ts_event` 代替 date 或 minute，接受 UTC 纳秒或带时区时间戳。日线取 UTC 起始日期，一分钟柱用起始时间转美东并加一分钟。扩展时段会被过滤。同键冲突、非法 OHLCV 或跨日分钟文件会拒绝该次导入。美股常规时段为 09 时 30 分至 16 时，内置节假日和常见提前收盘规则，例外可通过 sessions 覆盖。不同场所的延长时段不纳入分钟指标。

历史日线每标的最多保留最近 260 根用于筛选，优先本地日线，再补充本服务完整交易时段的分钟合成日线。只使用截至上一交易日的连续尾段。盘前和盘后每 15 分钟检查文件，盘中启动也会读取。请统一量的单位。缺失最近交易日或样本不足时不跨缺口推算 RSI。

## 信号和调度口径

1. 盘前计算 Wilder RSI14、跌至 RSI 30 的参考价、ATR14、触发距离、20 日高低与均线。已超卖或靠近参考价、区间边界、均线会加分。手动 watch 也可参与。盘中不对未覆盖的股票宣称实时 RSI 筛选。`totals.daily_ready` 表示实际拥有连续日线、可计算日 RSI 的标的数。与 `universe` 对照可看出初始化结束后因日线缺口损失的覆盖。
2. 0DTE 候选按最后可交易日确定。SPX、NDX、RUT、VIX、VIXW 按上午结算的前一交易日，SPXW、NDXP、RUTW 等按当日。保留实际期权根和到期日，底层合并去重。到期目录失败仍可由当天已观察的成交补足部分候选。超出上述根的特殊合约日历须另行核实。
3. 全市场逐笔覆盖所有到期日，默认按单笔美元权利金估算值达到 10 万告警。普通合约乘数假设为 100，带数字的根需显式声明 `multipliers`。同一精确合约按主动买卖侧分别维护最近 500 毫秒的滑动窗口。跨场所累计达阈值时标为疑似扫单并消耗该组，下一组只加入新成交。乱序的早期成交不与已收到的未来成交聚合，仍可独立触发单笔大单。保留条件码，组合、拍卖及未分类大单只展示，不能作为方向催化。取消、更正单单列计数，不回写已发布的估计。收到匹配的订阅确认后才开始接收。仅在同一纽约日最近十万笔缓存内按合约、时间、序列与场所去重。同日重连保留去重记录，跨日清空。
4. 使用成交前最近的有效 NBBO，最大年龄 1500 毫秒。仅对区间内、单腿可分类成交，按距中价相对半价差的偏移估算主动方。绝对偏移小于 0.5、锁盘、交叉、超时或缺报价均保留未知。条件码 145（买方主动）或 146（卖方主动）与价格推测方向相反时也保留未知，不参与同侧聚合。假设对侧为做市商时，反向张数等于负偏移乘成交张数。该值不能确认交易者身份、开平仓、持仓或市场总 GEX。乱序早到时间戳不会覆盖较新的报价或恢复已锁盘的报价。断线前报价不参与重连后的推断。
5. 行情线在开盘前 15 分钟开始申请，收盘后两分钟停止。额度包含其它 TWS 及 API 占用，实际可用数应由部署者调整。持仓、手动锁定、常驻依次优先，其余按分组配额和分数分配，空位可借，预留不可借。异动强度 15 分钟后减半，30 分钟后消退。行情线超限时降低有效上限，每分钟逐条试探。先取消再复用，同一会话按已确认合约去重。计划入选、实际订阅、真实类型且本机 90 秒内收到最新价回调、闭合 RSI 就绪各自计数。
6. 盘中按选中标的请求有限一天 RTH TRADES 一分钟快照，每标的间隔至少一分钟，同日连接重建沿用上一次请求时间，最多三个并发、启动间隔至少 400 毫秒；遇节流退避。历史接口和行情线是不同约束。历史查询明确拒权、合约无法确认或请求无效时停止当日该标的分钟请求，候选行显示 `history_stopped`。拒权状态跨重启保留，不影响已获许可的 L1 行情。盘中停查不会占用盘后尝试次数。延迟或缺柱会降低捕获率。两秒闭合缓冲后用完整柱计算 1 分钟和 5 分钟 RSI14 下穿 30、典型价估算的日内 VWAP 上穿、突破前 20 根最高价且成交量达到均量两倍。缺口重置滚动窗口，全天 VWAP 要求从开盘连续，指数不以缺失成交量触发量价事件。
7. 盘后可用 `backfill` 指定最多尝试的不同标的数，默认为 0。收盘后三分钟到美东 20 时，优先候选后补其余已知标的，最多三次尝试。仅当合并得到完整交易日的每根 RTH 分钟柱才记作 `backfilled`。空页、局部页或错误计入 `backfill_errors`，后续补齐会从该计数移除。尝试前先按交易日记录标的、时间和次数，重启后仍计算在内。间隔至少 60 秒，遇拒权或不可识别的合约立即停止该标的。当日本地补录与 IBKR 合并后完整的已尝试标的也计入完成。按现有权限和时间尽力补齐。没有完整交易时段的标的分为部分可评估与未知。复盘按标的、结束分钟、策略逐条匹配实际发出记录，保留入池原因和同日 15 分钟后收盘回报。后补或修订不会追记实时捕获。已发出且在重算中消失的信号计入 revised。盘后首次观测的期权标的和新增受保护标的也计入复盘总数。跨日或正常停机时保存最后一轮盘后补录，次日开盘前可见。运行中的主机若休眠跨过收盘和午夜，恢复时用原交易日的收盘时间处理已有数据，缺少的分钟不会补零。

## 私有只读接口与维护

- `GET /api/v1/market/radar` 可选 `scope=all|selected|live|waiting|expiring|flow|premarket`、精确大写 `symbol`、`offset`（0 至 100000）和 `limit`（1 至 100）。筛选限定候选页和标的明细，汇总保持全池口径。最近异动、切换、信号和复盘各返回至多 100 条。收盘前展示已存的上一交易日复盘。
- 主查询还支持 `board=TOP_PERC_GAIN` 等榜单代码，和 `focus=scanned|multiple|rapid_up|rapid_down`（在榜、多榜、急涨、急跌）。可与原筛选取交集。单榜按名次排序后分页。全池的 `scanner` 区分当日见过、当前上榜、已入池、实时及多榜，分榜的 `updated_ms` 为最近接收时刻，明细 `scan_hits` 保留名次、上批名次与连续次数。`motion` 给出可计算、急涨、急跌数量。无上榜信息和无有效涨跌值时省略对应明细。
- `GET /api/v1/market/radar/alerts` 必填纽约日 `session_date`（当天或之前 14 个自然日）。可选底层 `symbol`、`expiry`、`kind`、`taker`、整美元下限 `min_premium`（最多 12 位）。扫单聚合按整组金额筛选。服务端先筛选后按毫秒和稳定键倒序返回 100 条。将 `next_cursor` 原样作为 `before` 并保留相同条件继续，空游标表示结束。只读连接与采集写入隔离。后补的更新时刻可能出现在刚读过的页面，回到头页查看新单。只写入满足采集阈值的告警，降低查询门槛不能还原小额逐笔。
- `coverage` 保留该日首末接受成交的美东毫秒数、建立订阅次数、观察到的中断及迟到超过 60 秒的丢弃数。首末时间不代表期间连续覆盖。盘中启动、中断、停机、数据损坏和未获权限时都有漏报风险，重连不会追补逐笔。无记录与没有交易不同。IB 的 `quote_ms` 是回调接收时间，不能用它判断最后一笔交易发生时刻。
- `GET /api/v1/market/radar/interest` 必填实际 `root`、`expiry`，可指定 `session_date` 和更早的 `compare_date`。Theta 的 OI 按公布日显示，持仓业务日依上一交易日推定。按同根、到期日、行权价和方向配对，只在两日可比集合上求差。无记录和零持仓分开。按变化绝对值返回前 500 个合约，汇总取完整集合。成功读取可缓存五分钟。需要日内接收时间轴时使用原有 IBKR OPRA 观测接口，切勿将一次公布插值成逐分钟持仓。
- 未配置时接口返回 503。上游断线时查看各源状态、实时数量与最后观测时间。SQLite 按授权组合在同一私有目录分库。雷达查询用的分钟线、告警和复盘保留约 14 天，合成日线约 400 天。长期采集另库存储，不受此清理影响。停用授权后停服并按许可处理相应存储。禁止将本机账本加入仓库或直接复制到网盘。仅允许独立获准的历史分区通过校验流程归档。
- 无账户验证可运行 `cargo test --locked --workspace radar` 和 `cargo test --locked -p finance-ib --test read_only_market`。测试包含合成 SDK 回放、本地 WebSocket、SQLite 恢复和资金精度。

## 一个月后如何复核

用运行服务的用户和同一套私有配置读取本机摘要。命令不会连接 IBKR、ThetaData 或委托进程。起止日期为纽约日历日，包含两端，跨度最多 62 天，不能以未来为截止日。

```sh
finance-api radar-evidence 2024-11-01 2024-11-30
```

- 预期交易日由雷达日历给出，含提前收盘，休市日不计入分母。缺失日会列出且 `evidence` 为空。核对 `same_config`。当前尚未结束的交易日不应按整天验收。
- 常规时段每分钟从第 15 秒起至多采样一次。按实际选中、实时、分钟已就绪、常驻、受保护溢出、各扫描榜活跃及有命中、持仓读取、Theta 流新鲜度、到期目录分别核对。重启不会重复计算该分钟。`largest_gap` 包含开盘至首次采样以及中间缺口，收盘尾段还应核对 `last`。`daily_ready` 统计至少一项日线 RSI 可算的分钟数。`daily_ready_slots / universe_slots` 衡量按分钟加权的全候选池覆盖，需结合指数、期货及新加入的候选范围解释。
- 逐条检查四类现货规则的盘中计算次数、实际发送次数、复盘计算次数、复盘命中和对应盘中命中。复盘按完整账本的标的、分钟和规则匹配，包含盘后补齐或修订的分钟。差值可以来自未纳入池、缺柱或晚到更正。查看复盘覆盖后再排查漏报。没有样本的规则不能据此验收。
- 期权按有效成交、可用盘口、可估方向、0DTE 成交量和去重后的各类异常事件分别统计。估算方向不能识别做市商真实持仓。盘中雷达与 [Paper 目标执行](../target-execution.md)单独验收，雷达命中不会触发委托。

每日摘要只保留计数与配置一致性信息，不导出标的、价格、账号或逐笔内容。每次启动新交易日清理早于 62 天前的摘要，原始记录仍按原期限清理。请在试跑期间每周检查并在结束时导出结果。
