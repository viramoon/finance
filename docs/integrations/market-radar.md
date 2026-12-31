# 参考合约、期权雷达与私有读接口

受管生产入口先读[实际合约与时点条款](../market-contracts.md)。下文的 core、locked 和 full_market.references 是旧配置迁移与回放入口。受管开关启用时以短期 outbox 为准，证据失效不回退旧订阅。

## 本机期权预检报价

在已核准的私有 `theta` 配置中可添加以下字段。默认缺省，示例仅展示合成合约。启用需要流权限及非展示许可，不能和 `history_only` 同用。

```yaml
quotes:
  non_display: true
  limit: 16
  watch:
    - {root: SYN, expiration: "2027-01-15", strike: "100.125", right: C}
```

重启后核对专用目录 `market-radar/theta-l1.sock`（0600）。同用户进程可通过 `runtime.pretrade_quotes.Options` 对象向这个目录发请求。用 `portfolio(positions, orders)` 按全量替换持仓和在途清单，初始值由私有 `positions` 和 `orders` 提供。用 `candidate(contract, ttl_seconds)` 登记 1 到 3600 秒的候选，`remove(contract)` 提前撤销该候选。持仓与挂单的并集超限时整次更新拒绝，低优先级候选超限返回 `quote_capacity`。所有清单都按根、到期日、规范化行权价文本、C/P 区分。变动只留在内存，进程重启后需由账户侧重送最新清单。

`latest(contract)` 返回本次确认后的最新 NBBO，`book(contract)` 再按交易时段和新鲜度检查。登记成功只说明接受意图。未确认、等待新报价、断线或过期均无可用报价，确认失败返回 `subscription_rejected`。禁止把这些接口转发到浏览器。字段、许可和未验证的容量限制详见 [ADR-0300](../adr/ADR-0300-private-pretrade-quotes.md)。

[ADR-0298](../adr/ADR-0298-three-source-l1.md) · [三源采集](market-ingest.md) · [行情线](ib-line-budget.md)

## 生产机的只读入口

总仓的生产机服务使用 `finance-api serve-radar <私有目录>/radar.sock`。主机按已确认的许可生成下文的数据源配置，保留核心 API 的回放路径、账户和任务库，分别管理两个进程。实时数据使用独立的非回放根目录。即使只启用 ThetaData，这个进程也使用正式数据目录标记 `FERTILE_MARKET_SOURCE=ib`，没有 IB 配置时不会连接 Gateway。

此入口只在当前服务用户拥有的私有绝对目录绑定 Unix socket，仅提供已有雷达概览、覆盖、热图、成交、对账、告警与关注读接口。目录权限控制本地访问，Web 负责浏览器鉴权。它不接收账户、订单、回测或订阅控制请求。服务停止后由宿主确认旧进程退出再清理 socket。未配置、权限不足或没有连接时，不以模拟数据填充实时结果。

## 启用和权限

默认关闭。在私有 profile 覆盖配置中添加 `api.market_radar`。只允许回环地址和私有管理端读取。示例给出可独立删减的两个来源，每个开启的来源均须确认允许当前用途。下列 license 值只是占位的授权标识，请用已核实的非敏感标识替换，切勿填入密钥、账户或用户名。配置不会购买权限。未获授权的源应整段省略，至少保留一个已获授权的源。数据根必须已存在，仅服务账户可读写。

```yaml
api:
  bind_host: 127.0.0.1
  market_radar:
    # 实时仅取两份清单的去重参考合约，预算缺省 100 条并扣除预留
    core: [SPX, TICK-NYSE, AD-NASD]
    locked: []
    sessions: {}
    theta:
      capture_trades: true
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
      full_market:
        references:
          SPX: "2025-01-02"
          TICK-NYSE: "2025-01-02"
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

迁移时先在总仓的私有意向入口预览。历史目录、预算上限和策略参考的存在都不会自动创建订阅。若配置只有预算，常驻清单为空。行情权限、暂停、重连和 API 配速仍会影响可用性。将 TWS、其他客户端、交易报价与 IB 采集器的实际用量纳入同一账户的 `reserve`，只把余额分给雷达。到期日合约须明确换月。交易所与品种许可逐项核对，不能从代码是否存在或是否有期权推断。

正式启动会以 0700 创建 `$FERTILE_DATA_ROOT/market-radar`，对已有目录校验属主与 0700 权限，不自动改权限。先导入 CSV 时也请按此方式建目录。使用目标版本的 `finance-api check-market-radar` 在相同运行环境中校验设置、来源授权、IB client ID 和已有目录，即使旧进程持有写锁也可检查。命令只读，不开监听端口、不申请订阅、不创建数据库。返回成功仅代表配置检查通过。实际数据可用性要看正式接口返回的来源状态、有效行情线数与最近更新。

- IBKR 沿用[网关保护](ib.md)，须独立 client ID。旧 subscription_owner 不装配。行情授权不允许查询或推断持仓。watch、held.txt、scanner、backfill 均不增加 IB 订阅。

- Theta Terminal v3 在本机独立运行，单一 WebSocket 连接使用 [Options Pro 全市场逐笔](https://thetadata.net/docs/Streaming/US-Options/Full-Trade-Stream.html) 和 [请求确认](https://thetadata.net/docs/Streaming/Verify-Stream-Requests.html)。已有另一个 WebSocket 消费者时先解决单连接冲突。HTTP 从本机请求 [到期目录](https://thetadata.net/docs/operations/option_list_expirations.html) 和 [OI](https://thetadata.net/docs/operations/option_history_open_interest.html)。API 不持有 Theta 登录凭证。

## 静态参考合约

`radar-evidence` 按写入当日的 `references_only` 标记读取能力。静态模式只计算获准且尚未到期的核心参考合约，按应采集的行数计入分母，掉线仍计缺口。扫描榜、持仓保护和本地日线关闭，Theta 的 `history_only` 不要求实时流。无 IB 的本地历史仍可独立启用。旧记录缺少模式时保留旧口径与原始计数，跨口径区间返回 `mixed_modes=true`，须分开核验。日内重启改变口径时 `same_config=false`。

- 实时按 core 与 locked 的并集确认，历史按 full_market.references 指定每个合约的起点。历史队列默认间隔 1500 ms，最多 3 个在途请求。必须校验 Gateway、合约身份及实际许可。未授权或不匹配时留缺口，不用 ETF 替代指数。
- 常驻现金指数限 CBOE 的 SPX、VIX、VVIX、RUT，NASDAQ 的 NDX，DJI 的 INDU。XSP、VXM 与两所的 TICK、TRIN、AD、VOL 仅保留旧读取口径。旧 AD/VOL 的三个分量不能替代成分股宽度。
- 期货名 ROOT-YYYYMMDD 使用核实的最后交易日。实际到期和合约月单存。[参考映射](../../crates/finance-ib/src/market/reference.rs)复用发布策略。标准换月由持久化控制器按期限与实时证据交接。
- 参考行可选 `l1` 返回精确文本 bid、ask、bid_size、ask_size、last、last_size、cumulative_volume、volume_delta 及 updated_ms。首次累计值仅建基线。累计倒退、会话或交易时段变化重建基线，延迟回调不进入实时值。缺失保持空。静态期货可跨纽约午夜持续接收。
- 原十榜、盘前、到期、异动和持仓抢席、盘中每分钟股票轮询和盘后补录均已冻结。老请求参数兼容，名单和统计允许为空。纯本机历史回放可以单独保留展示，不触发 IB。

## 信号和调度口径

1. 期权异动和到期目录保持独立运行。它们不会增加 IB 工作或改变常驻清单。
2. 0DTE 候选按最后可交易日确定。SPX、NDX、RUT、VIX、VIXW 按上午结算的前一交易日，SPXW、NDXP、RUTW 等按当日。保留实际期权根和到期日，底层合并去重。到期目录失败仍可由当天已观察的成交补足部分候选。超出上述根的特殊合约日历须另行核实。
3. 全市场逐笔覆盖所有到期日，默认按单笔美元权利金估算值达到 10 万告警。实际流逐合约读取当时可见的正式条款，未知时保留张数及缺口，不触发金额告警。同一精确合约按主动买卖侧分别维护最近 500 毫秒的滑动窗口。跨场所累计达阈值时标为疑似扫单并消耗该组，下一组只加入新成交。乱序的早期成交不与已收到的未来成交聚合，仍可独立触发单笔大单。保留条件码，组合、拍卖及未分类大单只展示，不能作为方向催化。取消、更正单单列计数，不回写已发布的估计。收到匹配的订阅确认后才开始接收。同一纽约日最近十万笔缓存内按实际合约、成交毫秒、有符号序号、场所和条件码去重。同日重连保留去重记录，跨日清空。不同条件码的有效成交分别计入张数和对应告警。升级时按保留的条件码更新告警排序键，请从首页重新翻页。已经漏记的告警无法据此恢复。
4. 使用成交前最近的有效 NBBO，最大年龄 1500 毫秒。仅对区间内、单腿可分类成交，按距中价相对半价差的偏移估算主动方。绝对偏移小于 0.5、锁盘、交叉、超时或缺报价均保留未知。条件码 145（买方主动）或 146（卖方主动）与价格推测方向相反时也保留未知，不参与同侧聚合。假设对侧为做市商时，反向张数等于负偏移乘成交张数。该值不能确认交易者身份、开平仓、持仓或市场总 GEX。乱序早到时间戳不会覆盖较新的报价或恢复已锁盘的报价。断线前报价不参与重连后的推断。

## 私有只读接口与维护

- `GET /api/v1/market/radar` 可选 `scope=all|selected|live|waiting|expiring|flow|premarket`、精确大写 `symbol`、`offset`（0 至 100000）和 `limit`（1 至 100）。筛选限定候选页和标的明细，汇总保持全池口径。最近异动、切换、信号和复盘各返回至多 100 条。收盘前展示已存的上一交易日复盘。
- 主查询还支持 `board=TOP_PERC_GAIN` 等榜单代码，和 `focus=scanned|multiple|rapid_up|rapid_down`（在榜、多榜、急涨、急跌）。可与原筛选取交集。单榜按名次排序后分页。全池的 `scanner` 区分当日见过、当前上榜、已入池、实时及多榜，分榜的 `updated_ms` 为最近接收时刻，明细 `scan_hits` 保留名次、上批名次与连续次数。`motion` 给出可计算、急涨、急跌数量。无上榜信息和无有效涨跌值时省略对应明细。
- `GET /api/v1/market/radar/alerts` 必填纽约日 `session_date`（当天或之前 14 个自然日）。可选底层 `symbol`、`expiry`、`kind`、`taker`、整美元下限 `min_premium`（最多 12 位）。扫单聚合按整组金额筛选。服务端先筛选后按毫秒和稳定键倒序返回 100 条。将 `next_cursor` 原样作为 `before` 并保留相同条件继续，空游标表示结束。只读连接与采集写入隔离。后补的更新时刻可能出现在刚读过的页面，回到头页查看新单。只写入满足采集阈值的告警，降低查询门槛不能还原小额逐笔。
- `coverage` 保留该日首末接受成交的美东毫秒数、建立订阅次数、观察到的中断及迟到超过 60 秒的丢弃数。首末时间不代表期间连续覆盖。盘中启动、中断、停机、数据损坏和未获权限时都有漏报风险，重连不会追补逐笔。无记录与没有交易不同。IB 的 `quote_ms` 是回调接收时间，不能用它判断最后一笔交易发生时刻。
- `GET /api/v1/market/radar/interest` 必填实际 `root`、`expiry`，可指定 `session_date` 和更早的 `compare_date`。Theta 的 OI 按公布日显示，持仓业务日依上一交易日推定。按同根、到期日、行权价和方向配对，只在两日可比集合上求差。无记录和零持仓分开。按变化绝对值返回前 500 个合约，汇总取完整集合。成功读取可缓存五分钟。旧 IBKR OPRA 已冻结，切勿将一次公布插值成逐分钟持仓。
- 未配置时接口返回 503。上游断线时查看各源状态、实时数量与最后观测时间。SQLite 按授权组合在同一私有目录分库。雷达查询用的分钟线、告警和复盘保留约 14 天，合成日线约 400 天。长期采集另库存储，不受此清理影响。停用授权后停服并按许可处理相应存储。禁止将本机账本加入仓库或直接复制到网盘。仅允许独立获准的历史分区通过校验流程归档。
- 无账户验证可运行 `cargo test --locked --workspace radar` 和 `cargo test --locked -p finance-ib --test read_only_market`。测试包含合成 SDK 回放、本地 WebSocket、SQLite 恢复和资金精度。
