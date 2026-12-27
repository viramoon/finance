# Hyperliquid 公共永续行情

F5 使用主网公共 HTTPS `POST /info` 的 `meta` 请求读取标的精度，并在同一条公共 WebSocket 上订阅所选标的的 `bbo`、`trades` 和 `activeAssetCtx`。传输层复用源码构建的 Nautilus WebSocket 客户端。请求只带公共频道名和币种。运行时无需账户、钱包、签名或 API key。

| coin | F1 instrument_id |
| --- | --- |
| BTC | `BTC-USD-PERP.HYPERLIQUID` |
| ETH | `ETH-USD-PERP.HYPERLIQUID` |
| SOL | `SOL-USD-PERP.HYPERLIQUID` |

合约以 USD 报价、USDC 现金结算，按基币数量计，乘数为 1，日历为 `24X7`。数量步进为 `10^-szDecimals`。F1 的固定 `tick_size` 记录盘口与成交价格可表达的最细小数网格 `10^-(6-szDecimals)`。交易所五位有效数字规则会使实际档距随价位变粗。元数据缺失、重复、已下架或精度无效时启动失败。

## 事件与许可

产品固定为 `hyperliquid/perp-public`。书写事件使用配置中的许可标签，F3 验证 source/product/license 后处理记账、展示和封段。示例配置只开启 F3 的短时内存展示。部署方按审核结果配置 `record_local`、`derive_non_display` 和 `backup_personal_drive`，分别授权落盘、非展示计算和私人 Drive 备份。F5 无历史下载，产品能力的 `can_backfill` 为 `false`。

| WS 频道 | F1 channel | 事件 |
| --- | --- | --- |
| `bbo` | `book` | v1.0 `snapshot` 完整替换两侧，每侧最多一档。空侧清除旧侧。连续接收时丢弃严格更早的快照，同毫秒的更新仍可替换当前簿。 |
| `trades` | `trades` | v1.0 `trade`。`B` 为主动买，`A` 为主动卖，其余字符串、缺失或 null 保留为 `unknown`。只提取币种、毫秒时钟、tid、价格、数量和方向。 |
| `activeAssetCtx` | `perpetual_context` | v2.0 `perpetual_context`。`funding_rate` 是源提供的资金费率比例，`open_interest` 是基币数量，`mark_price` 是 USD 标记价格。保留源十进制字符串的精度和尾随零。 |

实时会话只请求上述三个频道，忽略未订阅的 `l2Book`。Rust 的 `open_live` 把 `max_depth` 固定为 1，遇到旧本机传输格式也仅发布买卖一档。旧账本及 `--replay` 保留原多档格式的离线读取。

盘口和成交使用交易所毫秒转换为 UTC 纳秒。永续上下文没有交易所时钟，`exchange_ts` 为 null。三类事件的 `first_available_ts` 取本次接收时钟。标记价格由交易所计算，可比交易网格更细。

成交 `native_id` 使用 `coin:time_ms:tid`。每币最多保留 32768 个已见标识，按接收时钟保留 120 秒。仅展示时为 5 秒。写者重启从最近 65536 条已确认 WAL 事件恢复去重窗口及可见的最后时钟。窗口与条数界外的覆盖无去重保证。CVD 消费者对买量减卖量，另保留未知方向量；总量包含三类。F5 发布原始规范化成交，由有许可的下游计算累计量。

## 断线与恢复

Python WebSocket 回调按连接限制待处理队列，最多 512 帧，单帧上限 1 MiB，队列报文体合计上限 16 MiB。按回调入队时的单调时钟计算，排队达到 45 秒，或取出前发生溢出、断流，就丢弃该连接的待处理消息并重连。这些上限不含 Nautilus 内部和内核缓冲。

Rust 实时入口以本次连接通知的接收时刻为起点，将行情接收时间的增量与本机单调时钟的经过时间比较。相差达到 45 秒、帧早于连接，或接收时刻在同一产品管道内倒退时，在发布前拒绝整帧，保留待恢复缺口并重建连接。接收水位跨重连保留，写者重开时也核对最近 65536 条已确认记录中的最大接收时间。拒绝帧的异常时间不能让重置事件倒退或把下一会话的水位推至未来。这个相对时钟无法测出连接通知本身到达前的积压，也不代表交易所行情仍然新鲜。策略仍须独立检查行情年龄。离线 `--replay` 沿用归档时间。

连接退出后发布 v1.0 `reset`，清空各流的旧状态，进程进行 1 到 30 秒有上限的指数退避，并在下次连接重发全部订阅。20 秒发送一次公共心跳，连接空闲超时为 45 秒。订阅确认超时、公共订阅被拒绝、接收队列溢出和 WebSocket JSON 解码失败都会关闭当前连接并触发退避。Rust 在写入前验证一整帧的行情。帧校验失败时，采集器为该连接记缺口，终止传输子进程并按同一退避上限启动替代子进程。替代子进程重新确认标的元数据并重订，原有 WAL 写者、去重窗口和待恢复状态由采集器保留。存储失败交给进程守护处理。

各流等待首条有效新事件。有已知盘口基线时，恢复快照的交易所时间必须严格晚于基线。同时间戳的原样重发和更早的快照均保留待恢复状态。若存在间隙，先发布 v1.0 `gap`，其 `reason` 为 `continuity_unknown`（连续性未知）。区间是自上次已见接收时钟之后至本次恢复接收时钟之前的 UTC 纳秒。F3 的 `disconnected` 质量报告记录待恢复观察，随后用 `history_unrecoverable` 与 `count: null` 描述未知历史覆盖。新快照同时单独产生 `book_restored_from_snapshot` 与 `count: "1"`，用于标记当前簿恢复的时刻。上游没有原生连续序号时，本地 epoch/seq 只证明适配器的消息次序。持续连接期间也无法据此推断逐笔完整性。

Rust 侧消费 [F3 MarketIngress](../market-wal.md)。集成读者可从 `Hyperliquid::instruments()` 和 `capability()` 取得对应元数据，从同进程的 `ingress().display_events()` 消费获准展示的数据。获准落盘的读者通过 F3 WAL、质量报告和 Parquet 投影接入。F3 的格式、路径与保留规则适用。HTTP 状态与浏览器展示由下游集成。部署与本地检查见 [运行手册](../../RUNBOOK.md#hyperliquid-公共行情)。

## Web3 交易槽位与 Agent Wallet

公共行情和只读账户进程均不需要签名密钥。独立执行进程在专用环境安装 [可选依赖](../../scripts/requirements-web3.txt)，用 [`load_web3_credentials(path)`](../../python/fertile_finance/data_layer/web3_credentials.py) 读取每槽位一份 UTF-8 JSON 或 YAML 平面对象，最多 64 KiB。传入代码仓与 `FERTILE_DATA_ROOT` 之外的绝对路径，各级禁止符号链接和 `..`。文件必须由当前用户拥有，普通文件、单硬链接，模式严格为 `0600` 或 `0400`。不合格时报 `insecure_credential_file`。

| 字段 | 约束 |
| --- | --- |
| `slot_id` | `AccountSlotId` 中性别名，禁止连字符、地址和账号片段 |
| `venue_product` | `hyperliquid_perp` 或 `hyperliquid_spot` |
| `environment` | 与组内槽位一致。只有 `testnet`、`live` 可装配网络客户端 |
| `account_address` | 主账户公开地址，`0x` 后接 40 位十六进制字符 |
| `agent_private_key` | 获该账户授权的独立 Agent Wallet 私钥，64 位十六进制字符，可带 `0x` 前缀 |

加载器用 `eth-account` 从签名私钥衍生地址，忽略字母大小写与主地址比较。省略主地址、私钥无效或两个地址相同均报 `hyperliquid_agent_wallet_required`。缺少衍生库时拒绝装配。地址不同只证明没有填入该主钱包私钥，部署前还须核实代理的实际授权和有效期。不要把主私钥写入文件，日志只记槽位别名和错误码。执行配置强制 `include_builder_attribution=False`，禁止启用第三方 builder 归因。

同节点多个 Agent Wallet 通过 `register_venue_routing` 注册逻辑场所，每个槽位使用不同的 `StrategyId`，指令显式传 `ClientId(slot_id)`。执行开关默认关闭。活跃报价用 `scheduleCancel` 续期，断流或续期失败时全组停发并撤挂单。F3 回测按 `first_available_ts` 回放盘口和 `perpetual_context`，按 UTC 每整点结算永续资金费。详见 [Nautilus 断线保护与资金费对账](../nautilus.md) 和 [内核跟踪 #247](https://github.com/viramoon/finance/issues/247)。
