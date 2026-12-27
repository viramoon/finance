# Binance 公共行情适配

`finance-binance` 读取 Binance 国际站的 BTC、ETH、SOL 对 USDT 现货与所选 USDⓈ-M 线性永续，使用 Nautilus 源码构建提供的 WebSocket 与 HTTP 客户端。程序提供公共行情读取和 F3 发布入口，访问路径限于公共 `exchangeInfo`、`openInterest` 和下列公共行情流。历史价量归档由 F11 提供。

## 部署配置

默认配置文件为 `config/binance/<profile>.yaml`。仓库中的 `cloudbox`、`stable`、缺失配置文件与缺省 `enabled` 均为关闭。关闭时以 `disabled_by_profile` 成功退出，既不打开行情存储，也不启动传输子进程。沿用 `FERTILE_PROFILE`、`FINANCE_CONFIG_DIR`、`FERTILE_DATA_ROOT` 和 `FINANCE_PYTHON`。可用 `FINANCE_BINANCE_CONFIG` 指定经审核的 profile 文件。运行产物需要 Nautilus 源码构建环境，`PYTHONPATH` 指向本仓库 `python/`，`FINANCE_PYTHON` 指向该环境的解释器。

仅在公共行情可用的部署和用途经审批的产品上启用。下面的标签和权限只示意字段，部署时填入实际审批结果。现货固定采集三个交易对。永续白名单为 `BTCUSDT`、`ETHUSDT`、`SOLUSDT` 的非空子集。可省略整个现货或永续配置块，只启用另一侧。

```yaml
enabled: true
spot:
  license: approved.example
  display_live: true
  record_local: false
  derive_non_display: false
  backup_personal_drive: false
perpetual:
  symbols: [BTCUSDT, ETHUSDT, SOLUSDT]
  market:
    license: approved.example
    display_live: true
    record_local: false
    derive_non_display: false
    backup_personal_drive: false
  context:
    license: approved.example
    display_live: true
    record_local: false
    derive_non_display: false
    backup_personal_drive: false
```

每个启用的产品都须明确给出许可标签和四项用途权限。至少具有展示或本地记录权限，云备份要求本地记录权限。适配器按 `(source, product)` 分别打开 [F3 MarketIngress](../market-wal.md) 并提交事件。获准落盘的前缀每 250 ms 尝试提交，断连和退出时也提交。仅展示数据进入 F3 的短时内存窗口。上层可使用库的 `Observer::display` 接收已获准展示的事件，CLI 只输出状态。许可政策变更按 F3 的新数据根流程处理。

## 对接标识和精度

| source / product | 标的示例 | channel | 事件 |
| --- | --- | --- | --- |
| `binance/spot` | `BTC-USDT.BINANCE` | `trades` | F1 v1.0 原始成交 |
| `binance/usdt-perp` | `BTC-USDT-PERP.BINANCE` | `depth`、`trades` | F1 v1.0 买卖一档完整快照和聚合成交 |
| `binance/usdt-perp-context` | `BTC-USDT-PERP.BINANCE` | `funding_rate`、`open_interest` | [v2.0 永续上下文](../market-protocol.md#永续上下文-20) |

从对应市场的 `exchangeInfo` 读取价格和数量步长，并验证 USDT 线性永续类型和保证金币种。标的使用 UTC 24×7 日历，永续以 USDT 现金结算，固定乘数为 1。现货成交使用 `trade` 的 `t`，永续使用 `aggTrade` 的 `a`。买方为 maker 时主动方为卖出。相同流在进程内按已观察到的原生 ID 去重。永续资金费率来自 `markPrice`，`rate` 是无单位比率，`next_funding_ts` 是交易所给出的下次资金时间。源端 `T` 缺失或非正数时填 `null`，仍发布该费率。OI 来自公共 REST，立即读取后以每轮约 60 秒轮询，`quantity` 按交易所提供的基础资产数量保留，`exchange_ts` 用源返回的观测时间。金额相关字段在 F1 和 F3 中保留十进制字符串，交易所 ID 保留原生整数值。

## 顶档与状态

- 每个 Python WebSocket 回调队列最多 256 帧，单帧最大 256 KiB，累计报文体不超过 16 MiB。以单调时钟计，入队到取出达到 30 秒、排队时发生溢出或连接失效均中止该会话。此限制不包含 Nautilus 内部或内核缓冲。
- 持续处于 `live` 要求每个已选交易对的价格流在 30 秒内有新进度。其他标的、资金费和持仓量更新不能延长该时限。见[单标的断流与积压处理](../connectivity.md#采集器就绪与停机)。
- 现货公共 JSON `bookTicker` 缺少 F1 要求的交易所时间。现货仅订阅 `trade`，不使用接收时间、相邻成交时间或其他来源代填。
- 永续使用 `@bookTicker` 的 `E` 作为交易所时间，`u` 作为原生 ID。保留旧通道名 `depth`，每个事件以 `snapshot` 完整替换买一、卖一及挂单量。每个交易对在连接内跳过重复或更早的 ID，顶档变更的 ID 允许跳号。
- 实时入口拒绝 `@depth` 差分订阅及 `/depth` 请求。历史多档账本和离线合成回放仍可读取。重连时清空顶档基线，F3 记录缺口及新 epoch 的 `reset`。首个有效快照仅恢复当前顶档，断线历史仍记为不可补齐。
- CLI 的 JSON 状态为 `disabled_by_profile`、`connecting`、`synchronizing`、`live`、`recovering`、`rate_limited`、`region_restricted` 或 `stopped`。 `live` 表示每个已选现货交易对已收到成交、每个已选永续交易对已收到顶档快照。暂时断开以 1–60 秒退避重连。418/429 至少等待 60 秒，`Retry-After` 秒数或 HTTP 日期可延长等待，单次等待上限 24 小时。并发请求同时失败时，优先处理 403/451 区域拒绝。多条 418/429 共用最长的有效等待时间，任务完成顺序不影响重试。
- REST 或 WebSocket 握手返回 403/451 时，关闭公共会话，记录 `region_restricted` 及 `http_status`，成功退出并停止自动重试。部署守护应设置为仅失败重启。核对适用地区与产品可用性后，运维可通过新一次显式启动重新取证。

进程使用原有 `finance-state/market-wal` 与投影目录，不占用监听端口。HTTP `/api/v1/market/binance/status` 读取 profile 状态和许可，采集进程状态见上述日志。行情正文、水位和缺口使用 F3 已授权记录的查询。调试使用合成报文。[第三批读契约](../api.md#第三批读契约) · [合成报文](../../crates/finance-collector/fixtures/binance/README.md)

## Web3 交易槽位与最小权限

公共采集器和只读账户进程均不加载交易凭据。独立执行进程调用 [`load_web3_credentials(path)`](../../python/fertile_finance/data_layer/web3_credentials.py)，每个槽位一个 UTF-8 JSON 或 YAML 平面对象，最多 64 KiB。YAML 需要 [可选依赖](../../scripts/requirements-web3.txt)。文件放在代码仓和 `FERTILE_DATA_ROOT` 之外，传入绝对路径，路径各级禁止符号链接和 `..`。文件必须由当前用户拥有，普通文件、单硬链接，模式严格为 `0600` 或 `0400`。不合格时报 `insecure_credential_file`。日志只记槽位别名和错误码，禁止记录配置正文、请求头或原始响应。

| 字段 | 约束 |
| --- | --- |
| `slot_id` | `AccountSlotId` 中性别名，禁止连字符和账户片段 |
| `venue_product` | `binance_spot` 或 `binance_usdm` |
| `environment` | 与组内槽位一致。只有 `testnet`、`live` 可装配网络客户端 |
| `api_key`、`api_secret` | 分别为 16–256 个 ASCII 字母、数字、下划线或连字符。每槽位按产品单独授权 |

离线加载只检查文件与字段。启动装配时，调用方注入的 `binance_probe` 必须用该槽位的密钥取得 `/sapi/v1/account/apiRestrictions` 响应。无探针、请求失败、权限不符均阻断启动。即使仅做只读预检，`verify_binance_api_restrictions` 也要求 `enableWithdrawals` 严格为布尔 `false`，`permitsUniversalTransfer` 和 `enableInternalTransfer` 若存在也必须为 `false`。否则报 `withdrawal_permission_forbidden`。交易槽位只允许对应的 `enableSpotAndMarginTrading` 或 `enableFutures` 为布尔 `true`，另允许读取权限，其他 `enable*`、`permits*` 不可开启。

独立引擎用 `register_venue_routing` 注册逻辑场所，每个槽位使用不同的 `StrategyId`，交易指令显式传 `ClientId(slot_id)`。通过凭据检查后执行开关仍默认关闭。USDⓈ-M 使用 `countdownCancelAll` 续期，现货只做主动撤单。断流或续期失败时全组停发并撤挂单。F3 回测按 `first_available_ts` 回放，永续资金费优先用 `next_funding_ts`，缺省按 UTC 每 8 小时结算。当前独立费率流不含标记价格，须另行提供当时可见的标记价。详见 [Nautilus 断线保护与资金费对账](../nautilus.md) 和 [内核跟踪 #247](https://github.com/viramoon/finance/issues/247)。
