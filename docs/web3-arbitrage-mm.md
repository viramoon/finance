# Web3 跨账号做市与套利

本章说明 Hyperliquid 和 Binance 现货、线性永续的跨账号执行原语。调用方提供目标报价、偏置、仓位与风险预算。仓库只提供合成验收，不内置入场信号、实盘配方、自动提币或跨账号划转。没有新增 HTTP 下单入口。

**四种环境一律默认关闭。** 在 `live`、`paper`、`testnet`、`simulate` 中，策略组和每个成员槽位都要分别显式开启 `execution_enabled`。打开 SQLite 门禁时授权复位，未决委托、停发围栏和审计仍保留。即使执行关闭，也要继续接收回报、撤单和对账。

## 从账户到委托

| 对象 | 绑定与责任 |
| --- | --- |
| [合约与槽位](../python/fertile_finance/core/web3_types.py) | 一个槽位绑定同一环境下的账户、产品和合约。盘口量及订单量使用合约数，乘合约乘数后得到基币量。现货禁止裸卖空。价格、数量、费用与时间只接受精确数值，拒绝浮点。 |
| [策略组](../python/fertile_finance/domain/cross_account_group.py) | 每个槽位独立核算现金、库存、杠杆和维持保证金。组按基币分别汇总有符号数量，不能用不同币种互抵。挂单未成部分仍占用额度，每个基币分别取不成交、仅买成交、仅卖成交中的最坏敞口，再按美元绝对值求和。 |
| [执行门禁](../python/fertile_finance/runtime/web3_execution_gate.py) | 每个本地执行进程持有一个 SQLite WAL 门禁，跨组自成交检查必须共用同一库。先原子预留，后路由。确认成交扣减余量，只有终态才释放未成部分。发送超时保留未知预留。成交或资金费写入失败时，持仓、费用与去重状态随 SQLite 事务一起回滚，允许用原回报重试。 |
| [客户端路由与监管](../python/fertile_finance/runtime/web3_venues.py) | 按槽位显式指定执行 ClientId，同场所多个账户使用独立 StrategyId 与逻辑场所路由。不得依赖实际 Venue 的默认客户端。锁定内核的限制见 [上游需求 #247](https://github.com/viramoon/finance/issues/247)。 |
| [策略事件](../python/fertile_finance/runtime/web3_strategy.py) | 组内串行消费盘口、标记价、费率、成交与终态。先更新账本和预留，再推进协调器。订单号与成交号共同去重。迟到成交照实入账并冻结，账户或方向不符时停止并对账。 |

参考[账户账本](accounts.md)与[执行门禁操作](target-execution.md)。合成用例允许 USDC、USDT 各按 1 美元估值。使用外部汇率时分别更新两者的可见时间和 USD 参考价。过期、未来或脱锚超限都阻止发单，即使组内净 Delta 为零。组权益以各槽位权益乘其汇率后相加，单边可用保证金始终独立。

永续的保证金缓冲基点为 `(槽位权益 − 维持保证金) × 10000 / 仓位名义`，空仓没有比率。触及预警线就停止开仓并撤开仓挂单。触及更低的减仓线时，根据实际持仓和预估平仓费计算两腿可交易的共同步长，生成 `PairedDeriskIntent`。盈利账户的权益不能补给亏损账户。

## 凭据、时钟与断流

1. 用 [load_web3_credentials](../python/fertile_finance/data_layer/web3_credentials.py) 加载仓库外的私有 JSON 或 YAML 普通文件。权限必须为 `0600`，仅文件所有者读取，拒绝链接。Hyperliquid 使用独立 Agent Wallet 及账户地址，关闭 builder 归因。Binance 通过权限探针确认对应产品交易权限，拒绝提币和划转权限。不要将密钥、账户标识或探针响应写入日志。
2. 原生接入仅使用[锁定源码构建的 Nautilus](nautilus.md)。先以不同策略标识调用 `nautilus_slot_strategy`，再用 `NautilusSlotRouter.for_nautilus` 绑定槽位、策略和合约，构造监管与协调器，最后对每个策略调用 `bind(coordinator)`。若同所行情客户端有多个，显式传入 `data_client_id`。联网槽位只订阅 `QuoteTick` 的买卖一档，忽略多档簿回调。仅离线 `simulate` 保留旧 F3 簿回放。Binance 永续通过组合标记价事件接收费率，Hyperliquid 分别订阅标记价与费率。
3. 调用方提供经过认证的续期传输和 Binance 权限查询。首笔挂单前、存在工作挂单期间由 `DeadMansSwitchSupervisor` 续期。Hyperliquid 使用 `scheduleCancel`，Binance USDⓈ-M 使用 `countdownCancelAll`。Binance 现货只做主动撤单，无法提供期货倒计时保证。独立定时器在没有行情时仍须推进，间隔应小于盘口有效期与续期间隔。
4. 出现 `gap`、`continuity_unknown`、重置、断连、续期失败或盘口超龄时，撤全组报价，停止新单。年龄上限取监管和组配置中较小者。恢复前重建所有盘口快照，对账持仓与未决单，并由操作员处理相应范围的围栏。只有完成核对后才可 `resume`，重连不会自动清除围栏。

## 三个协调器

从 [web3_coordinators](../python/fertile_finance/runtime/web3_coordinators.py) 导入。每组由一个协调器管理，离线与原生回调共用 `CrossAccountStrategyBase`。离线先输入所有槽位的 `on_book`，再推进目标、`on_timer`、`on_fill` 和 `on_terminal`。回报需使用实际成交量与成交价，可附带有符号费用，负费用表示返佣。撤单请求本身不能当作交易所确认。

### 双边报价

`TwoSidedQuoter.quote` 接受按侧排序的多档目标。`InventorySkewHook` 返回价格偏移和数量乘数。按买价向下、卖价向上对齐，检查 Hyperliquid 有效位数、最小量、最小名义和自交叉。价差或数量变幅达到迟滞阈值才撤改。每侧按剩余额度裁剪，部分成交后不会补回超额数量。先收到旧单撤销确认再发替换，不会抢跑成交回报。

Post-Only 撞盘或 GTX 拒单后，在下一次事件按最新一档与原拒单价退档重算。触及库存上限时撤掉增库存侧，只保留不超过可平仓量的减仓侧。触及门禁硬限制时先撤单并停发。

### Maker 成交与对冲

[MakerTakerSpreadCoordinator](../python/fertile_finance/runtime/web3_spread.py) 在 `quote` 前按对冲侧滑点带内前 K 档深度、折扣、两侧共同步长及保证金限制裁剪。挂单期深度不足或限流就预撤。Maker 每笔成交当次即按实际基币差额发对侧保护限价 IOC，部分成交同时撤掉原挂单余量。

| 恢复策略 | 对冲未完成时的动作 |
| --- | --- |
| `RETRY_THEN_UNWIND` | 默认按最新盘口在短窗、次数与亏损预算内追剩余量。窗口不超过组的最大单腿时长。超时、超预算或明确拒单后尝试在原槽位发一次反向减仓 IOC，撤空挂单并持久化组级停发。 |
| `IMMEDIATE_UNWIND` | 首笔 IOC 已确认未满额时直接进入回滚。 |
| `FREEZE_ONLY` | 不补单，立即冻结并保留实际残余敞口。 |

回滚只有在原单余量已经确认、原场所可用且门禁许可时才能发送。已触发断流围栏、撤单未确认、无法整手平掉或回滚也未成交时，禁止继续叠单。通过 `snapshot()` 中的 `net_base_delta`、`pending` 和 `fenced` 核对真实残差，只有成交回报能使敞口归零。

### 资金费与跨所永续持仓

[DeltaNeutralCarryCoordinator](../python/fertile_finance/runtime/web3_carry.py) 专管同基币的两个槽位，多头可用现货或永续，空头用永续。`set_target` 接收共同步长上的非负绝对基币数量，零表示平仓。`maker_ioc` 复用被动腿与立即对冲，`dual_ioc` 先原子预留两腿再分别发出，交易所不保证同时成交。两腿终态已确认、实际净 Delta 为零后才能启动下一片。

保证金危险时优先执行双腿等基币、反向、只减仓的 IOC。每片按实际成交重算保证金，直至高于预警线。若仅一侧成交，待另一侧终态确认后按净差额回滚开仓腿或补平落后的减仓腿并冻结。双腿回报之间可能短暂有方向敞口。账户间没有资金调拨。

## F3 回放与核对

[归档加载器](../python/fertile_finance/data_layer/f3_nautilus_loader.py) 按 `first_available_ts` 归并获准产品，按快照和绝对增量重建 L2。原始涨跌与行情缺口都按可见时钟推进。可将 `Web3Backtest.replay` 的 `on_frame` 绑定到协调器。回测器只接受 `simulate` 槽位。

[资金费模拟](../python/fertile_finance/runtime/web3_backtest.py) 采用 UTC 时钟，Hyperliquid 每小时、Binance 永续优先采用给定下次结算时间，缺省每八小时。必须提供当时已知的费率与标记价，Binance 单独的费率帧不能替代标记价。结算额为 `−有符号合约数 × 合约乘数 × 标记价 × 资金费率`。模拟账户与槽位账本同步变动。外部结算确认走协调器 `on_funding`，相同结算编号与事实只入账一次。费率行情不代表已发生现金流。不要把同笔成交或结算再交给第二个记账入口。

[领域计算](../python/fertile_finance/domain/arbitrage_state.py) 的 `net_edge_bps` 按单次配对的买入美元名义计量，扣除双腿费用、滑点并计入预期净资金收入。开仓和平仓分别传入对应方向、佣金角色和汇率。保护限价按目标场所计价币计算。

在项目根目录运行合成验收，覆盖四环境门禁、部分成交、迟滞、异步撤单、追单与回滚、资金费跨周期结算、单边保证金恶化及断流。无需交易所连接。

```bash
PYTHONPATH=python python3 -B -m unittest discover -s tests -p 'test_web3_*.py' -v
```

可选依赖见 [Web3 测试依赖](../scripts/requirements-web3.txt)。原生扩展专用用例需要源码构建环境，离线桩只验证事件与路由契约。
