# IB Gateway 只读接入

**现行边界**　按 [ADR-0298](../adr/ADR-0298-three-source-l1.md)，真实 IB 行情只允许核验过的参考合约。现行选月、指数范围与预算见 [ADR-0389](../adr/ADR-0389-contract-evidence.md)。下文涉及旧股票、期权、深度的订阅、下载及行情探针均已冻结，仅保留历史协议与合成回放。连接探针、只读账户和独立执行边界保持原约定。

finance-ib 使用自维护仓库 viramoon/rust-ibapi 的 3.2.0 补丁版本，Cargo 固定完整提交。Nautilus 仍按自己的锁文件构建。获准的实际参考合约由雷达进程管理。Nautilus 负责回测和 Parquet catalog。IBKR 连接层提供账户清单验证、Gateway 配置读取、server time 和行情读取。finance-ib 只提供只读 IBKR 接口。[Paper 执行器](../target-execution.md) 使用隔离的 Gateway 和独立客户端。[SDK 补丁](../adr/ADR-0038-ibapi-market-data.md)

## 模式与账户校验

启动时按 base → `FERTILE_PROFILE`（cloudbox / stable）→ 环境变量合并 `ib` 段。`IB_ACCOUNT_MODE` 默认 `paper`，缺省地址为 `127.0.0.1:4002`。paper 保留旧端口规则，拒绝 `4001` 和 TWS live `7496`。`live` 只能连接 `4001`，缺省地址为 `127.0.0.1:4001`。两种模式均可用 `IB_GATEWAY_ADDRESS` 配置地址。probe 和 collector 的 client ID 分别默认 91 和 92，另预留 93；可用 `IB_PROBE_CLIENT_ID`、`IB_COLLECTOR_CLIENT_ID` 和 `IB_TRADER_CLIENT_ID` 覆盖。同一 Gateway 上的客户端须使用不同 ID。

`IB_ALLOWED_ACCOUNT` 对应 `ib.allowed_account`，为一个账户号。live 必填，格式为 `^U[0-9]+$`。paper 可选，配置时须以 `DU` 开头并接 ASCII 字母或数字。连接后须收到非空的受管账户清单，且清单包含该账户。额外账户从身份核验结果中丢弃。未配置白名单的 paper 会话继续要求清单内的每个账户均符合纸账户前缀。已有 `ib.account_prefix` 或 `IB_PAPER_ACCOUNT_PREFIX` 仍可缩窄 paper 的匹配前缀。行情应用只读取受管账户清单用于验证，行情、行情深度与历史按合约请求。另行启用的[独立只读账户进程](../accounts.md)在独立客户端核验单一账户并读取摘要、持仓、成交与费用。

账户配置由 fertile 从 `$FERTILE_ROOT/secrets/ibkr.env`（`0600`）加载，`IBKR_USERNAME` 和 `IBKR_PASSWORD` 用于 IBC 登录。live 使用独立的第二用户名（Robot 账户）。paper 可以继续使用只含用户名和密码的 `secrets/ibkr-paper.env`。finance 消费环境变量中的模式和白名单，文件加载、权限检查、凭据和 Gateway 启动归 fertile。[配置与模板](../../config/README.md#ibkr-只读配置)

Gateway 的握手与受管账户清单没有只读状态。支持配置查询的协议版本（服务器版本 219 起）上，SDK 在建立会话时读取 API 配置。收到 `readOnlyApi=false` 时拒绝建立会话，运行期收到明确的非只读状态时关闭会话。配置查询超时或响应无法解析时连接失败。旧协议、Gateway 明确拒绝配置读取或响应中缺少状态时，由 Gateway 配置 `ReadOnlyApi=yes` 保证，fertile 侧脚本在部署时强制并核对。此处的 fertile 改动由其接入 issue 交付。finance 会话屏蔽 SDK 的原始报文记录和日志中的供应商报文内容。

`finance-ib probe` 在标准错误中报告以下固定错误码。输出只使用脱敏的账户标识。

| 错误码 | 条件 |
| --- | --- |
| `IB_ACCOUNT_MODE_INVALID` | 模式未知。 |
| `IB_ALLOWED_ACCOUNT_REQUIRED` | live 缺少白名单。 |
| `IB_ALLOWED_ACCOUNT_INVALID` | 白名单与模式不符或格式无效。 |
| `IB_GATEWAY_ADDRESS_INVALID` | Gateway 地址格式无效。 |
| `IB_GATEWAY_PORT_MODE_MISMATCH` | Gateway 端口与账户模式不符。 |
| `IB_MANAGED_ACCOUNT_REJECTED` | 受管账户清单为空或未通过账户检查。 |
| `IB_API_NOT_READ_ONLY` | Gateway 明确报告 API 未启用只读。 |

旧权限脚本 `scripts/check-ib-entitlements.sh` 直接返回停用说明，不启动 Cargo。`finance-ib entitlements` 不加载账户配置或发起请求。兼容的旧授权调用仍返回失败 JSON，`failure=invalid_configuration`、产品待核及 `disabled` 原因只说明该入口停用。不能据此推断账户缺少产品权限。

| 配置字段 | 环境覆盖 | 单位 |
| --- | --- | --- |
| connect_timeout_ms | IB_CONNECT_TIMEOUT_MS | 毫秒，含连接握手与受管账户验证 |
| heartbeat_ms、read_timeout_ms | IB_HEARTBEAT_MS、IB_READ_TIMEOUT_MS | 毫秒，应用层请求 server time |
| backoff_initial_ms、backoff_max_ms、jitter_ms | IB_BACKOFF_INITIAL_MS、IB_BACKOFF_MAX_MS、IB_JITTER_MS | 毫秒，指数增长加随机抖动后的总间隔有上限 |

Gateway 可能仍能响应 server time，但交易所行情连接已经中断。连接管理器从握手前订阅 IB 系统通知，收到 1100/1101/1102、1300、2103、2105 或 2110 就关闭旧会话并重走账户校验、订阅、补数与对账；正常的 2104 行情场连接成功通知不会触发重连。finance 的客户端禁用 SDK 内部自动重连，TCP 断开即结束该连接的账户核验和订阅。SDK 在握手和运行期分发时识别这些故障码，全局通知、带请求 ID 的通知以及空闲时到达的通知都能结束旧连接。获准的参考会话由连接管理器按退避策略新建连接，每次先重新校验受管账户。新连接未通过账户检查时，管理器关闭连接并停止恢复。

### 只读请求边界回归

`workspace_ibapi_identifiers_are_confined_to_fixed_internal_files` 检查 Rust workspace 中 `finance-*` crate 的源码、测试和构建入口。SDK 标识符仅允许出现在列明的 `finance-ib` 适配文件和合成测试中。直接导入、别名、再导出和宏路径统一受该限制，workspace 的其他 crate 也不能声明 SDK 直依赖。`finance_ib_public_api_has_no_sdk_types` 检查锁定工具链为默认和全特性构建生成的公开 API JSON，覆盖隐藏文档项，并通过编译器解析的类型标识检查签名、别名、再导出和 trait 实现。`public_api_guard_rejects_resolved_sdk_aliases_and_traits` 验证检查器能识别这些间接暴露。保留只读接口及历史数据类型。

`workspace_sources_have_no_ib_trading_or_account_query_entrypoints` 对各 crate 的 `src` 和权限探针脚本检查已知的交易、无范围账户查询和低层发送入口。`source_guard_detects_order_builders_and_sdk_reexports_in_api_files` 覆盖订单构建器和 SDK 导出，并保留既有回测提交引用的精确例外。SDK 发送层仅允许私有会话所需的账户清单、只读配置、心跳、合约和行情报文。`protected_transport_rejects_unscoped_account_reads` 和 `protected_transport_rejects_trading_request_headers_before_write` 用内存传输验证拒绝时无任何写入。`PaperPeer` 的编译失败示例验证调用方无法取出底层 SDK 客户端。

## 手工核验

以下命令用于获授权的私有部署，使用该部署已登录且开启只读 API 的 Gateway。运行探针须显式设置 `IB_LIVE_TEST=1`。

```sh
IB_LIVE_TEST=1 cargo run --locked -p finance-ib -- probe
IB_LIVE_TEST=1 cargo test --locked -p finance-ib --test paper opt_in_paper_probe -- --ignored --exact --nocapture
```

`opt_in_paper_probe` 只核对 paper 连接。旧分钟和权限扫测已停用。访问其他产品前还需单独核验数据许可。

连接探针输出 `managed_accounts`，字段只包含白名单账户的脱敏标识，兼容的无白名单 paper 模式显示已核验的 paper 账户。脱敏保留账户类型前缀和末 3 位，例如 `DU***123` 或 `U***123`。后缀太短或无法安全保留时只显示前缀与掩码。旧字段 `paper_accounts` 在此版本移除，fertile 的探针读取脚本随接入同步切换。连接、server time 读取或账户核验失败时，探针返回非零退出码。连接探针等待会话关闭和 SDK 分发任务退出后复查可写状态。即使心跳成功，只要 SDK 在关闭完成前记录了可写状态，探针也返回 `IB_API_NOT_READ_ONLY` 和非零退出码。订阅权限、连续采集、补数以及数据新鲜度仍须另行验证。

`connection_probe_rejects_writable_api_reported_during_teardown_after_heartbeat` 用内存回放先完成心跳，再在关闭期间注入可写状态。`connection_probe_cli_fails_for_writable_api_recorded_during_shutdown` 验证这一终态对应退出码 `1`、空的标准输出和固定错误码。

## 美股 L1 和 OPRA 权限验收

旧权限扫描已停用。新增美股与 ETF 走 [Databento EQUS](market-ingest.md)，期权走 [ThetaData Options Pro](option-history.md)。分别验证授权、时间覆盖和可用时点，连接成功不能代替这些证据。

下面仅供核对旧回执和合成回放。旧 `equity_l1` 覆盖九只股票及 ETF，`opra` 只说明当时选中的合约。未核对的合约保持 `pending/option_not_selected`。中断后核对已收到的证据，未开始的项目保持待验证。

| 扫测中观察到的故障 | 顶层 `failure` 与后续动作 |
| --- | --- |
| 合约确认、订阅、读取或取消检测到可写 API | `api_not_read_only`，停止扫测并关闭会话。读取已检测到可写 API 时，后续取消结果保留该原因。 |
| 合约确认、订阅、读取或取消首次检测到断线，或收到使会话失效的 IB 通知 | `gateway_disconnected`，停止扫测。取消报文已写出后发现断线也适用。读取已发现断线时，后续取消结果保留该原因。 |
| 开始订阅时超时，或出现其他传输错误 | 分别为 `subscription_timeout` 或 `transport_failure`。订阅行的分配结果未知，停止扫测。 |
| 取消写入遇到其他错误或超过时限 | `cancel_failed`，停止扫测。 |
| 单个合约确认超时，连接仍可用 | 当前标的记为 `request_timeout`。此阶段尚未分配行情行，继续下一项。 |
| 读取遇到请求级错误或流结束，取消成功且会话可用 | 当前标的保留请求原因，继续下一项。 |

| 结论 | 判断依据 |
| --- | --- |
| `passed`（通过） | 常规交易时段的实际类型 `1`、同请求的有效双边报价、已独立核实的账户产品权限。 |
| `delayed`（延迟） | 常规交易时段的实际类型 `3` 或 `4`，且有相应的有效报价。`4` 表示延迟冻结。 |
| `pending`（待验证） | 类型 `2`（冻结）、无回调、未知类型、报价不完整、权限待确认、休市、时段未知或会话故障等，详见 `reason`。 |
| `not_entitled`（无许可） | 当前请求收到明确的 IB 无权限证据。 |

已知休市和未知交易时段依据合约详情 `liquidHours` 及其时区区分。采样只能说明所选请求的观测结果。OPRA 权限通过与 OI/Greeks 新鲜度、可用性和许可分别核验。默认测试使用内存合成 Protobuf 和合成探针结果。真实 paper Gateway 测试默认跳过，真实产品权限全部待验证。以下 opt-in 命令仅用于获授权的私有部署，可通过 `IB_OPRA_TEST_CON_ID` 选择合约。

### 行情请求接口

以下为旧 SDK 和合成回放行为。生产不装配股票、期权轮转或深度所有者。

`finance_ib::market` 提供 `MarketDataSource::confirm` 和 `subscribe`。实时实现通过 `ConnectionManager::open_market` 打开已验证的专用 IBKR 只读会话，并固定该会话的请求档位以允许 IB 回退。订阅只接受本会话内已确认的合约。`MarketRequest::key()` 提供 `(con_id, product, parameters)`，其中参数包含是否请求期权 OI。`MarketSubscription` 提供请求 ID、事件读取和显式取消。取消成功表示报文已在本地写完且返回时会话仍可用，Gateway 不提供取消回执。成功后可重复取消，读取返回流结束。订阅或取消写入失败、超时、被调用方中断，或调用方直接释放活动订阅，都会使整个会话失效，唤醒等待中的读取并拒绝新请求。要继续复用会话，调用方须显式等待 `cancel` 成功。会话拥有者可通过 `PaperMarket::disconnected` 等待失效，通过 `close` 结束分发并释放底层连接。断线后须重新调用 `open_market` 核验账户，再在新会话中确认合约。

`OptionChainSource::option_series` 查找已经确认的标的对应的 SMART 期权系列，`confirm_series` 按到期日、交易类和乘数确认合约详情。元数据请求检测到缓冲区丢帧时返回 `MarketError::IncompleteResponse`，该次响应的部分结果不能用于确认。调度器调用 `ConnectionManager::open_market_with_pacing`，用跨尝试保留的 watch 接收全局节流时刻，包括账户验证和行情类型选择期间收到的通知。SDK 未能完成初始连接时，该入口返回 `MarketError::HandshakeFailed`，调度器按保守冷却处理。已取得 `PaperMarket` 的调用方也可通过 `PaperMarket::pacing_notices` 读取它的节流状态。限速、行数分配、去重和轮询由进程内调度器提供。[IBKR 行情线预算](ib-line-budget.md)

行情流提供实际类型、L1 bid/ask/last 价格与数量、期权 OI、带来源的 Greeks 和脱敏通知。顶档 Protobuf 数量和 `TickSize` 传来的 OI 用原十进制字符串构造 F1 `DecimalText`，保留有效范围内的全部位数及小数位。期权 OI 使用 streaming generic tick `101`，显式零值与缺失分别处理。`TickGeneric` 的数值在供应商报文中为 binary64，OI 只接受能精确转成整数的值。顶档价格和期权计算字段由 Protobuf 传输 binary64，在进入 finance 时转成可往返的 `DecimalText`。Greeks 区分 bid、ask、last 和 model，无法表示或缺失的字段留空。事件保留本地 UTC 接收时间。last 更新为顶档采样。期权实时异动线索和历史逐笔核验由后续任务处理。

[旧读接口](../api.md#行情订阅需求)保留空态和历史字段，合法需求返回 `disabled`，不会启动订阅。

## Nasdaq TotalView 场所深度

TotalView 已停用。下文仅解释合成回放事件。任何要求五档的计算都必须取得相应原始数据和授权，不能用顶档或分钟线代替。

### 深度请求与焦点

`finance_ib::depth::run_depth` 接收 `DepthSource`、实现 `DepthSelection` 的 watch 接收端（可直接使用 `DepthFocus` 或调度器的需求快照）、`DepthPermissions`、每侧请求档数和内存发布回调。每侧请求档数接受 1 至 50，`DEFAULT_DEPTH_ROWS` 为 5。`DepthFocus::default()` 固定 QQQ 和 AAPL，初始页面焦点为空。`DepthFocus::new` 接受至多两个固定标的和一个页面标的，`with_followed` 只调整页面标的。页面与固定标的重合时共享同一个订阅，两者变化时先取消已移出的订阅，再使用空出的名额。最大并发为三，使用基础额度。停用时关闭焦点发送端并等待循环取消订阅。

`DepthFrame` 提供标的、`NASDAQ` 场所、已接收的买卖行、数据状态与接收时间。展示标签可用 `AAPL · Nasdaq 场所深度 · 已返回 N 档`，其中 `N` 取 `returned_rows()`，即当前买卖两侧实际行数的较大值。逐侧展示时使用各自实际行数。IBKR 深度是按位置传输的，多个位置可以有相同价格，因此档数按返回位置计。`is_stale()` 使用本地最近一次深度观察和调用方的时限计算陈旧。场所依据请求路由确定，独立于做市商标识。

源端 insert、update、delete 分别按该买卖侧的返回位置插入、替换或删除。数量沿用 Protobuf 的原始十进制字符串，价格在 IBKR 的 binary64 边界转换一次，进入 `DecimalText` 时保留可往返的十进制表示。Gateway 的 316（深度暂停）、317（重置）、本地队列溢出或其他回调失同步都会先发布空簿，再取消旧请求并尝试重订一次。重订后、收到首条有效更新前再次重置时，该标的保持空簿并报告 `Failed(InvalidCallback)`。调用方可在重新选择标的或建立新会话后重试。会话失效后，由所有者在新会话完成账户与合约核验，再恢复焦点。`DepthState` 分别表示权限待确认、等首笔、正在接收、清簿、退出焦点和失败。失败原因区分供应商无权限、额度已满、竞争会话、限频和连接故障。[SDK 补丁决策](../adr/ADR-0038-ibapi-market-data.md#f9c-的-nasdaq-场所深度扩展)

深度只用于获准的私有会话内存展示。`ibkr/nasdaq-totalview` 产品禁止本地记录、非展示派生与个人 Drive 备份，项目禁用再分发。`open_market` 在检测到 SDK 原始报文记录已启用时拒绝打开会话。启用 API 内的 IBKR 只读行情所有者及 TotalView 后，所有者在同一会话应用页面 focus 并发布最新场所簿。[WAL 产品许可](../market-wal.md#生产者与许可) · [行情订阅需求](../api.md#行情订阅需求)

## 采集模式与数据目录

普通 `finance-collector` 只允许 `replay`，使用独立数据根。`ib`、`ib-delayed` 配置在确认来源后即拒绝，不建立目录、不连接、不回补。旧模板供识别旧配置和版本回退。停用期间不要用回放或其他源顶替网关实时输入。

## 重连与排查

先核对锁定版本和 [参考计划](market-radar.md)，再检查许可、数据时钟、连接代次及请求间隔。保留 [历史分钟归档](../historical-pull.md#已收盘的-ibkr-分钟归档)、检查点与原始精度，禁止以删除历史限速状态恢复采集。

## 纸账户断网演练

旧股票分钟采集器已停用。改用 `cargo test --locked -p finance-ib -p finance-collector` 的离线负例和合成回放，核对订阅拒绝、断线、恢复、水位及重复记录。离线测试不能证明目标环境可用。旧版演练证据按其原始版本、时间窗和来源解释，保留 [独立执行](../target-execution.md) 的授权、对账和停止流程。
