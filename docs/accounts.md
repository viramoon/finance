# 只读账户与 Paper 对账

[架构决策](adr/ADR-0162-read-only-accounts.md) · [连接职责](connectivity.md) · [目标执行](target-execution.md) · [HTTP API](api.md)

## 启动与关闭

管理主机从策略绑定提取股票和 ETF 交易目标。配套的 SDK 工作进程使用
`--equity-contracts`，在独立的只读会话（客户端 99）批量核对最多 32 个代码。
必须验证通道、唯一账户和网关只读状态，并收齐每个查询的结束标记。只返回匹配的
USD/STK 候选合约号和主交易所，不提交订单、不订阅行情。主机按目标交易所匹配，
缺失或歧义时阻止对应路由。数据商证券编号不能代替 IBKR 合约号。

账户进程独立运行，不接收行情或下单进程的写入授权。生产机可由主机服务以 `--managed` 启动。[手工配置](../scripts/finance-accounts)读取 `FINANCE_ACCOUNTS_FILE` 或 `--config` 指定的绝对路径。手工配置、附件、报表必须由本用户拥有，权限为 0600 或 0400，只能有一个硬链接，不经过符号链接。放在数据根、代码仓与备份范围外。文件使用 UTF-8，更新先写同权限临时文件，再原子替换。更改手工配置后重启进程，紧急停用时同时关闭 API 和 web 上的账户开关。

```sh
# 在已设置 FERTILE_DATA_ROOT 和 FINANCE_ACCOUNTS_FILE 的环境运行
scripts/finance-accounts --check
scripts/finance-accounts --once
scripts/finance-accounts --follow
```

`--check` 不连接网络，不创建数据库。检查配置、所需的 SDK、本地附件和时区，不能确认服务端权限。其余两种模式会主动连接配置中的场所。单轮全部成功返回 0，个别账户失败返回 1，无法启动返回 2。常驻模式并发上限为 4 个账户，逐账户退避，HTTP 限流加长退避。正常刷新周期默认 120 秒，可选 30～3600 秒。仅使用支持的 Python 3.12 环境，优先 `FINANCE_ACCOUNTS_PYTHON`，其次 `FINANCE_PYTHON`。IB 需要 [锁定的专用 SDK](../scripts/requirements-paper.txt)。

配置示例不含凭据。账户别名用小写英文字母开头，最多 31 个英文字母、数字、下划线和连字符。使用中性名称，别填账号、姓名或地址。最多 24 个账户。账户类型为 cash、margin、spot、perpetual 或 portfolio，模式为 live、paper、simulation 或 backtest。

```json
{
  "interval_seconds": 120,
  "accounts": [
    {"id":"trial","source":"ibkr","mode":"paper","type":"margin","currency":"USD",
     "lookback_days":7,"options":{"client_id":97,"reconcile_paper":true,"timezone":"America/New_York"}},
    {"id":"offline","source":"statement","mode":"simulation","type":"cash","currency":"USD",
     "options":{"path":"/private/example/statement.json"}}
  ]
}
```

## 生产机双通道

在生产机 Web 的双通道面板分别配置 Paper 和 Live，按券商要求完成登录。主机经只读核验后为每个通道登记独立实体。账户根目录优先使用 `FINANCE_ACCOUNTS_ROOT`，未指定时使用 `FERTILE_DATA_ROOT`。两端共享一个[账户采集进程](../python/fertile_finance/runtime/accounts/__main__.py)和一个 SQLite 写入者。账户进程仅读取私有目录 `private-accounts/channels.json`，该文件由主机原子发布。每个通道最多一个账户，分别包含账户、匿名别名、币种和类型，不含用户名和密码。无需再为自动登记的通道录入手工配置。撤销、重登或修改后按新清单核对，旧请求的返回不会写入新账户。

- `--managed` 可与 `--check`、`--once` 或 `--follow` 及手工配置组合。清单不存在且无手工计划时，常驻服务等待通道出现。离线检查不要求受管通道已登录或已安装可选 SDK。可用 `FINANCE_ACCOUNTS_SDK` 指向主机安装的专用 Python，按轮次在独立进程中读取 IB。身份通过私有管道传递。任一通道离线、SDK 不可用或身份不符时，其他账户继续刷新。
- 手工配置已有同通道时，仅在核实为同一账户或有相同别名且无相反身份记录时沿用原配置和附件。币种或已知类型冲突的通道须先核对。两端合计仍限 24 个账户。受管清单可以使用 `unknown` 表示未核实的资金类型，后续获得明确证据才可补齐。手工配置仍须明确选择 `cash` 或 `margin`。
- [建户核验](../python/fertile_finance/runtime/accounts/ibkr.py)单独使用只读客户端 98，核实唯一账户、只读状态、基币、账户类型、资金、持仓及所有客户端的挂单；常驻采集（客户端 97）与建户快照同步记录 `NetLiquidation`（保留正值、真实 `"0"` 及负净值，不截断为零）、基币、`TotalCashValue`（保留 Margin 负现金）、`SettledCash`、`AvailableFunds`、`ExcessLiquidity`、未实现盈亏与 UTC `as_of_ms`（`AccountSummary` 同步输出可选十进制字符串 `settled_cash` 与 `excess_liquidity`）。账户所有权标签不能证明账户资金类型。仅已核实的美元现金账户、无仓位和挂单、净值与正的总现金、可用和已结算金额完全一致、无异币或保证金冲突时，才提供初始可分配金额 `verified_capital`。Margin 账户或其他未满足建账条件的账户保持 `verified_capital = "0"`，绝不将 Margin 净清算价值、可用资金或剩余流动性计入策略可分配本金，并输出明确的机器可读未核验原因码（如 `account_type_not_cash`、`snapshot_incomplete`、`non_usd_base_currency`、`read_only_unverified`、`foreign_currency_balance_present`、`existing_positions_present`、`open_orders_present`、`margin_requirement_present`、`negative_cash_balance`、`zero_cash_balance`、`cash_balances_unsettled_or_divergent`、`account_not_ready`）。登录、重连、只读估值刷新均不授予交易权限，也不覆盖已分配的子账户额度。执行账本、估值投影与对账分离另见[子账户执行](subaccount-execution.md)。

## 来源和边界

- IBKR 使用本机受管只读 Gateway。Paper 仅 DU 加字母或数字、4002 端口，Live 仅 U 加数字、4001 端口，地址均为 127.0.0.1。两种模式独立核对身份，禁止运行时切换全局环境。原有单通道手工接入仍要求 `IB_ACCOUNT_MODE`、`IB_ALLOWED_ACCOUNT`、`IB_GATEWAY_ADDRESS` 一致。读取进程默认用客户端 97。排除探针、采集、交易、报价编号及保留的 95、96，若另有自定义扫描器或期权连接，应核对编号不重复。服务器协议版本自 219 起核验只读开关，旧版仅支持 Paper 观察且提示未核验。执行进程的可写端口不会作为后备。不调用下单、改单、撤单或接管接口。
- IBKR 的成交回看期最多申请 7 天，实际受网关、客户端和主客户端设置限制。若看不到其他客户端的执行，保留缺失状态，使用下节的报表补齐。启用 `reconcile_paper` 后按同一 Paper 账户的私有账本、计划摘要、回放偏移及委托引用关联目标和成交，核对方向、数量、合约、限价、终态和持仓。成交价待修订时暂停本轮，缺失费用保留未知。只对核验匹配的终态订单计算策略归因和滑点。成交均价按成交量加权，等待中的订单、缺费、缺成交与持仓差异分别标记。对账只读，不会触发重发或解除执行停机。
- Binance 国际站使用 `binance_spot` 或 `binance_usdm`，分别填 spot 或 perpetual，仅 live 与 USDT。每项的 `credentials` 只含 `api_key`、`api_secret`。只授予读取，禁用交易、转账与提币，建议再限制来源 IP。权限查询未通过会终止读取。固定的 HTTPS GET 查询账户、成交、持仓、报价及资金记录。USD-M 限单一 USDT 保证金，区分双向持仓。用账户 UID 的单向摘要识别换钥与换户。用 `options.symbols` 指定 1～40 个 USDT 交易对。现货账户权益含可估价的其他持仓，成交明细仅覆盖所列交易对。现货自动分类充提及主钱包和 USD-M、资金、币本位、全仓杠杆钱包之间的双向划转，其他流水需补录。现货资金流水覆盖不全时期间收益留空，可用下述 cash_coverage 核实区间。交易对范围或接口历史不完整时，不把结果用作完整经审计的账户报表。
- Hyperliquid 使用 `hyperliquid` 或 `hyperliquid_spot`，分别为 perpetual 和 spot，仅 live 与 USDC。`credentials` 只接受 `address`，无需签名密钥。只向主网 `/info` 发查询请求。支持传统分账、USDC 计价现货和主永续市场，资金费、账户间调拨独立入账。拒绝统一抵押品模式，其他 DEX 和未定价资产不会自动并入总额。以代币序号 0 确认 USDC，无法消歧的同名现货资产标记未估价。永续标记价从同一持仓的价值和数量反算。
- `lookback_days` 默认 7，范围 1～90，用于首次查询。部分供应商支持的历史可能更短。加密资产接口分段读取，饱和页继续分拆，单毫秒内已达上限就报告历史不足。Binance 需要大量分页时按交易对数量划分时间段，落盘后续传，补录时改动交易对或回看天数后会从原起点重新抓取，已完成后修改则重扫配置的回看期，保留已核实的历史成交。完成前显示 history_backfill，不刷新已核实的权益或收益。--once 在补录期间返回非零，--follow 每段至少间隔 60 秒，适合首次导入。增量重复读取最近一天以补充迟到记录。供应商权限、限额和无成交情况需在部署侧分别核对。
- `statement` 仅接受下述本机文件，支持独立实盘报表、Paper、模拟和回测。来源如实标注为文件导入，避免同一经济账户以多个文件别名或原生接口重复接入。不同供应商的身份不能互相核验。

## 补录及导入

IBKR 可设置 `options.flex_xml` 为私有 Activity Flex XML 文件路径。使用 YYYYMMDD、HHmmss 或 HH:mm:ss、分号或空格分隔，时区与 Gateway 的 `options.timezone` 相同。选择单账户，报告中保留账户号、起止日期。Trades 选择 EXECUTION 明细，包含 accountId、ibExecID、levelOfDetail、assetCategory、symbol、conid、multiplier、currency、dateTime 或 tradeDate 与 tradeTime、quantity、tradePrice、buySell、ibCommission、ibCommissionCurrency、orderReference、transactionType、notes。仅支持普通成交及碎股成交，撤销和更正单独核实。CashTransactions 包含 DETAIL 明细的 accountId、transactionID、dateTime、type、amount、currency 和可选 symbol。只用覆盖完整资金流水的报表，不能把有筛选条件的片段当作区间凭证。报表内覆盖的完整已结束日期用于确认资金流水。重复执行与网关按成交标识合并，冲突、撤销或不支持的更正要求核实。报告文件不上传，未设置 Flex 不影响网关采集。

以下为固定合成的 `statement` 输入结构。时间均为 UTC Unix 毫秒，金额、价格、乘数和数量写十进制字符串。来源 ID 必须稳定，同一 ID 的事实不可随意替换。每轮提交最新余额与新增或重复的流水，更新文件不会删除已入账事实。identity 用于防止换户，只保存摘要。余额的 positions 即便空仓也要填写。

```json
{
  "version":1,"account":"offline","mode":"simulation","identity":"local-example",
  "balance":{"at":1700000000000,"currency":"USD","equity":"105","cash":"105","positions":[]},
  "fills":[
    {"id":"open","at":1699999980000,"instrument":{"symbol":"EXAMPLE","asset":"stock","currency":"USD"},"quantity":"1","price":"10","fee":"0","strategy":"test"},
    {"id":"close","at":1699999990000,"instrument":{"symbol":"EXAMPLE","asset":"stock","currency":"USD"},"quantity":"-1","price":"15","fee":"0","strategy":"test"}
  ],
  "movements":[{"id":"start","at":1699999960000,"category":"deposit","currency":"USD","amount":"100"}]
}
```

- 买入为正，卖出为负。费用按成本记正、返佣记负，`fee_currency` 缺省取合约币种，未知费用留空。instrument 还可带 multiplier、sector、bucket。期权和期货必须填写正确乘数。持仓行含 instrument、quantity，允许 cost、mark、value、unrealized、realized、delta、gamma、vega、theta、rho。未提供的希腊值不推算。balance 允许 used、available、unrealized。
- 流水 category 可为 deposit、withdrawal、transfer、funding、interest、commission、dividend、tax、rebate、adjustment。资金流入为正，流出为负。不要再录已归入成交的手续费。外部变动从净值收益中剔除。未分类调整、外币变动无法换算时，区间收益留空。
- 可指定 `options.supplement`，与样例共用 version、account、mode、movements，仅可用带 `opening: true` 的 fills 补期初仓位及成本，不计为实际成交。仅在核实现金记录完整后，用 `cash_coverage` 指定已覆盖的起止毫秒对列表。没有资金覆盖凭证的 IBKR 区间仅展示权益和已知成交，避免将净入金当成回报。
- `options.instruments` 可按原始 IB 股票代码设置 asset（stock、etf、other）和 sector。可指定 `options.annotations` 私有 JSON，用 version 1、account 别名和 orders 对象，按成交页的 order_key 指定 strategy、group、reference。未填字段沿用原标签，已核验参考价优先。组合只按明确标注匹配，开平两侧标注冲突时不归入任一组合，保留独立的 FIFO 损益。标签、策略、板块与合约名会显示在管理员页面，不要在其中写秘密。

## 时间加权收益和逐日归因

`AccountDay` 最多保留 1,500 个真实估值点。`net_cash_flow` 按原币给出本期已核实外部净流量，`twr_return_pct` 以正的首估值为基准，按期末流量口径连乘计算累计百分比。未知流量或估值使后续累计值缺省。子账户按 UTC 日期先汇总实际回执再分页，未实现盈亏缺历史证据时留空。[明细筛选、续页与五桶口径](research-views.md#血缘期权账户与缺口)

## 核算和追查

现货缺少单位成本时，若 FIFO 批次完整且数量一致，可用剩余批次的加权均价补齐。已报浮盈保留。浮盈缺失但市值已知时，以市值减去各批次剩余数量乘成交价再乘合约乘数的总和计算，避免由显示均价倒推总成本。

按账户、精确合约和方向 FIFO 分摊开平费用，反手先平后开。每个匹配批次展示净收益、持有期、成交额、样本内最大有利和不利变动。已平仓净收益为毛盈亏减可确认的双边费用加可归属的资金费，百分比基数为入场名义金额，不等于保证金收益率。滑点按实际成交与明确参考价的带方向差额计算，正数代表不利，不再重复扣除。账户资金费按发生时间只计一次。不确定的成本、费率、方向和汇率留空，统计同时展示已核实与全部样本量。日历以 UTC 日末最后一次采样为准，首个采样作基准，缺日不插值。区间收益率按扣除净转入后的损益除以期初正权益计算，不是时间加权收益。原始持仓估价采样保留 90 天，已平仓时段缓存极值，历史走势最多返回 400 个点。

账户根目录下的 `private-accounts/ledger.sqlite3` 只允许本用户访问。钱包、成交、资金、采样和查询投影原子提交。失败时上次成功值可保留并标错，身份变更或权限冲突隐藏旧数据。相同别名不能改绑其他账户，同一来源账户不能以另一别名重复入账。此目录不随诊断日志同步。部署前另行制定私有账本恢复方案。

`FERTILE_RUN_MODE` 支持 normal、observation、debug。默认 normal 保留原有试跑证据。observation 新增行情、指标预热与相对关系、筛选原因、目标、风控、执行、账户更新及对账状态。debug 增加处理耗时和数据年龄。闭合行情和计划确定同一追踪号，复用已提交前缀不重复记信号。文件仅写固定字段，位置为 `private-diagnostics/finance-<UTC小时序号>.jsonl`，单小时上限 32 MiB，写入失败只告警。日志不作为下单、恢复或业绩计算依据。总仓库负责保留、查询、压缩、独立加密与归档，不记录原始账号、持仓值、报价、签名和 SDK 报文。

读取旧的 v1 诊断分段时，`single_gateway` 表示当时的单网关限制。该代码仅供历史记录读回，同段中的其他网关事件仍可逐条核对。当前 Paper 与 Live 分别核验。日志写入、分钟报告和 Paper 回放共用[现行诊断码集合](../python/fertile_finance/runtime/diagnostics.py)。写入和报告将旧码或未登记的代码记为 `unknown`，回放拒绝把它们作为执行尝试或探测证据。

总览和明细都返回同一个本地随机标识 `view_id`。更换账本、账户配置或出现身份冲突时，客户端必须停止展示旧标识的明细。这个标识不能用于认证，也不含券商编号或凭据。受管采集器读取配置前后核对同一文件描述符的版本，防止预检后的文件替换。离线预检还检查现有账本及伴随文件权限和 SQLite 文件头，完整性核验仍需使用独立备份和恢复演练。

## 实体至虚拟子账户内部账本

[domain/subaccount_ledger.py](../python/fertile_finance/domain/subaccount_ledger.py) 在单个实体账户（中性别名 `account_id`、`environment` 限 `simulate | paper | live`、`currency`、`verified_capital`、默认 `execution_enabled = False`）内部维护 `0..N` 个虚拟子账户（稳定 `sub_account_id`、`strategy_version_ref`、`risk_profile_ref`、`allocated_capital`、`available_cash`、`reserved_cash`、与 [domain/accounting.py](../python/fertile_finance/domain/accounting.py) 对齐的 FIFO 批次持仓与成本、`realized_pnl`、`unrealized_pnl`、`fees_paid`、默认 `execution_enabled = False`）、显式未分配缓冲池 `unallocated_cash` 以及隔离桶 `external_unassigned`。全部金额、比例、价格、数量、预留现金、手续费与损益均使用精确 `Decimal` 或 `int`，传入 `float` 直接拒绝。

- 未配置虚拟子账户时处于整户默认组合模式（`whole_account`），`unallocated_cash` 等于 `verified_capital`。切分虚拟子账户支持固定十进制金额分配（如实体 `100000` 切分为 `60000` 与 `30000`，保留 `10000` 未分配）以及向下取整的精确十进制比例分配（分币尾差留在 `unallocated_cash`）。
- 严格拒绝 `sum(sub.allocated_capital) > entity.verified_capital` 的超额分配，也拒绝将任一子账户的分配额缩减至其当前 `reserved_cash + 持仓占用成本` 以下或超过其当前 `available_cash`。
- 外部券商手工成交与未归因资金调整单独记入 `external_unassigned`，不混入任何策略虚拟子账户。账本始终保持逐分守恒恒等式 `sum(sub.available_cash + sub.reserved_cash + sub.cost_basis) + unallocated_cash + external_unassigned.cash + external_unassigned.cost_basis == entity_cash + entity_cost_basis`。与券商回报对账时逐项核对总现金、总成本与汇总持仓，显式返回现金差额、成本差额、持仓差额与 `external_unassigned` 活动标记，不静默吞并或掩盖差异。

## Web3 跨账号策略组

[合约规格](../python/fertile_finance/core/web3_types.py)与[策略组账本](../python/fertile_finance/domain/cross_account_group.py)用于隔离的离线核算和下单前风控。它们不复用只读账户进程的连接或凭据。每个 `AccountSlotLedger` 对应一个中性槽位别名、一个环境、一个场所产品和一份线性合约规格。别名只含小写字母、数字及下划线，以字母开头，最长 32 个字符，禁用连字符、钱包前缀和连续四位以上数字。槽位保留真实的 `testnet` 环境标签，底层 `EntityLedger` 对该环境按模拟本金记账。

- 每个槽位独占一份实体本金账本，复用其 FIFO 持仓簿核算成交。持仓数量带方向，乘合约乘数得基币数量。现货按成本扣减现金，杠杆固定为 1，禁止卖空。永续只计已实现损益、手续费、返佣和资金费，开空不增加名义现金。初始保证金为盯市名义金额除以配置杠杆，可用保证金为盯市权益扣除初始保证金。下单额度在[执行门禁](target-execution.md)核验，成交回报即使低于最小整单金额也要入账。
- 永续资金费按 `-持仓数量 × 标记价 × 乘数 × 资金费率` 入账。按槽位去重结算编号，重复相同事实返回零，冲突报错。`funding_pnl`、毛已实现损益 `realized_pnl`、正手续费 `trading_fees_paid` 与返佣 `maker_rebates_earned` 分列。首次显式标记前以成交价估值，之后仅 `update_mark` 更新标记。
- `StrategyAccountGroup` 只接受同环境槽位。做市至少一个，资金费率或价差套利至少两个。`net_base_delta` 按基币分别相加持仓和各槽位带符号的在途预留。按同基币各槽位标记价及订单参考价中最高的美元价格计算绝对敞口，跨基币相加。跨币价差不会改变基币 Delta。套利稳态要求逐币为零，在途受金额和时长双限制，做市受净库存上限限制。
- Hyperliquid 以 USDC、Binance 以 USDT 结算。未注入参考价的币种按 1 美元作合成估值。使用外部报价时由调用方提供两币的 `observed_ns` 和汇率。未来或过期报价报 `stale_fx_quote`，脱锚超限报 `stablecoin_depeg_breach`，已过期的报价不会退回平价。即使组合净敞口为零，仍检查每个结算币。
- 有仓位时，保证金缓冲基点为 `(盯市权益 − 维持保证金) × 10000 / 盯市名义金额`。任一永续槽位到达预警线，全组只允许减仓。触及更低的减仓线时，`derisk_intents()` 按标记价和 Taker 费率估算恢复至预警线上方所需的减仓量，按两侧基币步长最小公倍数向上对齐，生成等量的多空减仓意图。缺少可配对数量时报告 `unpairable_derisk`。实际成交后须重新盯市，整个过程不发起提币或跨账户划转。
- `CrossAccountRiskProfile.digest` 绑定版本与规范化十进制阈值。四种环境 `simulate`、`testnet`、`paper` 和 `live` 的槽位与组初始均为 `execution_enabled = False`。重启后按持久化门禁规则重新确认，先从已核对的事实重建内存持仓与资金费流水。

纯合成验收运行 `PYTHONPATH=python python3 -B -m unittest discover -s tests -p 'test_web3_*.py' -v`。

## 离线验证

在锁定的 SDK 环境运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_accounts*.py' -v` 与 `PYTHONPATH=python python3 -B -m unittest discover -s tests -p 'test_subaccount_ledger_and_risk.py' -v`，另运行 `cargo test --locked -p finance-api --lib accounts::`。使用 `sh scripts/export-account-review-sources.sh` 可导出合成测试和 SDK 特殊值对应的当前源码。
