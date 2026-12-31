# 参考合约、期权条款与资金核验

[ADR-0389](adr/ADR-0389-contract-evidence.md) · [来源矩阵](integrations/minute-source-plan.md) · [参考入口](integrations/market-radar.md) · [历史](history-archive.md) · [子账户](subaccount-execution.md)

## 能力和边界

| 资产 | 数据与用途 | 可验证的资金路径 | 禁止或缺证据时的处理 |
| --- | --- | --- | --- |
| 股票、ETF | Databento MINI 盘中及同源日内回放，SUMMARY 综合量按 T+1 | 既有现金和账户回测，已授权的美元 STK 执行 | 保留独立 Gateway、账户、预算、人工授权。禁止 IB 行情回退 |
| 现金指数 | IBKR 核准的指数行情及单独获权的分钟历史 | 只作参考 | 不下单。XSP 与两所的宽度仅旧数据兼容 |
| 期货 | IBKR 实际到期月 L1、历史各自核准。VXM 退出常驻 | ES、NQ、RTY、YM、VX 在规格、风险、结算与账户证据齐全时可离线重放 | 其他期货仅参考。未实现券商衍生品委托、账户移仓及清算代办 |
| 美股及 ETF 期权 | ThetaData 逐笔、配对报价、日链、OI、分钟和 Greeks 按产品授权 | 已证明标准的美元美式实物交割多头，离线现金权利金与只读复算 | 无法确定乘数保留价量。调整合约、卖方、行权、指派、到期接货不得开新风险 |
| 指数期权、FOP | 前者可查获准的 Theta 系列，后者保留既有账户读侧 | 只读 | 不根据同名、数字后缀或默认 100 判定条款 |

### 三层身份

1. 持有者只编辑稳定根。总仓将通过复读的三份意向交给宿主。程序的[产品策略](../python/fertile_finance/core/market_policy.json)规定交易所、候选族、深度、回退顺序、系列别名和核对值。它不授予许可。Rust 引入相同字节。Web 和 Frontend 用 `scripts/export_market_reference.py` 导出名称投影。
2. [ContractCatalog](../python/fertile_finance/data_layer/contract_catalog.py) 在私有 `contracts.sqlite` 追加 [ContractSpec](../python/fertile_finance/core/contract_spec.py)。按来源和不可变 ID 识别实际合约。保留原串、底层 ID、可读名、交易类、交易所、时区、日历、合约月、实际到期、最后交易、通知和交割界限、档位、计价及交割证据。按生效区间与首次已知、接收、修订时刻过滤，先取当时最新版本再筛别名与失效日期。用 `unique` 取得唯一结果，冲突隔离。保留原始月和成交成本。
3. 期货显示名用核准的最后交易日，月份和实际到期分存。期权用 `listing_root:YYYY-MM-DD:strike_millis:C/P`。用 [OptionIdentity](../python/fertile_finance/core/option_contract.py) 保留 OSI 定宽、紧凑式及来源原串。SPXW 与 SPX 可共用底层，不共用合约。代码复用、改名和带标点的股票依稳定证券 ID 与有效映射处理。

合约定义中的 `aliases` 和 `missing` 使用字符串数组。创建规格时复制两份清单，调用方修改原列表不会增删别名或解除缺项限制。传入单个字符串、对象或嵌套清单时拒绝导入。每个不可变规格只在首次读取版本时计算摘要，重复的逐笔投影复用该值。新修订和目录回读各自重新计算，摘要口径与存储格式不变。

### 发现与交接

宿主提供有版本、有限期的私有证据。IBKR ContractDetails 配合独立交易所日历，逐项核对 FUT 或 IND、实际时段、币种、交易所、类别、合约月、最后交易和到期、点值、档位、唯一 conId。SDK 的最小跳动提示只能否决不匹配项，计算采用十进制规格。只给月份、合成组合、冲突或无正式规则均保留缺口。详见 [reference_details](../python/fertile_finance/data_layer/reference_details.py) 和 [owner 合成输入](../tests/test_reference_owner.py)。

- [选月](../python/fertile_finance/domain/reference_plan.py)按季月、标准月、季度参考期、外汇优先季月、金属主要月和有效报价、能源连续交割月排序。准入绑定账户、API、交易所、合约、用途、时点。带持仓、挂单或在途的原约按监控许可优先。无效授权立即剔除。缺深度、重复匹配或超额要保留原因。
- 满额计划为 89 期货、6 指数、0 宽度、5 预留。VVIX 全缺时按 HG 可用下一档调整，SOFR 全缺时按策略依次补不同月份。两项同时缺失重新去重。目标、可用深度、请求、确认、实时、延迟、拒绝、无首报和释放分别记录，禁止根据目标推断实收。账户总线和其他客户端实测峰值会压低常驻上限。预留中至多一条用于切换，有限历史默认按剩余物理容量再扣，独立占线需另有实测。
- [控制器](../python/fertile_finance/runtime/reference_controller.py) 将短期计划及摘要原子写入 outbox。Rust [唯一行情写者](../crates/finance-api/src/radar/managed.rs)在 `FINANCE_REFERENCE_DB` 所指私有目录校验策略、期限和容量。会话变化后重新等首报。确认同 ID、同版本、同 conId 的及时实时数据后再交接，旧线释放完才复用席位。配置无效不回退静态订阅。研究 `research_roll` 单独锁定选择依据和时点，不把两份绝对价格直接相减。旧订阅无法合法保留时显示缺口。
- [历史队列](../python/fertile_finance/data_layer/reference_queue.py)持久化实际合约、时段、用途及授权，活动登记最多 100。先从本次获准且到期可调度或租用中的任务里找出同名不同 ID 的合约。冲突名称单独计数，既不占用名额，也不计入等待数。其余任务先按有效需求的优先级及登记时刻提级。若需求占满窗口，至少保留五分之一的名额给有普通任务的队列。普通顺序仍优先常驻合约，再按截止时间和游标排列。私有历史许可、合约详情和独立日历齐全时，常驻 CSV 外的合约也能参与历史登记，不改变实时目标。仅有期货根或交易所名称不能作为授权。
- [分钟写者](../crates/finance-api/src/radar/minute_sync/references.rs)按同代有效许可复核实际编号、规格和时段，有限窗口外不发请求。每份合约常规预排 64 个日历日，同时直接排入已提级的远日，每次轮询最多补登 64 条。历史派发连续提级最多 8 次，随后执行普通轮次。取消和过期不撤销正在执行的租约，已完成归档仍可按当前许可复核。
- 轮出保留检查点，失权停止，缺证据不结案。请求节流、历史登记和实时占线分别受限。主机按当代 owner_history 查看已有收数，完成的任务退出活动窗口后仍能核对本地回执。撤权、到期、停用或身份冲突时不返回可用。只保留每次订阅状态转换及最近一次续期的完整计划，纯心跳不重复写历史。
- IB 的 TICK、TRIN、AD、VOL 不参与现行订阅。成分、复权、会话、闭合柱、暖机、缺口和首次可用时刻交由同一[宽度计算](../crates/finance-api/src/market_context_metrics/breadth.rs)核验。SUMMARY 只能在 T+1 且已可见后采用，盘中换 MINI 需另行验证。

### 上市名录与期权

[ListingBook](../python/fertile_finance/data_layer/listing_directory.py) 核对 Nasdaq Trader 双目录、证券定义和正式行动。缺行不代表退市。普通新增、月周系列和行权价变化不调用模型。不能确定的公开事件可由 Web 提供候选，独立核验可信来源和正式证据后才追加。名录快照、增量及稳定 ID 索引与持有者根表分离。

[实际条款](../python/fertile_finance/data_layer/option_terms.py)按产品、合约和时点读取。交易根、底层和资产类别要一同传递。焦点只影响优先级，近到期、每日实际合约、全市场和产品分片分别记覆盖。实际成交目录不能证明完整挂牌或报价。逐笔明细按成交时间返回 native_id、spec_version 及 multiplier，不能拿当日乘数回填。比较样本中有未知金额时仍可统计方向一致性，金额加权一致性、最大权重和有效样本值保持空。金额使用权利金乘数，行权乘数、交割股数和现金另存。无证明时不发金额告警、不贡献金额或 GEX。旧快照为不可变版本。用[修复游标](../python/fertile_finance/data_layer/option_history/repair.py)定位受影响分片并重新发布，证据仍缺时继续标为不可用。仅旧录制回放保留旧根级参数。

`GET /api/v1/market/radar/option-overlay` 传入 `symbol=listing_root` 和完整的 `listing_root`、`underlying_id`、`asset_class`。指数底层只取获准的 IBKR 指数，股票或 ETF 只取获准 MINI。核对引用来源、首次可用时间、缺口和链的实际 ID。总额缺失时展示已定价小计、已定价及缺价张数和原因。不可用的参考价不由旧 IB 股票或 Greeks 补齐。

[分钟覆盖](../crates/finance-api/src/radar/coverage/option.rs)按合约读取账本中的起始分钟和该挂牌系列的延长时段，提前收市日沿用当日交易日历。[写入器](../python/fertile_finance/data_layer/option_history/store.py)保存原有五项设置，启用逐合约条款时用 `terms.v2` 封装原设置字符串。[读取器](../crates/finance-api/src/radar/options.rs)只解开一层，读旧账时不迁移、不补数，也不把根级乘数用于新成交。未知版本、损坏内容或时段越界时，覆盖接口返回 503。先核对读写版本与私有账本，再从已验证的同代备份恢复。不要手改版本或重置为默认时段。缺少实际系列参数的旧叠加查询只允许读取可识别的旧账。

### 定月最后交易日的分钟覆盖

[最后交易时刻校验](../crates/finance-api/src/radar/coverage/final_session.rs)只适用于实际存在的跨日定月账页。按当前代有效计划和唯一的历史许可核对交易日、合约 ID、券商编号、交易所及规格摘要。使用条款中的最后交易时间，单独保留实际到期。缺少可验证证据时拒绝显示，不从日期猜收盘时间。无跨日账页及旧版现金时段的到期边界保持原状。

响应在该日给出可选的 UTC 时间 `last_trade_at`。从纽约前一日 18:00 起编号，`o` 仅在不再能收完整分钟的末段出现，分类为超出合约交易期限。未到闭合时刻的有效分钟仍为 `f`。截止后的分钟不显示成交柱、不计为缺报、零成交或已证实无成交。稀疏回执和账页保持原始的完整分钟数。查询不更新原账、续期或发起回补。

### 历史、恢复与权限

[Projector](../python/fertile_finance/data_layer/contract_projection.py) 核对连续性索引、双份回读和访问租约。[分区与恢复](../python/fertile_finance/data_layer/contract_history.py)分开处理期货、指数和各类期权，不混入股票库。分区键可逆编码。每批按原生 ID 和规格索引，附产品、时点、质量和授权摘要。校验对象、行、覆盖、摘要、清单和回执，重试同代只复用相同内容。开发和留出遵循首次锁定边界。录制、留存、衍生、双份归档、跨设备、研究、展示及托管逐项核准。无权限时没有上传。回读失败保留上一版本，禁止将备份状态直接解释为研究端可用。

### 资金与逐事件对账

- [资金规则](../python/fertile_finance/domain/capital.py)核对版本、单位、报价、时效、价格档位、币种、汇率和步长。正价线性名义目标按预算除以报价、乘数和汇率之积，向零按步长取整。权利金预算另扣最低费用。目标减持仓、剩余挂单与在途，额外检验两端全部成交的压力。报价和数量按原单位交给模拟适配器。未受支持的非线性合约拒绝。
- [账本](../python/fertile_finance/domain/contract_ledger.py)按 FIFO、部分成交和累计最低费用核算。期货冻结经核准的初始保证金、费用和缓冲。按官方结算重置成本，只追加新时段变动。冻结、名义、可用资金和超额流动性各自保留。权利金买方扣实际金额与费用。组合保证金证据须绑定账户、交易时段、币种、风险规则、前态和完整候选，不按名义比例猜算。证据不足停止增加风险，已发生的异常回报进入核对流程，不自动发送处置单。
- [独立订单会话](../python/fertile_finance/runtime/paper_gateway.py)对 Paper、Live 共用的美元 STK 路径校验原生合约详情。委托前发现冲突乘数则阻断。回报附带类别、币种或乘数时，先核对已授权的实际合约，再按执行 ID 处理修订、佣金和断线快照。已发出的委托出现矛盾回报时保留待核对状态，不重复发送。复测用 [合成 SDK 回调](../tests/test_accounts_market_boundary.py)。
- 策略信号和组合回测进入 [contract_backtest](../python/fertile_finance/runtime/contract_backtest.py)，通过报价、延迟和滑点校验后产生成交事件。模拟、只读决策、回读、重启均用 [contract_account](../python/fertile_finance/runtime/contract_account.py) 校验。用 `compare` 输出各事件的字段、输入差异和缺证据状态。只对相同输入作一致性判断。实盘委托权限独立，旧 STK 路径对衍生品首单、聚合、异常成交一律保护。
- 子账户持仓的 `quantity_unit`、`multiplier`、`mark_amount` 为可选字段。按带方向原生数量、标记价和乘数计算的报价金额不表示保证金。缺标记、成本或逐腿保证金时保留空值。净值、外部现金流、每日盈亏与收益率仍分开处理。

## 排障和回滚

| 原因 | 持有者操作 |
| --- | --- |
| `reference_evidence_pending`、`waiting_details` | 核对私有文件权限、时钟、API、交易所日历和账户别名。等待重新发现 |
| `ambiguous_details`、`calendar_mismatch`、`tick_conflict` | 对照券商及交易所实际回包。补充新修订，不改旧账 |
| `unlicensed`、`awaiting_retry`、`risk_monitor_unavailable` | 分开核对权限、回执及监控。未确认前停止增加风险 |
| `capacity`、`monitor_capacity`、`missing_liquidity` | 核对实测共享峰值、到期档与当时有效报价。不能扩订凑数 |
| `unsupported_asset`、`unsupported_option`、`unsupported_risk_model` | 仅保留获准数据与只读审计，不能改写成股票或默认乘数 |

在总仓管理入口先预览和影子比对。停用新意向或恢复已核验的上一代，按当前许可和时间重新求解，保留风险监控与历史队列。保留数据库、租约、授权快照和回执。不恢复默认金额、已撤销权限或旧执行器漏洞。代码回滚需要配套版本及独立执行停用。上线前另行验证真实授权、时段、API 回执和历史覆盖。

## 离线验证

按[源码构建](build.md)准备隔离环境。临时数据目录置于仓库外。只用合成证据和替身。

```bash
PYTHONPATH=python:tests python -B -m unittest test_market_first_order test_accounts_market_boundary test_market_capital test_contract_paths test_reference_owner test_market_references test_market_options test_market_listings test_contract_history
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_*ingest*.py'
cargo test --locked --workspace
```
