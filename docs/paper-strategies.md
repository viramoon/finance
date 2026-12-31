# 分钟 Paper 策略库

`PaperStrategy` 与 `PaperBinding` 是既有编译文档名。已固定且有历史证据匹配的 v2 绑定经独立审批后，可由 [Paper 或 Live 子账户](subaccount-execution.md)使用。目标和各参考角色均须有获准的同源分钟数据，账户授权与合约审查彼此独立。

以下旧试跑说明保留采集、预热、决策、拦截、提交和恢复规则。试跑按覆盖到的分支验收。它不预测业绩。每个数据根同时运行一个经批准的标的和计划，可在计划内组合最多八个子策略。只支持美股或 ETF 的整股多头目标。通用服务和管理网关保持只读。

## 从配置到固定版本

1. 在管理员工作台上传或粘贴 YAML、JSON，或用下方 CLI。仅校验不会写库。提交登记只会在本机新增版本。所有入口调用同一个 Rust 编译器，拒绝未知字段、重复键、别名、任意脚本、外部引用和超过 32 KiB 的文档。
2. 编译器生成 UTF-8、键排序、无缩进、无尾换行的 JSON。`content_sha256` 对完整规范字节求值。注释和键顺序不影响内容，数组顺序、标题和十进制字符串的小数位影响摘要。`(id,version)` 与内容永久绑定。重复登记相同内容是幂等操作，变更须递增版本。
3. 登记和同步使用 `$FERTILE_DATA_ROOT/private-strategies/<sha256>.json`。目录 0700，文件 0600，由当前用户所有。最多 512 份。目录锁保护版本检查和原子落盘。API 只应监听受保护的内网或本机地址，浏览器只访问 Web 管理员接口。
4. 启动单独同步进程，确认对应摘要已在私有云盘读回。试跑机器可从空目录只拉取。最后按人工核对的 ID、版本和完整摘要固定到私有会话目录。不会自动切换“最新”版本。后续登记不改变已运行进程。
5. 当前版本停用 IB 股票采集。保留原始计划和历史验收，暂不启动依赖[旧分钟输入桥](decision-process.md#专用-paper-分钟输入)的实时跟随。不要替换输入源。切换前先核对未决委托、余仓及当日已消耗额度，禁止通过新建数据根绕过同账户当日预算。

本机使用同版 `finance-strategy` 和 `scripts/finance-strategies`。设置绝对路径 `FINANCE_STRATEGY_BIN` 或将前者放在 `PATH`。`SESSION` 是数据根、仓库、备份树之外的专用 0700 目录。只在私有终端查看含正文的编译或查询结果。

```sh
umask 077
"$FINANCE_STRATEGY_BIN" compile-paper --format yaml "$INPUT"
"$FINANCE_STRATEGY_BIN" register-paper --format yaml "$INPUT"
"$FINANCE_STRATEGY_BIN" paper-list
"$FINANCE_STRATEGY_BIN" paper-get "$ID" "$VERSION"
scripts/finance-strategies sync --config "$DRIVE_CONFIG"
scripts/finance-strategies pin --id "$ID" --version "$VERSION" \
  --sha256 "$APPROVED_SHA256" --output "$SESSION/plan.json"
```

`pin` 要求文件不存在；核对 `sha256sum "$SESSION/plan.json"`。保留纯规范字节。`compile-paper` 输出还包含预览信息，不可将整个预览作为计划。旧版 SMA 和日线 `StrategyBundle` 的输入、存储及历史恢复路径保持兼容，不自动上传旧库。

## 同步与恢复

- 为策略单独建立未共享的个人 Google Drive 文件夹。在本机用 `rclone config --config "$DRIVE_CONFIG"` 授权所有者账号，以已建文件夹的 ID 设置 `root_folder_id`。配置文件使用绝对路径和 0600 权限，每行采用小写键名、等号和单行值，禁止缩进或重复键。只含 `[strategies]` 段，字段为 `type = drive`、`root_folder_id`、`token` 和可选 `scope`、`client_id`、`client_secret`。需有读写该目录已有及新增普通文件的权限。默认的 `drive.file` 限制可能使其他应用创建的文件不可见，首次务必通过只拉取核对清单。凭据留在备份树外，可由 rclone 在原处刷新；不给 API 或下单进程。
- 目标目录专用，只有文件名与内容 SHA-256 对应的规范 JSON。策略在 Drive 内可读，依赖所有者权限和目录私密性。不要放账户、凭据、行情、许可文件、日志或执行授权。使用前独立检查目录权限。同步跳过快捷方式，只读取账号所有的文件。严禁共享目录。
- 同一目录只设一个写入端。发布机运行 `sync --config "$DRIVE_CONFIG" --follow`；消费机加 `--pull-only`。每轮先校验云端所有可见对象和版本冲突，再登记缺失内容，写端补齐本机独有对象并读回；最后核对清单。无覆盖、无删除、无最新版本指针。新登记赶不上本轮时留待下一轮。云端删文件会被写端补回。
- 同步中断可能留下已登记或已上传的独立对象。修复原因后幂等重跑。失败不会发新回执。`verified_at_ms` 表示上次成功核对该摘要的时间，不能证明实时在线。首次校验通过后缓存绑定目标。换目录前停止同步，核对完整性并在新空缓存恢复，禁止把旧缓存直接指向其他云盘。回执和绑定本身不上传。`--follow` 每 300 秒同步，失败从 30 秒退避至最多 600 秒。
- 可用 `--mounted "$PRIVATE_DIRECTORY"` 替换 `--config` 做双目录演练。要求绝对路径、0700、支持 Linux 不覆盖原子重命名和目录刷盘、与数据根互不包含。`--pull-only` 不发布本地对象。断网时已固定版本可继续从本机验证和重建，永远不在行情或下单循环里访问云盘。云端丢失不会自动更换版本。
- `paper_version_conflict` 时停止发布，离线核对来源并分配新版本。`strategy_digest_mismatch`、`noncanonical_strategy`、`duplicate_remote_object` 和 `strategy_readback_failed` 时先隔离异常副本，按已批准的摘要重新恢复。`strategy_remote_changed` 时核查目的地、并发写入及目录内容，`strategy_transfer_failed` 时核查连接和授权。不要把目录、令牌、原始 rclone 输出带入日志。

## v2 研究模板与运行绑定

参考 [ADR-0178](adr/ADR-0178-paper-roles.md) 和[合成数据示例](../tests/test_minute_roles.py)。模板使用 `fertile.finance/paper-strategy/v2`，保留 v1 的 `kind`、`metadata`、组合和风险规则，增加顶层 `evidence`。模板发布时无需决定未来交易对象。

核对运行输入时，读取最新模板预览的 `supported_index_roots`。只有列表内的根可用作 `.INDEX` 参考，也不可把它们填给股票或 ETF 角色。预览和历史绑定共同读取市场策略表 `market_policy.json` 的指数根，包括 `INDU.INDEX` 的根 `INDU`。该列表不表示用户已订阅或取得行情授权。Paper 与 Live 子账户当前只核验 EQUS.MINI 的美股与 ETF 分钟数据，带指数角色的绑定可供历史回放，不能获得账户执行审批。它随软件能力变化，不改变策略规范字节。旧服务缺少此字段时，先升级再在浏览器生成草稿。以部署端重新校验和审批为准。

| 位置 | 规则 |
| --- | --- |
| `spec.inputs` | 用角色到资产类别的映射代替固定的 `instrument_id`、`asset`。唯一交易角色 `target` 为 `stock` 或 `etf`。另有 0 至 3 个只读角色，可使用 `stock`、`etf`、`index`。含目标共计至多 3 个股票或 ETF，受 IB 采集器能力约束 |
| `spec.factors.*.input` | 每项明确指向一个角色。每个参考至少被使用一次。指数没有可用成交量，禁止成交量比、成交量加权均价和资金流方法 |
| `evidence.development` | 开发时全部标的 ID，最多 128 个，禁止重复。股票与 ETF 用 v1 的带主市场标识，指数用受雷达支持的根加 `.INDEX`。未知时为空数组 |
| `evidence.backtests` | 最多 32 组，未知时用空数组。每次有唯一 `id`、`kind`（`historical` 历史或 `synthetic` 合成）、`partition`（`train`、`validation`、`out_of_sample`、`stress`）、`start`、`end`（首尾交易日 YYYY-MM-DD）、`instruments`（含目标和全部参考的实际映射）、`spec_sha256`、`data_sha256` 和 `metrics` |
| `metrics` | 正整数 `bars`、非负整数 `fills`，美元口径 `initial_cash_usd`、`turnover_usd`、`fees_usd`，基点口径 `net_return_bps`、非负回撤幅度 `max_drawdown_bps`。可加 `sharpe`、`slippage_bps`。除两个计数外使用十进制字符串，最多十位整数和八位小数。单次运行详细报告、复权、成交假设和输入清单单独归档 |

先用空回测数组运行 `compile-paper` 得到规范 `spec` 的 `spec_sha256`。每次回测附上该摘要和不可变输入清单或数据文件的 SHA-256，均为 64 个小写十六进制字符。所有参与计算的证券都需有角色。同一代码的不同市场写法不能占两个角色。改变参数要重做受影响的回测，追加记录要新发版本。编译器能校验规则摘要、字段和角色一致性。它无法凭字符串判断股票和 ETF 分类、交易所、合约身份、真实业绩或行情授权，须在私有证券主表和经纪商处另行核实。

管理员在 Web 选择已读回的版本后准备 JSON 草稿，或本地构造同样的对象。根字段为 `apiVersion`（`fertile.finance/paper-binding/v1`）、`kind`（`PaperBinding`）、模板 `id`、`version`、`strategy_sha256`（完整文档 `content_sha256`）、完整 `instruments` 和 `backtest_id`。明确选择记录时必须全角色逐字匹配。更换任一角色须选择另一条匹配记录，或明确将 `backtest_id` 设为 JSON null。不会猜测最优组合。将请求放进私有目录，文件设为 0600。

```sh
scripts/finance-strategies bind --input "$SESSION/request.json" --output "$SESSION/plan.json"
sha256sum "$SESSION/plan.json"
```

- 默认仅接受指定且全匹配的历史记录。合成测试或未匹配组合需要显式加 `--allow-untested`。该开关不允许伪造已匹配关系。回测类型为作者声明，交易授权仍独立审批。
- 执行器批准的是返回的 `plan_sha256`，覆盖完整绑定及其引用的模板摘要。输出目标必须尚不存在。私有缓存的 `.bindings/<plan_sha256>.json` 只在本机产生，既不随模板上传，也不能仅凭网页请求直接运行。新机器须重新核验模板并固定绑定。新计划需要单独核对已有仓位与账本。
- v2 执行白名单仅允许交易目标，指数和比较证券只作为输入。风控始终使用目标自身的价格与成交量。一个实例只执行一个目标。衍生品关联表不提供衍生品执行权限。
- 先升级全部校验、同步、展示和消费端，再向原目录添加新版对象。也可使用独立私有目录和空缓存试迁移，原目录继续供旧版本读写。旧同步器会拒绝含有新格式的整批对象。回退前保留原版专用目录和缓存，不重指已绑定的缓存。
- `paper_binding_required` 表示模板尚未固定，`binding_not_pinned` 表示缺少本地绑定，`paper_backtest_mismatch` 表示某个角色与声明不一致。先复核预览、回执和映射，勿通过删除状态绕过检查。

## v1 固定计划与两版共用字段

顶层只有 `apiVersion`（`fertile.finance/paper-strategy/v1`）、`kind`（`PaperStrategy`）、`metadata` 和 `spec`。参考[合成边界测试](../tests/test_minute_strategy.py)中的 `document()` 了解完整结构。实际试跑配方不随代码分发。

| 对象 | 必填字段与范围 |
| --- | --- |
| `metadata` | `id` 为点分小写策略标识，最多 96 字节，`version` 为三段无前导零的十进制版本，`title` 为 1 至 128 字符非空标题 |
| `spec` | `instrument_id` 含主市场后缀 XNYS、NYSE、XNAS、NASDAQ、ARCX 或 ARCA，`asset` 为 `stock` 或 `etf`，另含 `factors`、`sleeves`、`risk` |
| `factors` | 名称映射到 `use` 与 `bars`。1 至 24 项，均须被引用。名称、子策略 ID 以字母开头，最多 64 个 ASCII 字母、数字、下划线或短横。窗口 1 至 240，斜率至少 2 |
| `sleeves` | 有序数组，1 至 8 项。每项有唯一 `id`，`shares` 为 1 至 1000，`entry` 和 `exit` 各一组投票，`stop_bps`、`trail_bps`、`take_bps` 各 1 至 10000，`max_hold_bars` 为 1 至 390，`cooldown_bars` 为 0 至 390 |
| 投票 | `at_least` 介于 1 和规则数之间，`rules` 含 1 至 12 条不重复的 `{factor, op, threshold}`。阈值为带引号十进制，绝对值不超过 1000000，最多八位小数。`gt/gte/lt/lte` 直接比较，`cross_up` 为前值不高于且当前高于阈值，`cross_down` 方向相反 |
| `risk` | `max_shares` 1 至 1000，`max_position_usd` 为正十进制字符串且最多两位小数，`min_volume` 为正十进制字符串且最多八位小数，均至多十位整数。`max_range_bps`、`max_gap_bps`、`max_drawdown_bps` 各 1 至 10000。`max_entries_per_session` 1 至 390，`open_delay_bars` 0 至 389，`flatten_before_close` 1 至 60。完整交易日至少留一个可入场分钟 |

## 计算与风险语义

以已闭合的连续常规分钟为准，按 XNYS 日历处理休市和提前收盘。只用当日已收到的连续前缀，允许日中启动。首次预热为最长窗口加一，有交叉条件再加一。缺分钟、错序、修订、换源或跨日缺失会中止推进。用完整前缀重建状态，禁止跳过缺口或拼接历史来授权盘中执行。

所有结果以基点表达，比例乘 10000。计算使用 Decimal，最后半偶舍入到八位小数。令 N 为窗口长度。当前窗口含最新 N 根，前一窗口不含最新一根。收益和变化量使用 N 个相邻差。

| `use` | 口径 |
| --- | --- |
| `return_bps` / `breakout_bps` | 收盘相对 N 分钟前收盘的变化率 / 相对前一窗口最高价的变化率 |
| `drawdown_bps` / `range_position_bps` | 收盘相对含前置收盘的窗口峰值的变化率 / 收盘在当前窗口最高最低区间的位置 |
| `volume_ratio_bps` / `vwap_distance_bps` | 最新成交量除以前一窗口均量 / 收盘相对当前窗口典型价按成交量加权均值的偏离 |
| `money_flow_bps` / `true_range_bps` | 以成交量加权的收盘区间位置，单根从 −1 至 1、无振幅记 0 / 含前一柱收盘的真实振幅均值除以最新收盘 |
| `slope_bps` / `downside_bps` | 收盘对柱序的最小二乘斜率除以均价 / 每分钟负收益绝对值的均值，非下跌记 0 |
| `efficiency_bps` / `rsi_bps` | 净变动除以绝对变动之和 / Cutler 窗口正变动占比。无变动时分别为 0 和 5000 |

1. 预热通常不发目标。临近收盘或已锁定回撤时，即使尚在预热也发零目标。开盘延迟用实际开盘后分钟数。成交量低于下限、单柱振幅或开盘跳空超过上限、因子或交叉前值缺失时，预热后的组合发零目标。回撤以本次会话已观测的标的收盘峰值为基准，达到上限锁定至下一交易日。这并不测量账户盈亏。
2. 先处理持有子策略的止损、移动止损、止盈、最长持有和退出投票。持仓以模型收盘价为准。退出后的完整冷却柱不再入场，入场与退出同时满足时退出优先。先保留未退出的仓位，随后按声明顺序给新入场分配剩余额度。允许部分容量，每次成功新增子策略占用一次当日入场次数。上限同时考虑股数与收盘估值。
3. 复核旧会话时，执行器独立使用实际仓位和可执行限价复核。用 `--check` 或 `--probe` 时显式传入 `--minute-plan` 及本次固定文件的绝对路径，确认[回执](target-execution.md#首次试跑与零委托检查)中 `minute_plan` 为 `verified`。除[原有授权](target-execution.md)外，分钟策略要求 `--follow --intraday`，有效期最多 180 秒，策略文件的审批摘要须与已核验版本完全相同。执行授权另加整数 `max_session_buys`（1 至 10000）及正金额字符串 `max_session_buy_usd`。以纽约本地日和该账户持久账本累计买入。已提交的撤单、部分成交均占用完整预留额与一次尝试，卖出不返还；明确未送出或风险阻断的记录不占用。未确认回报先对账。
4. `position_value_limit`、`session_buy_count`、`session_buy_budget` 只挡新增买入。账本记录零成交，同信号重启不再提交，跟随进程继续处理后续减仓。原有价格偏离、单笔上限、合约、时段及行情新鲜度保护仍然生效。模型持仓可能与实际成交不同；零目标不保证清仓成交，收盘前仍须核对余仓。

## 排障

`FERTILE_RUN_MODE=observation` 记录阶段、原因、数量和不透明追踪号。`debug` 另有耗时与延迟。`minute_decisions` 在本机保存窗口值、逐条投票、模型持仓和约束，与目标、断点、`trial_frames` 同一事务提交。诊断摘要按同一计划和分钟串联，仅读取本机唯一 Paper 账本。多个账本时拒绝猜测。同一条追踪号在重放时稳定。

```sh
scripts/finance-strategies report --last 60
scripts/finance-strategies report --trace "$TRACE"
```

按时间正序查看最近 1 至 1000 条或指定追踪号。`warmed/required` 是预热进度，`missing` 是缺值数，`entry/exit` 按声明顺序用 `+`、`-`、`?` 表示成立、未成立、缺值。`target` 区分无目标、零目标和多头，`attempt` 为本机执行尝试结果，`probe` 单列同一信号下最近一次空闲探测，`order` 区分无账本、无记录、阻断、未确认、未变化、未送出、撤单、部分及全部成交。`lag_ms` 仅对跟随帧有意义。首次启动被拒或仅运行过对账时，可能只存在订单表。探测和执行尝试都标为 `unobserved`，仍单独核对订单。空闲探测的终止错误记录在 `probe`，不会改写原有尝试。收盘跳过和委托使用计划与信号时间去重，不依赖回放文件位置。`inconsistent_ledger` 或 `ledger_clock` 表示账本内部矛盾或时间戳异常，应保留原库并停机核对。先定位预热、缺口和风险原因，再比对执行与账本；`no_ledger` 或 `unobserved` 都不能证明未曾送单。分享前复核摘要，不外发原始 SQLite、配置、路径、价格、账户、策略正文或凭据。

## 多虚拟子账户绑定与安全换绑

当多个经过核验固定的策略版本绑定到同一实体账户下的不同虚拟子账户运行时，委托聚合、风控拦截、换绑与对账遵循 [多虚拟子账户委托协调与联合对账](subaccount-execution.md)：

- 新建策略绑定与策略目录同步默认保持 `signal_only`（`execution_enabled = False`），只记录 `signal_hypothetical` 目标观察而不向适配器发单，进程重启或网关重连绝不自动开启委托。
- 每个虚拟子账户仅基于自身内部有效持仓计算整股目标差额；同一周期内若两套子策略对同一标的产生一买一卖的反向冲突，协调器统一以 `"opposite_direction_conflict_deferred"` 暂缓，禁止内部虚拟对敲或跨子账户卖股；同向合规意图聚合成单笔父委托，部分成交按整股比例分摊，佣金与规费按分币/亚分精确守恒分摊。
- 切换子账户已绑定的策略版本必须通过安全换绑状态机先暂停旧绑定新单（`pausing_old_binding`），待在途未结委托全部结清后由操作人显式指定 `retain_legacy` 或 `transfer_to_new_binding` 交接余仓，原样保留当日已消耗的订单次数与买入额度，并推进信号水位以防止重放换绑前的旧时间戳信号。
