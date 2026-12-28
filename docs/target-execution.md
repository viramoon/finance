# 目标仓位执行

v2 的 `plan_sha256` 必须是已核验模板的本机绑定摘要。只在授权合约表中保留绑定的唯一交易目标。参考角色、更多交易合约及原模板摘要均不能用于扩大权限。重新分配任何参考或切换回测记录都会改变摘要，须重新审阅并固定。

执行账本首次启动 v2 跟随后会锁定完整计划。若账本中已有其他计划的执行记录或绑定标记，会在网关预检和跟随前报 `plan_changed`。不同计划的字节偏移不能比较，禁止在同一个窗口热切。原绑定正常恢复须保留原输入、决策、执行账本和会话审批。

切换流程如下。

1. 在原窗口对账，检查未决订单、成交、未平头寸、费用及当日累计额度。结果不明、未平仓或尚在同一交易日时不切换。
2. 全部旧读写进程停止后，将原会话的完整输入、决策库和账户执行库（含 SQLite 辅助文件）、原绑定及许可证明作为一套私有档案保存。保留访问权限和备份限制，用旧的决策库核对旧订单。
3. 下一交易日再用单独窗口复核原账户预算、唯一合约和新的绑定摘要，核验数据与空仓，运行预检。禁止清空账本重置同一日额度、同时开两个写入端或只替换决策库。

[PaperStrategy 分钟计划](paper-strategies.md)依赖已停用的 IB 股票采集，当前不要新启分钟跟随。复核旧会话时须核对同步记录、同账户日内买入次数与金额预算。到达预算、持仓估值上限时拒绝买入并继续跟随，减仓仍需接受单笔和报价检查。收盘前的主动零目标不能保证成交。

[决策进程](decision-process.md)仍只生成目标。使用同一个绝对路径 `FERTILE_DATA_ROOT`，另行启动 `scripts/finance-execute` 选择执行方式。该命令仅支持本地模拟和 Paper。独立的 [Live 通道](#独立-live-执行) 由本机管理员显式授权。finance-api 没有 HTTP 下单接口。

| 需要的结果 | 操作 | 持仓依据 |
| --- | --- | --- |
| 只看目标 | 仅运行 `scripts/finance-decision` | 回放输入 |
| 内部模拟 | `scripts/finance-execute` 或显式加 `--mode simulate` | 独立模拟账本，从零仓位开始 |
| IBKR 模拟账户成交 | 配好专用 Gateway 后运行 `scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json" --quote-file "$HOME/equity-grant.json"` | 该模拟账户当前的整股净持仓 |

两个执行模式都默认单次运行。`--follow` 每秒检查一次新断点。成功时输出模式、断点字节位置和本次委托数。错误会打印简短代码并停止。默认遇到休市退出。Paper 跟随可为收盘策略选择 `--wait-for-open`，或为 IB 分钟策略选择 `--intraday`，两者互斥。首次部署先做下文零委托检查。

## 输入与模拟

每个数据根使用一个策略计划和一个已核准的输入源。组合策略按[收盘快照应用敞口约束](decision-process.md#本机输出)，再对同一标的的配方目标按整股数相加。显式零表示清仓，未列出的标的保持原仓。下一帧的现金和配方持仓仍由输入提供方更新，执行结果不会自动写回回放文件。

组合敞口上限按输入中的现金、持仓和当时的收盘价计算。执行端按自身持仓与该目标的差额操作。执行时标的价格和实际持仓可能变化，目标也不预估之后的成交量、费用或滑点。使用前核对快照、实际持仓和独立的执行限额。

升级或回退先停止执行进程。更新决策和执行两端后，在启用执行前核对计划与账本。新版执行器仅消费偏移、计划和版本匹配的组合帧，先对账已预约但结果未知的操作。旧版写入的目标保留供核对，重启不会把旧记录转为可执行。新旧写者交替运行时也只消费符合条件的帧。若须重放旧组合，在独立数据根用新版决策程序和已核准输入重建，单独核对既有委托，避免重复执行。旧版执行器无法识别这些限制，回退后保持它停用。SMA 沿用已有决策表和执行规则。

组合执行按本轮所需的断点范围读取有效版本登记，核对每帧全部目标的有序摘要，包括跨页行。登记仍在而目标全部丢失时也会核对摘要，防止跳过只含一条清仓指令的帧。无目标的正常会话不写登记。若存在空帧登记，其摘要须为零字节输入的 SHA-256。其他计划的登记仍跳过。同一断点混入其他计划的目标，或原始决策与登记计划一致但全部目标被改成其他计划时，按帧损坏处理。

目标缺失、额外插入或摘要不符时以 `inconsistent_bundle_frame` 停止。Paper 先对账已有预约，再完整检查最新帧，检查通过前不提交新委托。收盘价模拟保留损坏帧之前已提交的记录，回滚本帧，不继续处理后续帧。请停用执行，核对原始输入、决策库及执行账本的恢复点，从一致的备份恢复决策库后重启。保留原账本，避免重复执行。若连登记也已丢失，执行器无法将其与旧版未登记的帧区分，恢复时仍须核查备份。

内部模拟只需要 Python 标准库。它按断点顺序在每根信号对应的收盘价模拟整股差额成交，按标的记账。价格缺失且需要成交时停止。账本中股数与差额的绝对值最大为 2⁶³ − 1，超限时仅停止执行，决策库仍保存精确目标。这一模式用于核对目标和仓位变化。要评估滑点、费用、现金约束和收益，请使用[回测作业](backtest-jobs.md)。

每轮收盘价模拟固定本轮开始时的断点，分批读取已提交目标。读取完成后释放决策库游标，再执行模拟和账本写入。每帧使用一个账本事务，即使一帧横跨多批读取也只提交一次。失败时已提交的前帧保留，重启从失败帧重新处理。运行期间新提交的帧留给下一轮。

## 分开选择行情和执行场所

执行层将每条指令表示为场所、标的、该场所的原持仓和目标持仓。`Market.book` 只按标的取双边报价，并提供提交前复核。执行适配器 `Venue.execute` 接收指令和报价。模拟器和 Paper 共用此入口。合约编号、最小变动价位、交易时段和持仓核验归交易侧。

| 执行场所 | 默认取价 | 指定外部行情文件 |
| --- | --- | --- |
| 本地或命名模拟场所 | 逐帧按模型收盘价成交 | 仅最新断点，按买一卖一模拟全额成交 |
| IBKR Paper | 本机 EQUS.MINI 的 mbp-1 | 指定本机非展示许可文件，未获准则停止 |

```sh
scripts/finance-execute --venue venue_a --quote-source feed_a --quote-file "$HOME/feed-a.json"
scripts/finance-execute --venue venue_b --quote-source feed_b --quote-file "$HOME/feed-b.json"
scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json" --quote-source equs-mini --quote-file "$HOME/equity-grant.json" --probe SYN.XNYS
```

`--venue` 为小写字母开头、最多 32 位的小写字母、数字和下划线。默认模拟场所为 `local`。命名场所各自使用 `simulate-venue-<名称>.sqlite3`，外部行情模拟再加 `-book` 后缀。同名场所切换外部报价源时延续原有持仓。Paper 始终按账户分账，切换行情源不会重复发单。多场所分别运行，各自维护委托和持仓。跨场所配对交易、部分成交对冲与原子提交尚未实现。

仅模拟场所可指定独立快照。外部行情由获准的数据提供方写入本机私有目录。两个报价参数必须同时指定。生产方以原子替换方式发布不超过 1 MiB 的常规 JSON 文件。下方仅示意字段，`observed_ns` 需填写行情真实观测时间的 UTC 纳秒字符串。

```json
{
  "source": "feed_a",
  "quotes": {
    "SYN.XNYS": {
      "realtime": true,
      "observed_ns": "123",
      "bid": "9.99", "ask": "10.01",
      "bid_size": "12", "ask_size": "15"
    }
  }
}
```

文件名使用绝对路径，禁止符号链接。价格及数量为正十进制字符串。发布方标识必须与命令行匹配。仅信任已审核的本地行情生产方，执行器无法通过文件独立验证上游权限。时间超前、超过 3 秒、延迟行情、盘口倒挂或提交前观测发生变化都会停止，禁止自动切换来源。模拟全额成交只校验两侧有量，不推算冲击成本。

## 本机报价许可

生产机持有者须先核验 EQUS.MINI 自动决策的非展示使用许可，未确认时保持关闭。两个执行命令的 `--quote-source` 默认为 `equs-mini`。探测或执行时通过 `--quote-file` 传入私有 0600 许可文件的绝对路径。以下是格式示例，只有核验后才可将授权设为真。

```json
{"directory":"/private/market-radar","schema":"mbp-1","license":"synthetic","version":"v1","non_display_execution":false}
```

目录指向同用户的 `databento-l1.sock` 所在目录，许可标识与版本须匹配发布者。传入 `tbbo`、错配、授权变更、无连接或陈旧报价均停止。缺文件为 `quote_not_authorized`，无可用值为 `local_quote_unavailable`。用 `--check` 验证离线设置后按上例做只读探测。用 `--probe` 时先核对账户配置、计划绑定及未决委托，再校验本机报价许可。缺少许可时在连接 Gateway 前停止。仅对账不需要行情，不读取报价许可文件。冻结的旧通道保留供显式回滚，须主动指定 `--quote-source ibkr-frozen` 并省略许可文件，Paper 客户端默认为 94，Live 只读连接为 4001 客户端 96。不得自动回滚。兼容旧程序的内部 Python 调用若直接传入 `market=None` 仍表示旧通道，服务请使用上述命令入口。详见 [ADR-0300](adr/ADR-0300-private-pretrade-quotes.md)。

## 配置 IBKR Paper

1. 使用隔离的本机 IB Gateway，登录专用的单一 Paper 账户，确认其允许 Paper API 下单。股票报价须单独核对本地非展示用途。既有 [finance-ib 采集 Gateway](integrations/ib.md) 保持只读。同机使用独立的可写 Paper 实例时，仅在执行进程设置 `IB_PAPER_GATEWAY_ADDRESS=127.0.0.1:4003`。未设置时沿用 `127.0.0.1:4002`，与同端口只读网关需分开网络命名空间。只接受这两个回环端点，失败不会切换。通用 `IB_GATEWAY_ADDRESS` 必须未设置或是 `127.0.0.1:4002`。
2. 在仓库根目录用独立环境安装锁定的 SDK。由私有环境注入 `IB_ALLOWED_ACCOUNT`，仅接受 DU 后跟数字的模拟账号。凭据只在 Gateway 使用，账号及登录信息均勿写入仓库或聊天。保持单进程独占此账户，勿并行手工交易或从其它数据根下单。
3. 核对计划、合约、行情许可和风险限额，保存私有策略文件，权限设为 0600。每次启动都需显式指定 Paper 和策略文件。

```sh
python3.12 -m venv "$HOME/finance-paper"
"$HOME/finance-paper/bin/python" -m pip install -r scripts/requirements-paper.txt
export FINANCE_EXECUTION_PYTHON="$HOME/finance-paper/bin/python"
export IB_ACCOUNT_MODE=paper
export IB_PAPER_GATEWAY_ADDRESS=127.0.0.1:4003
export IB_TRADER_CLIENT_ID=93 IB_QUOTE_CLIENT_ID=94
scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json" --check
```

下列配置只演示字段。哈希、标的和合约号为合成示例。用已审核计划的哈希和在 IBKR 独立核对过的合约号替换它们。SMA 使用 `content_sha256`，组合使用完整编译计划的规范 JSON 哈希。两者都可与 `execution_targets.plan_sha256` 交叉核对。

```json
{
  "plan_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "contracts": {"SYN.XNYS": 37},
  "max_shares": 50,
  "max_order_usd": "1000.00",
  "max_deviation_bps": 100,
  "max_signal_age_seconds": 120
}
```

- Paper 仅检查最新已提交断点。该帧无目标时不补发旧帧。检查信号已可用且未过期，最长有效期为 96 小时。切换模式不会复制内部持仓。
- 仅支持 USD、`STK` 股票和 ETF，使用 SMART 路由。必须核对合约号、代码、币种、类型及主上市地。`XNYS` / `NYSE` 对应 NYSE，`XNAS` / `NASDAQ` 对应 NASDAQ，`ARCX` / `ARCA` 对应 ARCA。计划、授权表和输入保持同一个后缀，不自动改名。白名单最多 100 项，标的与合约号一一对应。账户清单须与指定账户完全一致，发现未结订单时暂停。
- 按目标减当前持仓计算差额，先卖后买。只做多，当前股数、目标股数及单笔股数都须符合 `max_shares`。每笔限价金额不超过 `max_order_usd`，该项使用十进制字符串。上限按单笔计算，未设置组合总额限制。
- 买入取卖一，卖出取买一。仅接受实时、双边有量、最近 3 秒内收到的报价。限价须符合市场最小变动单位。相对信号收盘价的限价偏差与买卖价差均受 `max_deviation_bps` 限制，最多 1000 基点。仅在合约常规交易时段发送 IOC 限价单，未成交部分即时取消。
- 显式回退到冻结的 IBKR 行情时，买卖两侧的价格和数量分别记录接收时刻。提交前四项都须在有效期内，且与取价时的观测一致。只更新价格不能延长数量的有效期。出现 `quote_changed` 时停止，核对下文所述账本状态后再运行。行情订阅保留至该笔复核完成，在下一次取价或断开前取消。

## 成交分析与追踪

可独立启用[账户与成交对账](accounts.md)，用真实执行和佣金回报补充此处的委托账本。账户接口不会接管待确认订单。按试跑决策追踪号可串联行情、指标、风控、执行和成交核验，拒单与等待原因仍保留在原始试跑证据中。

## 对账与恢复

若决策断点落后于账本最新执行记录，模拟与 Paper 均以 `checkpoint_regressed` 停止。请核查决策库和账本的恢复来源，勿删除账本重试。Paper 先核对未决委托，再检查断点。若连接期间或提交前发现新断点，Paper 以 `superseded` 停止，已提交的委托仍需按下文对账。使用外部行情的模拟也会在提交该帧前复核断点，发现变化时整帧回滚。确认最新信号后可重新运行。

决策库和账本均在 `$FERTILE_DATA_ROOT/finance-state/decisions/`。在 `simulate.sqlite3` 或按账号摘要隔离的 `paper-*.sqlite3` 中只读查询执行记录。

执行账本使用本机 SQLite WAL 和 `synchronous=FULL`。首次升级请先关闭其他账本连接。只读查询能保留一致快照，长时间持有读事务会延迟日志回收。请将账本放在支持 SQLite 共享内存和文件锁的本地文件系统。运行时使用 SQLite 在线备份，勿单独复制主文件或手工清理 `-wal`、`-shm` 伴随文件。进程意外退出后原地重启，由 SQLite 恢复已提交的记录。

```sql
SELECT replay_offset, instrument, previous, target, delta, price, status, filled, ref
FROM executions ORDER BY replay_offset DESC, instrument;
```

`delta` 带方向，`filled` 为成交绝对股数，`price` 在模拟时记录模型成交价，在 Paper 时记录委托限价。实际成交价和费用请核对券商成交记录。

Paper 按计划、标的与信号时间生成稳定的 `orderRef`。首次校验通过后持久化 `pending`，写盘期间交易会话仍可接收持仓和连接状态回调。调用 SDK 发送前再次核对决策断点、信号可用时间和有效期、原始报价及其时效，以及账户和连接状态、未结委托、持仓、合约、交易时段、最小变动单位和订单号。复核报价后再读决策断点。取得交易会话锁并完成会话检查后，在调用发送前，还会按当前时间复核信号和报价是否有效，无需持锁读取文件或数据库。外部文件、决策库、行情和交易会话无法原子提交，最后一次复核后仍可能发生变化。请保留账户独占和只追加的决策数据。

| 停止位置 | 账本状态 | 重启时的处理 |
| --- | --- | --- |
| 预约前校验失败 | 无该笔预约 | 条件恢复后可重新校验当前信号。 |
| 已预约，发送前复核失败 | `not_sent`，`filled=0` | 已确认未调用发送。保留原目标、差额、限价和引用。同一信号不自动重发，新信号按最新持仓重新计算。 |
| SDK 已调用但结果未知，或进程中断、未发送标记无法落盘 | `pending` | 先核对未结订单和券商已完成订单。结果不明、回报不唯一或合约、方向、数量不符时停止，不自动重发。 |

仅在对账完成且确有仓位差额时才向选定的行情源取价。行情源不可用时仍能完成历史委托对账。出现 `order_unconfirmed` 时应保留账本，在 Gateway 中按引用核实订单及成交，禁止删除记录绕过检查。部分成交或取消触发 `incomplete_fill`，保留已成交数量，同一信号不会自动补单。多标的可能只有一部分执行成功。

Paper 重启时先核对所有 `pending`，再检查最新帧。对该帧已处理的每笔减仓，按计划、标的和信号时间生成的引用查询账本，即使回放的字节偏移不同也能识别同一信号。只有收到明确终态且成交股数等于减仓股数才算完成。减仓取消后未全部成交、部分成交或确认未发送时，执行器仍可处理该帧其余减仓和不变仓位，遇到新增仓位则在取价前以 `incomplete_reduction` 停止。若只有已处理的目标，返回零笔。不会重发旧委托。

例如，同一帧要求卖出 A 的 10 股并买入 B 的 10 股。A 成交 3 股后取消，首次执行以 `incomplete_fill` 停止。重启该帧不会补卖 A 或买入 B。请核对账本、成交与实际持仓。后续新信号按最新目标和实际持仓重新计算差额，仍先卖后买。若下一信号仍要求 A 清仓且实际剩余 7 股，则按 7 股减仓。这项保护只检查当前帧对应的减仓引用，未改变内部模拟规则或增加跨帧组合限额。

[执行边界与验证](adr/ADR-0107-paper-execution.md)

## 首次试跑与零委托检查

`finance-execute` 使用专用操作系统用户的本地私有目录。策略文件必须是该用户所有、单硬链接、权限 0600 的常规文件，使用未经过符号链接的绝对路径。账户标识只通过该用户的执行进程环境注入。不要把交易环境复制进服务管理器的通用运行环境。不同用户名和 Paper 登录的行情共享与并发登录限制需在 IBKR 账户端核实。配置不同端口不能解决同一用户名被踢下线的问题。

使用分钟多因子方案时，还要在独立的执行授权 JSON 对象中设置两个字段，例如 `"max_session_buys": 8` 和 `"max_session_buy_usd": "1000.00"`。数值仅为格式示例，需按账户、股数和可接受的试跑范围另行审批。先固定版本并核对摘要，再执行预检。若出现 `stale_quote`，检查本机时钟、报价生产时间和进程启动耗时。高负载下冷启动可能耗尽三秒窗口。预先检查 SDK 并使用持续更新的行情源，禁止改写报价时间绕过检查。

对固定版和角色版分钟策略，`--check` 和 `--probe` 都要显式附加 `--minute-plan "$MINUTE_PLAN"`。该变量是本次经审批的 `pin` 或 `bind` 输出文件的绝对路径，必须指向数据根外的独立副本。不能将缓存对象本身当作所选文件。新窗口还没有决策库时也会检查本机核验记录、规范字节、计划摘要、限额及目标。两版的显式预检均要求授权合约表仅含所选计划的交易目标，不能增加其他合约供探测。模板、未在本机固定的草稿、换过参考的另一份计划或缺少本机固定记录都会被拒绝。此参数不能与跟随或仅对账合用。

只有返回 `minute_plan=verified` 才核对了本次指定的文件。为兼容 SMA 和组合，省略参数时保留原探测入口。此时 `cache_only` 表示仅按策略摘要核验了缓存，`not_checked` 表示没有核验分钟计划。两种结果都不得作为所选分钟文件的通过凭据。`approved` 仅为执行白名单中的合约数量。跟随时会独立核对决策与账本。

先核对 `IB_ALLOWED_ACCOUNT`、`FERTILE_DATA_ROOT`、计划摘要和一一对应的合约号。以下三条命令都不调用提交接口。每次只选一条，线上探测将占用交易客户端并读取指定行情。

| 参数 | 实际检查 | 不能证明 |
| --- | --- | --- |
| `--check` | 离线检查 Paper 环境、独立端口、不同客户端 ID、私有策略、SDK 版本和本地未决记录 | Gateway 身份、写权限、报价与成交 |
| `--probe SPY.ARCA` | 盘中只读核对唯一受管账户、未结委托、白名单持仓、该合约、时段、最小变动、双边价量和价差 | API 可以发单、足额成交或信号对应策略计划 |
| `--reconcile-only` | 仅在停掉跟随进程后使用。独占原账本，只核对未决引用，必要时更新本地终态 | 未返回记录已撤销、最新目标已执行 |

`--probe` 需要标的已在策略文件内。附带和正式执行一样的本机报价授权参数。探测结果中的 `order_permission` 始终为 `unverified`。只读会话也可能通过。请在专用 Paper 登录里确认 API 写权限。未决结果无法唯一确认时保持停机，核对券商成交和取消记录。IB 的已完成订单查询窗口有限，不保证跨日返回。不要删除账本、换数据根或改订单引用绕过保护。

### 两种跟随方式

盘中跟随只接受可核验的实时分钟输入。曾用历史窗口预热的决策库，即使旧版 `trial_frames` 标成实时，也会在提交委托前以 `live_minute_required` 停止。离线回放和实时 Paper 分开使用决策库，保留预热记录和检查点。

当前版本停用股票和 ETF 的 IB 采集，依赖[专用分钟输入](decision-process.md#专用-paper-分钟输入)的 `--intraday` 跟随缺少实时上游。不要启动这条链或用其他数据源替换其输入。已有任务仍需按原计划、许可、账本和账户核验未决委托与余仓。

旧 `--intraday` 任务要求信号有效期不超过 180 秒。提交前复核决策仍在跟随，心跳不超过 45 秒。仅认可连续同源、按分钟对齐的 `ibkr` / `underlying` / `bars.1m` 收盘柱，游标包含同一采集目录 UUID、审批计划和收盘时间。本地格式校验无法独立认证数据来源。须使用受保护的 `finance-paper-feed` 和实际获授权的输入。收盘柱正常参与计算。券商返回当天已休市且本次尚未写入账本时，记录 `closed_skip`，此断点不跨日重发。它不自动平仓、不保证隔夜无仓位。旧版输入或过期目标会停机。

独立日线策略仍需先完成上述零委托检查，核对账户、风控和单独审批的[决策输入](decision-process.md)。**下列命令有权发出 Paper 委托**。

```sh
scripts/finance-execute --mode paper --policy "$HOME/session-policy.json" \
  --quote-file "$HOME/equity-grant.json" --follow --wait-for-open --verify-every 300
```

`--wait-for-open` 适合日线策略。单独准备日线策略文件，例如将 `max_signal_age_seconds` 设为 `86400`，需覆盖下一个开盘时段。IB 明确标注当天休市或当前在已知有效时段之外，且本轮尚未写入账本时，约每 60 秒重新核对当前最新目标。跨周末和节假日需要独立评估有效期，上限 96 小时。超过即停止。临时断线、日程缺失、减仓未完成或结果不明不能按休市处理。

两种模式均可选择 `--verify-every 60` 至 `3600` 秒。未指定时空闲期间不主动探测，无法用于连续连接验收。每轮核对单账户、未结订单和白名单持仓。只有已处理断点上的空闲只读探测遇到临时传输中断时才进入重连，等 60 秒再探测。恢复前不推进执行断点。已进入执行、核对未决、报价异常或账户变更时仍停止。停止后请检查故障原因，避免用无条件重启循环启动下单进程。

### 证据与迁移

`paper-<摘要>.sqlite3` 保留 `trial_heartbeat`、本机账本随机标识与策略配置摘要、`trial_attempts`。空闲心跳约 15 秒一次。只读核验、休市等待、跳过、检查成功、断线和停机分开记录。未发单可能源于预热、仓位不变、同信号去重、策略拦截或只读探测。按引用及 `filled` 与 `abs(delta)` 的关系核定最终结果。SDK 的缺值哨兵不能当作盘口数量或真实订单号。重复同内容回报可接受，矛盾的回报需停机核对。

IBKR 的 [Paper 说明](https://www.interactivebrokers.com/campus/glossary-terms/paper-trading-account/) 与 [TWS API 委托文档](https://www.interactivebrokers.com/docs/tws-api/doc/orders/place-order) 说明了共用 API 与模拟成交的边界。可迁移策略、信号校验和订单状态机。Paper 撮合基于顶档，队列位置、深度、冲击、复杂单和真实清算需另验。原 Paper 入口始终拒绝 Live 写入，切换账户变量不会开放实盘。期权、VIX 期货和多腿委托均不在执行范围内。雷达、0DTE、异常单与推断方向分别验收，均不会绕过审批计划直接发单。

## 独立 Live 执行

**本入口可能产生真实订单，尚未接入券商验证。** 默认不启动。禁止把它写入开机任务。需要专属交易账户、可值守的独立执行会话及核准限额。SDK 沿用 `scripts/requirements-paper.txt` 中的精确版本。受管行情网关必须保持只读。请在外部完成身份验证和双重认证，登录密码不交给执行器。

| 进程 | 账户与连接 | 能力 |
| --- | --- | --- |
| 行情及账户采集 | 受管回环端口 4001 或 4002 | 保持只读 |
| `finance-execute` | 本地或独立 Paper | 内部模拟或模拟委托，拒绝 Live |
| `finance-execute-live` | Live 单账户，报价用本机顶档，委托 4004 客户端 95 | 日内美股与 ETF 整股 IOC 限价单 |

- 要求 `FERTILE_MARKET_SOURCE=ib`、`IB_ACCOUNT_MODE=live`、专用 `IB_ALLOWED_ACCOUNT`（U 加数字）和 `IB_LIVE_GATEWAY_ADDRESS=127.0.0.1:4004`。拒绝 Paper 地址变量。交易连接检查券商回传的唯一账户。不要在其他主机、数据根或客户端并行操作同一账户。
- 使用固定、经过本机缓存核验且匹配历史回测的 v2 分钟绑定。拒绝合成和未匹配记录。该标记来自策略证据，不能代替交易审查。要求唯一目标、合约号、最大股数、单笔金额、报价偏差、不超过 180 秒的信号有效期、日内买入次数和金额上限。必须先核对价格、时段、行情权限、持仓和挂单，确保同一目录的决策心跳新鲜。
- 在专用环境用 `scripts/finance-execute-live --policy "$POLICY" --minute-plan "$PLAN" --check` 做离线检查。把 `--check` 改成 `--probe` 并提供本机报价授权文件会连接交易会话，只读核查，不能证明下单权限。两者都不会发单。
- 只有独立的 `--follow` 消费主机管理员授权。父进程在私有管道发送一条新鲜的账户、计划和限额摘要确认，保持写端打开。授权最长 8 小时，检查墙钟和单调时钟。授权前的目标不执行。读端检测到关闭、额外输入、过期或会话错误时停止，持久化预留后在发送前再次检查。管道管理同一服务用户下的进程生命周期，服务用户及本机私有目录必须可信。
- 单账户账本为 `finance-state/decisions/live-<摘要>.sqlite3`。保留账本、决策与原始批准文件。未决、失联或意外重启时停止并在券商端核对。经人工确认后可使用同一环境的 `scripts/finance-execute-live --policy "$POLICY" --reconcile-only` 对账，禁止自动重发。撤销授权不能收回已送达订单，也不负责撤单或平仓。回退先停止写入并复核券商记录，再回到只读运行。

## 虚拟子账户双层下单前风控与三级停发新单围栏

协调器按标的分别保留估值与观测时间。下单前复核持仓估值和信号时效，复读同一标的的双边价量与时间。无报价、报价变动或已过期时停发该笔新单，释放尚未发送的预留。用 `test_subaccount_coordinator_and_reconcile` 的离线替身核验。

在单实体账户划分多虚拟子账户的场景下，领域账本 [domain/subaccount_ledger.py](../python/fertile_finance/domain/subaccount_ledger.py) 与持久化风控引擎 [runtime/subaccount_risk.py](../python/fertile_finance/runtime/subaccount_risk.py) 在委托发往场所适配器前提供精确十进制的双层拦截与隔离能力（多子账户同标的净额协调器与 HTTP 管理面由后续阶段独立承接，当前 `finance-api` 仍无 HTTP 下单接口）：

- **研究权重至精确整股目标转换守卫**：研究模型输出的浮点、张量或文本权重必须先经 `convert_research_weights_to_targets` 校验有限性（拒绝 `NaN`、`Inf`）、单标的上下界、总敞口/净敞口权重上限与最小交易手数（`lot_size`），按保守向零取整转换为精确 `Decimal` 权重与 `int` 整股目标意图；进入账本与风控引擎后，所有金额、价格、数量、预留与阈值一律拒绝 `float`。
- **版本化父子双层风控档案与严格支配规则**：实体（父）与虚拟子账户（子）分别绑定带规范 JSON SHA-256 `digest` 的不可变 `RiskProfile`（支持上线前无副作用预览、绑定与版本切换），包含 `max_order_notional`、`max_symbol_notional` / `max_symbol_weight`、`max_gross_exposure`、`max_daily_buy_notional`、`max_daily_orders`、`max_daily_loss`、`max_drawdown_bps`、`max_quote_age_ns`、`max_signal_age_ns` 及 `emergency_disabled`。其中 `max_drawdown_bps` 基于实体与子账户各自的**实际已实现损益加实时盯市（MTM）权益峰值**计算，不以模型 K 线收盘曲线代替。绑定或调整子风控档案时，任何放宽父实体上限或超过子账户 `allocated_capital` 的阈值一律按 `parent_child_dominance_violation` 拒绝。
- **SQLite 原子并发预检、预留与审计**：本机 SQLite（`WAL` + `synchronous=FULL`、`BEGIN IMMEDIATE`）持久化实体与子账户分配、绑定关系（默认 `execution_enabled = False`，进程重启或网关重连绝不自动开启执行，Live 仍需显式短期内存授权）、发送前落盘的在途订单预留 `tracking_id` 以及不可变 `risk_audit_log`（完整记录输入快照、父子规则 `version + digest`、`allowed/blocked` 与机器可读原因码）。并发信号在子层与父层同时汇总“当前持仓 + 未结挂单 + 在途预留 + 本笔候选单”做原子校验，防止多子账户并发委托之和击穿父实体总上限。
- **持久化三级 `stop_new_orders` 围栏与故障作用域隔离**：支持 `sub_account`、`entity`、`global` 三级“停发新单”围栏，落盘记录 `operator`、`reason` 与 `triggered_at_ns`。触发后立即阻断对应作用域的新委托预留，不静默撤单或强平既有仓位，并显式返回当前未结挂单与剩余持仓快照供人工核查。当某一作用域缺少授权、报价/持仓估值陈旧、出现对账不一致或存在未确认的 `external_unassigned` 外部手工成交时，仅冻结该受影响作用域（如 Live 未授权时委托数为 `0`），其余合规账户与 Paper/模拟通道继续独立运行。离线合成验收运行 `PYTHONPATH=python python3 -B -m unittest discover -s tests -p "test_subaccount_ledger_and_risk.py" -v`。

## Web3 跨账号执行门禁

[Web3ExecutionGate](../python/fertile_finance/runtime/web3_execution_gate.py) 供独立的本地执行进程调用。它与 IBKR 的 CLI 授权、受管行情和只读账户进程分离，未接入 HTTP 下单。账本、汇率与两档保证金规则见[账户说明](accounts.md)。实际接入按以下顺序处理。

1. 在本机私有目录创建门禁，单进程独占该执行账本。SQLite 使用 0600 常规文件、WAL、FULL 同步与立即写事务。一个槽位固定绑定一个组和一份产品规格，拒绝热换环境、成员或风控档案。组内全部槽位必须同环境。不同组的同市场委托在一个门禁中统一做自成交检查。
2. 调用 `register_group` 登记组和成员。simulate、testnet、paper、live 首次登记及每次冷启动均为 `execution_enabled = False`。重启保留未决预留、成交去重记录、权益峰值和三级围栏。内存持仓须从成交、资金费与账户快照重建并对账，不能只凭预留推断成交。状态未明时保持关闭，不自动重发。确认后逐一调用 `set_slot_execution_enabled` 和 `set_group_execution_enabled`，传入操作人、原因与 UTC 纳秒。任一成员未开，整组返回 `execution_disabled`。
3. 报价或定时事件调用 `preflight` 更新组级美元盯市峰值。下单前按类型调用 `reserve_maker_quotes`、`reserve_hedge_leg` 或 `reserve_paired_legs`。每次校验在途剩余量、单向成交的可能敞口、双腿基币配平、报价年龄、保证金、回撤、汇率和同市场交叉挂单。任一腿失败时整批无新增预留，结果和风控摘要追加到 `web3_risk_audit_log`。本地预留原子性只覆盖 SQLite，场所成交可能异步且不完整。
4. 出现 `reduce_only_warning` 后拒绝扩大任一槽位的指令。触及减仓线时使用等基币数量的双边减仓意图，分别核对成交，不跨账户提币或划转。按订单与成交标识调用 `record_fill`，部分成交只扣实成量，乱序或矛盾回报须停机核查。只在已确认取消、拒绝或确定未发送时用 `release` 解除余量。
5. 调用 `stop_new_orders(scope, target_id, operator, reason, now_ns)` 持久化停发。scope 为 `slot`、`group` 或 `global`，全局目标用 `*`。返回该范围所有相关组需撤的未决指令，调用方仍需发撤单并等回执。停发不强平，撤单无需开单授权。排除故障并核对余额、挂单与持仓后才人工调用 `clear_stop_new_orders`，解除一个范围不会清除其他围栏，也不会开启执行。
