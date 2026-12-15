# 目标仓位执行

[决策进程](decision-process.md)仍只生成目标。使用同一个绝对路径 `FERTILE_DATA_ROOT`，另行启动 `scripts/finance-execute` 选择执行方式。第一版提供本机命令行，未开放 HTTP 下单接口或实盘资金交易。

| 需要的结果 | 操作 | 持仓依据 |
| --- | --- | --- |
| 只看目标 | 仅运行 `scripts/finance-decision` | 回放输入 |
| 内部模拟 | `scripts/finance-execute` 或显式加 `--mode simulate` | 独立模拟账本，从零仓位开始 |
| IBKR 模拟账户成交 | 配好专用 Gateway 后运行 `scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json"` | 该模拟账户当前的整股净持仓 |

两个执行模式都默认单次运行。`--follow` 每秒检查一次新断点。成功时输出模式、断点字节位置和本次委托数。错误会打印简短代码并停止。日线信号在收盘后产生，Paper 请安排到下一常规交易时段再运行，并核对信号有效期。进程遇到休市会退出。

## 输入与模拟

每个数据根使用一个策略计划和一个已核准的输入源。组合策略按[收盘快照应用敞口约束](decision-process.md#本机输出)，再对同一标的的配方目标按整股数相加。显式零表示清仓，未列出的标的保持原仓。下一帧的现金和配方持仓仍由输入提供方更新，执行结果不会自动写回回放文件。

组合敞口上限按输入中的现金、持仓和当时的收盘价计算。执行端按自身持仓与该目标的差额操作。执行时标的价格和实际持仓可能变化，目标也不预估之后的成交量、费用或滑点。使用前核对快照、实际持仓和独立的执行限额。

升级或回退先停止执行进程。更新决策和执行两端后，在启用执行前核对计划与账本。新版执行器仅消费偏移、计划和版本匹配的组合帧，先对账已预约但结果未知的操作。旧版写入的目标保留供核对，重启不会把旧记录转为可执行。新旧写者交替运行时也只消费符合条件的帧。若须重放旧组合，在独立数据根用新版决策程序和已核准输入重建，单独核对既有委托，避免重复执行。旧版执行器无法识别这些限制，回退后保持它停用。SMA 沿用已有决策表和执行规则。

组合目标的完整性校验覆盖整个断点，包括跨页的目标。发现行摘要不一致时以 `inconsistent_bundle_frame` 停止。Paper 在提交前读完整帧，模拟账本回滚该帧，已提交的前帧不受影响。先核对恢复点及原始输入，再恢复一致的决策库。

内部模拟只需要 Python 标准库。它按断点顺序在每根信号对应的收盘价模拟整股差额成交，按标的记账。价格缺失且需要成交时停止。账本中股数与差额的绝对值最大为 2⁶³ − 1，超限时仅停止执行，决策库仍保存精确目标。这一模式用于核对目标和仓位变化。要评估滑点、费用、现金约束和收益，请使用[回测作业](backtest-jobs.md)。

每轮收盘价模拟固定本轮开始时的断点，分批读取已提交目标。读取完成后释放决策库游标，再执行模拟和账本写入。每帧使用一个账本事务，即使一帧横跨多批读取也只提交一次。失败时已提交的前帧保留，重启从失败帧重新处理。运行期间新提交的帧留给下一轮。

## 分开选择行情和执行场所

执行层将每条指令表示为场所、标的、该场所的原持仓和目标持仓。`Market.book` 只按标的取双边报价，并提供提交前复核。执行适配器 `Venue.execute` 接收指令和报价。模拟器和 Paper 共用此入口。合约编号、最小变动价位、交易时段和持仓核验归交易侧。

| 执行场所 | 默认取价 | 指定外部行情文件 |
| --- | --- | --- |
| 本地或命名模拟场所 | 逐帧按模型收盘价成交 | 仅最新断点，按买一卖一模拟全额成交 |
| IBKR Paper | 独立行情客户端，`IB_QUOTE_CLIENT_ID` 默认 94 | 只启动交易客户端，无需 IBKR 顶档订阅 |

```sh
scripts/finance-execute --venue venue_a --quote-source feed_a --quote-file "$HOME/feed-a.json"
scripts/finance-execute --venue venue_b --quote-source feed_b --quote-file "$HOME/feed-b.json"
scripts/finance-execute --mode paper --venue ibkr --policy "$HOME/paper-policy.json" --quote-source feed_a --quote-file "$HOME/feed-a.json"
```

`--venue` 为小写字母开头、最多 32 位的小写字母、数字和下划线。默认模拟场所为 `local`。命名场所各自使用 `simulate-venue-<名称>.sqlite3`，外部行情模拟再加 `-book` 后缀。同名场所切换外部报价源时延续原有持仓。Paper 始终按账户分账，切换行情源不会重复发单。多场所分别运行，各自维护委托和持仓。跨场所配对交易、部分成交对冲与原子提交尚未实现。

外部行情由获准的数据提供方写入本机私有目录。两个报价参数必须同时指定。生产方以原子替换方式发布不超过 1 MiB 的常规 JSON 文件。下方仅示意字段，`observed_ns` 需填写行情真实观测时间的 UTC 纳秒字符串。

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

## 配置 IBKR Paper

1. 使用隔离的本机 IB Gateway，登录专用的单一 Paper 账户，确认其允许 Paper API 下单。使用默认 IBKR 行情时还需要实时顶档权限。执行器只连接 `127.0.0.1:4002`。既有 [finance-ib 采集 Gateway](integrations/ib.md) 保持只读。两者监听地址冲突时应隔离到不同主机或网络命名空间。
2. 在仓库根目录用独立环境安装锁定的 SDK。由私有环境注入 `IB_ALLOWED_ACCOUNT`，仅接受 DU 后跟数字的模拟账号。凭据只在 Gateway 使用，账号及登录信息均勿写入仓库或聊天。保持单进程独占此账户，勿并行手工交易或从其它数据根下单。
3. 核对计划、合约、行情许可和风险限额，保存私有策略文件，权限设为 0600。每次启动都需显式指定 Paper 和策略文件。

```sh
python3.12 -m venv "$HOME/finance-paper"
"$HOME/finance-paper/bin/python" -m pip install -r scripts/requirements-paper.txt
export FINANCE_EXECUTION_PYTHON="$HOME/finance-paper/bin/python"
export IB_ACCOUNT_MODE=paper
export IB_TRADER_CLIENT_ID=93
scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json"
```

下列配置只演示字段。哈希、标的和合约号为合成示例。用已审核计划的哈希和在 IBKR 独立核对过的合约号替换它们。SMA 使用 `content_sha256`，组合使用完整编译计划的规范 JSON 哈希。两者都可与 `execution_targets.plan_sha256` 交叉核对。

```json
{
  "plan_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "contracts": {"SYN.XNYS": 37},
  "max_shares": 50,
  "max_order_usd": "1000.00",
  "max_deviation_bps": 100,
  "max_signal_age_seconds": 86400
}
```

- Paper 仅检查最新已提交断点。该帧无目标时不补发旧帧。检查信号已可用且未过期，最长有效期为 96 小时。切换模式不会复制内部持仓。
- 仅支持 NYSE 主上市的 USD 股票合约，使用 SMART 路由。白名单最多 100 项，标的与合约号一一对应。账户清单须与指定账户完全一致，发现未结订单时暂停。
- 按目标减当前持仓计算差额，先卖后买。只做多，当前股数、目标股数及单笔股数都须符合 `max_shares`。每笔限价金额不超过 `max_order_usd`，该项使用十进制字符串。上限按单笔计算，未设置组合总额限制。
- 买入取卖一，卖出取买一。仅接受实时、双边有量、最近 3 秒内收到的报价。限价须符合市场最小变动单位。相对信号收盘价的限价偏差与买卖价差均受 `max_deviation_bps` 限制，最多 1000 基点。仅在合约常规交易时段发送 IOC 限价单，未成交部分即时取消。
- 使用 IBKR 行情时，买卖两侧的价格和数量分别记录接收时刻。提交前四项都须在有效期内，且与取价时的观测一致。只更新价格不能延长数量的有效期。出现 `quote_changed` 时停止，核对下文所述账本状态后再运行。行情订阅保留至该笔复核完成，在下一次取价或断开前取消。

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

[执行边界与验证](adr/ADR-0107-paper-execution.md)
