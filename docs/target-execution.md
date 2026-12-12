# 目标仓位执行

[决策进程](decision-process.md)仍只生成目标。使用同一个绝对路径 `FERTILE_DATA_ROOT`，另行启动 `scripts/finance-execute` 选择执行方式。第一版提供本机命令行，未开放 HTTP 下单接口或实盘资金交易。

| 需要的结果 | 操作 | 持仓依据 |
| --- | --- | --- |
| 只看目标 | 仅运行 `scripts/finance-decision` | 回放输入 |
| 内部模拟 | `scripts/finance-execute` 或显式加 `--mode simulate` | 独立模拟账本，从零仓位开始 |
| IBKR 模拟账户成交 | 配好专用 Gateway 后运行 `scripts/finance-execute --mode paper --policy "$HOME/paper-policy.json"` | 该模拟账户当前的整股净持仓 |

两个执行模式都默认单次运行。`--follow` 每秒检查一次新断点。成功时输出模式、断点字节位置和本次委托数。错误会打印简短代码并停止。日线信号在收盘后产生，Paper 请安排到下一常规交易时段再运行，并核对信号有效期。进程遇到休市会退出。

## 输入与模拟

每个数据根使用一个策略计划和一个已核准的输入源。使用升级后的决策进程提交新帧。旧断点之前的记录不会自动补写。组合策略对同一标的的配方目标按带符号股数相加。显式零表示清仓，未列出的标的保持原仓。组合策略下一帧的现金和配方持仓仍由输入提供方更新，执行结果不会自动写回回放文件。

内部模拟只需要 Python 标准库。它按断点顺序在每根信号对应的收盘价模拟整股差额成交，按标的记账。价格缺失且需要成交时停止。账本中股数与差额的绝对值最大为 2⁶³ − 1，超限时仅停止执行，决策库仍保存精确目标。这一模式用于核对目标和仓位变化。要评估滑点、费用、现金约束和收益，请使用[回测作业](backtest-jobs.md)。

## 配置 IBKR Paper

1. 使用隔离的本机 IB Gateway，登录专用的单一 Paper 账户，确认其允许 Paper API 下单并具备实时顶档行情权限。执行器只连接 `127.0.0.1:4002`。既有 [finance-ib 采集 Gateway](integrations/ib.md) 保持只读。两者监听地址冲突时应隔离到不同主机或网络命名空间。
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

## 对账与恢复

决策库和账本均在 `$FERTILE_DATA_ROOT/finance-state/decisions/`。在 `simulate.sqlite3` 或按账号摘要隔离的 `paper-*.sqlite3` 中只读查询执行记录。

```sql
SELECT replay_offset, instrument, previous, target, delta, price, status, filled, ref
FROM executions ORDER BY replay_offset DESC, instrument;
```

`delta` 带方向，`filled` 为成交绝对股数，`price` 在模拟时记录模型成交价，在 Paper 时记录委托限价。实际成交价和费用请核对券商成交记录。

提交前以计划、标的与信号时间生成稳定的 `orderRef`，先持久化 `pending`。重启时先查未结订单和券商已完成订单。结果不明、回报不唯一或合约、方向、数量不符时停止。出现 `order_unconfirmed` 时应保留账本，在 Gateway 中按引用核实订单及成交，禁止删除记录绕过检查。部分成交或取消触发 `incomplete_fill`，保留已成交数量，同一信号不会自动补单。新信号按券商最新持仓重新计算。多标的可能只有一部分执行成功。

[执行边界与验证](adr/ADR-0107-paper-execution.md)
