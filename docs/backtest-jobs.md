# 异步回测作业

finance-api 默认监听 127.0.0.1:8081，写入口由本机 web 调用。盒子部署保持 loopback 绑定，远程提交由 web 验证写入令牌。先按[源码构建](build.md)准备策略运行环境，从 finance 仓库根在两个终端分别运行下列进程，指向同一已挂载的数据根。

```bash
source /home/box/fertile/env.sh
export FERTILE_DATA_ROOT=/home/box/fertile/data
cargo run --locked -p finance-api
# 另一个终端同样加载 env.sh 并设置 FERTILE_DATA_ROOT
scripts/finance-backtest-worker
```

当前白名单包含锁定上游的 DemoStrategy，其唯一支持的标的是 6EH4.XCME。随源码交付的 CSV 覆盖 2024-01-01 UTC 23:01 至 23:09，允许任意两个其中的整分钟端点，开始须早于结束。引擎实际按请求区间运行。策略没有可调参数，提交空对象。没有覆盖、参数错误、请求超过 8 KiB、缺少幂等键均返回 422。价格与 PnL 使用精确数值，HTTP 摘要的 pnl 为十进制字符串。

worker 在提交成功状态前按 `BacktestSummary` 核对标识、带时区时间及纳秒级先后顺序、无符号计数、十进制 PnL 和报告容器，拒绝缺失或未知字段。异常结果以 `failed` / `invalid_result` 结束，不发布复盘。详情与默认列表读取历史摘要时还会解码完整报告，损坏的摘要只使该条返回相同的失败状态和空摘要，原记录不变。`include_summary=false` 仍直接返回存储状态，不加载或验证摘要。

```bash
curl -i -X POST http://127.0.0.1:8081/api/v1/backtests \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: k1' \
  -d '{"strategy":"DemoStrategy","instrument":"6EH4.XCME","start":"2024-01-01T23:02:00Z","end":"2024-01-01T23:06:00Z","params":{}}'
# 用上面 202 响应的整数 id 替换 1
curl http://127.0.0.1:8081/api/v1/backtests/1
curl 'http://127.0.0.1:8081/api/v1/backtests?limit=20'
```

同一键和相同的规范化请求返回同一个 id。复用键提交不同参数返回 409。待执行与执行中合计最多 128 个作业，达到上限返回 429。按 id 升序分页，limit 范围 1～100。将 next_cursor 原样作为下次的 cursor，空值表示该页为末页。

API 首先读取已提交的幂等键。已有作业的请求、绑定版本和 ID 保持不变，重试可直接核对，无须取得 SQLite 写锁或再次固定回放文件。若没有找到记录，API 在取得写锁后再次查询同一个键，避免并发提交重复入队。容量检查、版本绑定、回放快照与新作业在同一事务内提交。数据库被独占时，读操作仍可能等待。

查询可加 `visibility=legacy`，仅分页读取公开的 `DemoStrategy` 和 `SmaCrossover` 作业。API 首次打开队列或 worker 启动时，现有建表脚本自动从旧记录的 `request.strategy` 建立 `jobs_legacy_id` 部分索引。后续查询在索引上按 ID 范围读取至多 `limit + 1` 条。升级保留作业表和请求格式，旧版 API 与 worker 可继续读写同一队列。[查询参数](api.md#回测列表分页)

## 配置策略作业

`StrategyBundle` 作业使用 [F2 编译器](strategy-bundle.md) 统一处理文件和登记版本，将编译计划和回放快照关联到同一队列记录。worker 用 Nautilus `BacktestEngine` 模拟 USD 权益交易，账户模式默认是 `cash`。配置策略可在 `spec.portfolio` 显式选择 `margin` 并提供完整保证金规则。提交和查询见 [HTTP 接口](api.md#配置策略提交与结果)。

配置作业与实时决策共用收盘指标、配方和目标生成。在回测中，模拟成交更新的组合状态作为下一次收盘求值的输入。保证金口径与空头分配只用于配置回测。实时决策使用显式的只读现金组合快照，并持久化配方目标。会话输入格式见 [实时决策接口](decision-process.md#配置策略会话输入)。

配置作业需要同一 finance 构建的 `finance-strategy`。worker 通过本地管道调用 `evaluate-indicators`，运维可用 `FINANCE_STRATEGY_BIN` 指定可执行文件的绝对路径，默认从 `PATH` 查找。历史已完成的作业保留原报告与求值器版本。新运行按 F6 的声明精度求值，核对 `run_manifest.indicator_evaluator` 后再比较历史结果。

### 本地回放数据

在既有数据根的 `finance-state/backtests/strategy-inputs/<bars_ref>/<universe_ref>.json` 发布受信任的回放文件。单文件上限 32 MiB，路径中的两个引用来自已编译的版本化数据和股票池 ID。文件由运维或研究侧从已审查的本地数据生成，使用原子替换发布。测试数据可用 [合成生成器](../tests/config_strategy_replay_fixture.py) 写入独立临时根。默认使用三个每会话上涨一美元的标的，并分别在入场和退出的执行会话设置一条晚到 bar。`--target-weights` 生成另一组固定价格序列，让前三名的次序在回测中变化，用于核对 Top-N 截断、等权名义金额和调仓。

输入目录、目录文件和回放文件使用实体路径。如果单个路径组件含后缀超过 255 字节，使用 `~` 加原始引用的 SHA-256 小写十六进制，再拼接原后缀。API 在入队时核对快照元数据，worker 校验完整记录、覆盖区间和原始字节哈希。

| 回放字段 | 约定 |
| --- | --- |
| `schema` | `fertile.finance/strategy-replay/v1` |
| `bars_ref`、`universe_ref`、`calendar`、`currency`、`timeframe`、`price_basis` | 必须匹配编译计划。运行口径为 XNYS、USD、`1d` 与 `raw_split_free_reviewed`。 |
| `review_bars_allowed` | 可选布尔值。数据发布方核实日线允许本地研究和鉴权后的私有工作台展示后填写 `true`。缺省或 `false` 时，复盘接口将日线标为 `source_not_allowed`。字段随原始回放字节一同固定并核对哈希。 |
| `first_session`、`last_session` | 数据声明覆盖的首尾交易日，使用 `YYYY-MM-DD`。运行区间所含实际会话须落在覆盖内。 |
| `instruments` | 声明 USD XNYS 现金权益标的，使用 `AAA.XNYS` 形式，最小价格单位一分，整股成交。 |
| `membership` | 按生效交易日提供 `{date, first_available_ts, members}`。成分在该会话开盘前或开盘时可用，沿用至下一份点时成分。 |
| `bars` | 每个标的和交易日最多一条，含 `instrument_id`、`date` 和 `first_available_ts`。`open`、`high`、`low`、`close` 用正的精确美元字符串，`volume` 用非负整股字符串。 |

`first_available_ts` 使用 UTC Unix 纳秒数字字符串。按 XNYS 日历检查会话早收盘、假日与夏令时。只使用在对应交易日收盘时已经可用的闭合 bar，晚到记录计入数据血缘和缺口。预热使用请求区间之前的闭合会话。历史会话不足时作业以 `insufficient_history` 结束，指标历史遇到成分中断或缺 bar 时从连续数据重新建立。运行器先逐标的求值因子的 `depends_on`。上游任一依赖缺值时，下游因子也缺值，依赖该值的新增风险被阻止，结果记录 `missing_factor`。缺失执行价时记录延期，保留减仓意图，并在下一次合格决策时重新评估加仓。持有期在首次确认成交后开始。

可选的 `strategy-inputs/catalog.json` 为受信任的本地编译目录，补充 F2 的示例 ID。顶层 `universes` 和 `bars` 分别列出元数据。两类条目都有 `id`、`calendar`、`currency`、`asset`、`available_at`。股票池另有 `point_in_time`，日线另有 `timeframe`、`price_basis`。用 `cash_equity` 表示资产类别。股票池和日线的可用性分别设为 `session_open` 与 `session_close`。同类 ID 不得重复；实际快照独立按两个引用发布。

### 组合裁决与归因

入场/出场配方只在空仓时按入场条件建仓，按退出条件或持有期减仓。目标权重配方按登记的排序因子生成等权目标，同分按稳定标的 ID 处理。`allocator.top_n` 选择最高因子值建多仓，保证金作业的 `allocator.bottom_n_short` 选择最低因子值建空仓。信号使用当日闭合数据，模拟成交最早发生在下一交易日收盘。过滤器阻止新增风险，组合先处理全局风控和减仓，再分配加仓预算。套用 `exit_first` 与 `same_session_reentry` 策略时，退出优先级高于同一决策的入场。

每个配方按 `budget_weight` 分配初始资金并独立维护虚拟现金和持仓，余量保留在组合现金。现金账户执行裁决采用以下确定性步骤。

1. 固定当次有执行价的减仓。按 `priority` 从小到大逐级处理加仓。同一级先按预算比例和收盘价分配，在各配方内沿用申请金额的比例，然后取整股，余量按标的 ID、配方 ID 分配。每一级完成后固定其接受股数，后续级别只可使用剩余容量。
2. 对试算数量重新按标的撮合。相反意图按收盘价内撮，内撮份额也按优先级及同级预算比例分配。同级整股余量按配方 ID 分配。外部净额按滑点报价成交。每一侧的外部手续费按实际累计整股和报价计算，按分四舍五入。各级承担加入该级数量后增加的费用，同级按外部成交量分摊，分币余量按配方 ID 分配。
3. 核对预计子账现金和扣除实际外部成本后的现金、净值及敞口上限。现金不足时先按外部报价收紧当级的试算，费用造成的不足按候选整股重新计算实际净单手续费。风控超限时收紧当级的估值额度，并复核可保留的内撮份额。每次调整重新结算，高优先级已确认的股数不参与裁剪。
4. 当级得到可执行结果后，移除试算限额，按标的 ID、配方 ID 依次复核有缺口的意图。每次固定其余股数并检查原申请量。在内撮范围内，先根据买方现金及随该笔买入增加的敞口找出整股上界，再对该数量复核所有持仓。外部增量按候选整股重算实际净单手续费和风控。单笔订单按实际分币手续费求最大可负担整股。此步骤允许收回其他子账裁剪后释放的内撮份额。裁决是逐级的局部算法，不追求跨配方、跨标的的全局最优。

比例分配使用精确分数。若本级没有会耗尽的共享限额，每笔申请直接取自身各项上限的最小值。有竞争时，分配器按配方满足全部申请和各限额用尽的先后处理。每笔申请的速率为配方预算乘以申请股数，再除以该配方的申请总市值。单个配方可把完成时刻归一为 1。某笔申请停止增长后，只更新与它相关的限额，其他申请保持原速率。同一时刻耗尽多个限额时，保留声明顺序中第一个原因。完成全部申请的标的不标记受限。

例如，同一配方申请 A、B、C 各 10 股，单价均为 1，A 上限 1、B 上限 3、总上限 9。A 达到 1 股后停止，B 达到 3 股后停止，C 可继续到 5 股。存在零股时，先扣除本级全部向下取整的整股成本，再按固定顺序逐笔检查能否增配 1 股。下一优先级使用实际扣减后的余额。

同级合并单的分币手续费可能使相邻股数的可行性反转。外部净买入先用扣费后的敞口限定搜索上界。撮合份额固定时，按分币分摊发生变化的费用比率区间搜索，使用精确整数计数找出满足子账现金的最大股数。撮合份额变化时，在现金和敞口上界内按股数从大到小试算。每次加试都使用对应的净额和实际手续费。若加试一股和三股可行，两股和四股因同级子账多分到一分手续费而失败，复核接受三股。

| 场景 | 确定性结果 |
| --- | --- |
| 权益 $1.00，单标的上限 50%。优先级 1 申请 50 股 AAA，收盘和成交均为 $0.01。优先级 2 申请 1 股 BBB，收盘 $0.10，外部买价 $0.11。 | AAA 成交 50 股。若加入 BBB，扣除滑点后的权益为 $0.99，原 AAA 持仓将超过上限。BBB 被拒，记录 `portfolio_asset_limit`。 |
| 同级 A、B 的预算各 45%，分别申请 10 股和 8 股 AAA。AAA 和 BBB 均收盘 $10，外部卖价 $2、买价 $18，手续费为零。已有卖方退出 10 股 AAA。A 有 $100，B 卖 8 股 BBB 得 $16，其余子账现金为零。 | B 可内撮 1 股。复核时 A 可接住余下的 9 股。AAA 全量内撮，只有 BBB 对外卖出 8 股。A、B、AAA 卖方现金分别为 $10、$6、$100。 |
| 子账现金 $1.00，收盘 $0.50、外部买价 $1.00，手续费 40 bps，申请 2 股。 | 两股费用为 $0.01。一股的费用舍入为 $0.00，实付 $1.00，接受 1 股并记录 `sleeve_cash`。 |

引擎向 Nautilus 提交最终外部净额。无执行价的持仓继续等待，必要减仓优先执行，仍超限的留仓由随后收盘决策纳入风控减仓。对裁剪或拒绝的买入，归因固定其余最终股数，加试第一股未获分配的数量，重新撮合并计算实际费用、现金和敞口。现金不足记为 `sleeve_cash`，随后检查敞口约束。加试仍满足约束时记为 `allocation_order`，表示该股未在逐级裁决和单次顺序复核中分配。`strategy_report` 将原因与请求量、接受量、内外部成交、费用及子账变化关联，并记录组合现金、估值和覆盖。

### 保证金和模拟流动性

选用 `margin` 时，`spec.portfolio.margin` 要求初始保证金比例、维持保证金比例、融资年费率、借券年费率和总杠杆上限。保证金作业按 `budget_weight` 分配组合总敞口额度，以子账带符号持仓的绝对市值核对敞口。模拟账户按外部净持仓检查权益及保证金。融资和借券成本统一计入组合的剩余现金，跨子账抵销后的实际空头才产生借券成本。`risk.long_only_cash` 仍限制显式配置了该组件的子账。初始保证金或杠杆上限导致的裁剪分别记为 `insufficient_initial_margin` 或 `max_leverage_exceeded`。低于维持保证金要求时作业以 `margin_maintenance_breach` 失败。[账户与保证金](portfolio-backtest.md#账户与保证金) · [策略格式](strategy-bundle.md#保证金策略配置)

保证金作业将同标的内撮后的外部净额限制在执行会话日线的实际整股成交量以内。现金作业可通过 `spec.execution.enforce_volume` 启用同一上限。受限意图可成交部分整股，`insufficient_volume` 归因中的 `requested_quantity`、`accepted_quantity` 和 `unfilled_quantity` 按子账意图统计。`strategy_report.volume_audit` 按标的统计外部净额，记录请求股数、日线容量允许的股数 `volume_limit`、实际成交和最终未成交股数。配置执行继续使用固定 `slippage_bps` 与分币舍入，`run_manifest.costs.market_impact_model` 为 `none`。

成交量裁剪后，执行器按实际可成交的卖出量重新核算买入资金。若买入仍有成交量余量，但子账现金已不足，最终归因记为 `sleeve_cash`。复盘同时保留买入下一股的现金缺口 `cash_shortfall` 和当日成交量上限 `available_volume`。只有成交量限制成交时才记为 `insufficient_volume`。

### 快照固定与恢复

入队事务按 SHA-256 固定快照原始字节，并按哈希复用同一份数据。`jobs.sqlite3` 中新增的 `strategy_backtest_versions` 保存版本绑定和编译输入元数据，`strategy_backtest_snapshots` 保存经过固定的快照字节。worker 只从队列关联读取快照，校验哈希后运行；同一作业的恢复尝试使用首次入队的数据。运维备份队列时须包含这些表。修改发布文件后，新提交按当前文件固定快照。

成功结果 `run_manifest` 记录规范化方案和组件、Nautilus 版本和源码提交、请求区间、预热、复权口径、日历与时区、费用及滑点、可用性规则、回放字节与每标的数据分区及成分哈希。`run_manifest.account` 记录账户类型和所用保证金参数，`run_manifest.liquidity_model` 记录成交量口径。`strategy_report.pnl_as_of` 标明用于 PnL 的最后完整估值日期，`strategy_report.margin_carry` 分项记录融资利息和借券成本。查询摘要可用 `gaps` 排查缺口，可用 manifest 核对口径、版本与数据。隔离复验见 [运行手册](../RUNBOOK.md#隔离验收配置策略作业)。

### 审计后的复盘证据

成功作业保留版本化的 `fertile.finance/backtest-review/v1` 复盘证据。证据沿用入队时固定的账户和价格口径。逐会话净值包含空估值，水下回撤用运行峰值计算为非正百分数。`SmaCrossover` 的预热日显示空净值；配置策略从请求区间首个会话开始返回序列。这两种 HTTP 作业当前均未配置基准，`benchmark_reason` 为 `not_configured`。旧作业保留既有报告，复盘查询返回 `legacy_job`。

成交流水记录通过 Nautilus 审计的外部净额。配置策略同一笔外部订单的配方来源列在 `decision.claims`，含该子账的绝对目标股数、申请和接受股数、原信号日期、当时实际求值的指标及可得的合格排序名次。申请和成交量为非负数量，目标为空头时可为负。合并订单里没有单一配方口径的字段为空。信号收盘价为 `signal_close_price`，用于模拟滑点定价的执行日收盘价为 `close_price`。数值以十进制字符串传输，缺失证据使用 `null`。

被削减和被阻止的记录保留每次执行检查的原因，包括延期、撤销和区间结束仍待执行的意图。`available_volume` 是记录到的日线可成交上限。`sleeve_cash` 的 `cash_shortfall` 使用引擎在核对第一股未获分配数量时已观测到的同一子账现金缺口。未留存可归属差额的裁决填 `null`。`margin_mark_unavailable` 和 `margin_maintenance_breach` 属于终止作业的错误，显示在作业状态中。

有许可的配置作业保留实际输入的日线，包括用于预热的已闭合会话，按标的和会话查询。回放缺失及晚到的日线维持原始缺口。衍生曲线、逐笔证据与可发布日线随成功作业一起写入持久队列。访问方式见 [接口](api.md#配置策略提交与结果)。

## worker 运行与恢复

队列和已完成的摘要存于数据根的 `finance-state/backtests/jobs.sqlite3`。API 要求数据根以下的队列目录和数据库使用实体路径。SQLite 的唯一键与 IMMEDIATE 事务使并发提交、去重和容量检查不可分割。worker 使用启动它的源码构建 Python 环境执行 `python -m fertile_finance.backtest_job`。每次尝试在独立临时目录生成结果，worker 在同一事务内提交最终摘要和 `succeeded` 状态。失败保留 `failed` 或 `timed_out` 状态与错误代码。

API 的队列初始化与 worker 启动共用[结构检查](../sql/backtest-queue-ready.sql)和[升级脚本](../sql/backtest-queue.sql)。先在当前连接检查所需表和索引是否存在，已有完整队列跳过建表操作。旧库或恢复的副本缺少对象时，在一次 `BEGIN IMMEDIATE` 事务内补齐全部对象。升级出错会关闭连接并回滚本次创建的所有对象，修复存储问题后可重新打开。只读的 worker 状态查询仍不会初始化或迁移队列。增删表或索引时要同步结构检查，并运行 `queue_probe_requires_each_explicit_table_and_index`。

使用 `POST /api/v1/backtests/{id}/cancel` 取消排队或运行中的回测。取消事务保留作业 ID 与幂等键，终态用 `failed / job_cancelled` 表示。若完成事务先提交，取消返回冲突。运行中取消时，API 先提交取消状态，保留该次租约。此时引擎可能仍在运行。worker 终止引擎进程组、清理临时目录后，才提交租约删除。取消优先时不发布作业摘要或复盘。取消后的作业保留在列表中，重试原提交仍返回原作业 ID。使用 `GET /api/v1/backtests/worker-status` 核对排队和运行计数。已取消的作业不计入运行租约统计。[HTTP 契约](api.md#第二批策略回测与研究契约)

worker 异常中断时，由恢复流程在租约缺失或到期且执行锁已释放后清理。恢复检查从运行中的作业、过期租约和遗留执行文件定位候选。没有租约的历史取消作业仅在仍有执行锁文件或该次运行目录时进入清理，清理后保留取消终态。没有待恢复作业时，worker 不获取队列写锁。

同一宿主的多个 worker 可共用本地 SQLite 队列。领取时在同一写事务内递增尝试号、置为 `running` 并建立租约。只有持有作业锁且尝试号匹配的 worker 才能续租或提交结果。引擎子进程及其为配置作业启动的指标子进程继承同一作业锁。指标进程的两个管道都设为非阻塞后才能接收请求。任一管道初始化失败时，引擎会终止并等待子进程退出，再关闭管道并上报错误。在 Linux 上，指标子进程随引擎退出而终止，并持锁到自身退出。租约到期后，持锁者仍可完成同一次尝试。其他 worker 需等旧作业的执行进程全部释放该锁后才能恢复。共享数据根须位于支持 SQLite 和 `flock` 锁语义的本地文件系统。

worker 在打开和升级队列之前先取得 `worker.lock` 共享锁，持有到数据库关闭。若回滚后旧执行进程仍持有排队作业的锁，worker 保留该行的尝试号与原租约，按 ID 继续领取后面可以独占的作业。旧锁释放后，下一次领取从队首重新检查。遇到文件访问或数据库错误会报告失败，不能据此认定作业锁空闲。

多个在途作业共用一次取消查询，按作业 ID 和尝试号匹配，最终提交仍在写事务中复核。恢复按文件对应的 ID 分批核对无租约的终态记录，在写事务内重新检查租约和锁后统一清理对应尝试的临时目录。清理失败会回滚队列变更，下次恢复可继续清理。引擎启动失败时，worker 清理临时目录后才发布 `launch_failed`。若清理也失败，worker 报 `backtest launch cleanup failed` 并非零退出，保留原尝试和租约，按中断恢复。引擎异常退出时只读取诊断日志尾部最多 2048 字节，日志不可用时仍保留 `engine_failed` 终态。

遇到 SQLite `SQLITE_BUSY` 或其扩展错误码时，worker 记录 `backtest queue busy, retrying`，回到轮询。单次队列锁等待上限为 25 毫秒，轮询间隔约 100 毫秒。队列打开、领取、续租、恢复和结果提交均可在下一轮重试。锁冲突不会自动增加尝试号。其他数据库或文件错误仍按故障处理。配置作业的引擎读取固定快照时，若一次 5 秒读等待后仍繁忙，会关闭读连接并重试原摘要对应的快照。引擎仍受作业超时约束。

收到停机信号后不再领取新作业。等待写锁时收到信号会放弃领取。写入租约后、提交前收到信号也会回滚，保留原尝试号。领取事务已进入提交且提交成功的作业属于在途任务，常规停机排空，隔离停机不再启动新的引擎。领取回滚可留下未加锁的 `lease-<id>.lock`，下次领取会复用同一文件。文件存在不代表任务已被占用，运行中不要手工删除。

每轮先检查所有本地进程，再逐个提交终态。写入繁忙时仍核对已提交的取消状态。独占锁阻碍读取时，本地超时和隔离停机继续生效，取消在恢复可读后核对。worker 在事务外解析结果，用 `BEGIN EXCLUSIVE` 提前取得提交所需的锁。默认回滚日志模式下，旧读事务或其他写入会在清理前阻止这一步。此时保留执行锁、临时目录和已解析的结果，到期仍尝试续租，下一轮只重试提交。持续占锁也会阻止续租，持有执行锁的原尝试仍受保护。

取得锁后，worker 复核尝试号、状态、租约与执行锁，在事务内写入终态和复盘、删除租约行。提交前清理本次 `run-<id>-<attempt>-*`，再次核对锁的路径和文件身份，再把 `lease-<id>.lock` 原子改名为 `publishing-<id>.lock`。本地文件系统须支持 Linux `renameat2(RENAME_NOREPLACE)`。目标已存在时禁止覆盖，改名后在提交前和删除前分别核对文件身份。提交重试遇到同一个过渡锁时直接复用。同一文件上的排他锁保持有效，提交成功后才移除过渡文件并关闭描述符。其他连接看到 worker 提交的成功、失败或超时时，本次目录和活动租约文件名都已清理。默认日志模式下读请求可能短暂等待，已有 WAL 队列的读者仍可读取旧快照。worker 不切换日志模式。

提交前清理报错会回滚队列写入。若进程在清理后、提交前中断，临时目录可能已不存在，未提交的摘要和复盘不会发布。重启时按数据库中的租约和尝试号恢复，领取与恢复都检查过渡文件上的锁。若在提交后中断，恢复流程等锁释放后移除过渡文件，旧版遗留的临时目录仅按匹配尝试清理，保留已提交记录。两种锁文件同时存在或锁文件被替换时，worker 报错停止。保留原件排查异常写入，勿手工删除锁或重排作业。

`FINANCE_WORKER_LEASE_SECONDS` 或 `--lease-seconds` 设租约时长，默认 15 秒，范围 1～3600 秒，按时长的三分之一续租。`FINANCE_WORKER_CONCURRENCY` 按进程配置，默认 1，范围 1～16。`FINANCE_JOB_TIMEOUT_SECONDS` 默认 600，范围 1～3600。`FINANCE_JOB_MEMORY_MB` 默认 8192，范围 128～65536，限制 Linux 执行进程的虚拟地址空间。超时时 worker 终止执行进程组。SIGTERM 后停止领取任务，继续持有在途租约至作业完成或超时。隔离模式停机时立即终止仍在运行的引擎。两种模式都等待未提交终态成功写入，进程守护器的优雅退出宽限应覆盖单作业超时及写入等待。若持续出现争用，请检查长事务和磁盘负载，保留锁文件和队列原件。

首次启用时先排空并停止旧版 worker，确认整包已包含[总仓备份工具的过渡锁保护](https://github.com/viramoon/fertile/issues/142#issuecomment-7963064601)，再启动新版。备份的本地与远端暂存均须排除 `*.lock`，恢复前须能同时检查 `lease-*.lock` 和 `publishing-*.lock`，任何一种仍被持有都要拒绝恢复。回退时先停新提交，由新版完成恢复、对账和排空，确认没有在途租约、存活的执行子进程或 `publishing-*.lock` 后，停止新版 worker 再回退整包。旧版 worker 和备份工具无法识别过渡锁，两版 worker 不可混跑，旧工具不可抢先恢复。

启动时自动创建 `job_leases`，已有请求和终态记录继续使用原格式。队列升级时剩余的旧版 `running` 作业按中断恢复。租约过期且锁释放后，首次中断重排一次，第二次中断转 `failed`，错误为 `worker_lost_twice`。使用 GET 详情核对 `status`、`attempt`、`summary`、`error`。长期处于 `running` 时先核对 worker 与其引擎子进程的存活、进度及终止状态，保留数据库和锁文件以便自动恢复。

如需清理历史记录，先停止 API 和 worker，确认没有 queued、running 的作业，用 sqlite3 的 .backup 备份至受保护路径。按已确认的保留截止日期在事务中仅删除终态的旧记录，运行 PRAGMA integrity_check 后再启服务。被删除记录的幂等键将释放，不应清理仍在客户端重试窗口内的作业。

在隔离环境复验崩溃恢复，先 cargo build --locked -p finance-api，设置 FINANCE_API_BIN 为构建出的二进制绝对路径，运行 python3 scripts/test-job-recovery.py。该脚本对临时数据根和独立端口发真实 curl，验证去重、SIGKILL 后子进程回收、一轮重入、终态摘要以及真实超时。FINANCE_DRILL_PORT 可固定演练端口，运行前须确保未被服务占用。

## 隔离运行官方历史作业

使用 `python -m fertile_finance.isolated_historical_job --help` 查看一次性运行入口。按 [运行手册](../RUNBOOK.md#隔离验收官方历史作业) 指定已构建的 finance-api、独立数据根和已导入标的的独立研究根。两个根须为已存在、互不包含的绝对目录，路径组件使用实体目录。API 和 worker 共用本次调用的数据路径，队列位于数据根的 `finance-state/backtests/jobs.sqlite3`。运行器直接使用本机环回的 finance-api，从同一源码构建的 Python 环境启动 worker。服务配置只影响本次进程，部署环境文件、web 和 PostgreSQL 不参与。

运行器提交 `SmaCrossover` 后轮询官方作业终态，把响应 JSON 写到标准输出。失败或超时返回非零状态，保留专用队列供诊断。结束或中断时回收本次启动的进程并释放端口。结果与 [HTTP 契约](api.md#历史回测与提交确认) 一致。

官方作业不使用 FRED，运行器无需 FRED 序列 ID、`cosd` 或 `coed`。2024 年示例的 `DGS10` 和本次截止 2026-09-30 的 Ken French 日频均供归档与研究。验收无需导入或扩展这些归档。四窗口按标的实际净值和交易日覆盖判定，Sharpe 使用 `rf=0`。单独归档 DGS10 的流程见 [可选扩展 FRED 归档以对齐 SPY 样本](../RUNBOOK.md#可选扩展-fred-归档以对齐-spy-样本)。

在允许本机环回监听的环境中，用构造的日线 fixture 验证真实 HTTP 提交、终态和端口释放。测试自动创建临时数据根和研究根，并使用空闲的高位端口。

```sh
FINANCE_API_BIN=/absolute/path/to/target/debug/finance-api PYTHONPATH=python \
  "$FINANCE_PYTHON" -B tests/isolated_historical_job_drill.py -v
```
