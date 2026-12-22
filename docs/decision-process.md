# 实时决策进程与共享策略求值

[PaperStrategy 分钟计划](paper-strategies.md)复用 F1 收盘柱输入。跟随模式只接受本机已同步核验的规范文件，按交易日重建因子与独立子策略状态。在 `minute_decisions` 保存本机证据，`trial_frames.input_kind` 为 `ib_strategy`。这类决策不经旧 SMA 查询接口发布。

`scripts/finance-decision` 按编译计划读本地闭合行情，生成单标的或组合策略目标。该进程独立于采集、API 和回测 worker。启动器默认调用 `python3`，可用 `FINANCE_PYTHON` 指定解释器。SMA 模式使用 Python 标准库。`StrategyBundle` 模式使用现有源码构建 Python 环境的 Nautilus 行情类型和 XNYS 日历，以及同一构建的 `finance-strategy`。准备计划和回放文件的读权限，以及决策目录的写权限。进程入口、停止与恢复方式见 [运行手册](../RUNBOOK.md#实时决策与并行回测)。

## 共享求值接口

`fertile_finance.strategy_evaluation` 接收已编译计划和依序到达的 `ClosedBar`。记录标的、UTC 收盘纳秒和 `Decimal` 收盘价。`open_evaluator` 默认使用 CPU 后端，也接受实现 `EvaluationBackend.open(plan)` 的替身。每次打开建立独立状态。`Evaluator.evaluate(bar)` 在预热期间返回空，之后返回该 bar 对应的 `Decision`，含标的、时间和 `Decimal` 目标股数。

单标的计划版本是 `fertile.finance/sma-crossover-plan/v1`。`finance-strategy compile-legacy-sma` 复用历史回测的标的与参数规则。要求现有 XNYS 股票或 ETF 格式、`2 ≤ fast_period < slow_period ≤ 250`、`1 ≤ shares ≤ 1000`。计划含 `instrument_id`、`strategy`、`plan_version`、`parameters` 和 `content_sha256`。哈希覆盖其余字段的按键排序、紧凑 UTF-8 JSON。回测从现有 `SmaCrossover` 作业参数构造同一版本的计划。

SMA CPU 求值器用两个有限窗口比较收盘均线，窗口和以 27 位小数的定点整数保存，比较时使用交叉相乘。收到第 `slow_period` 根闭合 bar 时开始输出，快线严格高于慢线时目标为配置股数，其余为零。回测适配器依原有规则在下一会话使用目标做模拟成交。上游 `DemoStrategy` 仍用于源码构建示例。

`finance-strategy compile` 生成 `fertile.finance/strategy-plan/v1` 配置计划。`StrategyBundle` 的两条生产路径都调用 `BundleSignalEvaluator`。它用同一份收盘序列计算指标，按会话点时成分和组合快照应用入场、退出、排名和组合约束，输出各配方对各标的的整股目标及可选原因。回测用 Nautilus 模拟成交，更新下一会话求值所需的现金、持仓和在途减仓。实时入口使用提供方给出的只读现金账户快照，输出成交前目标。现金账户计划在行情、时钟和组合快照一致时逐点产出相同目标。保证金账户计划由离线回测执行。[配置策略作业](backtest-jobs.md#配置策略作业)

配置策略以本地标准输入和标准输出管道调用 `finance-strategy evaluate-indicators`。可执行文件默认从 `PATH` 查找，也可用 `FINANCE_STRATEGY_BIN` 设绝对路径。主图和该子进程使用同一 Rust `IndicatorEngine`。会话开盘、收盘、交易日和 OHLCV 按精确文本传入。每个因子选择已编译的 `output`，使用与主图相同的声明精度。每个标的及因子保留增量状态，首次求值和重启时回放所需闭合历史。缺失 bar 或退出点时成分后清除该标的的策略序列，再进入时重新预热。[指标定义与精度](indicators.md)

内置 Rust 求值器按标的和因子分别推进。每次追加新会话前，Python 仅释放该标的所有有效配方及依赖因子都已消费的共同前缀，保留最慢因子尚需的闭合行情。会话时间只需覆盖各标的仍保留的最长连续历史。因子尚未首次求值时，例如退出条件仍在等待首次持仓，该标的仍保留完整连续历史。因此内存占用也取决于因子的实际调用进度。

释放已消费的 Python 输入不改变 Rust 内的 EMA、RSI 等递推状态。外部求值回调仍接收完整的连续序列。重启仍从已审核回放的起点重建，不能截短持久回放或仅保留最近一个窗口。

实时与回测在使用计划前校验 `bundle` 摘要和运行字段。预算、金额、权重、阈值和费率使用编译器输出的十进制字符串。顶层 `sleeves` 必须与 `bundle` 中的声明一致，并按优先级和配方 ID 排序。两条路径也核对执行模型、输入引用和同会话再入场规则。校验拒绝包含 JSON 浮点值或运行字段不一致的计划，实时进程在打开决策库前退出，回测作业返回 `strategy_plan_invalid`。

## 回放输入和重启

可选的[历史分区读取](history-archive.md)支持在启动时从本地缓存或独立归档恢复输入。SMA 可恢复已提交的连续 F1 前缀，SMA 和配置策略均可用获准的历史预热新计划。归档帧只重建求值状态，新增目标仍由 `--replay` 的本地帧产生。`--follow` 热路径不请求云盘。使用此功能需要源码构建环境中的 PyArrow 和 XNYS 日历。

`--replay` 指向普通文件，每帧是一个以换行结尾的 UTF-8 JSON 对象，至多 1 MiB。运行时根据计划版本识别输入。运维向进程提供已获准计算与留存的文件。

### 单标的 F1 输入

每行是一个 [F1 事件](market-protocol.md#流分区消息与更正)。文件承载计划标的的单一有序流分区，生产方按固定周期和价格口径提供完整的闭合历史。每帧的 F1 `license` 必须与该回放第一帧相同，包含预热和控制帧。遇到不同许可即停止，并保留上一个已提交的检查点。F1 的 `license` 随目标保留作血缘记录。

启动时读取已提交的文件前缀来重建策略状态。`bar_closed` 按收盘时间严格递增推进窗口，其他行情和常规控制帧只推进消费检查点。显式缺口、重置、更正和 F1 序号不连续会使进程退出，等待运维核对并重建基线。序号连续是已提供文件的判定，上游数据覆盖由生产方确认。

### 配置策略会话输入

每行是一份完整的 XNYS 收盘快照，包含下表全部字段。按日历的连续交易会话追加，使用官方收盘时间，包括提早收盘。行情采用与 F7 配置回测相同的经审核 USD 原始、无拆股口径。提供方在会话开盘时冻结点时成分，在收盘时冻结组合状态。价格、数量、现金和时间使用精确十进制字符串。

| 字段 | 内容 |
| --- | --- |
| `schema` | `fertile.finance/decision-session/v1`。 |
| `session` | `YYYY-MM-DD` 格式的交易会话。 |
| `warmup` | 布尔值。预热帧作为连续前缀，达到计划要求的 `warmup_sessions` 后可开始输出。 |
| `members` | 会话开盘时已知的成分标的 ID 数组。 |
| `bars` | 标的 ID 到 `open`、`high`、`low`、`close`、`volume`、`first_available_ts` 的映射。纳秒时间须等于该会话的官方收盘。缺少或晚到的 bar 保持缺失。 |
| `cash` | 收盘时已知的非负组合可用现金。 |
| `sleeves` | 配方 ID 到 `shares`、`sessions_held`、`exited` 的映射。前两项按标的提供正整股持仓和距首次成交的会话数，`exited` 是当日已退出的标的数组。 |
| `pending_reductions` | 尚未完成的减仓数组，每项含 `instrument_id`、`recipe` 和负整股 `quantity`。 |

### 跟随与恢复

回放解析错误以单行记录字节偏移和错误类别。F1 保留固定协议字段位置，未知及重复字段名以 `<field>` 标记。配置会话诊断使用固定消息。

默认从回放起点按顺序推进并在文件结束后退出。`--follow` 按约 100 ms 的间隔等待新增完整行，并等到闭合 bar 或会话的决策时点再求值。SIGTERM 或 SIGINT 会中断配置策略等待中的指标管道读写。进程回收指标子进程后退出。中断的指标请求对应的回放帧留待重启时重新求值，检查点保持在最后一次成功提交的位置。

单次和跟随模式都要求只追加。进程在读取前，以及每帧求值和写入完成、事务提交前，核对路径仍指向打开的同一文件且长度覆盖已消费的字节。正常追加可以继续。复核时若文件被替换、截短至本帧末尾之前或无法访问，进程回滚本帧的检查点、决策、执行目标及 SMA 许可后退出。旧库补写许可也执行相同复核。

提交前还会从打开的文件重新读取本帧，与实际求值字节逐一比较，避免发布旧缓冲区中的内容。观察到文件没有增长而修改时间或状态变更时间发生变化时，额外核对完整已消费前缀的 SHA-256。此慢路径的工作量与已消费字节数成正比。仅修改元数据且内容相同仍可继续。

文件系统和 SQLite 无法原子提交。此检查不能识别最后一次复核之后的变动，也无法保证识别同时改写旧历史并追加、时间戳粒度不足等情形。重启时仍按 SHA-256 核对已提交的完整前缀，发现不一致或缺失即退出。恢复时先核实已提交的前缀，再补齐待处理帧。更换计划或重做历史时，使用独立的新决策目录保留原记录。

## 本机输出

`execution_targets` 与原有目标和断点在同一事务中提交，按断点和标的保存计划哈希、信号和可用时间、净股数和参考收盘价。仅写入升级后新提交的目标。决策进程自身不会发单。可另行启动[内部模拟或 IBKR Paper 执行](target-execution.md)。

现金组合在 `bundle_decisions` 保留各配方的原始收盘目标。写入可执行目标前，先固定退出、在途减仓和已受限的留仓，按收盘估值扣除留仓已用的额度。新增股数共用回测的组合总敞口、单标的限额、子组合预算和配方限额。按优先级、预算比例和稳定的整股余量规则分配，再按标的合并。缺失持仓估值时停止新增风险，保留已知的清仓和减仓意图。原始目标可大于最终可执行股数。

有可执行目标的组合帧同时写入 `bundle_execution_frames`，记录偏移、计划哈希、分配规则版本和按标的排序的目标行 SHA-256。版本 1 的行摘要包含精确股数、参考价与时钟文本。摘要用来发现写入或恢复不一致，仍需使用可信数据库。重启回放已提交的前缀时只重建求值状态，历史帧不会补写执行标记。

`$FERTILE_DATA_ROOT/finance-state/decisions/decisions.sqlite3` 中的 `decisions` 表记录 SMA 目标、计划哈希、源、产品、频道、标的、`license`、F1 `epoch`、`seq` 与 `cursor`，以及 `exchange_ts`、`first_available_ts`、`decision_ts` 和 `target_shares`。时钟与流位置使用十进制字符串，目标为精确整股的十进制字符串。`decision_ts` 为截至该 bar 的收盘和首次可用时间的最大值。

`bundle_decisions` 保存配置策略的 `replay_offset`、`plan_sha256`、`session`、`signal_ts`、`recipe`、`instrument_id`、`target_shares` 和 `reason`。计划哈希覆盖完整编译计划的规范 JSON。目标股数与纳秒时钟为十进制字符串，`reason` 可为空。按 `replay_offset`、`recipe`、`instrument_id` 查询可得到稳定顺序。

`decision_checkpoint` 保存求值身份哈希和已消费字节前缀的终点与哈希。配置策略的求值身份绑定计划哈希和指标求值器版本。每帧检查点与其全部目标在同一事务内提交，重启重建前缀时跳过已持久化的行。 SMA 还在同一事务更新 `sma_replay_license`，记录与检查点偏移和摘要绑定的统一许可。重启时会重新校验已提交前缀，旧 SMA 库在完整验证后补写许可记录。遇到混合许可的旧回放时，停止发布并在独立数据根重建经审核的同许可回放。升级至 F6 求值器时，保留旧配置策略的决策库，在新的数据根重新消费获准的原始回放。每个数据根配置一个计划和一个来源。

决策进程使用本地文件和 SQLite。finance-api 可按已发布的计划与许可只读查询已提交信号。发布格式、分页和错误见[第二批契约](api.md#决策信号发布与分页)。

配置策略的重启验收在 20 秒内轮询已提交的字节偏移。首次启动先等数据库文件出现，再用只读连接查询表结构和检查点。单次查询不等待写锁，表尚未建立或 SQLite 返回 `SQLITE_BUSY` 时，在原截止时间内重新检查子进程和偏移。偏移必须与预期完全相等。持续占锁会导致超时，进程提前退出、权限或路径错误、数据库损坏及其他读取错误会立即使验收失败。

## 后续集成

- F3 已提供 `projected_partitions`，可按 WAL 顺序枚举已提交的 Parquet 分区。准备回放时，按一个 F1 流分区导出 `event_json`，保留原始可用时间与控制帧，核对计算许可 `derive_non_display` 和覆盖质量报告。`read_latest_event` 返回最新修订，适用于点查。直接跟随投影需将断点绑定到投影源和已提交位置，并明确缺口、更正和保留边界。当前决策入口使用追加式 NDJSON 的字节断点。见 [F3 投影接口](market-wal.md#parquet-与投影游标)。

## 专用 Paper 分钟输入

现有 IB 采集器写入 Nautilus Parquet。启动采集器本身不会产生 `--replay` 文件。可显式运行 `scripts/finance-paper-feed`，在源码构建的 `FINANCE_PYTHON` 环境下从当前已授权的 IB 实时采集目录读取单个已收盘分钟，使用本机时间记首次可用时刻。该入口不会连接 IB、占用额外行情线或提交委托。雷达名单与扫描命中不会设定目标。

1. 采集源为 `ib`，规格为 `1-MINUTE-LAST`，使用 `$FERTILE_DATA_ROOT/catalog` 和 `$FERTILE_DATA_ROOT/finance-state/collector`。只用已订阅且成交连续的标的。IB 采集配置使用 IB 的主交易所后缀，如 `SPY.ARCA`。请用准确的 ETF 或股票分类，保持计划、采集配置和执行白名单一致。
2. 在数据根与备份树之外创建本机专用 0700 目录。私有 `grant.json` 必须 0600，内容为此标的确有授权的 IB 产品策略。下例仅示意结构，合成许可不能替代真实授权。许可必须允许本地留存与非展示计算，个人网盘备份关闭。产品记录不写入仓库。
3. 固定并核对计划。分钟多因子方案先按[策略库](paper-strategies.md)执行 v1 的 `pin` 或 v2 的 `bind`，跳过 SMA 编译步骤。旧版均线交叉方案使用 `compile-paper-sma` 保留原有 XNYS 计划及摘要，其他可选后缀为 NYSE、XNAS、NASDAQ、ARCX 和 ARCA，使用 `fertile.finance/paper-sma-crossover-plan/v1`。后缀参与计划摘要。历史研究和组合会话的市场限制保持不变。

```json
{"source":"ibkr","product":"underlying","license":"synthetic","display_live":true,"derive_non_display":true,"record_local":true,"backup_personal_drive":false}
```

```sh
umask 077
export FERTILE_MARKET_SOURCE=ib
export SESSION="$HOME/paper-observation"
mkdir -p -m 700 "$SESSION"
# 仅使用旧 SMA 时单独生成，不覆盖已固定的多因子计划。
# (set -C; finance-strategy compile-paper-sma SPY.ARCA 10 30 1 > "$SESSION/plan.json")
test -s "$SESSION/plan.json" || exit 1
scripts/finance-paper-feed --plan "$SESSION/plan.json" --asset etf \
  --grant "$SESSION/grant.json" --replay "$SESSION/stream.ndjson" --follow
```

含参考角色的 v2 计划仍由同一桥进程输出。交易目标和股票、ETF 参考必须在同一 IB 实时采集器内。指数须另传 `--radar-file "$FINANCE_MARKET_RADAR_FILE"`，对应雷达文件需与生效配置一致，属主私有 0600，最多 64 KiB，指数明确列入 `core` 或 `locked`。所有输入须经授权且 IB 许可标签一致。v2 股票与 ETF 要求采集器状态里有本次订阅开始的纳秒字符串 `subscription_ns`，且柱的起点不早于订阅。重连后的补回和跨界分钟不作为实时输入。缺少此字段时先升级采集器。雷达只为已占线、L1 新鲜、盘中向前推进且已结算的指数分钟记录凭据，事后补录和后续修订不发凭据。读取时校验分钟、配置和原值，写入前按同一份配置再次确认。雷达退出后独占凭据失效，断线、撤权、延迟或转出席位也会作废相关凭据。即使实时报价正常，历史分钟接口拒权或合约确认失败也会撤销对应指数凭据并停止当天签发，重启不解除。行情许可失效时立即停止并核查。

每行保留原有目标 F1 字段。有参考时最外层为 `target` 和 `references`，后者按角色保存闭合柱、来源配置摘要、许可与观测时刻。整行参与原检查点摘要。各角色收盘纳秒必须相同，观测发生在收盘后且不得晚于整帧发布，最长 90 秒。跟随中暂缺会记 `paper_reference_wait`，越过窗口或无法证明有效性时以 `paper_reference_unavailable` 停止。序号错乱、日历缺口、参考错配分别检查 `invalid_minute_sequence`、`minute_gap` 与 `invalid_paper_reference`。查 `finance-strategies report` 的 `match`、`reference_count` 和 `reference_lag_ms`（最晚观察相对收盘的毫秒数）。停发信号不会自行平仓。

另开同环境进程运行决策。执行器需要额外的[独立配置与授权](target-execution.md)。

```sh
scripts/finance-decision --plan "$SESSION/plan.json" --replay "$SESSION/stream.ndjson" --follow
```

转换进程使用项目交易日历的常规时段，按一分钟收盘时刻追加。首次仅接最新可用的一根，从此处预热。确认目录与水位属于同一 IB 来源、状态为实时且写入完成、采集心跳未过期、分钟距现在不超过 90 秒。每两秒检查一次，休市、状态未就绪或水位尚未落稳时等待。单次运行去掉 `--follow`，`no_new_regular_minute` 表示本轮无新增行。每个文件只允许一个写者。目录身份、计划、资产类别、许可和事件序号必须延续。发生常规时段分钟缺口会以 `minute_gap` 停止。先停执行并核对行情与仓位，使用审核过的回放修复或建立独立基线，不将追补历史当成实时新单。该入口不处理盘前盘后交易、期权或多标的组合。

`trial_frames` 和目标、检查点同事务提交，预热和控制帧也可核对。仅闭合柱或会话记录输入时钟。跟随模式、来源类别和当时目标条数用于区分离线重放、积压与按时输入。`trial_heartbeat` 和 `trial_lifecycle` 记录进程状态及退出情况。核对计划时用实际的 `plan_sha256`，组合求值器的检查点身份另含求值版本。没有目标帧、目标不变和目标变化各自单列。
