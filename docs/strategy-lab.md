# 本机策略研究、信号和受控执行

已登记开发数据可按[统一研究流程](unified-research.md)绑定。旧版 strategy-lab.v1 目录和 strategy-panel.v1 本机面板继续读取。新绑定只保存源引用与版本、计算选择和校验值，每次按审批过的输入重建。研究专用、假设可见时点、过期许可或仅模拟模型不得用于信号。历史策略配置需在新的数据范围内重新回测和选择。

在有权使用开发数据的本机，研究者将一个标的的连续日线和按当日收盘可见的因子交给 [strategy_lab.evaluate](../python/fertile_finance/domain/strategy_lab.py)。函数只读调用方传入的值，返回研究结果，不读取账户、网络、生产数据目录或 Paper 配置，也不发送委托。策略版本、固定输入、运行摘要、许可检查与本地信号启用由调用方管理。

## 输入和时序

`evaluate(rows, config, annual_periods=252)` 接受 9 至 100000 行。日期为严格递增且不重复的 YYYY-MM-DD，日线价格满足 0 < low ≤ open、close ≤ high，开收盘都在高低价之间。`factors` 是 1 至 32 个具名值的字典，各日顺序都须与策略的因子顺序一致。名称用小写字母、数字、下划线和短横线，首字符是字母或数字，最长 64 字符。输入价格、因子与参数都用十进制字符串，最多 18 位整数和 16 位小数，不接受科学计数或浮点数。内部使用 Decimal，返回比例均按小数表示。`validate_rows(rows)` 校验每个字段并按原顺序返回因子名元组。年度会话数为 1 至 366 的整数。

每日一行的格式没有可见时间、市场日历和许可字段。输入方须先核对收盘是否已知、交易日是否连续、复权口径和修订版本是否一致。缺失或乱序字段会引发 ValueError。缺失整日、停牌、复权错误和事后修订无法仅凭这些字段识别。

- 决策仅查看 t 收盘时可得的值。t+1 开盘按预算一次建多头，当日最低价触及开盘价乘以 1 减止损比例时按该价退出，否则收盘退出。每个会话最多一次交易，止损为 0 时关闭。模型假设可成交零股、资金足额、止损按阈值成交，不含跳价、滑点、隔夜仓位或流动性影响。
- `cost_bps` 为单边成本，范围 0 至 1000。开仓预算包含费用。单位预算净收益为退出价乘以 (1−费率)，除以开盘价乘以 (1+费率) 的积，再减 1。固定金额不超过当前净值，固定比例在 (0,1]，初始现金与固定金额必须为正，止损比例在 [0,1)。
- `linear` 为加权和。`sequential` 按声明顺序要求每个因子值不低于对应门槛，遇到不通过的门槛即终止，否则计算加权和。`neural` 按显式权重矩阵和偏置计算 1 至 64 个隐层节点，使用 tanh 或 ReLU，再经线性输出权重和截距得到分数。矩阵每行对应一个节点，每列对应一个输入。线性与 ReLU 打分按输入位数及网络规模保留足够的乘加精度，隐层节点及对应输出权重一起重排不改变分数。三种模式都要求分数严格大于阈值才考虑买入。没有自动拟合神经网络。
- 共有 N−1 个开盘至收盘收益期。前 ⌊0.7×(N−1)⌋ 个收益期用于校准，余下部分仅作开发验证。凯利只统计已结束且过门槛的前段模拟交易，含止损与费用，预热期即使未下注也记录结果。至少五次非零结果且盈亏均有时，取胜率 p 和平均盈利对平均亏损绝对值之比 b，采用 max(0,p−(1−p)/b)，半凯利再减半。未满足条件时持有现金。验证期冻结校准结果。
- `next_signal(rows,config,training_periods=...,equity=...)` 使用原研究的校准长度和新增日线，最后一个收盘计算下一开盘的信号。调用方须另外锁定原数据前缀和因子顺序。当前权益须为正的十进制字符串。输出含日期、是否进入、分数、预算金额和比例、仓位方式及止损比例。最后一行尚无下一开盘，不计入已完成交易。

## 读数

`metrics` 覆盖所有收益期，`validation_metrics` 只看后段，两个区间都从自身起点计算净值。总收益按净值复合，年化收益按会话数做几何年化。Sharpe 使用零无风险利率、简单收益样本标准差和年度会话数平方根，持有现金的会话计入零收益。少于两个收益期或零方差时返回 null。回撤是期末净值相对当时最高净值的下降比例，峰值包含起始本金。P95 取回撤升序后第 ⌈0.95×期数⌉ 项。验证期没有成交或 Sharpe 未定义时，`validation_sharpe` 为空。重复比较后段成绩会产生选择偏差，不能视为独立留出验证。

各因子的 20%、40%、60%、80% 边界按前段信号值的最近秩确定。相等时放入较低分组，空组均值为 null。按后段每个收盘信号对应下一期开盘至收盘的原始收益分组，不套用策略成本、仓位和止损。因子 P95 仅对第五组期间全仓、其余期间持现的连续净值计算，第五组为空时返回 null。状态类字段的分组仅作条件描述，不赋予方向意义。

## 成交量锚点与状态

[volume_anchor_panel.build_panel](../python/fertile_finance/domain/volume_anchor_panel.py) 接受 200 至 100199 个连续已授权日线会话，字段为 date、open、high、low、close、volume。成交量须非负，前 199 日为预热。30 和 40 日锚点只看前序日的典型价与成交量，将高低收均价按价格范围分 16 个等宽箱，内部边界归高一箱，最大值归末箱，累计量相同时取较低箱。用获胜箱中点减当日收盘价，除以含当日的 14 日平均真实波幅。各窗按含当日的最近 252 日、至少 60 个有效值计算样本标准分，分别截至 [−3,3] 后等权平均。日间原始距离的统计量按 48 位小数定点累计，输出最多 16 位小数。

为保持下一开盘对齐，预热结束后出现不可计算的锚点、零波幅或零方差会报错。移动均线含当日，收盘在 200 日均线上方、下方、相等分别记 1、−1、0。该状态只用于过滤。输出顺序为合成值、均线状态、30 日分量、40 日分量。策略需按自己的输入列表取子集并排序。至少需 208 个会话才能产生足够的研究行。此处的一日交易与原始多日预测研究的评价期不同，不能直接复用报告业绩。

验证使用合成输入，无需行情或账户。

```bash
PYTHONPATH=python:tests python3 -B -S -m unittest test_strategy_lab test_volume_anchor_panel
```

## 本机配置与控制

[运行桥接](../python/fertile_finance/runtime/strategy_lab.py)使用 Python 3.12 标准库和同一版本的 Finance 包。使用绝对路径、服务用户私有的 0700 目录 `FERTILE_LAB_ROOT`，独立于 Web 静态目录、行情库、原始 Drive 镜像和交易凭据。文件由同一服务用户持有，0600，不能使用符号链接或硬链接。使用 Agent 的 `strategy_registry.py project` 生成 `catalog.json`。在没有开发数据的阶段，Web 只展示研究关系。Web 配置 `WEB_STRATEGY_LAB_PYTHON` 指向受信的独立解释器，必须能通过 `-I -B -m fertile_finance.runtime.strategy_lab` 导入，不能依赖请求目录或 PYTHONPATH。

[注册工具](../python/fertile_finance/runtime/strategy_lab_setup.py) 只能由负责核验数据的本机操作者运行。输入为单标的、单产品、单频率的 `strategy-panel.v1`，包含 `id`、`version`、`partition`（固定为 `development`）、整数 `annual_periods`、记录来源版本与审核依据的非空 `provenance`、`factor_versions`（因子 ID 映射到版本字符串）及 `rows`。每行包含日期 `date`，字符串形式的 `open/high/low/close` 和 `factors` 字典。不得以事后修订值代替当时可见值。调用者须核实每个输入在信号时刻可用，T+1 发布的成交量若开盘前仍不可见，不能按本模型次日开盘执行。禁止用留出集、未审核旧行情或混合来源补缺。

```bash
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_setup \
  "$PRIVATE_INPUT" --reviewed-development
printf '{}\n' | "$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab catalog
```

使用 `--volume-anchor` 时以每日 `volume` 替换 `factors` 并省略 `factor_versions`。内核生成四个 v1 因子值。注册会校验面板并试算可用策略。默认关闭信号选取，追加 `--local-signals` 才允许在已登录的 Web 中确认启用研究信号。每次重新注册划分新的比较区间，先前的运行和信号选择不会自动沿用。更新代码导致计算口径变化时应提升 ENGINE 版本。

- 通过 Web 回测只传策略 ID、版本和完整参数。运行摘要绑定目录、面板、引擎、作用域、参数和结果。相同运行重复提交可复用同一份不可变结果。原始样本与启用记录仅在本机。回测文件位于 `strategies/backtests`，分层与回撤位于 `factors/evaluations`。使用 `cutpoints` 还原区间，各段右边界包含等号。回测响应中的 `metrics` 对应全段，`validation_metrics` 仅对应开发验证段。校准和验证期数为 `training_periods` 与 `validation_periods`，相加等于输入日线数减一。
- 回测的 `equity_curve` 保留全段策略净值和回撤，`validation_start` 标明首个验证结算日。返回前复核当前绑定与基准源的展示许可，获准才附 `benchmark_return`。旧 `strategy-panel.v1` 面板的来源说明不能代替展示许可。缺少基准不改变运行摘要、比较或选用状态。研究轮次和单条增强曲线遵循[同一展示边界](unified-research.md#基准展示与证据核验)。
- 在同一注册期且成本和本金与定义相同时，有验证成交且验证 Sharpe 可计算的最高分配置写入历史比较记录。配套页面仅在最高分为正时默认加载该配置。参数变化后必须重新回测。启用按运行摘要复算，不自动下单。停用会校验原运行，不能误停其他运行。
- 获准的本地收盘作业可原子更新 0600 的 `next.json`，其中仅有原 `panel` 摘要、`partition`、同版 `factor_versions` 及严格晚于原始样本的 `rows`。保留全部新增行并核对交易日连续性。未提供文件时信号日期仅能等于原面板末日。原校准区间始终冻结。
- 本机作业按实际收盘日期和逐策略分配的研究预算向 `signals` 命令提供 JSON，例如 `{"as_of":"2024-01-15","budgets":{"model@1":"10000"}}`。该命令读取全部已启用的策略版本，在同一把锁内核对名单、日期与参数，计算次期开仓信号和止损，并按摘要写入 `signals/`。重复调用不会多写同一份结果。没有启用项时应提交空的预算对象。单策略核验可用 `signal` 命令及 `strategy_id/version/as_of/equity`。两个命令均只在本机可调用。这里只计算研究信号，不连接经纪商、分配真实资金或替代现有账户授权、交易风控与委托通道。

```bash
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab signals < "$PRIVATE_BUDGETS"
PYTHONPATH=python:tests python3 -B -S -m unittest test_strategy_lab test_strategy_lab_runtime test_volume_anchor_panel
```

## 选定回测并绑定账户

1. 核对开发数据、时钟、声明与许可。按当前登记范围回测并确认选用，保存精确 `run_id`。同一策略可以分别选定多组参数。切换当前预览不会改变已绑定账户的参数。停用指定摘要仅撤销该选择。登记另一标的后，原标的已明确选用的回测继续按当时的来源、目录、模型和参数复算。重新登记同一交易标的会撤销其原范围，场所别名也视为同一标的。未选用的旧范围无法自动恢复。
2. 持有者在子账户管理中选择策略 ID、版本、摘要。原绑定已有持仓或委托时须执行[安全换绑](subaccount-execution.md)。仅观察可用 `signal_only`。发单还需通过主机预检和授权，开启对应实体及子账户开关。Paper 与 Live 使用同一批可绑定候选，执行能力以实际场所、账户、合约和数据授权为准。
3. 持有者桥动作 `account-strategies` 只收空对象，返回 `account-strategies.v1` 的 `strategies` 和 `receipts`。候选带完整三元组、标题、类型、目标、频率、持有期和依赖标的。回执带通道、两级别名、三元组、修订、输入、状态、原因、时钟、目标、已持股数及可确定的止损价。统一执行流程、独立声明审批及数据续接见[账户手册](subaccount-execution.md)。

## 兼容旧的单次执行窗口

旧 `strategy-execution.v1` 仅用于核查或维护原内部模拟和已获准的单次 Paper 窗口。该窗口没有 Live 授权能力。新的账户执行无需建立这种窗口。Web 进程不连接券商。同一通道已有子账户策略绑定时，旧窗口拒绝下单，停用、仅观察或撤销主机授权都不会使旧窗口接管。

1. 旧窗口登记已审核开发面板时额外传入 `--instrument`。连续市场使用已核定的完整交易对，股票填执行器支持的完整标的键。没有指定标的的面板可继续回测和生成研究信号。操作者负责核对标的、来源、币种、时区、非展示许可和开盘前可见性。
2. 仅验证段有成交且 Sharpe 有定义的回测可以绑定。负值照实显示，候选分数都不为正时，配套页面保留原始参数，可手动查看和加载最高分配置。排名不代表值得执行。无成交时现金不变，收益和回撤为零、Sharpe 为空，不能进入最佳选择或执行。分位表统计次期开盘至收盘的原始收益，不计仓位、入场条件、止损或费用。离散状态的分界可重复，最高状态未必进入第五组。空组与没有定义的 P95 不可用零替代。更改成本或初始资金后须重跑，不以改变资金基准改善默认排名。注册时的信号开关不提供交易授权。
3. 准备绝对路径的本机 0600 JSON，运行根和账本父目录为本用户 0700。下列字段全部必填，模拟不接受任何账户字段。示例参数仅在合成测试中使用，生产预算及价格偏差由操作者在绑定前单独复核。

| 字段 | 含义 |
|---|---|
| `schema`、`strategy_id`、`version`、`run_id` | 固定 `strategy-execution.v1` 以及已核实的策略 ID、版本、回测 SHA-256 |
| `channel`、`instrument`、`lot_size` | `simulate` 或 `paper`，已登记的标的，每交易单位对应的数量字符串。股票固定为 1。连续市场模拟允许正数且不超过 1 |
| `equity`、`expires_ns` | 本次分配的正额度和 UTC 截止纳秒，均为字符串。许可必须覆盖整次交易日且自绑定起不超过七天 |
| `max_shares`、`max_order_usd`、`max_deviation_bps` | 持仓单位上限整数、单笔报价金额上限字符串、价格偏离与价差基点上限整数。连续市场模拟按该交易对的交易单位和计价币记账，不推断汇率 |
| `max_signal_age_seconds`、`max_session_buys`、`max_session_buy_usd` | 原信号收盘到可入场的秒数上限、当日买入次数上限、当日买入总额上限。前两项是整数，金额是十进制字符串 |

4. 绑定和写待确认回执前分别持锁检查执行账本。旧计划、重复偏移、未决预约或其他窗口绑定会拒绝本次请求。即使此前已平仓，也不可把非空的专用账本跨窗口复用。冲突在开始本次预约前发现时，显示绑定拒绝或阻塞，不声称已有本次提交。已有待确认标记或持仓时仍需对账。行情和交易单位各保持原来的 28 位输入上限，账本内每单位基价按两者的精确乘积读取，上限为 56 位，以便重启后核对止损。
5. Paper 另需整数 `contract_id`、`account_sha256`、`data_root_sha256` 和 `quote_sha256`。前两个摘要分别针对本机独占的 Paper 账户名与 `FERTILE_DATA_ROOT` 绝对路径的 UTF-8 字节，不含换行。第三个摘要针对已核准的本地 EQUS.MINI 非展示使用许可文件 `$FERTILE_LAB_ROOT/execution-grant.json` 的原始字节。按[已有 Paper 规则](target-execution.md)指定专用 Gateway、独立单账户和客户端。禁止并行启动同一账户的其他执行写者。账户环境仅传给负责授权和执行的本机进程。Web 管理侧只读取 `FERTILE_ENABLE_ACCOUNTS` 开关。Paper 的绑定、启动和消费均要求该值为 1，缺失时仍可停止。
6. 用 `plan` 预览计划 SHA-256。Paper 由本机授权者按现有 `Limits` 格式独立批准 `$FERTILE_LAB_ROOT/execution-policy.json`。其中 `plan_sha256` 为预览值，`contracts` 只允许该标的对应的单一合约编号，另外六个 `max_*` 风控字段与绑定输入完全相同。若面板、参数、授权或时间窗变化，须重新核验。命令不会申请授权。

```sh
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution plan --input "$PRIVATE_MAPPING"
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution bind --input "$PRIVATE_MAPPING"
"$WEB_STRATEGY_LAB_PYTHON" -I -B -m fertile_finance.runtime.strategy_lab_execution run --follow
```

`run` 默认执行单轮并返回脱敏状态。`--follow` 每秒检查一次，本身不会启用计划。内部模拟读取本机 0600 的 `$FERTILE_LAB_ROOT/execution-quote.json`，采用[现有快照格式](target-execution.md#分开选择行情和执行场所)，`source` 固定为 `lab_sim`，报价必须对应本次标的，真实观测时间不得超前或陈旧超过三秒。Paper 只使用已核验的本机双边报价，并复用既有账户账本、预约、复核、IOC 限价和成交确认。不会自动回退至旧行情。

## 旧窗口启停、回执和故障处理

管理侧调用 `strategy_lab execution` 传入空对象得到本机状态。未绑定时返回 `unbound`。启动和停止分别用 `execution-start`、`execution-stop`，传入当前响应中的 `strategy_id`、`version`、`run_id`、`channel`、`binding_revision` 和 `confirm: true`。这些字段只对比已有绑定，不接受任意标的、账户、路径或预算。每次启停都会轮换版本。`activate` 和 `deactivate` 管理精确回测的选用状态。撤销会使引用它的账户停止产生新委托，重新选用不会补发撤销期间的信号。二者均不修改委托授权。

- 绑定锁定截至末日收盘的输入和前段校准结果。股票按 XNYS 完整会话表核实逐日连续性，只允许下一交易日开盘首分钟入场。连续市场模拟使用连续 UTC 日线，在下一 UTC 日的有效窗口内按第一份新鲜报价模拟，不承诺获得日线开盘价。均不得超过信号年龄或在收盘前最后一分钟入场。
- 每个窗口最多建仓一次。预算按冻结参数、实际获准额度与开仓费用换算为整单位并向下取整，超出风控即阻断。零目标从空仓保持不变。进入持仓后按原买入限价和止损比例检查最新买价，止损为零时关闭该检查。收盘前最后一分钟目标归零。止损触发与最终成交存在价差，依赖执行进程持续运行、行情和交易时段，不能保证成交或一定退出。
- `armed/waiting` 表示已启用或等待时段，不能据此认定成交。`executed` 需结合 `enabled` 和 `last_receipt` 检查，启用标记不证明执行进程在线，应另查进程和报价。仍有持仓时需持续监测，零目标或退出完成后结束该窗口。内部模拟直接走 `execution.simulate` 并写入私有 `simulate-<计划摘要>.sqlite3`。Paper 复用按账户分区的真实执行账本。每次消费只提交一帧受控目标，完整执行明细在私有账本。管理回执仅含日期、阶段、状态及纳秒时间。成功的回执按原委托引用保存在 `execution-receipts/`。
- 停止与提交串行，停用会撤销尚未消费的目标。已提交 IOC 要等终态，不通过停用额外发出平仓单。若有未明委托、部分成交、异常仓位或未平仓风险，状态转为 `reconcile_required` 并阻止新消费。核对原计划、账户、预约和成交证据，使用现有独立对账流程。禁止删除执行记录来重试。到期、行情或权限异常时可能显示 `blocked`。已消费的相同窗口不可通过重绑复用，旧计划与新计划不得共用既有非空账户执行窗口。

仅使用合成面板、隔离模拟账本和内存 Paper 替身验证，未连接券商。运行 `PYTHONPATH=python:tests python3 -B -m unittest test_strategy_lab_execution` 可复核启停、重放、止损、到期、风险和权限边界。
