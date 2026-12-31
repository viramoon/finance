# 受限神经训练与本机演练

从想法开始优先使用[统一研究入口](unified-research.md)。以下是生产机接入、托管核验和受控本机演练的底层操作。

研究员用固定版本的开发快照训练候选，控制端复算后交付 JSON 权重和验证指标。托管程序与列求和、校验任务各有独立回执。训练完成只说明计算得到核验。候选能否通过研究验收、进入策略或用于交易，需要后续独立判断和授权。

## 先跑离线演练

在 Finance 源码根目录执行。演示用临时目录发布合成开发快照，开两个本机子进程计算不同隐藏层宽度，按验证损失选一个候选，再打开同一目录验证重用。结束后删除临时数据。全程无外部服务、凭据或计费。

```bash
PYTHONPATH=python python3 -B tests/neural_sim_demo.py
PYTHONPATH=python:tests python3 -B -m unittest test_hosted_neural test_neural_shard
```

需要跨会话重放时，持有者在工作树外设一个权限为 0700 的绝对路径 `root`。将获准的本机 `LocalDirectoryTransport` 开发快照放在 `root/dev/`。控制端先核对来源、许可、单一标的、价格口径、交易日历和前后边界，保留计划对应的原始清单与版本。演练只读 `dev/`，禁止软链接、完整盘挂载和留出集。

1. 按[演示脚本](../tests/neural_sim_demo.py)将真实的 `PublishedSnapshotManifest`、标的、所选日线的有序 `exchange_ts_ns` 数组及研究参数交给 `neural_sim.make_plan`。它返回未批准的本机 `StudyRequestV4`。输入长度必须恰好等于训练、隔离、验证期数之和。另留一段未观察的数据评估主策略。保存本次 v4 的 `plan.key`。用 `StudyRequestV4.load(plan.canonical_bytes(), plan.key)` 可在审批前验证读回。对同一计划，`ResearchAgentSDK.estimate` 的 `data.request_digest` 与本地登记返回的 `data.digest` 应一致，按该摘要用 `track` 核对本地队列。估算和登记均不批准执行。
2. 操作者独立核对计划后，在控制端调用 `neural_sim.approve(root, plan, confirm_local_simulation=True)`。它封存 `in/plans/<plan.key>.json` 和 `approvals/<plan.key>.json`，授权只适用于该本机练习。计划或程序有改动时不得覆盖旧证据，用新计划重新审核。
3. 在同一台机器调用 `neural_sim.run(root, plan.key)`，或从下一会话执行下面的命令。控制端重读审批，验证来源，按分片获取租约。在隔离的 Python 子进程中运行冻结的训练程序，清空子进程环境，禁用用户包与启动脚本。只有符合权限的本机 CPU 计划才能进入此入口。

```bash
PYTHONPATH=python python3 -B -m fertile_finance.runtime.research.neural_sim \
  --root "$PRIVATE_SIMULATION_ROOT" --plan "$PLAN_SHA256"
```

输出 `simulated=true`、`status=simulation_complete`、训练和验证指标、模型摘要、相对路径与 `sessions_started`。分片标为 `local_cpu`。本机使用模拟生命周期，未连接托管服务。模拟回执的 `computation_verified` 不会变成正式核验。凭证保存在 `state/`，产物在 `out/simulation/computations/<program>/`。完全相同且未过期的计划再次执行时，已核验分片不启动新进程。缺失证明、被改写的回执或模型导致拒绝。失败时先查会话记录和隔离目录，禁止用删除凭证的方式强制重跑。

清单版本为字符串 `"1"` 时，v4 按既有引用规则把版本写为整数 `1`，开发清单仍保留原文。语义版本如 `"1.0.0"` 保持原样。模型导入核对计划里的研究范围和数据引用，两者须同时匹配清单原文或同时匹配对应的 v4 表示，标识和数据摘要也须一致。旧统一登记保留原计划字节、意向和冻结模型。若旧版直接构造的计划无法按原摘要读回，保留计划和审批原件，重新构造并独立审批，禁止移动或改名复用旧批准。

通过[统一入口登记委托](colab-research.md#演练一次研究委托)时，操作者使用研究登记摘要。研究员用 `ws.test_neural(plan.key)` 接收已完成的演练。多宽度计划会复核原计划、审批、全部分片、正常释放记录和每个候选的模型摘要。核验通过后，`result.metrics["candidate_scores"]` 按登记顺序给出宽度、训练损失、验证损失和选中标记，「模型宽度对照」展示相同读数。任何候选的证据缺失都应先核对原件。接收时不会再派单。只复用冻结权重的后续轮次没有新一轮选参记录。

## 训练、复算与推理

[模型 API](../python/fertile_finance/domain/hosted_neural.py)只接受按时间递增的正数 `Decimal` 收盘价。传入数组本身不包含标的、时间戳或授权。调用者须单独核查原始清单、数据摘要、可见时刻和版本，并在导入时固定三者的关联。

```python
from fertile_finance.domain import hosted_neural as nn

model = nn.train(closes, train_bars=180, validation_bars=48, purge_bars=5,
                 horizon=5, warmup=16, hidden_dim=8, epochs=20,
                 seed=42, learning_rate="0.05", targets=nn.TARGETS)
key = nn.model_digest(model)
nn.validate(model, expected_sha256=key, closes=closes)
next_outputs = nn.predict(model, available_closes)
```

`validate` 检查精确字段、整数边界、矩阵形状和标度。传入独立保存的 `expected_sha256` 才会检查身份。提供原切片 `closes` 时逐字节复算整个工件，包括验证指标。推理只使用截止当时可见的最近 `warmup` 根收盘价。输出是小数字符串，无仓位、信号或委托信息。

| 输出 | 区间与单位 |
| --- | --- |
| `forecast_return` | 从 t 收盘到 t+h 收盘的简单收益率，1% 表示为 `0.01` |
| `volatility` | 期间 h 个逐日简单收益率的平方和开方，未年化 |
| `drawdown` | 含 t 与 t+h 两端的最大峰谷跌幅，用非负比例表示，初始收盘价也可成为峰值 |

输入按序为 1、⌊warmup/2⌋、warmup−1 期收益及 warmup−1 期实现波动和回撤。观察时点为当根收盘已可见之后。所有标签止于各自窗口内，训练窗与验证窗之间至少隔开 h 根。验证首行可回看之前可见的历史。标准化均值和总体标准差只从训练例计算。按 10⁻¹⁰ 比例单位量化，标准差下限一个单位。标准化后的训练目标和特征截断至 ±4。隐藏层用上限为 4 的 ReLU，权重和偏置限制在 ±2，使用百万分之一定点。乘除按最近值取整，正中间向较大值舍入。平方根向下取整。

训练使用全批次梯度下降，对每个样本各头的标准化 Huber 损失求和后取样本平均，拐点为 1。报告的训练和验证损失按原始比例计算，拐点为 `0.01`，在样本与输出头上平均，另列各头验证 MAE。风险输出取非负值，回撤上限为 1，收益下限为 −1。分片按隐藏层宽度试验，同一批观察不可按试验次数重复计数。比较使用验证损失升序，平局用试验序号。即使最优候选未达到登记的损失上限，仍保留工件和 `meets_threshold=false`，供检查失败原因。窗口可能重叠，多个候选的验证结果也有选择偏差。该损失不能解释为交易回报或显著性。

| 参数 | 支持范围 |
| --- | --- |
| `warmup`、`horizon` | 4–128、1–64，单位均为 bar |
| 样本数 | 至少 8 个训练例及 4 个验证例，输入共不超过 32768 根 |
| `hidden_dim`、`epochs`、`seed` | 1–32、1–256、0–2147483647，输入根数 × 宽度 × 轮数不超过 2000000 |
| `learning_rate` | 十进制文本 0.0001–0.5，至多六位小数 |
| `targets` | 表中三项的非空有序子集，禁止重复 |

## 受管计划与交付

[程序约束](../python/fertile_finance/runtime/research/neural_shard.py)只接收 `research.v4` 的 `deep_learning_factor`。审批锁定一个 `dataset_bars`，同一不可变引用兼做 universe，无其他输入、模型或代码。日频、开发区、质量 `verified`、审核 `approved`，仅取选定标的和时间窗。核查清单、分区摘要、端点与行数，拒绝重复 UTC 日、缺口标记、复权口径变化以及不满足 `event ≤ first_available ≤ recorded ≤ as_of` 的记录。每根收盘的首次可用时刻还须早于下一根事件。此程序使用公开可见时钟。若要求按实际接收时间交易，须另核对接收时钟和交易日历。不要将归档日当成历史可见证据。

按快照行中的 `instrument_id` 原样填写 `instrument`。目录标的使用[共享身份校验](../python/fertile_finance/core/market_identity.py)，例如合成标的 `etf:EXAMPLE:XNYS` 和 `stock:EXAMPLE:XNAS`。即使简称相同也不能省略类别或场所。旧快照仍可用其原有代码（如 `DEMO.XNAS`）。只给期权根、擅自改写大小写或改用其他上市地点均无法指定原序列。

- 矩阵采用 `time_major`、`[总期数, 1, 5]`、`decimal_exact` 与 `exact_decimal`。v4 的隔离期为 `purge_bars + embargo_bars`，训练末到验证首还须满足 v4 校验的日历间隔。
- 网格使用 `grid`、`mlp_tabular_v1`、`canonical_json_weights`。参数名为 `instrument`、`targets`（英文逗号连接）、`warmup`、`epochs`、`learning_rate` 和 `hidden_dim`。仅最后一项可有 1–8 个不同值。试验数等于宽度数。并行数和 `batch_size` 相同，至多 4 且不得超过试验数。超出许可并行度会阻断。
- 主指标为 `validation_huber_loss`，方向 `minimize`，权重仅此项且为文本 `1`。没有组合交易、费用和收益模拟。不接受旧版矩阵学习工件或 pickle。
- 托管必须使用另行批准的 `hosted_colab` 计划及生产控制器。CPU 和 GPU 使用同一固定程序，GPU 路径需要已安装且兼容的 PyTorch 与 CUDA。远端探针核查设备、可用显存、磁盘和预装依赖。缺失时停止，不在控制机安装补丁。调度器保留已有的授权调度和设备降级规则。GPU 仅用于整数训练运算，控制端仍以 CPU 全量复算。未测量真实 GPU 加速比。
- 仅传固定探针、随机挑战、固定训练程序、训练区标准化样本、受限参数和摘要。派生样本仍受数据许可约束。验证样本、原始收盘价、标的、审批和凭据留在控制端。再训练、评分和权重比对在控制端完成。
- `computations/<program>/shards/` 保存分片回执，`models/<sha256>.json` 保存各候选，`reports/<plan.key>.json` 的 `training` 记录试验、选中摘要、源清单与数据摘要。报告的 `purpose` 为 `neural_training`，无列求和或交易评分。正常释放后控制器才封存本地尝试证明。用 `neural_shard.read_model(runtime, plan, outcome)` 复核后取模型。孤立的远端权重不能证明任务或交付成功。

实际托管准入、费用与回收见[总仓操作说明](https://github.com/viramoon/fertile/blob/main/docs/hosted-neural.md)及[调度器](colab-research.md)。旧 `approved-column.v1` 继续独立处理。
