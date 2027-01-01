# 受管 Colab 程序能力表与矩阵程序

本页对应 [viramoon/fertile#293](https://github.com/viramoon/fertile/issues/293) 的 finance 第一阶段，即 finance#454。受管 Colab 会话只运行控制器批准的程序。计划正文、任务包和 agent 都不能提交可执行代码。

> [!IMPORTANT]
> 已验证的只有本地 CPU 参考、隔离子进程中的 CLI 替身和模拟调度。真实 Colab GPU 运行、GPU 收据、端到端耗时和费用对比都还没有验证。报告里出现的 `remote_gpu` 只能来自真实的 CUDA 整数计算：worker 必须同步设备并给出显存峰值。

## 能力表

[`core/managed_capabilities.py`](../python/fertile_finance/core/managed_capabilities.py) 的 `PROGRAMS` 是唯一清单，SDK 预检、生产调度和执行器都读它。

| 程序 | 用途 `purpose` | 覆盖任务 | 输入 | 运算 | 控制器参考 |
| --- | --- | --- | --- | --- | --- |
| `approved-column.v1` | `column_sum` | 任意计划中的单列合计 | `dataset_bars`、`dataset_options`、`factor_panel` 的一列 | int64，百万分之一定点 | 完整重算合计 |
| `approved-neural.v1` | `neural_training` | `deep_learning_factor` | 单个 `dataset_bars` | float32 训练，Decimal 评估 | 按种子在 CPU 回放，误差在声明容差内 |
| `approved-matrix.v1` | `matrix_compute` | `factor_mining`、`factor_correlation`、`factor_combination_search` | 至多一个 `dataset_bars`，加若干 `factor_panel` | int64 定点，相关系数在控制器上用 Decimal 计算 | 按确定性抽样精确重算 |

`admit(declaration, authority=None, now=None)` 按固定顺序返回全部拒绝原因，空元组表示准入：

- `unknown_task`、`program_not_approved`、`task_not_covered`：未知任务、未批准的程序（包括任意代码）、程序不覆盖该任务；
- `worker_digest_mismatch`：worker 完整字节的摘要与批准值不一致；
- `venue_not_hosted`：执行场所不是 `hosted_colab`；
- `compute_mode_unsupported`、`input_kind_unsupported`：计算模式或输入种类不在能力表内，例如 `corr_matrix_refs`、`model_refs`、`factor_definition`；
- `over_request`：分片数超过程序上限，或多于可分条目；
- `grant_missing`、`grant_revoked`、`grant_expired`：无授权、授权已撤销或已过期；
- `budget_exceeded`：估算 CU 超过预算；
- `gpu_required_unavailable`：`compute=gpu_only` 但没有 GPU。

`authority=None` 只检查审定声明，供 SDK 在取得授权前预检。拒绝只返回原因，不预留预算、不分配会话、不写结果，也不扩大权限。

`gpu_only` 没有 CPU 回退。调度器为它分配 GPU 档位。worker 在 `remote_gpu` 下找不到 CUDA 时直接失败，会话按异常释放，不写分片回执，也不会改用 CPU 重试。`prefer_gpu` 仍按原有调度规则选择档位。

## 矩阵程序

[`runtime/research/matrix_compute.py`](../python/fertile_finance/runtime/research/matrix_compute.py) 用 `MatrixProgram.from_plan(request, approved_worker_sha256)` 从审定计划导出全部参数，批准本身不增加任何参数：

- 输入：`dataset_refs` 中至多一个 `dataset_bars`，加上 `factor_refs` 中的 `factor_panel`；
- 回看期：`search_space.param_grid` 的 `lookback_bars`，为 1..64 的整数；
- 窗口：从训练开始到验证结束，外加 `as_of_ns`；
- 抽样比例：`exact_decimal` 模式为全部条目，其他模式取 `spotcheck_fraction`；
- worker 摘要：[`matrix_worker.py`](../python/fertile_finance/runtime/research/matrix_worker.py) 完整字节的 SHA-256。

### 输入对齐

`bind()` 把所有输入对齐到一张矩形网格（标的 × 时点），否则拒绝：

- 任何行的 `exchange_ts_ns` 落在窗口外，或 `first_available_ts_ns` 晚于 `as_of_ns`，拒绝为 `cross_window_leakage`。程序不静默过滤这些行。
- 缺单元格、缺口 K 线或空收盘价拒绝为 `missing_data`，不插值。因子面板缺格也是 `missing_data`；多出标的或时点，或混入第二个 `factor_id`，拒绝为 `misaligned_input`。
- 其他拒绝原因：重复行 `duplicate_row`，快照不符 `wrong_snapshot`，缺输入 `missing_input`，历史不足 `insufficient_history`，超出规模 `split_input`。

定点口径：

- 收益为 `floor(10000 × (c[k+1] − c[k]) / c[k])`，由有理数精确计算，绝对值上限 2^16。
- 动量序列是最近 L 个收益之和，从第 L−1 个收益起有效。
- 因子值按 1e-4 定点换算，精度更细的值拒绝为 `excess_precision`，绝对值上限 2^22。
- 收益 k 对齐其结束时点的因子值，信号只和下一期收益比较，不使用未来数据。

### 三类内核

序列依次为各回看期的动量，再加各因子面板。

| 任务 | 条目 | 每个条目的整数指标 | 控制器汇总 |
| --- | --- | --- | --- |
| `factor_mining` | 每条序列取正、反两个方向 | 与下一期收益同号数、异号数、乘积和 | `best`：同号减异号最大的条目 |
| `factor_correlation` | 序列两两配对（上三角） | 样本数、Σx、Σy、Σx²、Σy²、Σxy | `pearson`：合并样本 Pearson 相关，Decimal 精度 60，保留 12 位小数 |
| `factor_combination_search` | 权重取 {−1, 0, 1}^S 且首个非零权重为正，S ≤ 5 | 同号数、异号数、乘积和、信号翻转次数（换手代理） | `best` |

各项上界保证 int64 累加不会溢出：

- 每个分片至多 65,536 个单元格、16 条序列、256 个条目；
- 组合权重绝对值之和不超过 8。

CPU 用纯 Python 整数。`remote_gpu` 用 torch int64 张量，并校验所有中间张量都在 CUDA 上。

### 分片、验证与合并

- 条目按编号 `items[index::shards]` 分给各分片。每个分片拿到完整矩阵和自己的条目，不重复计算同一条目。
- 控制器收到结果后按以下顺序核对，任一项不符即拒绝：
  - 规范 JSON 字节、任务摘要、尝试、引擎和单元格数；
  - 条目编号必须完整且有序，否则报 `wrong or lost items`；
  - 按 `sha256(尝试, 输入, 序号)` 排序取前 `ceil(条目数 × 抽样比例)` 个条目，用独立写法的 `reference()` 精确重算，任一不等即报 `result_out_of_tolerance`。
- 抽样比例小于 1 时，单次尝试只能发现被抽中条目的篡改。需要全量保证时使用 `exact_decimal`。
- `MatrixComputation` 保存规范化指标文本，并能从字段重新推出产物摘要；修改任何一项都会拒绝。相同输入和指标在另一次尝试中不算新观测。
- `DispatchReport` 用 `purpose=matrix_compute`，并增加 `matrix` 字段：任务、条目数、已抽查数、指标摘要、全部指标行，以及 `best` 或 `pearson`。`total_units` 为空。合并时条目必须覆盖 0..N−1 且各出现一次。
- 本机证明为 `verified-matrix.v1`。[执行回执](execution-receipts.md)把它记为 `compute_type=matrix_compute`，仍需正常释放并有同一尝试的本机证明才标记 `computation_verified`。

## 计量

沿用原有会话账本和策略授权计量：

- 每次尝试按分配档位和墙钟秒数结算 CU，GPU 档位另计 GPU 秒。
- 重复回执按 `value_digest` 去重，只计一次结果。
- 准入拒绝不产生任何计费记录。
- 执行中撤销授权会停止归并，已开的会话照常释放并结算，不写分片回执和报告。

## 验证

```bash
PYTHONPATH=python:tests python -B -m unittest -v test_matrix_managed
PYTHONPATH=python:tests python -B -m unittest -v test_shard_computation test_neural_shard test_hosted_neural
```

`test_matrix_managed` 覆盖：

- 能力表和准入原因；
- 三类内核对独立参考逐条一致，分片前后一致；
- 定点收益与动量精确；
- 跨窗口泄漏、缺失数据和错位输入被拒绝；
- 篡改、丢失、外来和超差结果被拒绝；
- 三类任务各自的模拟端到端调度、重复回执去重和报告读回；
- 拒绝时零会话、零计费；
- `gpu_only` 无 CUDA 时失败关闭；
- 执行中撤销、恢复复用和丢失回执。

GPU 对照测试只在本机有 CUDA 时运行，否则只断言 `remote_gpu` 不会回退。

## 缺口

`GAPS` 列出的家族没有受管程序，提交后一律拒绝：

- 有界张量表达式
- GBDT
- 跨资产注意力
- 排序损失
- 波动率曲面
- 状态空间模型

以下也还不支持：

- 以 `corr_matrix_refs` 为输入；
- 多特征 MLP/TCN/GRU 训练；
- 真实 Colab GPU 收据，以及与 CPU 路径的耗时和成本对比；
- Web 与前端展示。

总仓 fertile 需在后续版本更新锁定的 finance 提交后，才能在生产中使用 `approved-matrix.v1`。
