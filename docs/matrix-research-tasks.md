# 矩阵化研究任务内核：批量因子 DAG 挖掘评价与分块 2D 因子相关性矩阵

从 [模块地图](agent-map.md)、[数学工具索引](math-index.md) 或 [研究对象与数据契约](research-data-contracts.md) 进入。数据脱敏与合成样本规则遵循 [数据入仓防护](data-guard.md)。本文档说明两个确定性矩阵化研究任务领域内核的数学口径、分片与抽检机制、失败隔离边界以及输出契约。

查看[算子归属与离线规模测试](matrix-operator-benchmark.md)，核对主机回退、真实设备计时及单块与全流程成本。受管 Colab 会话不运行这些内核，只运行[受管矩阵程序](managed-gpu-programs.md)的固定整数家族，且不自动回退。

## 模块与分层边界

两个内核均严格位于 `domain` 层（`rank 2`），遵守 [`scripts/check_python_layers.py`](../scripts/check_python_layers.py) 的单向依赖约束（仅导入 `core/` 与同层 `domain/`，不导入 `runtime/`）：

| 任务内核 | 实现模块 | 输入/输出契约 | 运行时后端 |
| --- | --- | --- | --- |
| Task 1：批量因子 DAG 挖掘与评价 | [`domain/matrix_factor_mining.py`](../python/fertile_finance/domain/matrix_factor_mining.py) | 输入 `research-dataset.v1` + `factor-dag.v1`；输出 `factor-observation-snapshot.v1` 与 `matrix-factor-mining-report.v1` | 纯标准库 34 位 `Decimal`（`python3 -B -S`）与可选 `numpy` / `torch`（CPU 或 CUDA）分块矩阵加速 |
| Task 2：分片上三角分块 2D 因子相关性矩阵与冗余筛查 | [`domain/matrix_factor_correlation.py`](../python/fertile_finance/domain/matrix_factor_correlation.py) | 输入有序 `ObjectRef` 因子面板；输出 `factor-corr-matrix.v1`、分块存储 `CorrelationTileStore` 与 `factor-redundancy-screening.v1` | 纯标准库 34 位 `Decimal`、`stdlib_float64` 与可选 `numpy` / `torch`（CPU 或 CUDA）掩码矩阵乘（GEMM） |

---

## 1. 批量因子 DAG 挖掘与评价（`domain/matrix_factor_mining.py`）

### 1.1 时点面板输入与确定性分片执行

- **时点对齐面板（`MatrixPanelInput`）**：绑定固定 `universe_ref`、`dataset_refs`、严格递增的 UTC 纳秒序列 `timestamps_ns`、`decision_cutoff_ns`、有序 `asset_ids`、精确 `Decimal` 输入列与收盘价序列（传入任何 `float` 立即抛出 `PrecisionViolationError`）。`MatrixPanelInput.from_equity_bars` 直接复用 `validate_pit_equity_slice` 拦截未来可见数据（`PitLookaheadError`）、幸存者回填（`SurvivorshipBackfillError`）与留出分区越界（`HoldoutContaminationError`）。
- **分片与子块调度**：
  - `plan_factor_mining_shards` 按 `candidate_batch_size` 与 `num_shards` 将候选 `FactorMiningCandidateSpec` 划分为确定性批次分片；
  - `execute_factor_mining_shard` 在每个 shard 内按 `block_shape = (time_block, asset_block)` 分块执行 23 个封闭 `factor-dag.v1` 白名单算子（时序窗口算子自动保留 `window - 1` 预热重叠边界，横截面算子在同一时刻有效标的上求值）；
  - `merge_factor_mining_shards` 按原始提交顺序确定性归并各 shard 的候选结果与资源回执，保证 `num_shards=1` 与多 shard 执行产出一致的 `ObjectRef` 摘要。

### 1.2 向量化后端与确定性种子 CPU `Decimal` 抽检

- `resolve_matrix_backend` 在 `requested_backend="auto"` 下按 `torch_cuda -> torch_cpu -> numpy -> decimal_exact` 自动选择可用后端；在无第三方包的纯标准库环境（`python3 -B -S`）下自动落入 34 位 `Decimal` 精确求值。
- 当实际执行后端为 `numpy`、`torch_cpu` 或 `torch_cuda` 时，内核按 `SHA256(f"{spotcheck_seed}:{candidate_id}")` 派生确定性伪随机种子，在预热期后的网格单元中按 `spotcheck_fraction` 与 `min_spotcheck_cells` 抽取样本，调用纯标准库 34 位 `Decimal` 参考求值器（`FactorParameterInstance.evaluate_panel`）逐格核对：
  - 缺失状态（`None` vs 有限值）不一致，或最大绝对误差 `max_abs_diff > abs_tol` 时立即判为抽检失败（默认按候选隔离为 `spotcheck_tolerance_exceeded`，或在 `fail_batch_on_spotcheck_breach=True` 时直接抛出 `SpotcheckToleranceError`）。
  - `BackendExecutionReceipt` 完整记录 `requested_backend`、`actual_backend`、`compute_dtype`、`peak_memory_bytes`、`runtime_ns`、`runtime_ms`、`spotcheck_seed`、`spotcheck_cells`、`max_abs_diff`、`abs_tol` 与 `spotcheck_passed`。

抽检从预热后的第一行开始，按时间、标的的顺序对单元格编号。使用相同种子抽取编号，再按面板宽度还原坐标。全量核对也按此顺序迭代，无需先生成整张坐标列表。

`cs_rank` 在每个时刻对有效值排序一次。若有 m 个有效值，其中 L 个小于当前值、E 个与它相等，则并列平均秩归一化为 `(2L + E - 1) / (2(m - 1))`。只有一个有效值时取 `0.5`，缺失格始终保留为空。`Decimal` 路径复用秩相关的整数平均秩计算，最后用 34 位上下文做除法。NumPy 路径在时间块内按行定位相等值的起止位置，再写回原列。每行 N 列的排序复杂度为 O(N log N)，B 行时间块的临时数组占用 O(BN)。

设置 `evaluation_window` 后，`scored_observations` 只计预热结束且落在闭区间内的有效格，`eligible_observations` 为这些行的总格数，`coverage_ratio` 为两者之比。窗口足以形成标签、但窗口内全缺失时，覆盖率为零。全量都缺失或窗口太短时仍报告候选失败。观察快照的计数和身份始终基于全量面板，切窗不改写快照。

### 1.3 单标的与小截面禁止伪造横截面 IC 硬规则

评价口径严格按面板标的数 $N$ 与有效配对截面门槛 `min_cross_section`（$\ge 2$，默认 `5`）分流：

1. **完整横截面模式（`N >= min_cross_section` 且存在满足有效配对门槛的会话）**：
   - `evaluation_mode = "cross_sectional_panel"`，`ic_applicability = "applicable"`。
   - 仅在有效配对标的数 $\ge \text{min\_cross\_section}$ 的时刻计算横截面 Pearson IC 与 Spearman Rank-IC（并列采用平均秩）及其信息比 `cross_sectional_icir`、`cross_sectional_rank_icir`。
   - 按精确 34 位 `Decimal` 计算等权分组组合（`QuantileGroupSummary`）、价格漂移后换手率 $\sum_i |w_{t,i} - w^{\text{drift}}_{t-1,i}|$、交易费率 $\text{turnover} \times \text{cost\_bps} / 10000$ 与扣费净收益 $(1 + r_{\text{gross}})(1 - \text{fee}) - 1$。
2. **单标的时序/事件模式（`N == 1`）**：
   - `evaluation_mode = "single_asset_time_series"`，`ic_applicability = "not_applicable_single_asset"`。
   - **硬规则**：`cross_sectional_ic`、`cross_sectional_rank_ic`、`cross_sectional_icir`、`cross_sectional_rank_icir` **必须全部为 `None`**（在契约构造层面对非 `None` 赋值直接抛 `MatrixFactorMiningError`），严禁在单标的数据上伪造横截面 IC。
   - 改算 `TimeSeriesEventMetrics`：按信号方向 $d_t \in \{-1, 0, +1\}$ 与精确净额 $N_t = d_t (P_{t+h} - P_t) - P_t \cdot \text{cost\_bps} / 10000$ 统计严格正净额方向命中率（`directional_hit_rate`）、扣费前后均值与累计收益、换手率、时序 Sharpe 及沿时间轴的序列秩相关 `time_series_rank_corr`。
3. **有效截面不足模式（`1 < N < min_cross_section` 或所有时刻有效配对数 `< min_cross_section`）**：
   - `evaluation_mode = "small_cross_section_time_series"`，`ic_applicability = "insufficient_cross_section"`，同样严格令全部横截面 IC 字段为 `None`，输出时序方向与精确扣费净收益指标。

所有有效候选同步输出按时间子窗口与波动率分段（`low_vol` / `high_vol` 或显式 `regime_labels`）汇总的稳定性指标 `RegimeStabilityMetrics`。

[SDK 逐决策发布](research-agent-sdk.md#逐决策冻结与重算270)固定 `MatrixFactorMiningConfig.decision_axis`。用 `time_series` 时按同一标的在不同格中的变化核对，用 `cross_section` 时按同一格中不同标的的变化核对。预热后在当前和过去均没有变化证据的格保持空值，不使用整个研究结束后才知道的方差追认历史分数。过滤后的分数用于快照、覆盖率和评价。没有指定该字段的旧批量评测保留原有整段检查，不能将这类整段候选筛选结果当作当时已知的研究决定。

### 1.4 单候选故障隔离与非实盘状态围栏

- 同一批次内个别候选出现以下错误时，独立记入 `BatchFactorMiningReport.failures`，**绝不中断同批次其余合法候选的求值**：
  - `insufficient_warmup`：推导的 `warmup_bars >= T - label_horizon_bars`；
  - `degenerate_zero_variance`：预热后所有截面或时序得分为常数（零方差）；
  - `empty_valid_observations`：预热后无任何非空观测；
  - `missing_upstream_column`：引用了面板未提供的 `(ObjectRef, column)` 或上游因子；
  - `pit_lookahead_violation`：包含负 `lag`、前视算子、`first_available_ts_ns > decision_cutoff_ns` 或留出分区引用；
  - `invalid_candidate_contract`：参数越界、有向环或非法节点定义；
  - `spotcheck_tolerance_exceeded`：向量化结果超出 CPU `Decimal` 抽检容差。
- 所有产出的候选定义、物化观测快照 `FactorObservationSnapshot` 与报告固定标记 `review_state = "candidate"`、`verification_state = "independent_recomputed"` 且 `trading_enabled = false`，不会自动进入审批或实盘执行通道。

### `matrix-factor-mining-report.v1` JSON 结构示例

```json
{
  "schema_version": "matrix-factor-mining-report.v1",
  "universe_ref": {
    "kind": "dataset_bars",
    "id": "us/universe_1d",
    "version": 1,
    "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
  },
  "dataset_refs": [
    {
      "kind": "dataset_bars",
      "id": "us/bars_1d_dev",
      "version": 1,
      "digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222"
    }
  ],
  "window_start_ns": 1704067200000000000,
  "window_end_ns": 1706054400000000000,
  "decision_cutoff_ns": 1706140800000000000,
  "num_bars": 24,
  "num_assets": 1,
  "review_state": "candidate",
  "verification_state": "independent_recomputed",
  "evaluations": [
    {
      "candidate_id": "cand/spy_mom",
      "evaluation_mode": "single_asset_time_series",
      "ic_applicability": "not_applicable_single_asset",
      "cross_sectional_ic": null,
      "cross_sectional_rank_ic": null,
      "cross_sectional_icir": null,
      "cross_sectional_rank_icir": null,
      "coverage_ratio": "1",
      "mean_turnover": "0.35",
      "review_state": "candidate",
      "verification_state": "independent_recomputed",
      "trading_enabled": false
    }
  ],
  "failures": [],
  "aggregate_receipt": {
    "requested_backend": "auto",
    "actual_backend": "numpy",
    "compute_dtype": "float64",
    "peak_memory_bytes": 65536,
    "runtime_ns": 1250000,
    "runtime_ms": "1.25",
    "spotcheck_seed": 20261225,
    "spotcheck_cells": 20,
    "max_abs_diff": "0",
    "abs_tol": "0.00001",
    "spotcheck_passed": true
  }
}
```

---

## 2. 分块 2D 因子相关性矩阵与冗余筛查（`domain/matrix_factor_correlation.py`）

### 2.1 上三角分块分片计算与确定性归并

- **相关性目标与方法**：
  - `target="factor_value"`：在 `[window_start_ns, window_end_ns]` 内对齐 `(timestamp, asset)` 因子观测向量；
  - `target="factor_return"`：结合精确 `close_prices` 计算每期截面去均值 L1 归一化的多空因子收益序列（单标的时按信号方向乘标的简单收益）；
  - `method="pearson"` 或 `"spearman"`（平均秩处理并列），支持 `pairwise_complete`、`listwise_complete` 与 `cross_section_intersection` 三种缺失配对规则及 `min_valid_pairs` 最小有效对数门槛。
- **分块矩阵乘（GEMM）与归并核验**：
  - 对 $F$ 个有序因子与 `block_size`，将矩阵划分为 $B = \lceil F / \text{block\_size} \rceil$ 个块，仅调度 $B(B+1)/2$ 个上三角分块 `(0 <= row_block <= col_block < B)` 均衡分配到 `1..num_shards` 个 shard。
  - 在 `numpy` / `torch`（CPU 或 CUDA）后端下，通过行均值平移后的掩码矩阵乘（`M_x @ M_y.T`、`X_0 @ Y_0.T` 等）或预归一化秩矩阵乘计算每个分块；在无第三方包环境下支持 `decimal_exact` 与 `stdlib_float64`。
  - 确定性归并器逐块校验 `sha256`、对角块对称性（`C[i, j] == C[j, i]`）、对角线约束（`pair_count >= min_valid_pairs` 时精确为 `1`，否则为 `None`）、数值边界 `[-1, 1]`，并以独立种子执行 CPU 34 位 `Decimal` 精确参考抽检（超出 `max_allowed_abs_diff` 立即抛 `CorrelationSpotcheckError`），产出 `FactorCorrelationMatrix`（`factor-corr-matrix.v1`）与 `CorrelationTileStore`。

### 2.2 增量追加因子分块复用

`append_factors_to_correlation_matrix` 向既有 $F_{\text{old}}$ 因子矩阵尾部追加 $K$ 个新因子发布新版本时：

- 所有既有完整上三角分块 $0 \le i \le j < \lfloor F_{\text{old}} / \text{block\_size} \rfloor$ 直接从 `previous_tile_store` 按 SHA-256 校验后原样复用（记录于 `reused_tile_coords`，零重算）；
- 仅对新增及跨边界列块 $j \ge \lfloor F_{\text{old}} / \text{block\_size} \rfloor$ 规划分片计算（记录于 `computed_tile_coords`）；
- 归并后调用 `validate_incremental_factor_append` 校验原因子前缀顺序、完整历史分块 `sha256` 不变性及尾部未满块左上历史子矩阵逐格一致（同时拒绝 `listwise_complete` 下的增量追加以防新因子缺失改变历史样本交集）。

### 2.3 分块子集部分读取与冗余筛查

- **最小分块子矩阵查询（`query_correlation_submatrix`）**：对任意查询因子子集，经 `FactorCorrelationMatrix.plan_block_slice` 仅从 `CorrelationTileStore` 读取相交上三角分块并校验 `sha256`（不相交分块文件零读取），自动按对称性还原 $(M \times M)$ `values` 与 `pair_counts`。
- **优先级/贪心冗余筛查（`screen_redundant_factors`）**：
  - 支持显式传入精确 `Decimal` 质量优先级 `priority_scores`（如验证段 ICIR 或净收益，降序排列并以输入顺序确定性打破平手）；
  - 仅读取候选子集相交分块，依次保留高优先级代表因子并剔除与已保留因子满足 $|\text{corr}| > \text{max\_corr\_threshold}$ 的冗余候选；
  - 输出 `RedundancyScreeningReport`（`factor-redundancy-screening.v1`），包含 `retained_refs`、`pruned_refs`、逐个剔除因子的触发同业证据链 `prune_decisions`（`dominant_retained_ref`、带符号 `trigger_correlation`、`trigger_pair_count` 与全部超阈值 `exceeding_peers`）以及保留因子子矩阵 `retained_submatrix`，直接供下游组合权重优化消费。

---

## 本地离线验证命令

在纯标准库（`-S`）或装有 `numpy` / `torch` 的虚拟环境中均可直接运行：

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_matrix_factor_mining_and_corr.py" -v
PYTHONPATH=python python3 -B -m unittest discover -s tests -p "test_matrix_rank_windows.py" -v
python3 -B scripts/check_python_layers.py
python3 -B scripts/data_guard.py --show-paths staged
```

安装 NumPy 后，运行 `PYTHONPATH=python python3 -B tests/benchmark_matrix_rank.py` 可对照两条排名路径。脚本使用 4 行、500 到 2,000 列的无量纲合成矩阵，逐格核对结果，分别报告五轮进程 CPU 耗时中位数和单独一轮的 `tracemalloc` 分配峰值。将 `PYTHONPATH` 指向基线提交的 Python 源码即可用同一脚本复测。

组合净值触及或跌破零时保留当期全部损失，标记 `liquidated` 并停止复投。训练或验证发生清算的试验不能获选。

SDK 分开计算训练与验证指标，标签终点必须在对应窗口内。调仓和分组只用当期可见分数及价格。持仓缺少下一期价格时保留当期换手与费用，标记评价缺口。冻结的网络和组合在本次数据截止时刻才可见，历史柱时间仅表示观测时点。

同刻多标的的事件回报先等权平均，再按期复投，净值耗尽即停止。方向命中取精确净额的符号。归并前核验分片集合、候选集合、计算配置与输入面板，混合或缺失的结果不能发布。

三列 VWAP 只配对同一根柱的金额和成交量，最少观测按交集计数。参数绑定后重新检查窗口上限，ddof 只允许非负整数。
