# 确定性小模型 `safetensors` 训练转因子、带约束多因子组合优化与统一 Research Agent SDK

从 [模块地图](agent-map.md)、[数学工具索引](math-index.md)、[矩阵化研究任务内核](matrix-research-tasks.md)、[`research.v4` 协议](research-v4-protocol.md) 或 [物理隔离 Holdout 的 Drive 研究快照](drive-research-library.md) 进入。数据脱敏与合成样本规则遵循 [数据入仓防护](data-guard.md)，底层对象信封与安全模型契约见 [研究对象与 PIT 数据契约](research-data-contracts.md)。

本文档定义矩阵化研究 Task 3（小模型 `safetensors` 确定性训练、断点恢复与冻结推理转候选因子）、Task 4（精确 `Decimal` 带约束多因子组合与多参数联合优化及隔离留出审计），以及串联七类研究目录与四类 `research.v4` 任务的统一 `ResearchAgentSDK` 与 CLI。所有核心功能均可在纯 Python 3.12 标准库环境（`python3 -B -S`）与安装 `numpy` / `pyarrow` / `torch` 的加速环境中确定性运行，且**全程保持零实盘/委托权限（`trading_authority = "none"`）**。

---

## 模块职责与分层边界

三个模块严格遵守 `scripts/check_python_layers.py` 的单向依赖顺序（`core < data_layer < domain < runtime`）：

| 模块路径 | 所属层 | 契约 / Schema | 核心职责 |
| --- | --- | --- | --- |
| [`domain/matrix_deep_learning.py`](../python/fertile_finance/domain/matrix_deep_learning.py) | `domain` (`rank 2`) | `model-artifact.v1` / `matrix-deep-learning-report.v1` | Task 3：`mlp-v1` / `tcn-v1` / `gru-v1` 确定性训练循环、纯标准库二进制 `safetensors` 检查点断点续训、跨窗 `purge`/`embargo` 与 `train_only` 预处理隔离、冻结推理转候选因子面板及 `PointInTimeFactor` |
| [`domain/matrix_factor_combination.py`](../python/fertile_finance/domain/matrix_factor_combination.py) | `domain` (`rank 2`) | `factor-combination-manifest.v1` / `evaluator-holdout-reveal.v1` | Task 4：精确 `Decimal` 扣费五目标与六硬约束多因子权重/参数联合搜索、完整试验集与基线对比、Holm / CSCV / Deflated Sharpe 多重检验审计、范围免责声明与独立 `sole_evaluator` 追加式留出揭盲账本 |
| [`runtime/research/agent_sdk.py`](../python/fertile_finance/runtime/research/agent_sdk.py) | `runtime` (`rank 3`) | `research-agent-response.v1` / `research-agent-queue.v1` | 统一 `ResearchAgentSDK` 类与 CLI（9 类零副作用只读探索校验命令 + 受控收件箱/发布/跟踪/四任务执行/临时目录清理确认入目录/跨 Study `ObjectRef` 二次复用） |

---

## 1. Task 3：确定性小模型 `safetensors` 训练、断点恢复与推理转候选因子（`domain/matrix_deep_learning.py`）

### 1.1 封闭声明式小架构与多后端确定性训练

- **封闭架构注册表**：仅允许三类声明式小模型架构（支持短别名与 `model-artifact.v1` 规范名双向归一化），拒绝任何动态模块路径或任意代码对象：
  - `mlp-v1`（`mlp_tabular_v1`）：多层感知机截面回归头（`1..4` 层隐藏层，$\tanh$ 激活 + 线性标量读出）；
  - `tcn-v1`（`tcn_sequence_v1`）：严格因果左填充膨胀一维时序卷积（仅读取 $[t - S + 1 \dots t]$，膨胀系数 $2^l$，残差投影 + 末步线性读出）；
  - `gru-v1`（`gru_sequence_v1`）：门控循环序列网络（因果状态递推 $z_s, r_s, n_s, h_s$ + 末步线性读出）。
- **双轨真实梯度训练后端**：
  - `resolve_dl_backend("auto")` 按 `torch_cuda -> torch_cpu -> numpy -> stdlib_neural` 自动选择可用后端；
  - 在纯标准库 `python3 -B -S` 下，`stdlib_neural` 提供完整前向传播、解析反向传播（Huber Loss + 全局 L2 梯度范数裁剪）与解耦权重衰减 AdamW 更新循环（经有限差分梯度核验误差 $< 10^{-5}$），支持按验证集 Huber Loss 早停（`early_stopping_patience`）。

### 1.2 时点可见性对齐、`purge` / `embargo` 与 `train_only` 预处理

1. **因果可见时点核验**：`DeepLearningPanelInput` 按固定 `feature_refs` 顺序对齐特征面板，逐格核验 `first_available_ts_ns <= timestamps_ns[t] <= as_of_ns`，越界立即抛出 `PitLookaheadError`；任何携带 `"holdout"` 标识或越过 `holdout_boundary_ns` 的输入立即抛出 `HoldoutContaminationError`。
2. **跨窗标签成熟期防泄漏**：强制 `purge_bars >= horizon_bars + entry_latency_bars` 且 `val_window.start_ns - train_window.end_ns >= (purge_bars + embargo_bars) * bar_duration_ns`，同时剔除标签成熟时刻 `t_mat + embargo` 落入验证窗的尾部训练样本（违规抛出 `LabelLeakageError`）。
3. **仅训练集拟合归一化器**：中位数/零值填补、`zscore`（`ts_standardize_train`）与 `clip_range` 统计量（`FittedFeatureStats`）严格仅在训练窗口样本上拟合（`fit_scope == "train_only"`），验证窗口与全样本推理统一复用冻结训练集统计量。

### 1.3 纯二进制 `safetensors` 检查点、抢占续训逐位一致与反序列化安全

- **零 `pickle` 纯标准库 `safetensors` 读写器**：
  - `serialize_safetensors` 与 `deserialize_safetensors` 严格编码 8 字节小端无符号头部长度（`<Q`）+ 8 字节对齐的 UTF-8 JSON 张量表 `{dtype, shape, data_offsets}` + 原始小端 IEEE-754（`F64`/`F32`）与整型（`I64`/`I32`）字节流；
  - 读取前首先调用 `verify_safe_weights_bytes` 扫描二进制魔数，**无条件拒绝 Python Pickle 协议头（`0x80 0x02..0x05`）、ASCII Pickle 流、ZIP/PyTorch 归档头（`PK\x03\x04`）、`.pkl`/`.pt`/`.ckpt` 路径及可调用代码标记**（抛出 `UnsafeModelFormatError`）。
- **抢占断点续训逐位一致**：每个检查点同时保存当前模型张量、历史最优验证权重、AdamW 一二阶动量 `optm_*`/`optv_*`、步数计数器与损失历史，配合按 `(seed, epoch)` 纯函数派生的批次排列，中途抢占（`stop_after_epoch`）后从最近 `.safetensors` 检查点恢复续训，最终产出的 `weights_sha256`、`epoch_history` 与候选因子 `ObjectRef.digest` 与不中断运行**100% 逐字节一致**。
- **冻结推理转候选因子与 CPU 抽检**：训练完成后恢复最优验证轮权重，以固定种子抽取推理网格在纯标准库参考前向器上逐格核验 `max_abs_error <= spotcheck_abs_tol`，产出 `kind="factor_panel"`、`review_state="candidate"`、`trading_enabled=False` 的候选因子信封、`PointInTimeFactor`、`ModelArtifact`（`model-artifact.v1`）及英文短 Markdown 模型卡。

---

## 2. Task 4：带约束多因子组合优化与隔离 Evaluator 留出审计（`domain/matrix_factor_combination.py`）

### 2.1 联合搜索空间、精确 `Decimal` 扣费五目标与六硬约束

- **确定性搜索与单纯形/盒式投影**：直接复用 `domain/research_search.py` 的可重放轮次冻结器 `freeze_round`（`grid`、`random`、`sobol`、Kriging-believer `bayes`）以及精确 `Decimal` 盒式和超平面二分投影坐标优化器（`project_weights_to_box_sum` + `coordinate_descent`），在有序 `factor_refs` 与策略参数（`rebalance_horizon`、`turnover_penalty`、`shrinkage`、`threshold`）上联合搜索。
- **精确 `Decimal` 扣费组合评估**：全程在 34 位 `RESEARCH_CONTEXT` `Decimal` 下计算仓位价格漂移、调仓阻尼、换手率、佣金+滑点+融券成本与净值回撤（传入任何 `float` 立即抛出 `PrecisionViolationError`），支持五类目标：
  - `net_sharpe`（扣费年化夏普比，最大化）
  - `net_return`（扣费累计净收益，最大化）
  - `min_risk`（扣费年化波动率，最小化）
  - `calmar_drawdown`（扣费 Calmar 收益回撤比，最大化）
  - `min_turnover`（平均每期换手率，最小化）
- **六项逐试验硬约束核验**：对每个候选试验逐项核验 `long_only`、`sum_weights`、`min_weight`、`max_weight`、`max_turnover` 以及基于 `factor-corr-matrix.v1` 最小相交分块读取的活跃因子对相关性上限 `max_pairwise_corr`，在 `CombinationTrialResult` 中完整记录 `constraints_satisfied` 与 `constraint_violations` 明细。

### 2.2 完整试验集、多重检验统计审计、范围声明与隔离留出揭盲

1. **完整试验集与双基线**：`FactorCombinationSearchManifest`（`factor-combination-manifest.v1`）完整保留全部评估过的合规与违约 `trials`（绝不只留单一胜出者），并同步按同一精确 `Decimal` 引擎输出等权组合 `equal_weight` 与最优单因子 `best_single_factor` 基线及 `selection_rationale`。
2. **多重检验统计审计（`multiple_testing_audit`）**：调用 `domain/research_search_statistics.py` 计算分块自助法超额收益检验与 `holm` 步进校正 p 值、偶数等长验证折 `cscv` 过拟合概率 `pbo`，以及跨试验夏普离散度下的 `deflated_sharpe` 门槛审计数。
3. **显式最优范围免责声明（`optimality_scope`）**：将任何“已选组合”严格限定于已声明的候选因子集、搜索方法、成本模型、约束边界与 `dev` 分区试验预算内，明确声明不代表全局最优且不赋予任何实盘交易放行权限。
4. **物理与角色隔离的留出期揭盲（`evaluate_frozen_selection_on_holdout`）**：普通 worker、托管 Colab 与 `study-policy-grant.v1`（`sole_evaluator=False`）调用立即触发 `HoldoutAccessDeniedError`；仅持有 `role="sole_evaluator"`、`sole_evaluator=True`、`purpose="holdout"` 专属授权的独立评估器可在冻结已选权重与参数（零重拟合）的前提下对 `holdout` 分区求值，并向 `0o600` 追加式哈希链账本写入不可篡改的 `evaluator-holdout-reveal.v1` 揭盲序号与前置哈希。

---

## 3. 统一面向 Agent 的 Python SDK 与从零到一 CLI 工作流（`runtime/research/agent_sdk.py`）

`ResearchAgentSDK` 与 `python3 -m fertile_finance.runtime.research.agent_sdk` 屏蔽底层 Drive 文件夹 ID 与物理分区路径，所有命令统一返回无浮点、有界、游标分页的结构化 JSON（`research-agent-response.v1`）。字段名与状态码保持英文，`next_actions` 提供操作提示。所有只读命令在返回前通过工作区状态 SHA-256 指纹断言**零任务/队列/目录副作用**。

### 本地队列与执行凭证

先按[总仓研究流程](https://github.com/viramoon/fertile/blob/main/docs/research-workflow.md)核对安装版本、任务来源与执行者。同一计划的 `submit --mode publish` 和 `resume` 返回 `published`，仅表示**已登记到本地队列**。默认 `local_worker` 和显式 `--venue hosted_colab` 均如此。草稿角色名 `drive_inbox_only` 也不能证明文件已上传。

| 核对环节 | 所需证据 |
| --- | --- |
| 本地登记 | 按 `data.digest` 对照同一工作区的 `inbox/drafts/`、`catalog/object_catalog.v1.json` 内的 `study_plan` 和 `queue/plans_queue.v1.json`。用 `track` 读回状态、尝试数和完成片数。首次登记两项计数均为零 |
| 托管投递与认领 | 分别核对获准收件箱中同一计划的摘要与读回、有效认领及尝试编号。SDK 不写入调度器的 `research-in/plans/`。只有本地登记或统一账本时，投递与认领都未确认 |
| 计算与结果核验 | 远端校验通过只能证明该校验。逐片核对输入、程序、实际执行位置、观测、输出和独立核验回执。缺少计算或核验凭证时分别标记未计算或未核验。旧版 SDK 的 `verified_complete` 单独不能证明托管执行 |
| 会话释放 | 单独核对本次会话的释放和计量记录。清理本机临时目录不能证明托管会话已经释放 |

`execute` 在当前进程计算。托管计划在本机认领和计入新尝试前返回 `blocked_execution_venue`，按原计划摘要查询和核对托管回执，勿改场地重投。原有研究节点许可、调度器及设备回退规则维持不变。

### 3.1 最短可复制 CLI 命令速查（从零探索到跨 Study 复用）

以下片段在专用的合成工作区运行，示例目录和研究 ID 要替换为本次创建的值。第 6 步的小模型任务需要已登记的开发数据和因子面板，第 8 步还需完整的上游研究。首次从柱数据开始可先用 `factor_mining`。纯标准库示例使用 `-S`，若快照采用 Parquet，需改用装有对应 PyArrow 的研究解释器并去掉 `-S`。

```bash
# 1. 查询七大逻辑类别目录（支持 --category / --kind / --instrument / --cursor 分页）
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only catalog --limit 10

# 2. 查看数据集覆盖时间窗、PIT 水位、Colab/跨设备许可与缺口计数
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only coverage --category bars

# 3. 将 (kind, id, version) 解析并固定为不可变 ObjectRef（严禁 latest）
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only resolve \
  --kind dataset_bars --id synthetic/equities_1d --version 1.0.0

# 4. 在 dev 分区按列、标的与 first_available_ts_ns <= as_of_ns 有界采样（拒绝 holdout）
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only sample \
  --kind dataset_bars --id synthetic/equities_1d --version 1.0.0 \
  --as-of-ns 1706054400000000000 --columns instrument_id,exchange_ts_ns,close_px \
  --symbols AAPL --limit 5

# 5. 查看策略允许申请的档位和节点快照，实时库存需另行确认
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only capacity

# 6. 生成合规 research.v4 计划模板、估算峰值 VRAM / CU 成本并执行契约与许可校验
PLAN_DIR=$(mktemp -d)
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only template \
  --task-type deep_learning_factor --research-id study-1-dl --request-id req-s1-dl \
  | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["data"]["plan"]))' > "$PLAN_DIR/plan_s1.json"

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only estimate --plan-file "$PLAN_DIR/plan_s1.json"

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only validate --plan-file "$PLAN_DIR/plan_s1.json"

# 7. 在同一合成工作区暂存草稿，由可信接收端核验后登记到本地队列
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role drive_inbox_only submit \
  --plan-file "$PLAN_DIR/plan_s1.json" --mode draft

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role controller submit \
  --draft-id req-s1-dl --mode publish

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only track --plan req-s1-dl

# 本例采用默认 local_worker。仅对已获准的本机计划继续执行
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role controller execute --plan req-s1-dl

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only results --plan req-s1-dl --limit 20

PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only factors --kind model_artifact

# 8. Study 2 直接复用 Study 1 已核验产出的因子、相关性矩阵与模型 ObjectRef 构造组合优化计划
PYTHONPATH=python python3 -B -S -m fertile_finance.runtime.research.agent_sdk \
  --workspace /tmp/research_ws --role read_only reuse \
  --upstream study-1-pipeline --next-task factor_combination_search \
  --research-id study-2-combo --request-id req-s2-combo \
  --output-file /tmp/plan_s2_combo.json
```

### 3.2 结构化 JSON 响应示例

#### `resolve` 精确返回示例

```json
{
  "command": "resolve",
  "data": {
    "as_of_ns": "1706054400000000000",
    "canonical_uri": "fertile://dataset_bars/synthetic/equities_1d@1.0.0#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "category": "bars",
    "license": {
      "cross_device": true,
      "derive_allowed": true,
      "display_allowed": true,
      "expires_at_ns": 4102444800000000000,
      "hosted_colab": true,
      "license_id": "synthetic-research-v1",
      "revoked": false,
      "revoked_reason": null
    },
    "quality_status": "verified",
    "ref": {
      "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "id": "synthetic/equities_1d",
      "kind": "dataset_bars",
      "version": "1.0.0"
    },
    "review_state": "approved"
  },
  "gaps": [],
  "next_actions": [
    "Pass fertile://dataset_bars/synthetic/equities_1d@1.0.0#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef into sample(), lineage(), or a research.v4 plan."
  ],
  "ok": true,
  "pagination": {
    "cursor": null,
    "limit": 1,
    "next_cursor": null,
    "returned": 1,
    "total": 1
  },
  "read_only": true,
  "schema": "research-agent-response.v1",
  "status": "ok",
  "trading_authority": "none"
}
```

#### `sample` 拒绝 `holdout` 分区采样返回示例

```json
{
  "command": "sample",
  "data": {
    "error": "Agent sample() strictly forbids Holdout partitions and evaluator_holdout venue"
  },
  "gaps": [],
  "next_actions": [
    "Ensure visibility_partition='dev' and window bounds <= as_of_ns."
  ],
  "ok": false,
  "pagination": {
    "cursor": null,
    "limit": 1,
    "next_cursor": null,
    "returned": 0,
    "total": 0
  },
  "read_only": true,
  "schema": "research-agent-response.v1",
  "status": "holdout_forbidden",
  "trading_authority": "none"
}
```

#### `reuse` 跨 Study 绑定上游 `ObjectRef` 生成 `factor_combination_search` 计划返回示例

```json
{
  "command": "reuse",
  "data": {
    "digest": "8f4c2e19a0b341c7d8e51203f9a64b77c2019d8e7f6a5b4c3d2e1f0a9b8c7d6e",
    "next_task_type": "factor_combination_search",
    "reused_corr_matrix_refs": [
      {
        "digest": "sha256:4444444444444444444444444444444444444444444444444444444444444444",
        "id": "corr/study-1-pipeline",
        "kind": "factor_corr_matrix",
        "version": 2
      }
    ],
    "reused_factor_refs": [
      {
        "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "id": "panels/study-1-pipeline/cs_rank_pct_change_3b",
        "kind": "factor_panel",
        "version": 1
      },
      {
        "digest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
        "id": "panels/study-1-pipeline/winsorized_ema_spread_3b",
        "kind": "factor_panel",
        "version": 1
      },
      {
        "digest": "sha256:3333333333333333333333333333333333333333333333333333333333333333",
        "id": "factors/study-1-pipeline/tcn_sequence_v1_pred",
        "kind": "factor_panel",
        "version": 1
      }
    ],
    "reused_model_refs": [
      {
        "digest": "sha256:5555555555555555555555555555555555555555555555555555555555555555",
        "id": "models/study-1-pipeline/tcn_sequence_v1",
        "kind": "model_artifact",
        "version": 1
      }
    ],
    "upstream_digests": [
      "9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b"
    ]
  },
  "gaps": [],
  "next_actions": [
    "Call validate(plan) and submit(plan, mode='publish') to queue the follow-up study locally."
  ],
  "ok": true,
  "pagination": {
    "cursor": null,
    "limit": 1,
    "next_cursor": null,
    "returned": 1,
    "total": 1
  },
  "read_only": true,
  "schema": "research-agent-response.v1",
  "status": "ok",
  "trading_authority": "none"
}
```

---

## 4. 本地离线验证命令

单测与端到端四任务跨 Study 二次复用测试位于 [`tests/test_dl_combo_and_agent_sdk.py`](../tests/test_dl_combo_and_agent_sdk.py)，在无第三方依赖的纯标准库环境（`python3 -B -S`）与安装 `numpy` / `pyarrow` 的环境中均可直接执行：

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_dl_combo_and_agent_sdk.py" -v
python3 -B scripts/check_python_layers.py
ruff check --no-cache
python3 -B scripts/check_python_static.py format
python3 -B scripts/data_guard.py staged
git diff --check
```

### 逐决策冻结与重算（#270）

`template(..., clock="public")` 默认按公开可见时间回放。`clock="recorded"` 同时要求原始数据已实收。CLI 的 `template`、`sample` 对应 `--clock`。计划在 `search_space.param_grid.pit_clock` 固定唯一时钟，参与摘要。`reuse` 继承它，混用或覆盖时拒绝。只按列取样仍读取两个时间字段作过滤，响应只返回请求的列。

默认以每根已闭合柱的 `exchange_ts_ns` 作决策时刻。按[逐格契约](research-data-contracts.md#逐格可见性)先排除迟到及冲突值，再交给 DAG、标签、训练和组合。缺成分仍占原时间槽，截面只对有效成分排名，EMA 按缺失策略重置。09:41 的柱若 09:45 才公开，09:42 连同其他标的的排名都不使用该值。09:45 可查原始记录，本策略不回填历史，需另立研究版本才能改变决策规则。若历史批次只有整日入库时间，严格回放可能无可用样本。应补充有据可查的可见时间，禁止把下载时间倒推成历史到达时间。

分钟输入也可显式设置收盘后等待时间。例如 `template("factor_mining", clock="recorded", decision_delay_ns=300_000_000)` 或 CLI 的 `template --decision-delay-ns 300000000`。09:41:00 闭合的柱在 09:41:00.300 决策。此时已公开且已记录才纳入，晚 1 纳秒仍缺失。决策时间同时用于训练切分、因子时间和最早可查时间。保留原始时间戳，不推断网络时延，也不意味着可以按此前收盘价成交。超过研究冻结的最后一个决策不参与。每个研究只允许一个非负整数纳秒数，默认 0，小于一分钟。日频仅允许 0。下游计划继承相同等待时间，修改需换研究、请求与版本。历史整批入库的分钟数据没有逐条时点证据时仍然不能拿来模拟当时实收。

区分回放决策与物化查询。按实收时钟挖掘的因子已经按原始实收时刻筛选，同一时钟的下游模拟复用该决策面板。对物化结果按 `sample(clock="recorded")` 查询时还须等到面板自身的记录时间。模型早停、相关矩阵与组合选优使用验证期，故在研究冻结前不发布为当时可见的结果。

模板与执行从同一可见集得到时间与完整 `listing_root`。超过对应决策时限的记录不参与标的识别或训练切分。分钟面板在同一时区、本地同一日期内，从最早到最晚的已知闭合点保留缺分钟，不推定跨夜或缺失整日的交易日历。跨夜和周末不改变一分钟柱长。训练和验证按观察到的交易时段格点分割，隔离区不计入休市分钟。日频或整日缺席需由上游按交易日历发布带可见时间的缺口记录。保留 `SYN.A`、`SYN.B` 等独立标识，拒绝多支证券共用同一根代码或相反的映射。

`factor_mining` 在 `search_space.param_grid.factor_axis` 中固定一个值。默认 `["initial"]` 以首次有合格收盘价的决策为准。该时刻只有一个标的时选 `time_series`，多个标的时选 `cross_section`。也可在提交前显式填写其中一种。若策略本来要求截面比较，应显式选 `["cross_section"]`，避免第一根只有一个标的时走时序统计。单项研究内不会因后来出现或退出的标的切换算子。时序模式对各自的收益或均线偏离做 3 格排名。截面模式分别用同刻的截面排名或标准分数。实际模式见面板主题 `axis-time_series`、`axis-cross_section` 及候选记录的 `factor_axis`。

例如某标的 09:31 已有价格，其余标的 09:45 才开始交易，默认规则在 09:42 保持时序排名。因子须在预热后首次观察到有效变化才允许发布。时序模式要求至少有一个标的在不同时刻取过两个不同分数，截面模式要求同一次决策有两个不同分数。此前的格保持缺失，后续变化不会使它们补发。评价用的可配对样本与打分算子分开核对，单标的不计算截面 IC。定义摘要绑定实际算子方向、原始柱频率、时钟和等待时间，分钟因子写为 `1m`，日频为 `1d`。同一链上不混用不同频率的 SDK 面板。

原始 `sample` 保留复权依据与公司行动版本供审计。模板与执行只让 `raw_unadjusted`，或有明确修订版本的 `point_in_time_split`、`point_in_time_total_return` 进入计算。IBKR 历史 TRADES 等供应商按后续拆股调整的 `split_adjusted` 不能直接生成当年决策。同格混入这种可见修订时整格停用，不回捞好价。没有可算价格时明确报错。后到的修订不追改早期决定。数据提供方须按决策时点另行重建并核实公司行动，不能改标签冒充已审定版本。

未带 `decision-close.v7` 的旧版 SDK 面板（含 v6）停止采样及复用。对旧队列用 `results` 查看 `pit_recompute_required`，先用 `lineage(direction="reverse")` 盘点下游，再从原始不可变引用用新研究 ID、请求 ID 和版本逐层重跑。保留旧回执和原始证据。复验运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_sdk_decision_clock.py`。

### 训练、验证与历史回放（#324）

`as_of_ns` 是授权检查和最终产物冻结的上界。训练和验证有各自的首尾决策时刻，均包含端点。SDK 分开计算两段，每段从空仓开始。窗口开始前的可见历史仅用于因果算子的预热和资格判断。隔离段的记录不单独计分。挖掘和神经训练都要求决策及其标签成熟时刻落在同一段内。神经标签的成熟时刻按进场延迟加预测步长计算。组合按相邻两根柱计收益，最后一根柱仅可作结算端点。验证段用于选优或早停，不能充当独立留出集。

例如在 24 根柱上，以序号 0 至 12 训练、15 至 19 验证、23 冻结。五步价格变化的首个评分在序号 5。一步标签的训练决策最多有 7 个，验证决策最多有 4 个。序号 19 的决策不能用序号 20 的价格评价。可在 `results(request_id)["data"]["trials"]` 中核对挖掘候选的 `training` 和 `validation`。顶层原有 IC、覆盖率和换手字段对应验证段。训练段未通过时 `training` 为 `null`，可查 `summary.training_failures`。新产出的可见 DAG 历史保留至验证末端。

**缺价处理**

- 当期价格与分数先确定成员、分位、目标仓位、换手及费用。下一期缺价不会提前换入其他标的。IC 仅统计能配对的观测，`valid_ic_sessions` 是可计算的时点数。
- 分位组和时序事件以 `unpriced_periods` 标记无法核算的净收益期数，包括漂移未知导致的费用缺口。累计回报置空，均值只针对可计量的样本。时序命中率仅用有结算价的活跃信号。
- 组合遇到持仓无法估值时保留已发生费用和换手，在首个缺口处终止。该期决策时刻记为 `unpriced_at_ns`，期收益序列有 `null`。内存中的数值诊断仅对已计量的前缀有效，`evaluated_periods` 给出长度。对外整窗回报、风险和目标值置空，候选因 `train_pricing` 或 `validation_pricing` 失去选优资格，缺价片段不用于配对检验。

**冻结与重算**

神经与组合选优的最终候选行保留原始 `exchange_ts_ns`，`first_available_ts_ns` 统一为本次 `as_of_ns`。原始预测矩阵仅供离线诊断。查询神经因子的 `pit_factor.snapshot(t)` 时，若 t 早于最终冻结且已有成熟验证样本，会在内存中按 t 之前及当时可见的输入独立训练，冻结到最后一个可见决策时刻。无成熟样本时不提供预测。每次提前查询都需要一次拟合，既不读取最终断点也不产生新文件。续训断点绑定窗口、冻结时刻、输入引用与实际样本摘要，缺少摘要或摘要不匹配时拒绝续训。

`decision-close.v7` 仅改变 SDK 衍生产物与历史回执的复用资格。旧版原始行情仍按原授权读取，无需改写。旧队列保留审计证据。可用以下命令在离线合成数据上核对端点、缺价、旧缓存、历史快照和断点。

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p test_sdk_evaluation_windows.py
```
