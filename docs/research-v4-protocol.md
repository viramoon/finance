# `research.v4` 矩阵与 GPU 研究计划协议、`study-policy-grant.v1` 自动派生账本与 GPU 能力探测

新研究草稿可声明[逐标的行情需求](integrations/research-market-requirements.md)。在数据持有机核验覆盖和口径，齐备后按原有 v4 协议冻结引用。

从 [模块地图](agent-map.md)、[分布式与本机研究](distributed-research.md) 或 [研究对象与 PIT 数据契约](research-data-contracts.md) 进入。数据入仓与脱敏规则遵循 [数据入仓防护](data-guard.md)。

本文档定义 `research.v4` 矩阵化与 GPU 研究计划协议、一次性可撤销策略授权 `study-policy-grant.v1`（及 SQLite WAL 自动派生账本）、确定性峰值显存（VRAM）调度降级状态机与硬件/CUDA 能力探测清单。所有核心协议校验均可在纯 Python 3.12 标准库环境（`python3 -B -S`）与 Rust `finance-api` 回环接口中独立复算，**100% 逐字节保留既有 `research.v2` 与 `research.v3` 契约**。

---

新任务唯一入口见 [Drive 任务协议](colab-research.md)。以下为原有 v4 契约的本地编译、复算与历史回读规则。

## 1. 模块职责与分层边界

Python 实现严格遵守 `scripts/check_python_layers.py` 的单向依赖层级（`core < data_layer < domain < runtime`），Rust 实现位于 `finance-api::research_plans`：

| 模块路径 | 语言 / 层级 | 契约 Schema | 核心职责 |
| --- | --- | --- | --- |
| [`crates/finance-api/src/research_plans/v4.rs`](../crates/finance-api/src/research_plans/v4.rs) | Rust (`finance-api`) | `research.v4` / `research-v4-result.v1` | 历史记录回读的严格无浮点/无重复键解析、递归字典序规范化、SHA-256 摘要、五阶段生命周期与结果回执校验 |
| [`python/fertile_finance/core/study_v4.py`](../python/fertile_finance/core/study_v4.py) | Python `core` | `research.v4` / `research-v4-result.v1` | 与 Rust 逐字节一致的 `StudyRequestV4` 编译器、`ObjectRef` URI/对象归一化、跨窗防泄漏检查、四类任务正向样例与五类负向拒绝样例 |
| [`python/fertile_finance/runtime/research/policy_grant.py`](../python/fertile_finance/runtime/research/policy_grant.py) | Python `runtime` | `study-policy-grant.v1` | 一次性可撤销策略授权、SQLite WAL 账本 `PolicyGrantLedger`（`derived_grants.sqlite`）、滚动 24 小时 GPU 秒数与精确 `Decimal` CU 记账、兼容 `study-grant.v2` 回执派生 |
| [`python/fertile_finance/runtime/research/vram_scheduler.py`](../python/fertile_finance/runtime/research/vram_scheduler.py) | Python `runtime` | — | 确定性峰值 VRAM 估算器、按 CU 单价递增的四档 GPU（`T4 < L4 < A100 < H100`）选型与防大卡浪费守卫、缺货/OOM 分块减半与受控 `cpu_fallback` 状态机 |
| [`python/fertile_finance/runtime/research/gpu_capabilities.py`](../python/fertile_finance/runtime/research/gpu_capabilities.py) | Python `runtime` | `gpu-capability-manifest.v1` | GPU 型号/架构/显存、NVIDIA 驱动/CUDA 运行时、磁盘与依赖包探测，显式区分 `hardware_verified` 与 `simulated_verification`，输出六态机器可读能力清单 |

---

## 2. `research.v4` 矩阵与 GPU 计划协议

### 2.1 向后兼容与跨语言确定性摘要

1. **`v2` / `v3` 逐字节兼容**：当请求 `schema` 为 `"research.v2"` 或 `"research.v3"` 时，`finance-api` 与 `load_any_study_request` 走原有解析器与 `16,384` 字节上限，`StudyPreview`、`StudyEntry` 与 `StudyProgress` 不输出任何 `v4` 扩展字段，既有 SHA-256 摘要与响应 JSON 保持 100% 不变。
2. **零浮点与零重复键**：`research.v4` 在 JSON 词法层拒绝任意深度的重复键、非 ASCII/控制字符与未加引号的浮点数字面量（如 `1.5`、`1e-4`）；所有费率、权重、阈值、容差与计算单元（CU）预算必须编码为精确十进制字符串。
3. **递归规范化与固定摘要**：所有 `ObjectRef`（无论输入为 `{"kind":...}` 对象或 `"fertile://<kind>/<id>@<version>#sha256:<64hex>"` URI 字符串）先归一化为标准四键对象，再按所有嵌套层级字典序紧凑序列化（无空格分隔符 `,` 与 `:`），计算小写十六进制 SHA-256 `digest`。Rust 与 Python 对同一请求生成的规范化字节流与 `digest` 完全一致。

### 2.2 四类矩阵与 GPU 研究任务（`task_type`）

- `"factor_mining"`：在时点面板 `(T, N, F)` 上按分块并行求值与筛选候选因子算子 DAG，要求至少绑定 1 个 `dataset_refs`。
- `"factor_correlation"`：按上三角对称分块（`symmetric_tiles`）并行计算 `(F x F)` Spearman / Pearson 因子相关性矩阵（或基于 1 个既有 `corr_matrix_refs` 增量追加新因子），要求 `>= 2` 个 `factor_refs`（或 `>= 1` 个增量因子加 `1` 个基准相关性矩阵）。
- `"deep_learning_factor"`：在防跨窗泄漏的序列/截面上训练非可执行安全权重模型（强制要求白名单 `architecture_id` 与 `weights_format` 仅限 `"safetensors"` 或 `"canonical_json_weights"`，严禁 `.pkl` / `.pickle` / `.pt` / `.pth` / `joblib`）。
- `"factor_combination_search"`：结合候选因子面板与相关性矩阵约束搜索最优组合权重，要求 `>= 2` 个 `factor_refs` 且绑定 `corr_matrix_refs` 或 `dataset_refs`。

### 2.3 固定引用、窗口防泄漏、矩阵校验与生命周期

1. **不可变 `ObjectRef` 与留出集物理隔离**：
   - `universe_ref`、`dataset_refs`、`factor_refs`、`corr_matrix_refs`、`model_refs` 严禁使用 `"latest"`、`"head"`、`"current"`、`"*"` 等可变版本别名；
   - 严禁引用任何含 `"holdout"` 标识的留出分区对象；
   - 同一计划内若同一 `(kind, id, version)` 出现不同 `digest`，立即拒绝；
   - Rust 历史读回与 Python 写入均允许 18 位整数和 16 位小数，判界与比较不改写原始文本及计划摘要。版本可含长修订号或预发布标签，例如 `v1.1735689600`、`0.0.0-rc1`。
   - `rank_ic` 在 -1 至 1 之间。主指标为 `rank_ic` 或 `net_return` 时，结果清单中相应字段必填且与主指标数值一致。CPU 使用 `cpu_exact` 且峰值显存为零，GPU 使用硬件或模拟校验且峰值显存为正。矛盾回执不认定为 `verified_complete`，已登记计划保留。混合登记库中，摘要完整但当前读端不支持的 V4 计划仍保留在库内，列表跳过该项并仅记录跳过数量。全部不可读或摘要损坏时返回不可用。
   - 当面板资产维 `tensor_shape[1] == 1`（单标的时序/事件模式）时，严禁将横截面 `"rank_ic"` 或 `"ic_ir"` 设为目标，结果清单中 `rank_ic` 也必须为 `null`。
2. **跨窗口零泄漏（`windows`）**：
   - 监督学习任务要求 `label_horizon_bars >= 1`，且强制校验 `purge_bars >= label_horizon_bars`；
   - 强制校验时间窗隔离：`validation.start_ns >= train.end_ns + (purge_bars + embargo_bars) * bar_interval_ns` 且 `validation.end_ns <= as_of_ns <= budget.expires_at * 10^9`；
   - 张量时间维须满足 `tensor_shape[0] >= train.bars + purge_bars + embargo_bars + validation.bars`。
3. **矩阵分片与双重验证策略（`matrix_mode`）**：
   - `layout`：`"panel_chunked" | "time_major" | "asset_major" | "symmetric_tiles"`（其中 `"symmetric_tiles"` 强制方形 `block_shape` 与 `min_block_shape`）；
   - `max_parallel_shards`：`1..=32`；
   - `verification_policy`：
     - `"exact_decimal"`：仅限 `compute_dtype == "decimal_exact"`，要求 `abs_tol = "0"`、`rel_tol = "0"`、`spotcheck_fraction = "1"`；
     - `"seeded_cpu_spotcheck"`：用于 `"float64"` / `"float32"` 矩阵/GPU 内核，要求固定 `deterministic_seed` 且 CPU 抽检最大误差满足 `max_abs_error <= abs_tol <= 0.01`、`max_rel_error <= rel_tol <= 0.05`。
4. **受控 `cpu_fallback` 与五阶段生命周期**：
   - `cpu_fallback: true` 仅在 `compute == "prefer_gpu"` 时合法；`"gpu_only"`、`"cpu"`、`"data_local"` 必须显式声明 `cpu_fallback: false`。
   - `GET /api/v1/research/plans` 和 `finance-api research list` 只读已登记版本，原协议五个阶段的含义如下。
     - `draft`：历史草稿，仅离线编译校验；
     - `registered`：已在旧版 `requests.sqlite` 中登记；
     - `published`：远端交换区已发布清单（`queued`）；
     - `claimed`：工作节点已认领分片或会话运行中（`running`）；
     - `verified_complete`：全部分片完成且 `MatrixFinding`（`research-v4-result.v1`）通过容差与预算校验。

### 2.4 `research.v4` English JSON Schema

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "FertileResearchPlanV4",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "schema",
    "task_type",
    "request_id",
    "research_id",
    "version",
    "as_of_ns",
    "execution_venue",
    "universe_ref",
    "dataset_refs",
    "factor_refs",
    "corr_matrix_refs",
    "model_refs",
    "windows",
    "cost_model",
    "search_space",
    "constraints",
    "objective",
    "budget",
    "matrix_mode",
    "compute",
    "cpu_fallback",
    "gpu_policy"
  ],
  "properties": {
    "schema": { "const": "research.v4" },
    "task_type": {
      "enum": [
        "factor_mining",
        "factor_correlation",
        "deep_learning_factor",
        "factor_combination_search"
      ]
    },
    "request_id": { "type": "string", "pattern": "^[a-z][a-z0-9_-]{0,63}$" },
    "research_id": { "type": "string", "pattern": "^[a-z][a-z0-9-]{0,47}$" },
    "version": { "type": "integer", "minimum": 1, "maximum": 1000000 },
    "as_of_ns": { "type": "string", "pattern": "^[1-9][0-9]{0,18}$" },
    "execution_venue": {
      "enum": ["local_worker", "research_node", "hosted_colab"]
    },
    "universe_ref": { "$ref": "#/$defs/ObjectRef" },
    "dataset_refs": {
      "type": "array",
      "maxItems": 64,
      "items": { "$ref": "#/$defs/ObjectRef" }
    },
    "factor_refs": {
      "type": "array",
      "maxItems": 256,
      "items": { "$ref": "#/$defs/ObjectRef" }
    },
    "corr_matrix_refs": {
      "type": "array",
      "maxItems": 16,
      "items": { "$ref": "#/$defs/ObjectRef" }
    },
    "model_refs": {
      "type": "array",
      "maxItems": 16,
      "items": { "$ref": "#/$defs/ObjectRef" }
    },
    "windows": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "train",
        "validation",
        "bar_interval_ns",
        "label_horizon_bars",
        "purge_bars",
        "embargo_bars"
      ],
      "properties": {
        "train": { "$ref": "#/$defs/WindowSpan" },
        "validation": { "$ref": "#/$defs/WindowSpan" },
        "bar_interval_ns": { "type": "string", "pattern": "^[1-9][0-9]{0,18}$" },
        "label_horizon_bars": { "type": "integer", "minimum": 0, "maximum": 10000 },
        "purge_bars": { "type": "integer", "minimum": 0, "maximum": 10000 },
        "embargo_bars": { "type": "integer", "minimum": 0, "maximum": 10000 }
      }
    },
    "cost_model": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "commission_bps",
        "slippage_bps",
        "borrow_bps_annual",
        "min_trade_notional"
      ],
      "properties": {
        "commission_bps": { "$ref": "#/$defs/UnsignedDecimal" },
        "slippage_bps": { "$ref": "#/$defs/UnsignedDecimal" },
        "borrow_bps_annual": { "$ref": "#/$defs/UnsignedDecimal" },
        "min_trade_notional": { "$ref": "#/$defs/UnsignedDecimal" }
      }
    },
    "search_space": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "method",
        "seed",
        "trials",
        "batch_size",
        "param_grid",
        "architecture_id",
        "weights_format"
      ],
      "properties": {
        "method": {
          "enum": [
            "grid",
            "random",
            "sobol",
            "bayes",
            "coordinate_descent",
            "adamw_deterministic"
          ]
        },
        "seed": { "type": "integer", "minimum": 0, "maximum": 2147483647 },
        "trials": { "type": "integer", "minimum": 1, "maximum": 4096 },
        "batch_size": { "type": "integer", "minimum": 1, "maximum": 4096 },
        "param_grid": {
          "type": "object",
          "additionalProperties": {
            "type": "array",
            "minItems": 1,
            "maxItems": 64,
            "items": { "type": "string", "minLength": 1, "maxLength": 128 }
          }
        },
        "architecture_id": {
          "type": ["string", "null"],
          "enum": [
            "ridge_linear_v1",
            "elastic_net_v1",
            "mlp_tabular_v1",
            "tcn_sequence_v1",
            "gru_sequence_v1",
            null
          ]
        },
        "weights_format": {
          "type": ["string", "null"],
          "enum": ["safetensors", "canonical_json_weights", null]
        }
      }
    },
    "constraints": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "long_only",
        "max_turnover",
        "max_pairwise_corr",
        "min_single_weight",
        "max_single_weight",
        "min_coverage_ratio"
      ],
      "properties": {
        "long_only": { "type": "boolean" },
        "max_turnover": { "$ref": "#/$defs/UnsignedDecimal" },
        "max_pairwise_corr": { "$ref": "#/$defs/UnsignedDecimal" },
        "min_single_weight": { "$ref": "#/$defs/SignedDecimal" },
        "max_single_weight": { "$ref": "#/$defs/UnsignedDecimal" },
        "min_coverage_ratio": { "$ref": "#/$defs/UnsignedDecimal" }
      }
    },
    "objective": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "primary_metric",
        "direction",
        "min_accept_threshold",
        "weights"
      ],
      "properties": {
        "primary_metric": {
          "enum": [
            "rank_ic",
            "ic_ir",
            "net_sharpe",
            "net_return",
            "matrix_reconstruction",
            "validation_huber_loss"
          ]
        },
        "direction": { "enum": ["maximize", "minimize"] },
        "min_accept_threshold": { "$ref": "#/$defs/SignedDecimal" },
        "weights": {
          "type": "object",
          "minProperties": 1,
          "maxProperties": 16,
          "additionalProperties": { "$ref": "#/$defs/SignedDecimal" }
        }
      }
    },
    "budget": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "max_wall_seconds",
        "max_compute_units",
        "max_attempts",
        "priority",
        "expires_at"
      ],
      "properties": {
        "max_wall_seconds": { "type": "integer", "minimum": 30, "maximum": 86400 },
        "max_compute_units": { "$ref": "#/$defs/UnsignedDecimal" },
        "max_attempts": { "type": "integer", "minimum": 1, "maximum": 128 },
        "priority": { "type": "integer", "minimum": 0, "maximum": 9 },
        "expires_at": { "type": "integer", "minimum": 1 }
      }
    },
    "matrix_mode": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "layout",
        "tensor_shape",
        "block_shape",
        "max_parallel_shards",
        "compute_dtype",
        "verification_policy"
      ],
      "properties": {
        "layout": {
          "enum": ["panel_chunked", "time_major", "asset_major", "symmetric_tiles"]
        },
        "tensor_shape": {
          "type": "array",
          "minItems": 3,
          "maxItems": 3,
          "items": { "type": "integer", "minimum": 1 }
        },
        "block_shape": {
          "type": "array",
          "minItems": 2,
          "maxItems": 2,
          "items": { "type": "integer", "minimum": 1, "maximum": 65536 }
        },
        "max_parallel_shards": { "type": "integer", "minimum": 1, "maximum": 32 },
        "compute_dtype": {
          "enum": ["decimal_exact", "float64", "float32"]
        },
        "verification_policy": {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "mode",
            "abs_tol",
            "rel_tol",
            "spotcheck_fraction",
            "deterministic_seed"
          ],
          "properties": {
            "mode": { "enum": ["exact_decimal", "seeded_cpu_spotcheck"] },
            "abs_tol": { "$ref": "#/$defs/UnsignedDecimal" },
            "rel_tol": { "$ref": "#/$defs/UnsignedDecimal" },
            "spotcheck_fraction": { "$ref": "#/$defs/UnsignedDecimal" },
            "deterministic_seed": {
              "type": "integer",
              "minimum": 0,
              "maximum": 2147483647
            }
          }
        }
      }
    },
    "compute": { "enum": ["cpu", "data_local", "prefer_gpu", "gpu_only"] },
    "cpu_fallback": { "type": "boolean" },
    "gpu_policy": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "estimated_vram_mb",
        "preferred_tiers",
        "allow_chunk_downsize",
        "min_block_shape"
      ],
      "properties": {
        "estimated_vram_mb": { "type": "integer", "minimum": 0, "maximum": 655360 },
        "preferred_tiers": {
          "type": "array",
          "maxItems": 4,
          "uniqueItems": true,
          "items": { "enum": ["T4", "L4", "A100", "H100"] }
        },
        "allow_chunk_downsize": { "type": "boolean" },
        "min_block_shape": {
          "type": "array",
          "minItems": 2,
          "maxItems": 2,
          "items": { "type": "integer", "minimum": 1, "maximum": 65536 }
        }
      }
    }
  },
  "$defs": {
    "UnsignedDecimal": {
      "type": "string",
      "pattern": "^(?:0|[1-9][0-9]{0,17})(?:\\.[0-9]{1,16})?$"
    },
    "SignedDecimal": {
      "type": "string",
      "pattern": "^-?(?:0|[1-9][0-9]{0,17})(?:\\.[0-9]{1,16})?$"
    },
    "WindowSpan": {
      "type": "object",
      "additionalProperties": false,
      "required": ["start_ns", "end_ns", "bars"],
      "properties": {
        "start_ns": { "type": "string", "pattern": "^[1-9][0-9]{0,18}$" },
        "end_ns": { "type": "string", "pattern": "^[1-9][0-9]{0,18}$" },
        "bars": { "type": "integer", "minimum": 1, "maximum": 1000000 }
      }
    },
    "ObjectRef": {
      "oneOf": [
        {
          "type": "string",
          "pattern": "^fertile://[a-z_]+/[a-z0-9/_.-]+@[a-z0-9.-]+#sha256:[0-9a-f]{64}$"
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": ["kind", "id", "version", "digest"],
          "properties": {
            "kind": { "type": "string" },
            "id": { "type": "string" },
            "version": { "type": ["integer", "string"] },
            "digest": { "type": "string", "pattern": "^sha256:[0-9a-f]{64}$" }
          }
        }
      ]
    }
  }
}
```

---

## 3. 四类任务合成正向样例与五类显式负向拒绝样例

由 `fertile_finance.core.study_v4.all_synthetic_v4_pairs()` 与 Rust `finance_api::research_plans::v4::synthetic_v4_pair()` 生成的四组跨语言固定摘要如下：

| 任务类型（`task_type`） | 布局 / 精度 / 验证策略 | 计算模式与 GPU 策略 | 跨语言固定 SHA-256 `digest` |
| --- | --- | --- | --- |
| `factor_mining` | `panel_chunked` / `decimal_exact` / `exact_decimal` | `cpu` (`cpu_fallback: false`) | `3708b07eaf30749d18ca3960a7d7dbeaa8caa4bba1defbc1ff408a8b812167bd` |
| `factor_correlation` | `symmetric_tiles` / `float64` / `seeded_cpu_spotcheck` | `prefer_gpu` (`cpu_fallback: true`, `["T4","L4"]`) | `a7050d56d420ca0475dbe54d21dfbd45de87ad549f1cc77fd44d3ecb4dac5fc7` |
| `deep_learning_factor` | `time_major` / `float32` / `seeded_cpu_spotcheck` | `gpu_only` (`tcn_sequence_v1` + `safetensors`, `["T4","L4"]`) | `1b48f7ad652b7ec5a07a70e4798d8c3ab8017c032181707d3a188f9a14e171fd` |
| `factor_combination_search` | `asset_major` / `float64` / `seeded_cpu_spotcheck` | `prefer_gpu` (`cpu_fallback: false`, `["T4","L4"]`) | `5df596aa3b68bc4c03abebfcbe362e0635819491b308d814e4c301fdb84195b5` |

### 3.1 四类正向请求与结果回执关键示例

1. **Task 1 (`factor_mining`)**：`dataset_refs` 绑定 `synthetic/equities_1d_dev@1.0.0`，`compute_dtype: "decimal_exact"`，结果回执 `research-v4-result.v1` 记录 `allocated_tier: "CPU"`、`max_abs_error: "0"`、`execution_verification: "cpu_exact"`。
2. **Task 2 (`factor_correlation`)**：`factor_refs` 绑定 3 个已固定版本因子面板，`layout: "symmetric_tiles"`、`block_shape: [8, 8]`、`min_block_shape: [4, 4]`，结果回执产出 `factor_corr_matrix` `ObjectRef` 且 `max_abs_error: "0.00000012" <= abs_tol ("0.000001")`。
3. **Task 3 (`deep_learning_factor`)**：
   ```json
   {
     "schema": "research.v4",
     "task_type": "deep_learning_factor",
     "request_id": "req-dl-factor-v1",
     "research_id": "syn-dl-factor",
     "version": 1,
     "as_of_ns": "1717200000000000000",
     "execution_venue": "hosted_colab",
     "search_space": {
       "architecture_id": "tcn_sequence_v1",
       "batch_size": 1,
       "method": "adamw_deterministic",
       "param_grid": {
         "hidden_dim": ["64", "128"],
         "learning_rate": ["0.0005", "0.001"],
         "weight_decay": ["0.01"]
       },
       "seed": 101,
       "trials": 3,
       "weights_format": "safetensors"
     },
     "compute": "gpu_only",
     "cpu_fallback": false,
     "gpu_policy": {
       "allow_chunk_downsize": true,
       "estimated_vram_mb": 10240,
       "min_block_shape": [16, 32],
       "preferred_tiers": ["T4", "L4"]
     }
   }
   ```
4. **Task 4 (`factor_combination_search`)**：同时绑定候选 `factor_refs` 与基准 `corr_matrix_refs`，在 `max_pairwise_corr: "0.70"`、`max_single_weight: "0.20"` 约束下以 `coordinate_descent` 优化 `net_sharpe`。

### 3.2 五类显式负向拒绝样例（`build_negative_v4_cases`）

1. **策略越权 / 请求自授权（`unauthorized_policy`）**：请求 JSON 夹带 `"grant": {"self_authorized": true, "allow_holdout": true}`，在协议解析与 `ensure_no_self_authorization` 双重拦截（`StudyV4Error` / `PolicyGrantError`）。
2. **`hosted_colab: false` 数据集投向托管 Colab（`hosted_colab_unlicensed`）**：`execution_venue: "hosted_colab"` 引用了 `LicensePolicy.hosted_colab == false` 的对象信封，被 `validate_v4_submission_context` 与 `PolicyGrantLedger` 拦截（`DatasetLicenseError` / `hosted_colab_license_missing:<id>`）。
3. **计划已过期（`expired_plan`）**：`budget.expires_at <= now_ts`，`PolicyGrantLedger` 拒绝过期授权（`ExpiredStudyPlanError`）。
4. **`ObjectRef` 版本/摘要冲突与可变别名（`object_ref_version_conflict`）**：同一 `(kind, id, version)` 携带不同 `sha256:...` 摘要，或 `version: "latest"`，立即抛出 `VersionConflictError` / `MutableVersionError`。
5. **缺失输入或试图访问留出集（`missing_input_or_holdout_leak`）**：`ObjectRef.id` 含 `"holdout"`（如 `"synthetic/holdout/rev_5d"`）、目录中缺失目标对象，或 `windows.purge_bars < windows.label_horizon_bars` 造成跨窗标签泄漏，立即抛出 `HoldoutContaminationError` / `MissingStudyInputError` / `PitLookaheadError`。

---

## 4. 一次性可撤销策略自动授权（`study-policy-grant.v1`）

### 4.1 解决的问题与安全硬边界

- **消除逐任务 `waiting_grant` 断点与 64 文件上限**：管理员只需在本机私有路径（`0o600`）签发一份带有效期与额度的 `study-policy-grant.v1` 文件。`PolicyGrantLedger` 在本地私有 `derived_grants.sqlite`（`WAL` + `synchronous=FULL` + `BEGIN IMMEDIATE`）中对每个合规的 `research.v2` / `v3` / `v4` 请求确定性派生兼容 `study-grant.v2` 的绑定回执并扣减滚动 24 小时额度，不再在磁盘 `grants/` 目录堆积单任务 JSON 文件。
- **完全兼容手工 `study-grant.v2`**：`exchange.check_grant` 同时支持手工 `study-grant.v2` 与 `study-policy-grant.v1`。
- **三条不可逾越红线**：
  1. 请求载荷绝不能自我授权、覆盖策略上限或延长 `policy.expires_at`；
  2. `PolicyGrantV1` 派生的回执固定 `"sole_evaluator": false` 且永不包含 `"holdout"` 用途，任何 `purpose == "holdout"` 调用无条件拒绝并返回 `holdout_requires_manual_sole_evaluator_grant`；
  3. 撤销（`revoked: true` 或 `ledger.revoke_policy(policy_id)`）单调锁死并立即阻断后续及在途复核。

### 4.2 `study-policy-grant.v1` Sample JSON

```json
{
  "schema": "study-policy-grant.v1",
  "policy_id": "research-auto-policy-v1",
  "role": "controller",
  "trusted_submitters": ["local_admin", "research_orchestrator"],
  "allowed_schemas": ["research.v2", "research.v3", "research.v4"],
  "allowed_task_types": [
    "daily-ridge-v1",
    "event-surprise-v1",
    "factor_mining",
    "factor_correlation",
    "deep_learning_factor",
    "factor_combination_search"
  ],
  "allowed_matrix_layouts": [
    "panel_chunked",
    "time_major",
    "asset_major",
    "symmetric_tiles"
  ],
  "max_parallel_shards": 8,
  "allowed_dataset_prefixes": ["synthetic/", "us/", "macro/"],
  "require_hosted_colab_license": true,
  "input_root_folder_id": "drive_in_folder_001",
  "output_root_folder_id": "drive_out_folder_002",
  "allowed_gpu_tiers": ["T4", "L4"],
  "max_concurrent_sessions": 4,
  "max_study_wall_seconds": 3600,
  "max_daily_gpu_seconds": 7200,
  "max_daily_compute_units": "30.0",
  "issued_at": 1735686000,
  "expires_at": 4102444800,
  "revoked": false
}
```

---

## 5. 峰值 VRAM 估算、多档 GPU 调度与能力探测清单

### 5.1 确定性显存估算与防浪费分层选型（`vram_scheduler.py`）

1. **确定性峰值显存公式**：根据 `(tensor_shape, block_shape, compute_dtype, operator_workspace_factor, model_params, batch_size, optimizer_states, cuda_context_reserve_mb)` 以整数与 `Decimal` 向上取整（`ROUND_CEILING`）计算活跃分块面板、算子工作区、模型参数+梯度+优化器动量、激活缓冲、15% 碎片余量及 CUDA 上下文保留之和（单位 MiB）。
2. **成本递增档位表**：容量接口与采集端均以总显存最大的卡为主卡，等显存取先发现的卡，型号和可用显存来自同一卡。`T4 (1.96 CU/h, 14336 MiB 可用) < L4 (4.82 CU/h, 21504 MiB 可用) < A100 (13.08 CU/h, 38912 MiB 可用) < H100 (26.16 CU/h, 77824 MiB 可用)`。
3. **小任务防大卡浪费守卫**：首选档与政策允许的补充档合并后统一比价。CPU 直派、缺货回退和 OOM 回退也按最长执行时长计算，超预算则拒绝派发。候选档位始终按 `cu_per_hour` 升序排列；当 `estimated_vram_mb <= 4096` 且存在可容纳该任务的 `T4` / `L4` 候选时，自动剔除 `A100` / `H100`，并严格校验预计消耗 `cu_cost_for_seconds(max_wall_seconds) <= budget.max_compute_units`。
4. **缺货 / OOM 降级状态机**：
   - 首选低价档缺货 -> 顺延至下一可用合规档位（`degradation_reason = "preferred_tier_stockout"`）；
   - 仅剩小显存档位或运行期发生 CUDA OOM -> 在 `allow_chunk_downsize == true` 且不低于 `min_block_shape` 前提下，迭代对半缩减 `block_shape` 与 `batch_size`（`"chunk_downsized_for_vram"` / `"oom_chunk_downsized"`）；
   - 所有 GPU 均不可用或缩块至下限仍 OOM -> **仅当 `compute == "prefer_gpu"` 且 `cpu_fallback == true` 时**回退至 `"CPU"`（`"cpu_fallback"` / `"oom_cpu_fallback"`），否则立即失败关闭（抛出 `GpuAllocationError`）。

### 5.2 硬件与 CUDA 能力探针（`gpu-capability-manifest.v1`）

`probe_gpu_capabilities` 统一检测 GPU 设备列表、驱动与 CUDA 版本、本地可用磁盘、关键包版本（`python`、`torch`、`numpy`、`pyarrow`、`safetensors`）及授权状态，输出以下六种规范状态之一：`offline | waiting_grant | ready_idle | running | degraded | error`。当注入 `SimulatedHardwareSpec` 或未通过真实物理 CUDA 张量校验时，强制标记 `"verification_mode": "simulated_verification"`，严禁伪造 `"hardware_verified"`：

```json
{
  "schema": "gpu-capability-manifest.v1",
  "node_id": "local-research-node",
  "probed_at": 1735689600,
  "status": "ready_idle",
  "status_reason": "ready",
  "verification_mode": "simulated_verification",
  "simulated": true,
  "gpu_present": true,
  "gpu_tier": "L4",
  "gpu_devices": [
    {
      "index": 0,
      "model_name": "NVIDIA L4",
      "compute_capability": "sm_89",
      "total_vram_mb": 23040,
      "free_vram_mb": 22100,
      "temperature_c": 52,
      "power_watts": 48
    }
  ],
  "nvidia_driver_version": "550.90.07",
  "cuda_runtime_version": "12.4",
  "disk": {
    "total_mb": 102400,
    "free_mb": 51200,
    "min_required_mb": 2048,
    "healthy": true
  },
  "packages": {
    "numpy": null,
    "pyarrow": null,
    "python": "3.12.3",
    "safetensors": null,
    "torch": null
  },
  "grant_status": "active_policy_grant",
  "active_session_id": null
}
```

---

## 6. 本地验证命令

```bash
cargo test --locked -p finance-api --lib research_plans
cargo test --locked -p finance-api --test research_plans
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_research_v4_policy_and_vram.py" -v
python3 -B scripts/check_python_layers.py
python3 -B scripts/data_guard.py staged
```

### Colab 会话用量

计划授权与会话预留分开记录。仅监视其他节点时不占用会话。每次创建会话前，按已结算和在途用量检查计划总 CU、滚动 24 小时 CU、GPU 秒和并发限制。滚动窗口以启动时间计，未结算的预留跨窗口保留。重启后沿用同一计划、分片的累计尝试次数。

每个已启动会话独立估算费用，包含失败尝试。只有 GPU 会话累加 GPU 秒，归并报告中的最长分片时长不能代替累计用量。重复归并不会扣费。释放未经确认时保留预留，后续派发前按回收记录核对，缺少时长测量时沿用获准的 GPU 时长上限。

托管分片列求和将 `bar` 与 `regular_bar` 视为正常成交柱。数据缺口与空值计入排除数，超出定点精度的读数仍会阻止计算。
