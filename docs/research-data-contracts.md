# 研究对象统一身份信封、PIT 数据集、因子 DAG、分块相关性矩阵与安全模型契约

从 [模块地图](agent-map.md) 或 [历史研究卡、时点输入与独立回执](study-evidence.md) 进入。数据入仓与脱敏规则遵循 [数据入仓防护](data-guard.md)。本文档定义跨七类研究资料与计算产物的最小不可变数据契约基线，所有核心校验均可在纯 Python 3.12 标准库环境（`python3 -B -S`）下离线执行，不依赖账户凭据、实盘连接或可变全局状态。

## 模块与分层边界

契约实现严格遵守 `scripts/check_python_layers.py` 的单向分层顺序（`core < data_layer < domain < runtime`）：

| 契约与 Schema 版本 | 实现模块 | 所属层 | 核心职责 |
| --- | --- | --- | --- |
| `object-ref.v1` / `object-catalog.v1` | [`core/object_ref.py`](../python/fertile_finance/core/object_ref.py) | `core` | 七大类别 14 种 `kind` 的不可变 `ObjectRef`、`LicensePolicy`、`Envelope` 与增量可重建 `CatalogIndex` |
| `research-dataset.v1` | [`core/research_dataset.py`](../python/fertile_finance/core/research_dataset.py) | `core` | K 线（`1d`/`1m`）、期权链/成交/报价/持仓量（OI）、宏观与财报的精确 `Decimal128` 列规格、PIT 时点对齐校验与 `dev`/`holdout`/`hosted_colab` 导出守卫 |
| `factor-dag.v1` / `factor-observation-snapshot.v1` | [`domain/factor_dag.py`](../python/fertile_finance/domain/factor_dag.py) | `domain` | 23 个封闭白名单算子的非图灵完备因子 AST、`warmup_bars` 自动推导、定义版本/参数实例/观测快照三层解耦与 34 位 `Decimal` 参考求值器 |
| `factor-corr-matrix.v1` | [`domain/factor_corr_matrix.py`](../python/fertile_finance/domain/factor_corr_matrix.py) | `domain` | 独立版本化上三角分块相关性矩阵、增量追加既有分块不变性校验、子集分块规划器与下游研究反向引用追踪 |
| `model-artifact.v1` | [`domain/model_artifact.py`](../python/fertile_finance/domain/model_artifact.py) | `domain` | 有序特征绑定、`purge`/`embargo` 跨窗口防标签泄漏校验、仅限 `safetensors` / `canonical_json_weights` 的非可执行模型制品契约 |

---

## 1. 统一对象身份信封与目录索引（`object-ref.v1`）

### 七大逻辑类别与 14 类 `kind`

所有研究输入与产物均通过四元组 `(kind, id, version, digest)` 唯一寻址，映射到七大逻辑类别：

| 逻辑类别（`category`） | 允许的 `kind` | 说明 |
| --- | --- | --- |
| `bars`（K 线数据） | `dataset_bars` | 股票、ETF 与指数的 `1d` / `1m` 时点对齐柱线数据集 |
| `options`（期权数据） | `dataset_options` | 期权合约链、逐笔成交、盘口报价与持仓量（OI）数据集 |
| `macro`（宏观与财报） | `dataset_macro` | 宏观经济序列与公司财报的双时点修订数据集 |
| `library`（研究文档） | `library_card` / `library_source` | 受审研究卡与底层结构化资料源 |
| `factors`（因子） | `factor_definition` / `factor_panel` / `factor_corr_matrix` | 因子算子 DAG 定义、物化观测面板与分块相关性矩阵 |
| `studies`（研究计划） | `study_plan` / `study_run` / `model_artifact` | 研究计划声明、分布式执行记录与安全模型制品 |
| `strategies`（策略） | `strategy_template` / `strategy_binding` / `backtest_report` | 策略模板、子账户/环境绑定与回测评估报告 |

### 不可变版本、目录迁移不变性与 `CatalogIndex` 规则

1. **禁止可变版本别名**：`version` 仅接受正整数（`1..2147483647`）、规范语义化版本号（如 `"1.2.0"`，拒绝 `"0.0.0"`）或明确修订号（如 `"r20261225"`、`"v1"`）。在任何固定执行或发布引用中使用 `"latest"`、`"head"`、`"current"` 或通配符均抛出 `MutableVersionError`。
2. **摘要前缀与覆盖冲突拒绝**：`digest` 必须匹配 `^sha256:[0-9a-f]{64}$`。向 `CatalogIndex` 注册同一 `(kind, id, str(version))` 但 `digest` 或逻辑元数据不同时，立即抛出 `VersionConflictError`，严禁原地静默覆盖。
3. **目录迁移身份不变性**：物理相对路径 `storage_relpath` 不参与逻辑身份与 `Envelope.logical_digest` 计算。批次归档或目录重组（`Envelope.relocate(...)`）不改变 `ObjectRef` 或上下游引用关系。
4. **可重建图谱与撤权传染检查**：传递血缘以类型、标识、版本和内容摘要四项共同判重。悬空旧摘要保留在图中，不阻断同版有效摘要的上游展开。`CatalogIndex` 可从无序 `Envelope` 集合或 `object-catalog.v1` 清单完整/增量重建，提供 `forward_dependencies`、`reverse_consumers`、`detect_cycles`、`detect_dangling_refs`、`detect_revoked_or_expired_licenses`（含上游许可过期、撤权或下游越权升级的传递污染检测）、`detect_holdout_leaks` 以及按 `kind`、`category`、时间窗、标的、主题与状态的确定性游标分页查询。

### 目录依赖与输出

`detect_cycles()` 只沿已登记且摘要匹配的 `dependencies` 检查。它按对象键排序选择起点，按声明顺序用显式栈遍历，深链无需调整 Python 递归上限。每个闭环从最小的 `(kind, id, str(version))` 开始，首尾是同一对象。`outputs` 只补充下游消费关系。

登记时，依赖方声明的 `dependencies` 和生产方声明的 `outputs` 都按完整引用建立反向索引。反查与撤权传播只访问已登记且摘要匹配的消费者。缺失的输出补登记后立即可查，同一关系从两端声明也只返回一次。下游结果沿用登记时的版本表示。传递上游查询保留悬空引用，同一引用使用广度优先遍历中首次遇到的版本表示。

对可达的 V 个对象和 E 条索引边，下游遍历耗时为 O(V + E)，最后对 K 个结果排序需 O(K log K)。完整撤权检查还会扫描全目录的许可与依赖。

### `object-ref.v1` JSON Schema 结构示例

```json
{
  "schema_version": "object-ref.v1",
  "ref": {
    "kind": "dataset_bars",
    "id": "us/equities_1d",
    "version": "1.0.0",
    "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  },
  "source": "ibkr_verified",
  "created_at_ns": 1706745600000000000,
  "as_of_ns": 1706659200000000000,
  "license": {
    "license_id": "market-research-v1",
    "cross_device": true,
    "hosted_colab": false,
    "display_allowed": true,
    "derive_allowed": true,
    "expires_at_ns": 1738368000000000000,
    "revoked": false,
    "revoked_reason": null
  },
  "visibility_partition": "dev",
  "quality_status": "verified",
  "review_state": "approved",
  "dependencies": [],
  "outputs": [],
  "window_start_ns": 1704067200000000000,
  "window_end_ns": 1706659200000000000,
  "instruments": ["AAPL", "MSFT"],
  "topics": ["equities"],
  "storage_relpath": "batch-2026-12-25/bars/dev/part-000.parquet"
}
```

---

## 2. PIT 列式数据集与分区清单契约（`research-dataset.v1`）

### 精确数值类型与三重时点字段

- **零浮点硬规则**：所有价格、成交量、成交额、行权价、合约乘数、持仓量与宏观数值列规格必须声明为 `decimal128(precision, scale)` 或 `fixed_int64(scale)`；在列规格或记录输入中传入 `float` / `float32` / `float64` 立即抛出 `PrecisionViolationError`。
- **三重 UTC 纳秒时点**：所有数据集统一携带 `exchange_ts_ns`（或 `release_ts_ns`）、`first_available_ts_ns`（首次公开/有据可见时刻）与 `recorded_ts_ns`（本系统入库时刻）。

### 三类基础行情与事件 PIT 校验规则

1. **股票与 ETF K 线（`1d` / `1m`）**：
   - 绑定稳定 `instrument_id`、`listing_root`、IANA `timezone`、交易日历 `calendar`（如 `XNYS`）、复权口径 `adjustment_basis`（`raw_unadjusted` / `split_adjusted` / `point_in_time_split` / `point_in_time_total_return`）及公司行动修订链 `CorporateActionRevision`。
   - [分钟分区](integrations/minute-source-plan.md)的 `split_adjusted` 只保存供应商口径，时点切片拒绝直接消费。须另行核验当时可得的公司行动和修订证据后重新构建时点版本。
   - 显式区分 6 种缺口状态码：`bar`（完整柱线）、`explicit_zero_volume`（上游明确报告零成交量，保持价格列为 `None`，严禁伪造零价格）、`settled_sparse`（收盘后多轮复核确认的稀疏无成交省略）、`market_closed`、`unlisted`、`missing`；后四类严禁任何零值填充。
   - `validate_pit_equity_slice` 按切片截止时间和所选时钟筛出可见的 `PitUniverseMembershipEntry`，每个标的的各生效时刻只保留最新可见修订。每次校验只遍历一次成分表，再按每根柱的交易时刻二分查找当时已生效的最后一条。若未入池、已经退池、命中的修订有冲突或 `listing_root` 与该条记录不符，抛出 `SurvivorshipBackfillError`。标的改名时，生效时刻之前的柱沿用旧代码，从生效时刻起使用新代码。公司行动仍按披露时间核对，禁止提前使用未来拆股系数。
2. **期权（链、成交、报价与持仓量 OI）**：
   - 固定 `contract_id`、`listing_root`、`underlying_id`、`expiry_date`、`strike`（`Decimal`）、`right`（`C` / `P`）与 `multiplier`（`Decimal`）。
   - `lookup_pit_option_state` 与 `validate_pit_option_slice` 在给定标的切片 `cutoff_ns` 严格执行：
     - 盘口报价须满足 `quote_ts_ns <= cutoff_ns`、可见时点 `<= cutoff_ns` 且 `cutoff_ns - quote_ts_ns <= max_staleness_ns`；超时陈旧报价单独标记于 `stale_quote_contracts`，不混入有效盘口。
     - **T+1 持仓量防泄漏**：期权日终 OI 通常于次日（T+1）早间公布，其 `first_available_ts_ns` 位于 T+1；在 T 日盘中任意 `cutoff_ns` 查询时，仅返回 `first_available_ts_ns <= cutoff_ns` 的前期已公布 OI，若切片混入 T+1 公布 OI 则抛出 `PitLookaheadError`。
     - 同时反查 `cutoff_ns` 当时最新可见的底层标的 `EquityBarRecord` 与已披露的 `MacroEarningsRecord`。
3. **宏观与财报事件**：
   - `resolve_pit_macro_events` 支持 `public`（`first_available_ts_ns <= cutoff_ns`）与 `recorded`（`max(first_available_ts_ns, recorded_ts_ns) <= cutoff_ns`）双时钟切换，按 `(series_id, period, instrument_id, revision_seq)` 追踪修订序列，并**无条件剔除 `quarantined=True` 的隔离行**（若预切片中混入隔离行，`validate_pit_macro_slice` 立即抛出 `QuarantinedRecordError`）。

### 分区清单与留出 / Colab 导出隔离

- `DatasetPartitionManifest` 校验每个 `PartitionDescriptor` 的列子集、行数、时间窗与 `sha256`。
- **严禁混装留出分区**：`visibility_partition == "dev"` 的清单中若混入任何 `"holdout"` 分区，或任何分区跨越 `holdout_boundary_ns`，立即抛出 `HoldoutContaminationError`。
- **托管 Colab 许可门禁**：`validate_dataset_export` 在导出至 `"hosted_colab"` 目标前强制要求 `visibility_partition == "dev"` 且 `license.hosted_colab == True`、`license.cross_device == True`、`license.is_active(at_ns) == True`，否则抛出 `DatasetLicenseError` 或 `HoldoutContaminationError`。

### `research-dataset.v1` JSON Schema 结构示例

```json
{
  "schema_version": "research-dataset.v1",
  "envelope": {
    "schema_version": "object-ref.v1",
    "ref": {
      "kind": "dataset_bars",
      "id": "us/bars_1d_dev",
      "version": 1,
      "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    },
    "source": "ibkr_verified",
    "created_at_ns": 1705881600000000000,
    "as_of_ns": 1705795200000000000,
    "license": {
      "license_id": "synthetic-research-v1",
      "cross_device": true,
      "hosted_colab": true,
      "display_allowed": true,
      "derive_allowed": true,
      "expires_at_ns": 1735689600000000000,
      "revoked": false,
      "revoked_reason": null
    },
    "visibility_partition": "dev",
    "quality_status": "verified",
    "review_state": "approved",
    "dependencies": [],
    "outputs": [],
    "window_start_ns": 1704067200000000000,
    "window_end_ns": 1704499200000000000,
    "instruments": ["AAPL"],
    "topics": ["equities"],
    "storage_relpath": null
  },
  "dataset_schema": {
    "dataset_kind": "dataset_bars",
    "table_name": "equity_bars_1d",
    "frequency": "1d",
    "primary_key": ["instrument_id", "exchange_ts_ns", "corporate_action_revision"],
    "columns": [
      {
        "name": "instrument_id",
        "logical_type": "string",
        "nullable": false,
        "semantic_role": "dimension",
        "precision": null,
        "scale": null
      },
      {
        "name": "exchange_ts_ns",
        "logical_type": "utc_ns",
        "nullable": false,
        "semantic_role": "dimension",
        "precision": null,
        "scale": null
      },
      {
        "name": "first_available_ts_ns",
        "logical_type": "utc_ns",
        "nullable": false,
        "semantic_role": "dimension",
        "precision": null,
        "scale": null
      },
      {
        "name": "recorded_ts_ns",
        "logical_type": "utc_ns",
        "nullable": false,
        "semantic_role": "dimension",
        "precision": null,
        "scale": null
      },
      {
        "name": "close_px",
        "logical_type": "decimal128",
        "nullable": true,
        "semantic_role": "price",
        "precision": 38,
        "scale": 10
      }
    ]
  },
  "holdout_boundary_ns": 1704931200000000000,
  "partitions": [
    {
      "partition_id": "p-2024-01-w1",
      "format": "parquet",
      "relpath": "bars/dev/2024-01-w1.parquet",
      "visibility_partition": "dev",
      "row_count": 2500,
      "columns": [
        "instrument_id",
        "exchange_ts_ns",
        "first_available_ts_ns",
        "recorded_ts_ns",
        "close_px"
      ],
      "start_ts_ns": 1704067200000000000,
      "end_ts_ns": 1704499200000000000,
      "max_first_available_ts_ns": 1704499200000000000,
      "sha256": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
      "size_bytes": 65536
    }
  ]
}
```

---

## 3. 受限可执行因子算子 DAG（`factor-dag.v1`）

### 封闭白名单算子集与预热期推导

`factor-dag.v1` 禁止任意脚本、循环或动态导入，仅允许以下 23 个确定性算子：

| 类别 | 算子白名单 | 预热期增量（`op_warmup`） |
| --- | --- | --- |
| 时序算子 | `lag` / `delta` / `pct_change` | `periods`（`lag >= 0`，`delta`/`pct_change >= 1`；负数一律按 `FactorDagLookaheadError` 拦截） |
| 时序窗口算子 | `rolling_mean` / `rolling_std` / `rolling_sum` / `ts_rank` / `vwap_ratio` / `decay_linear` | `window - 1` |
| 时序指数平滑 | `ema` | `warmup`（默认且不小于 `span - 1`） |
| 横截面算子 | `cs_rank` / `cs_zscore` / `winsorize` / `neutralize` | `0`（仅在同一时刻截面有效成分上求值） |
| 条件与截断 | `clip` / `where_regime` | `0` |
| 代数逐元素 | `add` / `sub` / `mul` / `safe_div` / `abs` / `log1p` / `sign` | `0`（`safe_div` 分母不超过 `eps` 或 `log1p` 输入 `<= -1` 时按缺失值传播） |

节点总预热期按有向无环图最长路径自动推导：`warmup(node) = max(warmup(arg)) + op_warmup(node)`（叶节点初值为 `upstream_warmup_bars`）。若 `declared_warmup_bars < derived_warmup_bars`，构造或实例化时直接拒绝。

定义装载用显式栈按声明顺序深度优先遍历，依次访问每个节点的参数，在依赖完成后写入规范节点序列。深链沿用同一顺序和序列化格式，回到当前路径内的节点时报 `FactorDagCycleError`。

求值保留所有旁支的执行和报错。每个参数位置消耗一次引用，最后一次读取后即可释放该输入或中间面板。没有消费者的旁支结果随算随释放，`output_node` 即使被后续节点引用也保留到返回。向量路径的[峰值统计与复测](matrix-operator-benchmark.md#单条计算图的面板峰值)使用同一释放顺序。

`neutralize` 的 Decimal 参考解对 34 位消元结果直接比较主元绝对值，避免由调用方精度再次舍入。主元绝对值小于或等于 `1e-24` 时该截面保持缺失。

### 三层身份解耦与安全校验

1. **定义版本（`FactorDefinitionVersion`，`kind="factor_definition"`）**：固定算子拓扑、`FactorInputBinding`（显式绑定上游 `dataset_refs` 与 `upstream_factor_refs`）、有界参数槽 `ParameterSpec`、缺失值策略 `missing_policy`、单位、频率与 `UniverseScope`。
2. **参数实例（`FactorParameterInstance`）**：经 `definition.instantiate(params)` 绑定具体参数值，生成独立的 `instance_digest` 与精确 `warmup_bars`，支持通过 `evaluate_panel` 在纯标准库 34 位 `Decimal` 上确定性求值并自动将前 `warmup_bars` 置为 `None`。
3. **观测快照（`FactorObservationSnapshot`，`kind="factor_panel"`）**：绑定具体 `definition_ref`、`parameter_instance_digest`、输入数据集快照引用、观测时间窗、`decision_cutoff_ns` 与物化分区摘要。
4. **静态与目录级拦截**：拦截内部及跨因子有向环（`FactorDagCycleError`）、输入别名与节点重名或同源重复绑定（`AmbiguousAliasError`）、负 `lag` 或 `lead` 未来函数（`FactorDagLookaheadError`）、悬空或摘要不匹配引用（`DanglingReferenceError`）以及上游许可过期/撤权/下游越权（`FactorLicenseError`）。

### `factor-dag.v1` JSON Schema 结构示例

```json
{
  "schema_version": "factor-dag.v1",
  "envelope": {
    "schema_version": "object-ref.v1",
    "ref": {
      "kind": "factor_definition",
      "id": "alpha/rev_mom",
      "version": "1.0.0",
      "digest": "sha256:3333333333333333333333333333333333333333333333333333333333333333"
    },
    "source": "research_author",
    "created_at_ns": 1706745600000000000,
    "as_of_ns": 1706659200000000000,
    "license": {
      "license_id": "synthetic-research-v1",
      "cross_device": true,
      "hosted_colab": true,
      "display_allowed": true,
      "derive_allowed": true,
      "expires_at_ns": 1735689600000000000,
      "revoked": false,
      "revoked_reason": null
    },
    "visibility_partition": "dev",
    "quality_status": "verified",
    "review_state": "candidate",
    "dependencies": [
      {
        "kind": "dataset_bars",
        "id": "us/bars_1d_dev",
        "version": 1,
        "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
      }
    ],
    "outputs": [],
    "window_start_ns": null,
    "window_end_ns": null,
    "instruments": [],
    "topics": ["momentum"],
    "storage_relpath": null
  },
  "inputs": [
    {
      "alias": "close_px",
      "source_kind": "dataset_column",
      "ref": {
        "kind": "dataset_bars",
        "id": "us/bars_1d_dev",
        "version": 1,
        "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
      },
      "column": "close_px",
      "upstream_warmup_bars": 0,
      "lookahead_offset_bars": 0
    }
  ],
  "nodes": [
    {
      "node_id": "ret",
      "op": "pct_change",
      "args": ["close_px"],
      "params": {
        "periods": {"type": "string", "value": "$ret_lag"}
      }
    },
    {
      "node_id": "out",
      "op": "cs_zscore",
      "args": ["ret"],
      "params": {}
    }
  ],
  "output_node": "out",
  "unit": "zscore",
  "frequency": "1d",
  "universe_scope": {
    "universe_id": "us_liquid_500",
    "asset_classes": ["equity", "etf"],
    "calendar": "XNYS",
    "min_listing_age_bars": 20
  },
  "missing_policy": "propagate_null",
  "min_valid_obs": 1,
  "param_specs": [
    {
      "name": "ret_lag",
      "param_type": "int",
      "default": {"type": "int", "value": 5},
      "min_value": 1,
      "max_value": 60
    }
  ],
  "declared_warmup_bars": null
}
```

---

## 4. 独立版本化分块相关性矩阵（`factor-corr-matrix.v1`）

### 上三角对称分块、增量追加与子集切片规划

- **有序因子轴与完整上三角覆盖**：`FactorCorrelationMatrix` 固定有序无重复 `factor_refs`、股票池 `universe_ref`、计算窗口 `[window_start_ns, window_end_ns]`、频率（`1d`/`1m`）、目标（`factor_value` / `factor_return`）、方法（`pearson` / `spearman`）、缺失配对规则、`min_valid_pairs` 与 `block_size`。当因子数为 $F$、分块数为 $B = \lceil F / \text{block\_size} \rceil$ 时，`tiles` 必须精确覆盖全部上三角坐标 $0 \le i \le j < B$，每个分块记录 `{row_block, col_block, sha256, shape, min_pairs, max_abs_diff}`，且 `max_abs_diff <= max_allowed_abs_diff`。
- **增量追加既有分块不变性**：当在相同窗口、样本与 `block_size` 下向矩阵尾部追加新因子发布新版本时，`validate_incremental_factor_append` 强制校验原因子前缀顺序不变，且所有既有完整上三角分块 $0 \le i \le j < \lfloor F_{\text{old}} / \text{block\_size} \rfloor$ 的 `sha256`、`shape` 与 `min_pairs` 保持字节级一致（若存在尾部未满块且提供边界字节，同时逐格核对左上子矩阵不变），否则抛出 `IncrementalAppendError`。
- **子集分块规划与反向研究追踪**：`plan_block_slice` 对任意查询因子子集仅规划最小必需的上三角分块并在 `extract_submatrix` 中校验 `sha256` 后自动对称还原；`CorrelationReferenceTracker` 结合 `CatalogIndex` 追踪所有消费该相关性矩阵的 `study_plan`、`study_run` 与策略对象，防止被引用矩阵被误清理。

### `factor-corr-matrix.v1` JSON Schema 结构示例

```json
{
  "schema_version": "factor-corr-matrix.v1",
  "envelope": {
    "schema_version": "object-ref.v1",
    "ref": {
      "kind": "factor_corr_matrix",
      "id": "corr/us_daily_spearman",
      "version": 1,
      "digest": "sha256:4444444444444444444444444444444444444444444444444444444444444444"
    },
    "source": "research_matrix_worker",
    "created_at_ns": 1706745600000000000,
    "as_of_ns": 1706659200000000000,
    "license": {
      "license_id": "synthetic-research-v1",
      "cross_device": true,
      "hosted_colab": true,
      "display_allowed": true,
      "derive_allowed": true,
      "expires_at_ns": 1735689600000000000,
      "revoked": false,
      "revoked_reason": null
    },
    "visibility_partition": "dev",
    "quality_status": "verified",
    "review_state": "approved",
    "dependencies": [
      {
        "kind": "factor_panel",
        "id": "alpha/f_0",
        "version": 1,
        "digest": "sha256:5555555555555555555555555555555555555555555555555555555555555555"
      },
      {
        "kind": "dataset_bars",
        "id": "us/bars_1d_dev",
        "version": 1,
        "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
      }
    ],
    "outputs": [],
    "window_start_ns": 1704067200000000000,
    "window_end_ns": 1705795200000000000,
    "instruments": [],
    "topics": ["correlation"],
    "storage_relpath": null
  },
  "factor_refs": [
    {
      "kind": "factor_panel",
      "id": "alpha/f_0",
      "version": 1,
      "digest": "sha256:5555555555555555555555555555555555555555555555555555555555555555"
    }
  ],
  "universe_ref": {
    "kind": "dataset_bars",
    "id": "us/bars_1d_dev",
    "version": 1,
    "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
  },
  "window_start_ns": 1704067200000000000,
  "window_end_ns": 1705795200000000000,
  "frequency": "1d",
  "target": "factor_value",
  "method": "spearman",
  "missing_pair_rule": "pairwise_complete",
  "min_valid_pairs": 30,
  "max_allowed_abs_diff": "0.00001",
  "dataset_snapshot_refs": [
    {
      "kind": "dataset_bars",
      "id": "us/bars_1d_dev",
      "version": 1,
      "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    }
  ],
  "block_size": 64,
  "tiles": [
    {
      "row_block": 0,
      "col_block": 0,
      "sha256": "sha256:6666666666666666666666666666666666666666666666666666666666666666",
      "shape": [1, 1],
      "min_pairs": 120,
      "max_abs_diff": "0"
    }
  ]
}
```

---

## 5. 安全非可执行模型制品契约（`model-artifact.v1`）

### 反序列化安全红线与跨窗防泄漏

1. **严禁任意可执行格式与代码路径**：
   - `weights_format` 严格限定为 `"safetensors"` 或 `"canonical_json_weights"`。
   - 任何包含 `.pkl`、`.pickle`、`.pt`、`.pth`、`.ckpt`、`joblib`、`dill`、`cloudpickle`、`torch.load` 或模块可调用路径（如 `pkg.mod:Class`、`..`、绝对路径）的字段均立即抛出 `UnsafeModelFormatError`。
   - `verify_safe_weights_bytes` 在核验 `weights_sha256` 前首先扫描二进制魔数，拒绝 Python Pickle 协议头（`0x80 0x02..0x05` 及 ASCII Pickle 流）与 ZIP / PyTorch 归档魔数（`PK\x03\x04`），并对 `safetensors` 8 字节头部长度、JSON 张量表及 `data_offsets` 边界做纯标准库校验。
2. **封闭架构注册表与有界超参数**：`architecture_id` 仅允许 `ridge_linear_v1`、`elastic_net_v1`、`mlp_tabular_v1`、`tcn_sequence_v1`、`gru_sequence_v1`，超参数隐藏层维度、层数、序列长度、训练轮数与精确 `Decimal` 正则项/学习率均受硬上限约束。
3. **标签 `purge` / `embargo` 与仅训练集拟合隔离**：
   - `LabelSpec` 强制 `purge_bars >= horizon_bars + entry_latency_bars`，且验证集起点须满足 `val_window.start_ns - train_window.end_ns >= (purge_bars + embargo_bars) * bar_duration_ns`，否则抛出 `LabelLeakageError`。
   - 所有 `PreprocessingStep` 的 `fit_scope` 必须为 `"train_only"`；`"dev"` 分区模型制品严禁携带 `holdout_evaluated=True`。
   - 推理产出的候选因子引用 `emitted_factor_ref`（`factor_panel` 或 `factor_definition`）必须同步登记于 `envelope.outputs`，供下游研究直接按 `ObjectRef` 复用。

### `model-artifact.v1` JSON Schema 结构示例

```json
{
  "schema_version": "model-artifact.v1",
  "envelope": {
    "schema_version": "object-ref.v1",
    "ref": {
      "kind": "model_artifact",
      "id": "models/mlp_alpha",
      "version": "1.0.0",
      "digest": "sha256:7777777777777777777777777777777777777777777777777777777777777777"
    },
    "source": "research_trainer",
    "created_at_ns": 1709337600000000000,
    "as_of_ns": 1709251200000000000,
    "license": {
      "license_id": "synthetic-research-v1",
      "cross_device": true,
      "hosted_colab": true,
      "display_allowed": true,
      "derive_allowed": true,
      "expires_at_ns": 1735689600000000000,
      "revoked": false,
      "revoked_reason": null
    },
    "visibility_partition": "dev",
    "quality_status": "verified",
    "review_state": "candidate",
    "dependencies": [
      {
        "kind": "factor_panel",
        "id": "alpha/f_0",
        "version": 1,
        "digest": "sha256:5555555555555555555555555555555555555555555555555555555555555555"
      }
    ],
    "outputs": [
      {
        "kind": "factor_panel",
        "id": "alpha/mlp_candidate_v1",
        "version": 1,
        "digest": "sha256:8888888888888888888888888888888888888888888888888888888888888888"
      }
    ],
    "window_start_ns": null,
    "window_end_ns": null,
    "instruments": [],
    "topics": ["deep_learning"],
    "storage_relpath": null
  },
  "feature_refs": [
    {
      "kind": "factor_panel",
      "id": "alpha/f_0",
      "version": 1,
      "digest": "sha256:5555555555555555555555555555555555555555555555555555555555555555"
    }
  ],
  "label_spec": {
    "target_id": "fwd_ret_5d",
    "horizon_bars": 5,
    "entry_latency_bars": 1,
    "purge_bars": 6,
    "embargo_bars": 2,
    "bar_duration_ns": 86400000000000
  },
  "preprocessing": [
    {
      "step_id": "s1",
      "op": "impute_median",
      "fit_scope": "train_only",
      "params": {}
    }
  ],
  "architecture_id": "mlp_tabular_v1",
  "hyperparameters": {
    "batch_size": {"type": "int", "value": 256},
    "dropout": {"type": "decimal", "value": "0.10"},
    "epochs": {"type": "int", "value": 25},
    "hidden_dims": {"type": "int_tuple", "value": [64, 32]},
    "l2_penalty": {"type": "decimal", "value": "0.0001"},
    "learning_rate": {"type": "decimal", "value": "0.001"}
  },
  "training_config": {
    "seed": 42,
    "train_window": {
      "start_ns": 1704067200000000000,
      "end_ns": 1706659200000000000,
      "bar_count": 30
    },
    "val_window": {
      "start_ns": 1707350400000000000,
      "end_ns": 1708819200000000000,
      "bar_count": 17
    },
    "compute_dtype": "float32",
    "deterministic_ops": true
  },
  "weights_format": "safetensors",
  "weights_relpath": "checkpoints/mlp_alpha_v1.safetensors",
  "weights_sha256": "sha256:9999999999999999999999999999999999999999999999999999999999999999",
  "evaluation_summary": {
    "train_loss": "0.0124",
    "val_loss": "0.0131",
    "val_ic": "0.042",
    "val_rank_ic": "0.051",
    "val_icir": "0.68",
    "turnover_estimate": "0.22",
    "val_sample_count": 8500,
    "holdout_evaluated": false
  },
  "emitted_factor_ref": {
    "kind": "factor_panel",
    "id": "alpha/mlp_candidate_v1",
    "version": 1,
    "digest": "sha256:8888888888888888888888888888888888888888888888888888888888888888"
  }
}
```

---

## 本地离线验证命令

契约单测详见 [`tests/test_research_data_contracts.py`](../tests/test_research_data_contracts.py)，在锁定或无第三方包的纯标准库环境均可直接执行：

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_research_data_contracts.py" -v
python3 -B scripts/check_python_layers.py
python3 -B scripts/data_guard.py --show-paths staged
```

[目录基准](../tests/benchmark_catalog_lineage.py)用一个已撤权对象和 500、1,000、2,000 个合成输出，分别测量建索引、传递下游查询和撤权传播，报告五次运行的进程 CPU 耗时中位数。运行下列命令后，可将 `PYTHONPATH` 换成基准提交的 `python` 目录，用同一份脚本对照结果。

```bash
PYTHONHASHSEED=0 PYTHONPATH=python python3 -B -S tests/benchmark_catalog_lineage.py
```

### 逐格可见性

[SDK 的决策面板](research-agent-sdk.md#逐决策冻结与重算270)采用 `decision-close.v6`。模板的窄列投影和完整执行同时读取 `adjustment_basis` 和 `corporate_action_revision`，排除供应商事后调整及缺少明确版本的时点复权记录。时钟使用 `pit-public` 或 `pit-recorded` 以及 `pit-delay-ns-<整数>` 主题。分钟研究允许在闭合后等待不足 60 秒再决策，`search_space.param_grid.decision_delay_ns` 固定唯一纳秒数字符串，缺省为 0。等待时间只移动决策，原始柱、可见时间、实收时间与冻结上界不变。研究总截止只约束可装载的上界。对决策时刻 t，公开时钟取首次可见时间，实收时钟取首次可见和记录时间中更晚者。两者均须不晚于 t。标的、模板切窗与计算格点也使用同一可见集。按完整 `listing_root` 对齐，拒绝与 `instrument_id` 的非一一映射。未到、缺口与同刻冲突在已知格点保留空格，不用后到修订覆盖。日内分钟格保留同日已观察边界之间的空分钟。滚动输入是此前已冻结的格，截面输入是本时刻可见的格。源列可见时间随面板传入，因果 DAG 的输出最早在该格决策时可见。内置 DAG 在首个有合格收盘价的决策或按预先指定的方向选择算子。时序或截面首次满足非零方差条件之前的格持续缺失。记录 `axis-time_series` 或 `axis-cross_section` 及原始柱频率，频率、等待时间、时钟与所选方向一并参与定义摘要。模型拟合或选优产物还须等到使用的训练、验证与标签都已冻结。保留全部原始修订，旧 SDK 产物需按新版本重算。

股票面板按标的和交易时刻核对唯一事实。相同记录可折叠，冲突柱、同刻矛盾成员资格及同号矛盾公司行动会被拒绝。除原始未复权柱外，必须提供可核验的时点复权材料。面板可见时间取所选时钟下行情和公司行动披露的较晚者。

期权时点查询对成交、报价、持仓量逐项验证挂牌身份。持仓量的业务日和关联报价不得晚于首次披露，相关时钟均需满足查询截止。无法排序的同刻矛盾挂牌、持仓量或标的修订会报错。反查未提供公司行动材料时仅接受原始未复权标的柱。
