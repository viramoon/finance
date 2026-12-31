# 物理隔离 Holdout 的 Drive 研究快照发布与隔离副本试迁移

从 [模块地图](agent-map.md)、[研究对象与 PIT 数据契约](research-data-contracts.md) 或 [历史研究卡、时点输入与独立回执](study-evidence.md) 进入。数据脱敏与入仓规则遵循 [数据入仓防护](data-guard.md)。本文档定义生产归档到 Google Drive 研究目录的脱敏增量快照发布器、零缓存按需作用域拉取器，以及存量多批次 Drive 资料库的只读兼容适配器与隔离副本试迁移工具。

[精确期权切片复读](option-slice-reuse.md) 说明另行授权的单任务内存视图及整日对照。原拉取器依然零缓存。

## 模块与分层边界

两项实现均位于 `data_layer`（rank 1），严格遵守 `scripts/check_python_layers.py` 的单向分层约束（`core < data_layer < domain < runtime`），仅依赖 Python 3.12 标准库、`core/atomic_file.py`、`core/object_ref.py`、`core/research_dataset.py`、`core/research_plan.py` 与可选运行时扩展 `pyarrow.parquet`，不向上引用 `domain` 或 `runtime`：

| 模块 | Schema / 协议标识 | 所属层 | 核心职责 |
| --- | --- | --- | --- |
| [`data_layer/research_drive_snapshot.py`](../python/fertile_finance/data_layer/research_drive_snapshot.py) | `research-dataset-manifest.v1` / `research-dataset-index.v1` | `data_layer` | 物理隔离 `dev`/`holdout` 的增量列式快照发布、`rclone --drive-root-folder-id` 作用域传输、`LicensePolicy` 门禁、先写后读回校验水位推进与 `pull_research_partitions` 零缓存按需拉取 |
| [`data_layer/drive_library_migration.py`](../python/fertile_finance/data_layer/drive_library_migration.py) | `lineage-index.v1` / `category-manifest.v1` / `drive-library-migration-report.v1` | `data_layer` | 旧版校验 CSV、Sheet 导出 JSON、自定义因子包、独立研究卡与策略兄弟目录（`模板/`、`标的与席位/`、`合成回测/`、`绑定草稿/`）只读兼容映射、隔离副本暂存校验与活动指针原子切换/回滚 CLI |

---

## 1. 增量 Drive 研究快照发布器（`research_drive_snapshot.py`）

### 生产归档脱敏桥接与突破旧上限

1. **凭据零泄漏边界**：`ensure_sanitized_publisher_config` 与传输层显式拦截任何携带 `catalog_key`、`password` / `password2`、`history-drive`、`history-backup`、`rclone crypt` 远端或 `drive.mount` / `/content/drive` 的配置（抛出 `CredentialBoundaryViolationError`）。研究目录仅存放脱敏且获批导出的时点分区与清单。
2. **多源生产账本桥接与分片扩展**：
   - `extract_minutes_ledger_bars`：仅供本地单源核对，以只读模式桥接 `minutes-v1.sqlite` 已完成（`complete`）及收盘后多轮复核确认的稀疏会话（`settled-sparse.v1` -> `gap_status="settled_sparse"`，以及 `market_closed` / `unlisted`），绝不伪造零成交柱线。向研究库发布使用[分区计划](integrations/minute-source-plan.md)的 `ingest_projection.project_minutes` 与 `publish_minutes` 逐日核验双副本回执，分别保留种子的 `raw_unadjusted` 和 IBKR TRADES 的 `split_adjusted`；
   - `extract_options_ledger_rows`：以只读模式桥接已封存无冲突的 `options-v1.sqlite` / `tape-v1.sqlite` 成交与配对盘口记录，并与 `OptionChainEntry`、`OptionQuoteRecord`、`OptionTradeRecord`、`OptionOpenInterestRecord` 统一对齐，阻断 T+1 持仓量（OI）混入 T 日开发切分；
   - `extract_macro_archive_records`：对接宏观与财报事件流，自动剔除 `quarantined=True` 隔离记录；
   - `DriveResearchSnapshotPublisher` 按 `max_rows_per_partition` 确定性切分多分区文件，彻底解除旧版 `research_snapshot.py` 单 JSON `<=16 MiB` / `60,000` 行上限。

### 双可插拔传输后端

`LocalDirectoryTransport` 与 `RcloneScopedDriveTransport` 实现完全一致的 `ResearchSnapshotTransport` 协议（`target_identity`、`put_bytes`、`get_bytes`、`stat_sha256_and_size`、`exists`、`list_files`）：

- **`LocalDirectoryTransport`** 用于离线测试与本机隔离目录，拒绝软链接。写入同目录临时文件并同步后，不可变分区和版本清单用 Linux `renameat2(RENAME_NOREPLACE)` 原子提交。同名并发写入或重试时，只有长度和逐块内容完全一致才能复用，否则报 `RemoteSnapshotIntegrityError` 并保留先写入的内容。显式指定 `immutable=False` 的根清单、索引仍用 `os.replace` 原子更新。提交后同步父目录。
- **`RcloneScopedDriveTransport`**：绑定显式 `--drive-root-folder-id <FOLDER_ID>` 与 `--drive-skip-shortcuts`，仅向子进程传递最小洁净环境变量（`PATH`、`HOME`、`LANG`），校验 `rclone.conf` 对应 section 必须为纯 `type = drive`（拒绝 `crypt`），严禁 Colab `drive.mount` 全盘挂载。除 `lsjson --stat` 的对象不存在状态码（`3`、`4`）映射为 `SnapshotObjectNotFoundError` 外，一切认证错误、超时或网络失败均抛出 `TransportUnavailableError`（Fail-Closed）。

本机只读取普通文件。误传目录会报 `RemoteSnapshotIntegrityError` 并释放文件描述符。核对已有文件的摘要或重试内容时，每次最多读 256 KiB。读取完整内容时先检查 `max_bytes` 上限，再按实际长度读取，多读一个字节以发现文件增长。读取长度发生变化时停止。可在 Finance 根目录运行 `PYTHONPATH=python:tests python -B -S -m unittest test_local_snapshot_transport` 验证并发、限额与内存开销。

### `dev` 与 `holdout` 物理隔离及精确列式编码

- **双目标强制物理分离**：`assert_disjoint_targets` 拒绝相同路径、父子嵌套目录或相同 Drive `root_folder_id`（抛出 `HoldoutContaminationError`）。
- **严格 PIT 时间线切分**：
  - `first_available_ts_ns <= dev_cutoff_ns`（且事件时刻 `<= dev_cutoff_ns`）的记录归入 `dev_target`；
  - `first_available_ts_ns > dev_cutoff_ns` 的记录归入独立的 `holdout_target`（`holdout_boundary_ns = dev_cutoff_ns + 1`）；
  - **零 Holdout 字节保证**：任何留出期字节、留出分区 SHA-256 或留出分区元数据均不会写入 `dev_target`。
- **零浮点列式编码**：
  - 当运行时存在 `pyarrow` 时，自动编码为 Zstd 压缩 Parquet（`format="parquet"`、`encoding_backend="pyarrow_parquet_zstd"`），所有价格、成交量、成交额、行权价、乘数、持仓量与因子值均采用精确 `pa.decimal128(precision, scale)`；
  - 在纯标准库环境（`python3 -B -S`）下，自动回退至确定性列式压缩块（`format="matrix_block"`、`encoding_backend="stdlib_columnar_block"`、`FCBLK1` 魔数 + Zlib 规范 JSON 列数组），数值以规范 `Decimal` 十进制字符串保存；传入任何 `float` 均立即抛出 `PrecisionViolationError`。

研究端读取已核验的 Parquet 分区时只解码所选列，发布端读取获准的日线面板时每批最多处理 1024 行。两处都从内存字节读取，在本次调用内关闭预取和列并行，成功、校验拒绝或读取异常时均释放读取器和输入缓冲区。这样短进程退出时不会留下仍在读取该缓冲区的后台任务。其他任务的 Arrow 线程池设置保持不变。

日线面板由[发布端](../python/fertile_finance/runtime/research/publish.py)在核对许可、价格口径和来源摘要后读取。旧的 `data_layer/research_snapshot.py` 随日线计算包逐字节锁定，保留原文件复验历史任务。不要直接调用其中的旧 Parquet 入口。

### 许可门禁与三阶段幂等发布协议

1. **前置许可门禁（License Gate）**：写入任何字节前执行 `_enforce_license_gate` 与 `validate_dataset_export`。导出至 `research_node_cross_device` 要求 `cross_device=True` 且 `derive_allowed=True`；导出至 `hosted_colab` 额外要求 `hosted_colab=True` 且许可在有效期内、未撤销。违规时抛出携带结构化 `.diagnostics` 的 `SnapshotLicenseGateError`，目标目录保持零写入。
2. **阶段一（写分区对象）**：按确定性顺序写入不可变分区文件；若前次上传中断留下了同名分区，先校验远端 SHA-256 与字节长度，完全一致则幂等复用，不一致则按 `RemoteSnapshotIntegrityError` 拒绝。
3. **阶段二（独立读回校验）**：在提交清单前逐个从远端读回分区字节，重新计算 SHA-256、解码列数据并核对 `row_count`、`start_ts_ns`、`end_ts_ns` 与 `max_first_available_ts_ns <= dev_cutoff_ns`。
4. **阶段三（原子清单发布与水位推进）**：全部读回校验通过后，写入不可变版本清单 `datasets/<kind>/<safe_id>/<version>/research-dataset-manifest.v1.json`、更新目标索引 `research-dataset-index.v1.json` 与根清单 `research-dataset-manifest.v1.json`，最后在本地 WAL SQLite 账本 `publish_watermarks.sqlite3` 推进发布水位。

### `research-dataset-manifest.v1.json` 示例

```json
{
  "manifest_schema": "research-dataset-manifest.v1",
  "envelope": {
    "schema_version": "object-ref.v1",
    "ref": {
      "kind": "dataset_bars",
      "id": "us/equities_1d",
      "version": "1.0.0",
      "digest": "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    },
    "source": "ibkr_verified",
    "created_at_ns": 1705017600000000000,
    "as_of_ns": 1704398400000000000,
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
    "window_start_ns": 1704211200000000000,
    "window_end_ns": 1704384000000000000,
    "instruments": ["AAPL", "MSFT"],
    "topics": [],
    "storage_relpath": "datasets/dataset_bars/us__equities_1d/1.0.0/research-dataset-manifest.v1.json"
  },
  "dev_cutoff_ns": 1704398400000000000,
  "holdout_boundary_ns": 1704398400000000001,
  "encoding_backend": "pyarrow_parquet_zstd",
  "gap_summary": {
    "bar": 2,
    "settled_sparse": 1
  },
  "partition_details": {
    "p-0000-2222222222222222": {
      "partition_id": "p-0000-2222222222222222",
      "symbols": ["AAPL.XNAS", "MSFT.XNAS"],
      "listing_roots": ["AAPL", "MSFT"],
      "min_first_available_ts_ns": 1704211200000000000,
      "max_first_available_ts_ns": 1704384000000000000,
      "gap_status_counts": {
        "bar": 2,
        "settled_sparse": 1
      },
      "block_coords": null
    }
  },
  "revision_seq": 1,
  "previous_manifest_digest": null,
  "manifest_digest": "sha256:3333333333333333333333333333333333333333333333333333333333333333"
}
```

---

## 2. 零缓存按需作用域拉取器（`pull_research_partitions`）

研究节点与托管 Colab 工作器在无任何前置本地缓存的只读 `dev_target` 上调用 `pull_research_partitions`：

1. **固定 `ObjectRef` 与清单校验**：强制接收完整四元组 `(kind, id, version, digest)`（传入 `"latest"` 等可变别名立即抛出 `MutableVersionError`），下载并核验固定清单的 `manifest_digest` 与 `envelope.ref.digest`。
2. **场所与留出硬拦截**：当 `execution_venue="hosted_colab"` 时，任何尝试访问 `visibility_partition="holdout"` 的请求均抛出 `HoldoutContaminationError`；访问 `hosted_colab=False` 或过期/已撤销清单均抛出 `SnapshotLicenseGateError`。
3. **分区级与列级双层裁剪**：先利用 `partition_details` 的时间边界 `[start_ts_ns, end_ts_ns]`、`symbols`、`listing_roots` 与矩阵块坐标 `block_coords` 跳过无关分区（不产生网络下载），再仅投影请求列子集 `columns`，数值列统一还原为精确 `Decimal`。
4. **逐文件 SHA-256 Fail-Closed 校验**：每个命中的分区文件下载后先核对字节长度与 SHA-256 是否与固定清单完全一致；远端缺失、损坏或不可读一律报错中止，绝不将不可读远端静默视为空数据集。

---

## 3. 旧版 Drive 资料库兼容读取与隔离副本试迁移（`drive_library_migration.py`）

### 四类只读兼容适配器与状态封顶规则

适配器对源目录严格只读（扫描与暂存前后均通过整棵目录树的 SHA-256 指纹核验零源改动），且绝不将任何旧版未核验材料抬升为 `approved`、实盘放行或正式回测放行状态：

| 旧版存量布局 | 映射目标 `kind` | 兼容层状态标签（`quality_status` / `review_state`） | `CatalogIndex` 信封状态与许可约束 |
| --- | --- | --- | --- |
| 旧版校验 CSV（扁平柱线 CSV / 缺 `first_available_ts_ns` 与许可头的宽表 CSV） | `dataset_bars` | 固定 `legacy_unverified` / `awaiting_data` | `quarantined` / `draft`（`cross_device=False`、`hosted_colab=False`、`derive_allowed=False`） |
| Google Sheet 标签页导出 JSON（`file_id,gid,observed_revision,parent_id,title,values`） | `library_source` | 固定 `legacy_unverified` / `awaiting_data` | `quarantined` / `draft`（保留 `sheet:<file_id>:gid=<gid>@<rev>` 旧引用映射） |
| 旧版自定义因子包（`*-provenance.v1`、`*-registration.v1`、`*-evidence.v1`、`factor_registry_manifest.yaml`）与独立卡片 JSON | `factor_definition` / `study_run` / `library_card` | 完整登记标 `research_only`，缺口/待数据标 `awaiting_data`，证伪/失败标 `rejected` | `provisional` 或 `quarantined` / `research_only`、`draft` 或 `rejected`，建立显式 `old_ref -> new_ref` 映射与依赖边 |
| 策略四类兄弟目录（`模板/`、`标的与席位/`、`合成回测/`、`绑定草稿/`） | `strategy_template` / `strategy_binding` / `backtest_report` | `research_only` / `draft` / 失败回测标 `rejected`（`execution_enabled=False`） | 归入七大类别可重建清单与 `lineage-index.v1`，自动关联模板依赖并完整保留失败运行记录 |

### 隔离副本试迁移、校验与一键指针回滚 CLI

扫描器先登记来源文件与视图，再按 `manifest.json#card-0` 等零基序号记录内联卡。卡片的原件摘要对应整份清单，内容身份按卡片分别计算。重复批次名分配唯一后缀，兼容对象路径使用 `@` 编码对象标识内的斜线。读端兼容旧双下划线路径，核对记录身份后从 Sheet 诊断字段读取标题和修订号。相同因子、版本和角色下出现矛盾材料，会保留原件、报告冲突并阻止切换。

核验时对照目录逐一检查兼容记录、原件数和原件摘要。重复切换至当前版本不覆盖上一不同版本，默认回滚仍可回到该版本。


```bash
# 1. 纯只读预演（不写入任何文件，输出完整 JSON 映射、重复项、冲突与计数报告）
PYTHONPATH=python python3 -B -S -m fertile_finance.data_layer.drive_library_migration \
  --source-root /path/to/legacy_batch_1 \
  --source-root /path/to/legacy_batch_2 \
  --dry-run

# 2. 暂存隔离副本（原样拷贝全部原始文件、失败记录与旧引用，生成七类清单与 lineage-index.v1.json）
PYTHONPATH=python python3 -B -S -m fertile_finance.data_layer.drive_library_migration \
  --source-root /path/to/legacy_batch_1 \
  --source-root /path/to/legacy_batch_2 \
  --stage-isolated /path/to/staged_library \
  --release-id rel_20261225_v1

# 3. 独立核验暂存副本（逐文件复算 SHA-256、从零重建 CatalogIndex 并校验无冲突/无环/无越权状态）
PYTHONPATH=python python3 -B -S -m fertile_finance.data_layer.drive_library_migration \
  --staged-root /path/to/staged_library \
  --release-id rel_20261225_v1 \
  --verify

# 4. 原子切换活动指针（若核验失败或存在同版本摘要冲突则自动保留/回退至先前活动版本）
PYTHONPATH=python python3 -B -S -m fertile_finance.data_layer.drive_library_migration \
  --staged-root /path/to/staged_library \
  --release-id rel_20261225_v1 \
  --switch-pointer

# 5. 运维一键原子回滚（将 active_pointer.v1.json 切回上一获批版本，同时保留全部历史版本供审计）
PYTHONPATH=python python3 -B -S -m fertile_finance.data_layer.drive_library_migration \
  --staged-root /path/to/staged_library \
  --rollback
```

### 试迁移报告 JSON 结构示例

```json
{
  "schema_version": "drive-library-migration-report.v1",
  "status": "pointer_switched",
  "staged_release_id": "rel_20261225_v1",
  "active_release_id": "rel_20261225_v1",
  "previous_release_id": null,
  "sha256_verified": true,
  "verification_errors": [],
  "counts": {
    "source_files": 13,
    "migrated_objects": 12,
    "old_ref_mappings": 32,
    "duplicates": 1,
    "conflicts": 0,
    "failed_runs_preserved": 2
  },
  "old_to_new_map": {
    "reg://rev_mom@1.0.0": {
      "canonical_uri": "fertile://factor_definition/legacy_factors/rev_mom@1.0.0#sha256:4444444444444444444444444444444444444444444444444444444444444444",
      "deduplicated": false,
      "new_ref": {
        "digest": "sha256:4444444444444444444444444444444444444444444444444444444444444444",
        "id": "legacy_factors/rev_mom",
        "kind": "factor_definition",
        "version": "1.0.0"
      },
      "quality_status": "provisional",
      "review_state": "research_only"
    }
  },
  "duplicates": [],
  "conflicts": []
}
```

---

## 4. 本地离线验证命令

单测与故障注入用例位于 [`tests/test_drive_research_snapshot_and_migration.py`](../tests/test_drive_research_snapshot_and_migration.py)。先激活已安装 `pyarrow` 的独立环境。第一条命令用 `-S` 验证纯标准库路径。第二条检查真实 Parquet 读取参数和关闭行为，应通过三项测试。若显示跳过，请核对当前解释器是否能导入 `pyarrow`。

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_drive_research_snapshot_and_migration.py" -v
PYTHONPATH=python:tests python3 -B -m unittest -v test_drive_research_snapshot_and_migration.ResearchParquetReadTests
PYTHONPATH=python python3 -B -m unittest discover -s tests -p "test_drive_research_snapshot_and_migration.py" -v
python3 -B scripts/check_python_layers.py
python3 -B scripts/data_guard.py --show-paths staged
```

### 采集器合约身份和发行前核对（#271）

从只读的 `tape-v1.sqlite` 读取 `prints.contract`。采集器的 `QQQ:2026-06-10:722000:P` 对应根 QQQ、到期日 2026-06-10、722 美元、看跌。第三段为整数千分之一美元。`QQQ260610P00722000` 也表示这组字段，保留各自的原始 ID。保留调整根及 SPXW 等挂牌根，底层映射沿用采集器白名单，不能按去数字或去尾字母合并。乘数沿用调用者声明，特殊交割条款须另行核验，不由行权价推断。

冒号格式还必须与载荷的 `root/expiry/strike_millis/right` 一致。紧凑旧记录允许载荷缺少身份字段，存在则须逐项一致。非法日期、过期、非正行权价、精度损失、方向或身份冲突会拒绝整批，错误给出日期、日内毫秒和序列号。交易和配对报价以纽约自然日的当地毫秒换算 UTC，半日市不套用全天收盘。入库时间保留为可见下界。

1. 发行前运行 `cargo test --locked -p finance-collector --test option_snapshot_identity` 核对 Rust 序列化与 Python 解析，再运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_option_snapshot_identity.py` 覆盖原始 SQL、夏冬令时、半日市、标准列块和安装 PyArrow 时的 Parquet。
2. 在有许可的本机只读打开原账本，按报错的 `day/ms/seq` 定位并核对完整主键和结构化字段。排查已发布对象时用 `pull_research_partitions` 按固定版本、根和时间窗读取 `contract_id,underlying_id,listing_root,expiry_date,strike,right`，用 `OptionContract.parse(contract_id, underlying_id)` 重算后逐列比对。分别记录不匹配、不可解析的计数和受影响的分区摘要。不能只搜索原先的默认合约，它可能本来就存在。
3. 隔离可疑版本，沿目录的 `reverse_consumers` 逐层列出依赖。修复来源后从原始证据以新版本重发，独立读回再重算依赖的切片、因子和模拟。原账本、旧清单、回执和审核记录均保留。禁止在外部报告附原始载荷。

### 期权报价证据 v2（#272）

新 `dataset_options` 使用 `option_pit_records_v2` 列定义，逐行标记 `evidence_schema=option-evidence.v2`。双边规模是以张计的十进制定点整数。空表示没有该证据，零表示显示量为零，两者都不能作为足量依据。独立报价、采样、交易配对和未知来源分别用 `nbbo/sampled/trade_quote/unknown`。成交、OI 和挂牌记录按 `record_type` 分开。配对报价有自己的 `quote_ts_ns`，不得早于配对成交的可见时点取用。交易所、条件码、流起点、接收序号、源序号与顺序范围、成交序号、修订、封账、更正和冲突状态按实传递，缺少的列保留空值。

`option_quote_from_row` 将完整列读回类型化报价。旧分区按原清单读取，缺量或没有证据版本时降级，不补猜。按精确合约和当时可见集选择最后时刻，只在同一序列范围内比较源序号或同一连接内比较接收序号。成交序号不充当报价序号。重复的相同记录折叠。无可证顺序、同序异态或两个顺序互相矛盾时，`ambiguous_quote_contracts` 显示歧义。物理列块确定性排序只为复现字节。

`quotes` 保留新鲜的观察值供审计，模拟必须同时查看 `quote_exclusions` 或 `execution_issue()` 并另查授权和数据缺口。条件码 0、1、50 是此处显式采用的双边研究筛选条件。零量、缺量、非正价、锁盘、交叉、未封账、撤销及更正、冲突或来源不明均不能直接做可执行依据，不能跳过最后一个坏状态向前取好价。仍活动的采集日不导出。已停止但未封账的采集日保留审计标志，同日同标的发现冲突时保守标记整组。统计清洗状态由外部回执独立管理。

旧版保留原始文件和版本。由原始账本重新发布到新版本，核对 18、30、0 和未知量在两种格式下分别往返，对依赖旧投影的容量与模拟结果重新计算。运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_option_quote_evidence.py`。

离线研究节点核对原生成交配对记录时，`research_coverage.inspect_print` 和获准的归档恢复共用 `option_history.rows.archived_print`。读取时间、修订、先后顺序、数量及条件不依赖恢复器或采集程序。缺量、缺顺序或更正的分类不因运行位置改变，配对记录始终不能证明无成交期间的报价。用 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_offline_quote_coverage.py` 在禁用恢复、采集及终端模块后重放合成证据。

同一发布主机上的写入者必须共用水位目录。目录锁串行化不可变清单、目标索引与水位提交。中断后以同一版本和内容重试，复核原创建时间、许可、依赖、分区与上一版摘要后续写。冲突或回退会失败。此锁不协调独立主机上的不同状态目录。

数字版本与其规范十进制字符串共享引用身份，存档按原始表示校验摘要。对象路径可能因连续下划线混淆时使用保留的 `ID-` 摘要目录，已发布对象优先按索引读取。Decimal128 按列声明独立检查精度与标度，不依赖调用方的小数上下文。
