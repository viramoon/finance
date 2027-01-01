# 研究计算执行回执

[设计依据](adr/ADR-0267-execution-receipts.md) · [导出入口](../python/fertile_finance/runtime/research/execution_receipts.py) · [节点计时](../python/fertile_finance/runtime/research/execution_trace.py) · [合成测试](../tests/test_execution_receipts.py)

`research-execution.v1` 以一次计算尝试为一行 JSONL。观察结果可交给获授权的报告读取方。它不包含研究假设、策略、评分、原始行情或交易授权，也不能代替独立复核。默认没有定时任务和远端写入。

## 离线复现

在 Finance 根目录使用项目 Python 3.12。第一条命令只用标准库和临时本地交换区，两次实际执行合成计算。第一条回执有新下载的开发输入，第二条复用相同内容。两者状态均为 `succeeded`，清单相同，任务和尝试不同，实际费用未知。测试使用项目的测试环境及本地 Drive、Colab 替身。

```bash
PYTHONPATH=python python -B -S -m fertile_finance.runtime.research.execution_receipts --demo
PYTHONPATH=python python -B -m unittest discover -s tests -p test_execution_receipts.py -v
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_distributed*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p test_colab_parallel_dispatcher_and_leases.py
```

## 使用受保护的账本

每个导出进程只读一个已授权来源。运行用户须拥有工作树外的私有根目录（0700）及其普通单链接账本（0600），均使用真实绝对路径。不要把研究目录直接共享给普通 Agent。按真实研究、合成测试、调试、验收隔离根和输出，依次指定 `--kind research|synthetic|debug|acceptance`。已有计量明确标为合成时，导出到真实研究会失败。老账本和第三方清单缺少用途标签时，使用方负责核实，无法核实时不能选择研究用途。

```bash
# ROOT 为原研究节点的私有根；OUT 为独立获准的私有输出目录。
umask 077
file=$(mktemp "$OUT/executions.XXXXXXXX")
PYTHONPATH=python python -B -m fertile_finance.runtime.research.execution_receipts \
  --ledger "$ROOT/charges.sqlite" --kind research \
  --since 2026-12-25T00:00:00Z --until 2026-12-26T00:00:00Z > "$file" &&
  sha256sum "$file"
```

起止时间均为带 UTC 偏移的 ISO 时间，最多毫秒，左闭右开，按 `updated_at` 选择。省略一端则该侧不设限。无行代表窗口内没有匹配证据。读取主库和已提交 WAL 帧，SQLite 可维护自身共享索引。缺库、权限问题、坏摘要、绑定冲突或不支持的状态会退出 2，错误输出不含原始内容。仅在退出 0 后发布输出。不要把失败留下的空文件当成没有异常。

节点有补充计量时，`updated_at` 使用实际记录的结束毫秒。若 `measurement_available=false`，节点事件只精确到秒，导出将该秒的最后一毫秒作为窗口归属上界。例如只记到 12:00:05 的事件不会提前出现在截止 12:00:05.375 的窗口，截止 12:00:06 时才纳入。这个上界只用于增量选取，`finished_at` 仍保留账本原有秒级精度，耗时和阶段数据只取已有计量。秒内的尝试顺序按账本及重试关联核对。

| 来源 | 关联与范围 |
| --- | --- |
| `--ledger .../charges.sqlite` | [分布式节点](distributed-research.md) 每个已登记的尝试。用 Job 批次摘要作 `task_id`，发布清单键作 `manifest_sha256`。私有发件箱事件校验名字、摘要与前驱。没有领取或只有独立复核的工作不计为计算尝试 |
| `--ledger .../colab_sessions.sqlite` | [并行调度](research-v4-protocol.md) 每次会话预留，任务键为规范 JSON 数组 `[plan_digest,shard_id]` 的 SHA-256。保留初始化失败、抢占、重试、回收、分片进度和实际发生的传输。会话关闭须有终态 |
| `--shard /absolute/private/receipt.json` | 仅用本机已核实、受保护的 `research-shard-receipt.v1`。适用于没有控制端账本的接收方。调度器分片的任务键和尝试键与上一行相同，优先使用账本。不得两份相加 |
| `--ledger .../colab-tasks-v1.sqlite` | [Drive 单入口 #246](https://github.com/viramoon/finance/pull/246) 的兼容读路径。只针对已发现并建档的任务，每份清单最多一次认领。清单按原始字节验 SHA-256，`task_id` 为原任务名 UTF-8 的 SHA-256（小写十六进制）。终态复验控制器 `colab-receipt.v1` 的绑定和接收状态。无法解析且未登记的包不属于计算尝试。写入由 Drive 协调器负责 |

以 `(manifest_sha256,task_id,attempt_id)` 去重，同一尝试跨期更新时保留新旧观测。相同时间有不一致内容需回读原账本。控制端补传可只改变确认位，旧协议没有独立补传时间。增量提取时重读最近窗口，保留未确认、未完成和待补账条目的原时间区间，确认后再关闭缺口。一次输出仅有当前快照，不能从中还原每次历史状态跳转。旧的中断项可能只有最后一次事件时间。历史聚合按实际工作区间处理重叠，独立尝试消耗均保留。

## 证据口径

- `status` 取 `pending/running/succeeded/partial/failed/blocked/timed_out/cancelled/terminated/duplicate`。本地发现并发让出的尝试可标为重复。已成功的跨机重复通过共同任务和输出摘要核对，不自动抹除开销。租约过期而无终态时仍保留待确认。`reason` 限定为识别的原因码，未识别正文统一为 `other`。`retry_count` 和 `previous_attempt_id` 反映同一账本内同一任务先前的尝试。失败或重算的开销按该行的计量核对。
- `node` 为节点类别，`node_id` 为可取得的临时会话或认领方摘要，不能跨会话推断物理主机。节点 `environment` 为 Python 版本，`program_sha256` 为执行引擎摘要。分片分别采用环境和锁定 wheel 清单摘要。Drive 任务采用载荷摘要。`compute_type` 区分候选、留出、分片和 Drive 计算。未启动的 Drive 任务为 `unassigned`。
- `input_sha256` 记录开发输入摘要、分片所拉取分区 ID 集合摘要或 Drive 按来源、代码、日期排序后串联已核分区原始内容摘要再散列。清单摘要固定输入版本与参数。`output_sha256` 引用结果或结果描述符，受权方按原协议回查。`missing_count/excluded_count` 分别取缺口清单项数及排除标的数，排除明细与路径只保留在原回执。核验进度用 `verified_count/required_count`。不得据此推断统计有效性。
- `submitted_at/discovered_at/started_at/finished_at/updated_at` 为 UTC 或 `null`。时长 `duration_ms` 与 `duration_basis` 同读。已补提交时间用 `submission`，Drive 默认从生产机发现至终态用 `discovery`，有单独计时的节点或分片用 `attempt`，旧账本仅有工作端耗时用 `worker`。不同起点分组比较。请求初见到领取前检查的差值放入 `estimates.request_wait_ms`，可能包含前置批次，不能视为实测排队。
- `stages_ms` 为非负整数毫秒。节点分开检查 `data_check`、本地准备（含输入传输）`local_prepare`、认领 `claim`、计算及 CPU 复核 `compute`、生成结果 `result` 与回传确认 `return`。分片另量启动和自举 `node_start`、受限分区同步 `drive_sync`、远端检查点核对 `cloud_verify`、回收 `release`。失败保留中断前已发生的耗时。分片计算包括执行和持久化检查点。缺少精确观测的排队 `queue`、历史补数 `backfill` 等阶段须补独立计量，避免从当前状态猜测。阶段可能取整或重叠，勿相加当完整耗时。
- `cpu_ms` 为节点进程与子进程 CPU 时间。`gpu_ms` 为使用 GPU 的尝试墙钟，不能推断实际占用率。`cpu_type` 为可识别架构，`gpu_type` 取已知分配档位。`downloaded_bytes/reused_bytes` 分别为开发输入实际获取与本地复用字节，分片记录已返回的分区字节。协议开销、独立留出及未确认流量不计。`uploaded_bytes` 须有实际计量，去重回读不证明上传。`result_reused` 为已回执的缓存或检查点命中，复核仍消耗资源。
- `delivery_confirmed` 为对应事件或任务回执已确认发送，`release_confirmed` 为本地隔离进程已退出或远端控制端已确认清理。重启接续看 `resumed_from_step`、重试关系和 `sync_failures`。`measurement_available=false` 时可能来自旧版本、写入中断或采样故障。
- 直接观测项缺失用 `null`，已实测为零时才记零。供应商计费 `cost_usd` 与 `colab_cu` 仅接受精确非负十进制字符串。调度器的模型值只进 `estimates`，异常路径的占位零不视为真实账单。成功状态仅表示计算执行结果。

## 可选的补充计量

提供 `--measurements /absolute/private/evidence` 可读取与来源目录互不嵌套的独立受控目录中的 `<attempt_id>.json`。每个文件限 4096 字节、0600、单链接，使用 [encode](../python/fertile_finance/core/research_plan.py) 的排序紧凑 JSON，无尾随换行。目录由可信计量端管理，禁止将研究载荷或外部消息直接写入。摘要用于追溯，不能证明来源授权。

```python
from fertile_finance.core.research_plan import encode
from fertile_finance.runtime.research.storage import Local

# row 来自已核对的导出，verified_sha 来自本机可信计费证据。
def attach(directory, row, verified_sha, measured_cu, measured_usd):
    proof = dict(schema="execution-evidence.v1",
                 manifest_sha256=row["manifest_sha256"], attempt_id=row["attempt_id"],
                 evidence_sha256=verified_sha, colab_cu=measured_cu, cost_usd=measured_usd)
    Local(directory, create=False).put(row["attempt_id"] + ".json", encode(proof))
```

四个身份字段必填，其他只允许上述两个账单字段、`submitted_at`、`started_at`、`cpu_ms`、`gpu_ms`、三类传输字节、同一资源同一时段的占用与容量毫秒对（`0 ≤ busy_ms ≤ capacity_ms` 且容量大于零），以及已定义的 `stages_ms` 子项。只能填未知字段，禁止改写已测值、状态或输出。补账后重新导出原窗口。若原始计量不可得，保持未知。

## 运维与回退

节点和并行调度器在原根的计量或回收之后尽力写一份 `execution-*.json`。单个文件只含短摘要和计量，写失败不重跑任务。按既有私有研究根保留策略管理，核对空间和缺测后由受权人处理，导出器不负责删除。回退时停止导出，按原流程排空任务后切回已验收版本，保留计费、揭示、会话和已归档的回执，无数据库迁移。未验证真实云端、付费硬件、供应商计价或线上负载。发布摘要前应单独确认目录授权、供应商许可和数据完整性。

### 分片计算的确认范围（#275）

会话和分片共用计划摘要、分片 ID 和会话名经规范编码所得的尝试摘要。资源侧 `status=succeeded` 只说明一次操作结束。查看 `compute_type`、`engine`、`simulated`、`program_sha256`、输入与产物摘要以及 `computation_verified`，缺项保持未知。导出时还要核对正常释放和同一尝试的本机 `verified-*.json`。单独导入的分片只报告其自述结果，`computation_verified` 固定为假。校验、模拟和旧回执不证明实算成功。正式列合计只确认本次计算，不代表策略结果。校验中的设备为请求或估算值，不能用于算子加速归因。参见[分片计算契约](colab-research.md)和[受管矩阵程序](managed-gpu-programs.md)的 `matrix_compute`。
