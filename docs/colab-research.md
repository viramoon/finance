# Drive 研究任务与按次 Colab

新课题从[统一研究入口](unified-research.md)开始。本机开发可直接用 `local_worker`。需要演练委托时使用下方的本机模拟。大型托管计算只走 `research.v4` 的 Drive → Colab 流程。

## 演练一次研究委托

1. 研究员在开发工作区核对固定版本的清洗回执和标的完整身份。用 [`ws.preview_neural(..., venue="simulated_colab")`](unified-research.md#登记前核对训练规模) 核对窗口、训练规模和分片数。决定演练后用同样参数调用 `ws.plan_neural(..., venue="simulated_colab")`，把返回的 `plan.key` 交给操作者。此处的摘要标识研究登记，底层 v4 计划另有摘要。等待审批时不启动会话。
2. 操作者在 Finance 源码根目录核对同一私有演练目录和登记后运行下列命令。它只启动本机 CPU 子进程，不访问 Drive 或 Colab。

```sh
PYTHONPATH=python python3 -B -m fertile_finance.runtime.unified \
  --root "$PRIVATE_SIMULATION_ROOT" simulate-neural "$INTENT_SHA256" \
  --confirm-local-simulation
```

3. 研究员用 [`ws.neural_status(plan.key)` 查询](unified-research.md#按登记查询神经网络进度)。`awaiting_receipt` 时等待操作者，`receipt_ready` 时调用 `ws.test_neural(plan.key)` 做本地评估。核对操作者回执的 `simulation_complete`、模拟标记和候选模型。多宽度试验可在「模型宽度对照」核对所有候选和选中项。跨会话查看用 `ws.study(id).result(number)`。保留[训练与演练凭证](hosted-neural.md)，失败时先核对凭证，禁止删除后重跑。

## 投递托管计算

1. 研究者另行登记未过期且明确指定 `execution_venue=hosted_colab` 的 `research.v4` 计划。`ResearchAgentSDK.submit(..., mode="publish")` 返回的 `published` 只确认本地队列登记。用 `ResearchAgentSDK.track(plan.key)` 查询该队列，勿将 v4 计划摘要传给只认本机研究意向的 `ws.neural_status`。由获准发布者将规范计划写入 `research-in/plans/<plan.key>.json`，读回并核对摘要。审批、密钥和执行程序不得随计划上传。
2. 生产机持有者按[主机准入](https://github.com/viramoon/fertile/blob/main/docs/research-acceptance.md)核对访问范围、数据许可、费用、程序及启用状态。隔离调度器只接受独立绑定的列计算或[受管神经训练](hosted-neural.md)。遇到 `program_required`、许可不足或缺数，记录阻断原因并停止。不得改派常驻节点、旧任务包或手工控制端。
3. 在 `research-out/computations/<program.key>/reports/<plan.key>.json` 核对计算用途和输入，结合全部分片、控制器本机核验凭证和正常释放记录确认 `computation_verified`。计量结算、研究验收和交易授权分别核对。详见[派单、核验与回收](#researchv4-多会话-colab-gpu-并行派单两阶段锁定自举与孤儿会话清道夫)。

## 旧版 Drive 任务包

以下记录仅供核对已有 `colab-task.v1` 清单、历史演练和回收。旧包允许受信任的脚本及 Notebook，使用独立的授权和目录。设计见 [ADR-0219](adr/ADR-0219-drive-colab-tasks.md)，进度见[只读 API](api.md#私有研究计划)。

[只读任务进度](research-views.md#课题关联进度和算力)保留原始清单摘要和三段覆盖进度。新账本把分来源分区计数与公开任务状态在同一事务中提交。使用 `plan.digest` 关联课题，使用 `manifest_sha256` 查原清单。旧任务没有来源行时保留缺口。

### 旧包投递顺序

1. 在获准的上游环境打包脚本或 Notebook。ZIP 大小至多 8 MiB，展开至多 32 MiB、1024 项，仅普通文件和目录，使用相对路径。拒绝重复路径、软链接、加密条目和越界路径。不得附带凭据或行情文件。
2. 先上传 `<payload_sha256>.zip`。将下表字段作为 `manifest.json` 的 JSON 对象，按原始 UTF-8 字节计算小写 SHA-256，最后上传 `manifest-<manifest_sha256>.json`。清单上限 64 KiB，禁止浮点、重复键及未知字段。上传者拥有在研究账号执行任意研究代码的能力，写入权限仅授予可信发布者。
3. 重试只重用完全相同的字节。新任务使用新代号。需撤回时在输入目录投递 `cancel-<manifest_sha256>.json`，内容仅含 `schema` 值 `colab-cancel.v1` 和 `manifest_sha256`。删除清单不代表取消。

|字段|约定|
|---|---|
|`schema`、`task_id`、`payload_sha256`|固定 `colab-task.v1`。代号为 1 至 64 个 ASCII 字母、数字、下划线或连字符，首字符为字母或数字，不用账号样式或个人信息。载荷摘要为 64 位小写十六进制|
|`symbols`|1 至 500 个不重复代码。股票与 ETF 走 Databento，参考指数及 ROOT-YYYYMMDD 期货走获准 IBKR 清单|
|`equity_dataset`|可选，默认 `EQUS.SUMMARY`。日内同源回测须显式传 `EQUS.MINI`。覆盖不够不换源|
|`asset_type`、`option_roots`|可选。仅期权时设 `asset_type` 为 `option`，`symbols` 全部解释为 ThetaData 精确期权根。混合任务保留默认 `underlying`，另在 `option_roots` 中列出至多 500 个不重复期权根。两种写法互斥。SPX 和 SPXW 各自核对，不合并系列|
|`start_date`、`end_date`、`frequency`|含首尾的 `YYYY-MM-DD`，2007 至 2100 年，频率 `1m` 或 `1d`。去除休市日后须有 1 至 100000 个来源、代码、交易日组合。未来会话等待闭合或任务到期|
|`colab`|仅含 `hardware`、`timeout_seconds` 和 `entrypoint`。硬件为 CPU、T4、L4、A100 或 H100。超时为 60 至 86400 整秒。入口为包内已存在的相对 `.py` 或 `.ipynb` 路径|
|`expires_at`、`priority`、`allow_partial_symbols`|UTC Unix 秒到期时间必填。可选优先级为 0 至 1000 的整数，默认 100。默认严格齐备。显式布尔真才允许在终态拒绝后排除对应来源的整个代码，至少保留一个完整代码|

例子使用合成代码，不联网。在仓外的私有空目录执行，即可得到待上传的两个文件。实际使用时替换为获批的代码、交易窗口和载荷。

```python
from hashlib import sha256
import json
from pathlib import Path
import time
from zipfile import ZipFile

with ZipFile("study.zip", "x") as archive:
    archive.writestr("run.py", "from pathlib import Path\n"
                     "Path('/content/outputs/count.txt').write_text("
                     "str(len(list(Path('/content/data').rglob('*.parquet')))))\n")
payload = sha256(Path("study.zip").read_bytes()).hexdigest()
Path("study.zip").rename(payload + ".zip")
manifest = dict(schema="colab-task.v1", task_id="example-mixed", payload_sha256=payload,
                symbols=["SYN"], option_roots=["SYN"], frequency="1m",
                start_date="2025-11-26", end_date="2025-11-28",
                colab=dict(hardware="CPU", timeout_seconds=600, entrypoint="run.py"),
                expires_at=int(time.time()) + 86400, priority=200)
data = json.dumps(manifest, separators=(",", ":"), sort_keys=True).encode()
Path("manifest-" + sha256(data).hexdigest() + ".json").write_bytes(data)
```

## 权限与部署

- 生产机需要 History 对相应来源的加密双副本授权，以及明文研究存放和托管执行的单独批准。`research-in`、`research-data`、`research-out` 是三个独立的普通 Drive remote，和 `history-drive`、`history-backup-drive` 使用五个不同的根。目录之间不得嵌套，不用快捷方式。宏观数据在独立 Drive 流程维护。IBKR 的 OPRA 仅供引擎内复查，不作为历史期权来源。
- 专用 Colab 账号只能读研究数据、读写专用结果区。远端须已有可用的 Google 应用默认凭据，具备这两处 Drive API 访问权限。CLI 登录本身不保证 VM 具备 Drive 权限。控制端不传本地 OAuth、生产配置、账号、环境变量、交易或 crypt 密钥。研究包可读取该专用账号获准的全部资源，不能与生产或个人账号混用。
- 总仓以独立用户环境调用 `fertile_finance.runtime.research.drive_colab.main(argv)`。参数为 `--root`、`--data-root`、`--drive-config`、`--history-config`、`--health`、`--colab-account-sha256`、`--approved-research-data` 和 `--follow`。期权另传 `--options-config`。账号摘要取 CLI 身份邮箱小写 UTF-8 的 SHA-256，不含换行。采集进程通过 `FINANCE_BACKFILL_HEALTH` 读取[历史调度信号](integrations/history-dispatch.md)。生产监管器在研究关闭时仍采样。任务登记只改变缺口的处理顺序，实际请求还要复核来源和主机余量。
- `--root` 为查询服务的研究根。`drive-colab` 子目录必须为本机持久盘、权限 0700、位于 Git 工作树外，禁止复制至网络挂载盘。运行中对该目录持有非阻塞独占锁。`colab-tasks-v1.sqlite` 的写入使用 `BEGIN IMMEDIATE`。仅允许单台生产机消费该输入目录，换机前须停旧机、核对账本和专用会话，不可在两台机器上同时启动。

## 数据与运行约定

分区路径为 `<series>/<symbol>/<YYYY-MM-DD>.parquet`。股票系列为 `databento.equs.summary.1m`、`databento.equs.mini.1m` 或各自的 1d 研究聚合，其他系列为 `ibkr.underlying.1m`、`ibkr.underlying.1d`、`thetadata.options.1m`、`thetadata.options.1d`。分区及同名附加 `.json` 的摘要清单按唯一 ID 回读。摘要绑定系列授权版本、路径、字节数和 SHA-256，使用主机侧认证。目录同名冲突或损坏时停止使用该分区。无副本的证明不足时不会直接请求行情源。

- `research-bars.v1` 的 `minute` 对常规时段为纽约午夜起算的起始分钟。跨夜期货按 coverage 中的 `session_open_ns` 加 `minute - minute_origin` 分钟还原，不把偏移当墙钟。日线为空。`available_ns` 为首次可见的 UTC 纳秒。OHLCV、执行价和成交笔数用精确文本，按日汇总时每个到期日、执行价和权利类型分别计算。确认全天无实测柱时保留零行 Parquet 及采集证据。现金指数不提供股票成交量，分钟和日线的该列均为空。正股实测零量保留为精确的零。ThetaData 明确返回的零成交记录保留零量和空价格。元数据 `coverage` 记录实收状态，`validity_flags` 预留为空对象。下游清洗和有效性标记另见 [#245](https://github.com/viramoon/finance/issues/245)。
- 先核对研究池，再核对[双副本归档](history-archive.md)和本地原始证据。三路按小批次交替核对，单独补传未同步分区。采集端离线时仍可使用获准的现有分区和冷归档。正股本地账本尚未恢复时，只依据已认证的交接水位和当日名录定位存档，不猜测交易场所。仅为剩余缺口登记[Databento 或 IBKR](integrations/market-ingest.md)或[ThetaData](integrations/option-history.md)需求。拒权、无效合约或重试耗尽会阻断严格任务。暂时离线、缺授权信号、限流、未闭合或仍待重试均不能据此部分放行。
- `DISCOVERED` 和 `CHECKING_DATA` 后按实际缺口显示 `PULLING_DATABENTO`、`PULLING_IBKR`、`PULLING_THETADATA` 或 `PULLING_BOTH`（多源）。每批完成就归档和补传。`SYNCING_CLOUD` 后进入 `READY_FOR_COLAB`，排队时定期复查外部补传。派发前再查全部文件摘要。此时丢失的文件只允许从已授权存档或本地副本补传，仍须匹配原摘要。本地先记 `active_session`，核对 `research-out/claim-<manifest_sha256>.json` 后才允许申请。重复任务不重开，代号冲突另写 `CONFLICT`。
- `google-colab-cli 0.8.1` 仅上传 `payload.zip` 和解析后的 `manifest.json`，固定加载器在 VM 内按摘要取 `inputs.json` 与明文 Parquet，目录为 `/content/data`。解析清单包含实际 `symbols`、`option_roots`、明确的 `excluded` 列表与截止时间。脚本的第一个参数为该清单路径，工作目录为 `/content/study`。Notebook 在 VM 中通过 Jupyter 执行。结果写入 `/content/outputs`，远端打包为 `outputs-<摘要>.zip`，写入绑定认领摘要的 `result-<摘要>.json`。
- `RUNNING_COLAB` 期间允许继续核对其他任务。执行返回后在剩余时限内核对结果和产出 ID，随后强制回收。异常、超时或重启都先回收，再从回执对账。取消与超时原因在回收前单独落盘，临时离线不会将其覆盖。核实有效产物后仍以成功回执为准。每次提交分区时同步更新已核验、必需与排除计数。控制端回执为 `receipt-<manifest_sha256>.json`，含终态、缺失明细、排除代码和结果摘要。终态清理属于自己的需求，保留共享作业和来源拒绝。回执断线重试只写相同字节。

## 外部清洗回执（#245）

`research-bars.v1` 的 `validity_flags={}` 始终表示未评价。原始分区、稀疏或空会话、采集完整性、水位和许可不随评价改变。外部研究端在**独立的私有 SQLite 连接**上调用 [ValidityLedger](../python/fertile_finance/data_layer/research_validity.py)。这是本地接收契约，生产采集器不做统计复核，也不自动接收远端指令。

|字段|含义|
|---|---|
|`schema`、`partition`|固定 `validity_flags.v1`。绑定来源、挂牌根、交易日、频率、原始字节 SHA-256 和可选的精确合约。空合约指整个分区，不能替代特定合约结论|
|`rule`、`rule_version`|固定规则名及不可变版本。当前修订换版后不能回退复用旧规则|
|`writer`、`revision`、`prior_sha256`|独立认证的写入者代号。首版为 1、前驱为空。修订递增且引用当前回执的完整摘要。规范 JSON 不允许未知字段、重复键或浮点数|
|`state`、`artifact_sha256`、`revoked`|有效 `valid` 必须绑定清洗产物。无效 `invalid`、待核对 `pending_review` 不释放产物。无标志或已撤销为 `unevaluated`。撤销必须匹配当前规则版本并追加一条修订|

1. 经授权的接收方用 `pool.validity_partition(need)` 重验来源授权和签名索引、读回分区并核验字节摘要。缺分区时返回 `None`。核对合约切片时还要指定准确的合约 ID。授权方必须从受信会话取得操作者，并按本任务许可提供 `authorize(actor, action, partition)`，不得从回执或任务自授权限。
2. 仅向获准外部清洗者授予 `write`，对审核者单独授予 `revoke`，研究任务按分区授予 `read`。接收方写入 `record(actor, receipt.canonical())`。相同字节重投返回原摘要，不会把旧版恢复为当前版。前驱或修订冲突拒绝，保留原证据。
3. 后续任务先重新核准分区读取范围，再用 `flags` 检查当前状态，并用 `verify_reuse` 核对规则、回执摘要和清洗产物原始字节。许可撤销、摘要改变、规则不符或评价撤回均停止复用。任务身份不进入分区主键。评价不提供交易、跨机、留出或数据再分发权限。

纯合成示例运行 `PYTHONPATH=python python -B -S -m unittest discover -s tests -p test_research_validity.py`，包括两任务复用、异议修订、撤销、旧消息重放及输入变化。

## 回收与排错

启动前和释放后同时检查 `sessions` 与 `usage` 的 `Active assignments`。只停止可证明属于本轮的端点。归属不明、身份不符、计数矛盾或停机未确认时保留本地占用，禁止再开实例。重启先执行回收和回执对账。恢复原专用身份并核对服务端，禁止删库强行解锁。若控制端只留下认领而没有有效结果，按失败处理，复跑须用新任务代号。

离线验证使用 `PYTHONPATH=python python3 -B -m unittest discover -s tests -p test_ingest_drive_colab.py -v`，测试不接入真实 Google 或行情服务。

## 原有受限研究协议

以下章节只适用于原有受限账本、合成演练和已有授权的复核。其模板、留出、分片和多会话策略不应用于新任务，不能把旧远端与上述三目录混用。

云端研究者（例如 Codex）给出候选窗口、时间划分、成本、设备和预算。获授权的发布端把参数和数据冻结成计划。控制端在申请机器前验证输入，Colab 从空目录启动，只接收本轮运行包和输入。一次运行完成后，控制端检查结果并释放运行时。下一轮由研究者根据审核通过的摘要决定。

| 位置 | 负责的内容 | 持久化与权限 |
| --- | --- | --- |
| 发布端 | 从受信源取得已审查的日线面板，运行 `prepare`、`publish` | 仅在专用输入区发布并读回，保留原始来源和许可依据 |
| 控制端 | 检查指定计划、锁定预算，启动 CLI、逐项核验、回传、释放 | 保留同一私有本地目录，输入区只读、成果区读写 |
| 临时 Colab | 校验环境和输入，训练、评价 | 无生产权限和 Drive 令牌，临时盘可丢弃 |
| 研究者 | 定参数、解释获准的汇总 | 不需要交易仓库、账户权限或原始行情 |
| 正式回测端 | 对获准候选验证订单、成交、费用、滑点、保证金和持仓约束 | 使用[固定源码构建](build.md)和相匹配的历史口径 |

控制端和发布端可合机，分别使用受控账户和独立目录。不要让研究进程读取 Gateway、交易库、WAL、队列、生产凭据、个人网盘或整栈备份。路径使用 Git 工作树外的绝对实体目录，控制根权限 `0700`，凭据及授权文件为当前用户独占的普通文件（`0600`）。使用本机文件系统，目录锁只对同一持久根生效。不要在 Drive 挂载目录或网络盘上运行账本。

## 先在本机跑通

在 finance 根目录用 Python 3.12（项目锁定 3.12.13），Linux 或 macOS。下面的本地演练不需要登录、安装 NautilusTrader、PyTorch 或 PyArrow。用 `python -S` 明确禁用所有第三方包。

```bash
export PYTHONPATH=python
ROOT=$(cd "$(mktemp -d)" && pwd -P)
research() { python3 -B -S -m fertile_finance.research_runner "$@"; }
PLAN=$(research prepare --root "$ROOT" --seed 42 --lookbacks 2 5 10)
research inspect --root "$ROOT" --plan "$PLAN"
research run --root "$ROOT" --plan "$PLAN" --validation-only
research status --root "$ROOT" --plan "$PLAN"
research run --root "$ROOT" --plan "$PLAN"
research verify --root "$ROOT" --plan "$PLAN"
```

默认合成数据有 12 个标的和 120 个模拟工作日，训练 60、验证 30、留出 30。首条 `run` 用 3 次尝试确定窗口 2，下一条用第 4 次尝试评价留出集。最后应见 `cpu_verified` 和 `trials: 4`。重复运行同一计划会读回并复核，已完成的试验不再提交给临时机。合成收益仅用于回归测试。

每次 `prepare` 默认设置 24 小时有效期，重新生成通常会得到不同计划。续跑使用原 SHA-256 和原根目录。要重复制备，显式传相同的 `--expires-at`（UTC Unix 秒）、数据、参数及代码。真实操作需把示例的临时根换成持久私有目录。

## 计划与计算约定

- 唯一模板 `daily-ridge-v1`。计划是规范化 JSON，绑定源码白名单生成的 zipapp 哈希、输入源及两份分片 SHA-256、价格口径、种子、三个结束日、候选、成本、运行环境、预算和到期时间。拒绝未知字段、浮点、重复键和未核准代码。计划不能指定任意命令、包源或下载地址。发布端和控制端使用相同版本的 finance，控制端从本机源码重新生成运行包并核验。
- `--train`、`--validation` 是连续会话数，剩余会话全部留出。日历、截面和复权由发布端负责。按升序提供 1 至 12 个互异 `--lookbacks`，范围 2 至 252，训练窗至少比最大窗口多 3 个会话，验证和留出各至少 3 个。成本 `--cost-bps` 默认 `5`，上限 `1000`。种子只影响合成输入，拟合本身无随机采样。
- 对每个候选，使用过去该窗口和过去一会话的价格变化预测下一会话收益。模型特征与目标以百万分之一为单位，精确比值半偶舍入一次，限幅至正负一百万。训练标签的终点也在训练窗内。两特征无截距岭回归，正则项为样本数乘以一基点的平方。原始收盘估值不受模型限幅影响。训练指标是样本内诊断。
- 各窗单独使用 [F8](factor-research.md) 的五分组、成分、逐期权重漂移、换手和交易费。报告最高组费前和费后累计收益、等权基准净收益、换手、费用、最大回撤（非正值）、年化波动、零无风险利率 Sharpe、费后信息比率、覆盖率和 1/5/20 会话的秩 IC 及 ICIR。使用 252 会话年化和 34 位 Decimal 上下文。跨接口精确值是字符串，未定义的比率为 `null`。收益以决策时的估值计算，不模拟订单。
- 验证集 1 会话平均秩 IC 最大者胜出，同分取较短窗口。全部不可计算时停止。只向候选进程交付训练和验证分片。控制端事前核验两份输入，独立 CPU 复算每份结果，再锁定胜出权重和结果哈希，最后交付留出分片并应用原模型。新一轮调参只分析验证摘要。已揭示的留出期不再用作后续独立检验。
- 独立 zipapp 允许 Python 3.12 或 3.13，控制端和整个 finance 项目仍锁定 Python 3.12。允许列表随代码哈希冻结，回执记录实际补丁版本。版本选择参考 [Colab 公布的运行环境清单](https://github.com/googlecolab/backend-info)，按实机探测验收。CPU 路径只有标准库。GPU 计划须显式选择 `--device T4`、`L4`、`A100` 或 `H100`，并用 `--torch-version` 固定目标环境已安装的 PyTorch 2.x.y 版本（不含 CUDA 后缀）。GPU 计算拟合所需的五个 int64 乘积和，特征、系数求解、F8 指标和留出评价在 CPU 上完成。核对 Python、CLI 机型、CUDA 设备和内存，记录实际版本，缺失时停止。没有静默降级或自动安装。小样本一般直接用 CPU，当前 CPU 复核也有计算成本。

## 旧协议通过 Google Drive 交接

两端安装支持 Drive `backend copyid` 的 rclone。专用研究账号的私有配置文件只放 `research-in` 和 `research-out` 两个 Drive remote，发布者只需前者。用 rclone 的交互式配置在授权主机登录。每个 remote 的 `type` 必须是 `drive`，`root_folder_id` 指向各自独立的文件夹。其他允许字段是 `scope`、`token`、`team_drive`、`client_id` 和 `client_secret`。用 Drive 的真实 ACL 分开读写权限。目录 ID 本身无法证明账号、隔离权限或禁止上层共享。

发布机和控制机都使用同一版源码。在两台机器的 finance 根目录各自定义下面的入口。路径变量按各端实际情况设置。使用私有持久根，演练使用全新计划，避免将本地已运行的计划切换到远端账本。

```bash
export PYTHONPATH=python
research() { python3 -B -m fertile_finance.research_runner "$@"; }
# 发布端，PUBLISH 和 INPUT_CONF 均为已配置的绝对路径
PLAN=$(research prepare --root "$PUBLISH" --lookbacks 2 5 10 --retries 2 --attempt-seconds 600)
research publish --root "$PUBLISH" --plan "$PLAN" --drive-config "$INPUT_CONF"
```

每个输入区同一时刻只由一个发布进程写入。同一计划只用一个持久控制根和一个成果区。写入时跳过已存在的目标，再读回核验内容。这个过程无法提供跨机原子互斥。

通过独立可信渠道交给控制端完整的计划 SHA-256 和参数审批信息。只上传两个分片和最后的计划，控制端按摘要定位，拒绝同名歧义，通过 Drive 文件 ID 下载并校验内容。分片复用按内容摘要判断，计划不依赖“最新”文件名。输出区包含模型、试验和回执，按原数据保护。只把经独立审查允许出域的单份摘要交给研究者。

```bash
# 控制端，CONTROL、DRIVE_CONF、PLAN 由授权环境提供
job() { research "$1" --root "$CONTROL" --plan "$PLAN" --drive-config "$DRIVE_CONF" "${@:2}"; }
job inspect
```

`inspect` 校验分片和运行包，不申请机器。可在新的 CPU 计划上执行 `job run` 试验控制机本地计算、Drive 接收的组合。不要把控制端凭据、研究目录和 CLI 历史带入云端对话。

## 旧控制端的 CLI 启动和释放

只在已获授权的控制端使用 [google-colab-cli](https://github.com/googlecolab/google-colab-cli) 0.8.1。单独虚拟环境安装 `python3 -m pip install google-colab-cli==0.8.1`，将其 `colab` 加入 PATH。用专用 OS 账号在本机完成交互授权，核对 `colab version`、`colab whoami`、`colab sessions`、`colab usage` 和实际额度。不要在 CI 登录。CLI 版本和托管环境会变，先做[合成验收](../RUNBOOK.md#临时研究机验收)。

```bash
# 只有这些命令会授权申请 Colab 运行时，可能消耗付费额度
job run --allow-colab --colab-account "$RESEARCH_ACCOUNT" --validation-only
job status
# 确认提交最终候选后再运行。一次完成整轮也可只执行这一条 run
job run --allow-colab --colab-account "$RESEARCH_ACCOUNT"
job verify
```

控制端按次检查身份和预算，使用独立 `--config` 会话文件，依次调用 `new`、`upload`、`exec`、`download`、`stop`。在 `/content` 校验包、环境和数据，每个试验由单独的 Python 进程执行。结束及可捕获异常都尝试释放，核对服务端的会话名、端点和活动数量。只操作本次申请的会话。没有常驻调度、空闲保活或自动购买。浏览器断开并不表示内核已停。

### 进度和故障

- 一次候选和一次最终评估各占一项。尝试总数上限为候选数加一再加 `--retries`（0 至 4，默认 2）。每项 `--attempt-seconds` 为 30 至 1800 秒，默认 600，分配前预扣，至少预留五分之一做校验和持久化。失败或失联不退回尝试次数。控制端与远端子进程都有限时，释放、平台延迟或控制端失联会增加实际计费时长，预算不是账单硬上限。
- 先持久化尝试，再投递。控制端复算后，先存本机待上传内容，Drive 创建后按 ID 读回逐字节核验，最后写完成回执。只有已提交的试验可跳过。已核验成果的待发回执可在同一根补传，遗漏的短试验按新尝试重算。恢复时核对尝试链、已完成试验、候选锁和已发布的摘要。未提交的孤立输出不作为成功依据。回滚、未知记录、缺损或状态冲突会停止。最终摘要在停机核验后提交。重跑同一条 `run` 可补齐遗失的最终回执，无需新开机器。
- 控制端崩溃、断网或关闭终端时应立即检查托管端。发现待释放记录，用原身份执行 `research release --root "$CONTROL"`。若创建时连端点都未确认，先在 Colab 侧核实没有遗留或迟到分配。只有在人工核实完毕后才可追加 `--confirm-inactive`。仍有不明新增端点时继续阻断。不要删除 `active.json`、清空账本、换目录重新计费或用 `stop --all`。
- 控制端根不可丢失，备份、保留与恢复需独立获批。状态丢失无法仅凭 Drive 重新取得预算所有权。恢复前核对版本、身份、权限和当前有效期。撤销或到期后停止读取和上传，仍可清场。授权人按约删除临时目录、Drive 文件及版本、缓存和日志。程序不承诺能远程收回已下载副本。

## 手动 Notebook 演练

仅支持合成数据。使用同一个控制端和同一计划，每次生成下一个短试验。文件留在私有控制根。生成时即占用一次尝试，未结时重复生成返回同一个文件。手工方式无法限制用户在平台重复执行同一份文件，控制端只接收一次。

```bash
research notebook --root "$ROOT" --plan "$PLAN"
# 打开返回的 .ipynb，按说明选择环境，运行一次，下载 .txt 并断开、删除运行时
research accept --root "$ROOT" --plan "$PLAN" --result "$RESULT" --confirm-stopped
```

用尚有未完成试验的计划。已全部完成时返回汇总。使用 Drive 的计划沿用对应的 `--drive-config`。未接收结果期间自动运行会拒绝再开机器。若手工结果丢失，先确认原运行时已删除，再执行 `research abandon --root "$ROOT" --plan "$PLAN" --attempt "$N" --confirm-stopped`，原尝试计入预算。手工路径不挂载 Drive。

## 已批准的历史快照

合成输入为默认路径。真实数据由可信发布者和控制端操作，不能把研究者提供的文件当作授权。遵守[按产品的数据边界](data-guard.md)，不得覆盖项目的禁止再分发规则。私人灾备资格不能推导出 Drive 研究存放、海外托管、模型训练或摘要外发资格。无法满足地域、留存、网络、受托方、模型可见性等要求时保留在获准环境，仅用合成数据做交接验证。

发布端使用锁定的 PyArrow 26.0.1 读取预先按点时投影的单份 Parquet。原始 F11、Nautilus catalog、整栈备份及供应商原始文件不能直接作为输入。源端负责固定版本、市场日历、修订可见时间、历史成分和复权截止，留存证据。只接受跨会话可比的同一价格单位。发生未处理拆股、缺上市前或退市后必要估值、缺整日、无法还原当时成分时停止。不得按今天的成分补齐历史，或用未来复权信息填补缺口。

| 列顺序 | Arrow 类型 | 约束 |
| --- | --- | --- |
| `decision_ts` | `timestamp[us, tz=UTC]` | 同一会话统一决策时刻，逐日唯一 |
| `asset_id` | `string` | 稳定 ID，每会话每标的一行 |
| `close` | `decimal128(34, 16)` | 正数，精确到 16 位小数 |
| `observation_ts` | 同上时间类型 | 同 UTC 日，不能晚于首次可用时间 |
| `first_available_ts` | 同上时间类型 | 该估值版本的真实可见时刻，不晚于决策 |
| `is_member` | `bool` | 该时点是否进入研究截面 |
| `membership_effective_ts` | 同上时间类型 | 成分生效时间，不晚于决策 |
| `membership_available_ts` | 同上时间类型 | 成分披露时间，不晚于决策 |

只接收无空值、各日标的集合一致且每日最少 5 名成员的日线面板。历史资格允许变化。同一成分版本不得矛盾，按生效与披露时间排序后版本不得倒退。原始 Parquet 至多 60,000 行、16 MiB。发布端仅抽取上表字段，按日期与标的排序，转换为两个规范 JSON 分片，每份最多 16 MiB。这样临时机无需安装 Arrow。这个限制适用于短试验，超限须在源端重新审批、更小范围制备。

### 独立授权文件

可信审核方为每份源文件准备私有 UTF-8 JSON 对象。由专用 OS 账号控制文件及命令入参，禁止让不受信任的任务修改配置、代码或授权路径。文件权限检查不能代替许可审核、数字签名或网络隔离。

| 阶段 | 必备字段与核验 |
| --- | --- |
| 读取前 | `evidence` 为独立核验依据的非空引用，`source_sha256` 绑定原文件，`price_basis` 取 `unadjusted` 或 `point_in_time_adjusted`，`expires_at` 为 UTC Unix 秒且覆盖整个计划 |
| 读取前 | `record_local`、`derive_non_display`、`prices_comparable`、`retain_research_outputs` 均须为布尔真，`redistribute` 必须为布尔假。保存输出包括模型权重和检查点 |
| 发布端制备 | `calendar_sha256` 来自独立确认的完整交易日历。对按时序排列的 UTC 决策时间字符串数组做 `digest(encode(stamps))`，函数位于 `fertile_finance.core.research_plan`。时间字符串用 UTC 的 `datetime.isoformat()`，尾部为 `+00:00`。不得以实际到齐数据反推日历 |
| 冻结后 | 审核方逐项核对计划、目标、代码和预算后补入 `plan`（本轮完整 SHA-256）、`drive_input`（批准的输入文件夹 ID），控制端还要有 `drive_output`（批准的成果文件夹 ID）及 `controller`（控制端登记摘要）。纯本地时两个目标都填 `local` |
| 额外用途 | GPU 计划要求 `gpu: true`。托管执行还须 `hosted_colab: true` 与 `colab_account_sha256`，后者取小写专用邮箱 UTF-8 字节的 SHA-256。运行最终评价或复验需要 `final_evaluation: true` |

```bash
# 控制端先在唯一持久目录登记，审批者保存返回的摘要
research controller --root "$CONTROL"
# 发布端已取得读取批准，参数仅作接口演示
PLAN=$(research prepare --root "$PUBLISH" --parquet "$PANEL" --grant "$PUBLISH_GRANT" \
    --price-basis point_in_time_adjusted --train 252 --validation 63 \
    --lookbacks 5 20 60 --expires-at "$EXPIRY")
# 审核者核对生成的 plan-<摘要>.json 后补齐目标、控制身份和计划批准
research publish --root "$PUBLISH" --plan "$PLAN" --grant "$PUBLISH_GRANT" --drive-config "$INPUT_CONF"
# 控制端通过可信渠道设置同一个 PLAN，沿用上文 job 函数
job inspect --grant "$CONTROL_GRANT"
job run --grant "$CONTROL_GRANT" --validation-only --allow-colab --colab-account "$RESEARCH_ACCOUNT"
```

真实计划的每条数据操作都要提供对应的 `--grant`。控制端终端默认只输出状态，私有成果根里的 `run-<计划摘要>-validation.json` 和 `run-<计划摘要>-summary.json` 分别供验证和最终复核。只交付获准的部分，禁止将原始输入、权重、账号、令牌或完整结果区共享给 Agent、Git 或 CI。审批撤销时立即停止控制进程并核对释放。先按受信摘要取得计划描述文件，再核对用途和目的地。随后逐项复核权限并限制传输时长，已在执行的外部调用不能提供实时撤销保证。

[决策记录](adr/ADR-0154-disposable-research.md) · [重新验收](../RUNBOOK.md#临时研究机验收)

---

## `research.v4` 多会话 Colab GPU 并行派单、两阶段锁定自举与孤儿会话清道夫

生产机通过 [`colab_dispatcher.py`](../python/fertile_finance/runtime/research/colab_dispatcher.py)、[`colab_bootstrap.py`](../python/fertile_finance/runtime/research/colab_bootstrap.py) 与 [`colab_reaper.py`](../python/fertile_finance/runtime/research/colab_reaper.py) 管理按次会话。`research-in` 接收计划，`research-out` 保存租约、计算产物与回执，开发快照单独只读。参阅 [`research.v4` 协议](research-v4-protocol.md)和 [Drive 研究快照发布与按需拉取](drive-research-library.md)。

1. **角色隔离与生产健康护栏（`ProductionHealthSignal`）**：
   - Colab 派单器零接触 IBKR / ThetaData 凭据、交易数据库 / WAL 或委托网关（`assert_dispatcher_role_isolation` 对任何夹带生产密钥或 `history-drive` `crypt` 配置的输入直接拒绝）。
   - 派单前核查只读 `ProductionHealthSignal`：当实时行情采集积压（`ingest_backlog_tripped`）或交易健康告警触发时，立即暂停新开 Colab 会话（零 `colab new` 调用），但**绝不中断已在途的 `finally` 收尾销毁与清道夫对账**。
2. **策略自动授权与 `hosted_colab` 许可门禁**：
   - 派单器优先使用 `PolicyGrantLedger`（`study-policy-grant.v1`）自动派生请求绑定授权并扣减滚动日额度，同时保留逐任务手工 `study-grant.v2` 回退。
   - 派往 Colab 前逐一核验计划引用的全部数据集与上游因子 `Envelope` 必须处于 `visibility_partition == "dev"` 且同时具备 `hosted_colab == True` 与 `cross_device == True`。任一对象缺少托管许可时阻断派发，分配零会话。底层 SDK 返回的 `route_to_local_node_only` 只说明托管受限，不授权改派。
3. **`colab new` 前的短租约仲裁与多会话 SQLite WAL 配额账本（`colab_sessions.sqlite`）**：
   - 计划按 `1..max_parallel_shards` 确定性切分为并行分片。执行 `colab new` 前，先在 `research-out` 读写并核对短租约。已有有效租约时跳过新建会话，监控租约到期。排队结束和每次重试时，按当前时间复核分片回执、租约编号、计划有效期与生产健康信号。过期且无人接管的分片重新仲裁，回执记录实际完成时间。
   - 以 WAL 模式的 `colab_sessions.sqlite` 替代单会话 `active.json`，原子追踪 `session_name`、`endpoint`、`account_digest`、`plan_digest`、`shard_id`、`allocated_tier`、`estimated_vram_mb`、`reserved_cu` / `actual_cu`、`lease_expires_at`、`pre_existing_endpoints` 与生命周期状态，严格受 `max_concurrent_sessions` 和计算单元（CU）预算上限约束。
   - 联动 `vram_scheduler.py` 按成本递增尝试候选 GPU 档位（`T4`、`L4`、`A100`、`H100`）：遇缺货顺延下一候选档位，遇运行期 CUDA OOM 在 `finally` 释放旧会话后自动对半缩减 `block_shape` / `batch_size`，仅当 `compute == "prefer_gpu"` 且 `cpu_fallback == True` 时受控回退 CPU；校验步骤可在抢占后从独立校验目录续跑。实际列计算按未提交分片重试。
4. **受限 Drive `dev` 分区直拉与 Holdout 零上传保证**：
   - **严禁**调用 `google.colab.drive.mount`、严禁挂载 `/content/drive`、严禁注入 `history-drive` 主 `rclone crypt` 密钥、严禁上传或拉取任何 `holdout` 分区（`Machine` / `Colab` 在 `forbid_remote_holdout=True` 或 `research.v4` 下同样硬拦截 `holdout.bin` 上传）。
   - 控制端用短期只读的 `ScopedDevPullContext` 锁定开发快照根目录，按需拉取目标列和时间窗分区并逐文件校验 SHA-256。神经训练只向远端交付标准化训练样本和受限参数，验证样本与标的留在控制端。
5. **两阶段环境探测与哈希锁定 Wheelhouse 自举（`colab_bootstrap.py`）**：
   - 神经训练使用独立锁定的 `neural_probe.py` 检查已安装依赖。GPU 还需兼容的 PyTorch 和 CUDA。依赖不满足时停止并回收。以下远端自举步骤用于列计算和会话校验。
   - **阶段一**通过分配的会话运行 `colab_session_worker.py`，按会话名、端点及一次性随机值核对下载报告。用纯标准库快速探测 Python 版本、`nvidia-smi` 驱动与 CUDA 版本、可用显存/磁盘，以及预装大包（`torch`、`cupy`、`numpy`、`scipy`、`pyarrow`）版本；版本兼容时直接原地复用，避免重装数 GB 轮子。
   - **阶段二（`bootstrap_missing_wheels` + `smoke_selfcheck`）**：对缺失或版本不匹配的依赖（如 `polars`、`exchange_calendars`、`optuna`、`safetensors`），仅从只读 Drive wheel 缓存目录按 `colab-wheel-manifest.v1` 拉取并逐文件核验字节长度与 SHA-256，随后以 `--no-index --no-deps --require-hashes` 离线安装（严禁任意未审查安装命令或外部包源 URL），在同一远程会话中执行安装、导入与矩阵算子冒烟自检，将环境与 wheel 摘要记入分片回执；**任一初始化步骤失败立即中止并调用 `colab stop` 销毁实例**。
6. **`finally` 强制销毁与孤儿会话清道夫（`colab_reaper.py`）**：
   - 所有正常完成、超时、运行异常、策略撤权与取消路径均在 `finally` 中擦除临时拉取令牌与本地暂存文件，执行 `colab stop` 并同时交叉核对 `colab sessions` 与 `colab usage`（`Active assignments`）。
   - 周期性 `OrphanSessionReaper` 对账服务端 `colab sessions` + `colab usage` 与本地 `colab_sessions.sqlite`，立即停止控制端崩溃、断网或服务端延迟分配遗留的 `research-*` 孤儿实例（绝不误停 `pre_existing_endpoints` 中的外部会话），在剩余 CU 低于阈值时发出告警，并原子写出 `research_dispatcher.json`（含 `status`、`active_colab_sessions`、`max_colab_sessions`、`available_tiers`、`remaining_daily_cu`、`low_cu_alert`、`last_orphan_reap_at`、`reaped_orphans` 与 `online_research_nodes`）。

```bash
PYTHONPATH=python python3 -B -S -m unittest discover -s tests -p "test_colab_parallel_dispatcher_and_leases.py" -v
```

### 区分会话校验、列计算和策略研究（#275）

`ParallelColabDispatcher` 接到未绑定程序的正式请求，返回 `program_required`，先于预算派生、认领和开机。控制端须在审查程序、用途和数据许可后显式配置。原 `daily-ridge-v1` 和自带程序的 Drive 任务包有各自入口，不从分片校验结果生成因子。

只有显式指定 `execution_venue=hosted_colab` 的未过期计划可进入这一派单器。即使绑定了程序，直接派送 `local_worker` 或 `research_node` 计划也会拒绝。`poll_research_in_queue` 保留为 SDK 入口，逐条跳过已消失、过大、格式错误、自授权、过期或其他场地的清单，原件留给所属执行者。传输不可用、派单失败和结果异常仍向调用方报告。

同一控制器标识再次收到在途计划时，现有短租约只供监控，不允许再次开机。短租约到期后，本机账本若仍有同计划同分片未释放的会话，须先核对并回收。已完成分片仍按下文的本机凭证和回执复核。本机保留核验凭证而远端回执丢失时停止重派，须从受信备份核对原件，禁止删库重跑。

| 类型 | 运行和证据 | 可以使用的结论 |
| --- | --- | --- |
| `validation_only=True` | `validation/v1` 的独立租约、步骤、回执和报告，只写校验进度，计量独立保留 | 连接和环境校验，研究观测数为零 |
| 模拟主机探测 | 所有输出另加 `simulation/`。兼容旧调用方的 `verified_complete` 仅表示 `route=validation_only` 校验步骤完成，模拟计算返回 `simulation_complete` | 仅联调，不能复用作正式计算 |
| `program=ColumnProgram(...)` | `computations/<program-digest>/`，须有绑定分片、尝试和输入的规范化计算产物，完整时返回 `computation_verified` | 仅获批的定点列合计、有效条数和排除条数，不生成策略排名或收益 |
| `program=NeuralProgram(...)` | `approved-neural.v1` 独立绑定探针、程序和数据清单。核查 `purpose=neural_training`、各候选权重、验证损失和本机释放证据 | 仅确认受审程序的训练和选优结果，另查 `meets_threshold` 和未参与选参的后续评估 |

分片报告使用 `dispatch-report.v1`。移除默认合成样本和从分片数值猜测的 IC、收益、换手、误差及模型对象。不会写入 `results/<plan>/research-v4-result.v1.json`。旧回执、历史结果和最新报告要分开审阅，原有 v1 文件不能据此追认为真实研究。对旧版本保存原文件和分区依赖，隔离缺乏计算产物的派生物，核对输入并用实算程序另发版本。通过冒烟自检不证明模型已拟合、目标达标或可以晋级。

**最小计算契约**。向受信控制器提供 `ColumnProgram(request.key, bars_ref, "close_px", approved_worker_sha256)`。摘要由独立评审固定到 `runtime/research/shard_worker.py` 的完整字节。程序只允许行情收盘价、独立指定的期权价列或因子值列，禁止来自计划的任意程序文本。输出为精确的百万分之一单位合计和条数，单分片最多 25 万个有效值，超精度或超过整数上界拒绝。只按输入行序取互斥分片，汇总求和与计数，不平均分片均值。空输入、缺列、无有效行、不是有限 Decimal 的值分别拒绝，缺口或空单元格计为排除。此统计不使用报价作为成交依据，也不替代未绑定的矩阵任务程序。

- 本机调用 `shard_compute.bind` 和 `local`，读已核验的受限切片并标记 `local_cpu`。托管路径保留各输入的 dev 授权与校验，只上传选定的定点列到一次性会话。由 CLI 运行冻结程序并下载新文件，不能仅凭退出码或脚本元数据接受。CPU 和执行了 CUDA 整数归约的分片分别报告 `remote_cpu` 与 `remote_gpu`，后者需同步并给出显存测量。分配的机器型号不能证明算子执行位置。
- 结果必须与完整输入和尝试摘要、运行状态、计数、精确 CPU 参考值一致。错误或空结果、旧尝试、重复冲突、无依据的设备标签都拒绝。重复相同结果只记一次。开机、自举、执行和回收失败仍由 [#267 的执行回执](execution-receipts.md)按尝试记录。计费估值和实际账单分开。
- 每次复用还核对本机私有会话账本的账户、计划、分片、设备和正常释放终态。下载核验、回执写入和会话释放全部成功后，控制器才在账本同目录持久化 `verified-<attempt>.json`，绑定完整回执摘要和实算输入输出。写入中断、孤立的远端回执、换机无本地证据或回执变动均停止归并，先核对用量和受信备份，不能从研究盘重签或直接重开付费会话。
- 本地自检运行 `PYTHONPATH=python python -B -S -m unittest discover -s tests -p test_shard_computation.py`。隔离子进程取 101 和 203，另以 32 个合成值核对发布、读取、下载、归并与回收。没有真实 Colab 或 GPU 实测。
