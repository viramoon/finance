# 分布式研究请求、续跑和复核

日线使用原 v2 契约。新增 v3 的七种单标的模板、按时间选择宏观版本、私有授权与端到端命令见 [研究输入及回执](study-evidence.md)。统计与算法边界见 [数学索引](math-index.md)。

[设计依据](adr/ADR-0198-distributed-research.md) · [优化与反例](research-search.md) · [覆盖和对账](research-coverage.md) · [Paper 复盘](paper-replay.md) · [旧控制端](colab-research.md)

## 先跑一份可复算的合成报告

在已安装项目工具的可信环境内执行。下面只用临时的本地交换区，不建立服务或定时任务。所有根目录都应位于代码仓库以外、仅归当前用户访问的本地实体盘。示例使用新目录，不要指向生产目录。命令输出可包含私有研究引用，留在获准环境内。

```bash
export PYTHONPATH=python
study() { python -B -S -m fertile_finance.runtime.research.distributed "$@"; }
study demo
case_root=$(mktemp -d)
mkdir -m 700 "$case_root/registry"
study example > "$case_root/request"
finance-api research preview "$case_root/registry" < "$case_root/request"
finance-api research register "$case_root/registry" < "$case_root/request"
study sync --fixture "$case_root/exchange" --registry "$case_root/registry" --root "$case_root/publisher"
study worker --fixture "$case_root/exchange" --root "$case_root/first"
study worker --fixture "$case_root/exchange" --root "$case_root/next" --steps 8
study sync --fixture "$case_root/exchange" --registry "$case_root/registry" --root "$case_root/publisher" --verify
study inspect --fixture "$case_root/exchange" --root "$case_root/reader" --brief
finance-api research list "$case_root/registry"
```

`finance-api` 由现有 Rust 构建产生。用同一份请求预览与登记，勿重复生成带新到期时间的同版请求。第一台计算端退出后另一空缓存端继续。默认样例应有三个开发候选及一次独立分区计算，最后得到 `complete`、`simulation` 和报告摘要。用摘要核对发布者私有目录的 `report-<摘要>.json` 原始字节。后台服务、真实授权、实际 GPU 与历史收益均未由此验证。需要交易所日历、科学库或已批准加速后端时用项目环境，去掉示例中的 `-S`。

## 请求和控制

Agent、浏览器和本地工具交给同一[编译器](../crates/finance-api/src/research_plans/mod.rs)。`study example` 生成含 `content` 的 JSON 外层，字段值是原始声明式 JSON 文本。编辑内层时保留原文到预览，禁止先转成会吞掉重复字段的对象。登记、重试与回读使用编译出的规范文本和 SHA-256。语言间按 ASCII 排序键、紧凑编码、整数和精确十进制字符串核对。不接收脚本、模型文件、模块路径、命令、策略代码、主机名或授权变更。

|声明|用途|
|---|---|
|`schema`、`research_id`、`version`、`template`|日线固定 `research.v2` 和 `daily-ridge-v1`，事件用 `research.v3` 及十一项附加字段。匿名研究代号与正整数版本永久绑定一个内容摘要|
|`snapshot`、`seed`、`train`、`validation`、`lookbacks`、`cost_bps`|生成数据或已核实的快照计划摘要，固定种子、训练与验证会话数、递增的候选窗口和精确单边成本字符串|
|`method`、`trials`、`batch_size`|网格、随机、Sobol 或贝叶斯，指定总候选数和每轮上限。先核对组合数、可用样本和暖机，再展开。不能只登记胜者|
|`retries`、`budget`、`priority`、`expires_at`|总尝试额度含开发候选、一次最终计算与共享重试余量。到期为 UTC 秒。普通任务用 `bounded`，要求严格排他的 `exclusive` 在本协议下等待所有权证明|
|`compute`、`cpu_fallback`|通用 CPU、数据已在本地、优先 GPU 或仅 GPU。优先 GPU 可显式允许已验证回退，其余组合拒绝回退|

[固定研究设计](../python/fertile_finance/runtime/research/exchange.py)随清单编译并由读取方重建。假设为独立窗口上的正向 Rank IC 和相对等权的费后超额，竞争解释包括市场漂移及费用。两个条件任一被否定即拒绝该假设，单窗口通过仍只给证据不足。点时成分、价格口径、实际可见时刻和有序交易会话由不可变输入绑定。开发集最大验证 Rank IC 胜出，同分取较短窗口。无有效分值时停止。报告列候选、边界、并列、留出结果、反例和限制。完整划分和估计方法见[原评价规则](colab-research.md)与[搜索审计](research-search.md)。

- `GET /api/v1/research/plans` 读取本地版本、控制历史、最新同修订投影。未同步时不伪造进度。HTTP 登记为同路径 POST，预览与控制分别追加 `/preview` 和 `/control`。CLI 操作依次为 `list`、`register`、`preview`、`control`。变更使用标准输入。
- 控制提交 `digest`、`expected_revision`、`action`、`value`。暂停、恢复和取消用 `pause`、`resume`、`cancel` 及零值。调整优先级用 `priority`。降低总尝试数用 `lower_budget`，已用额度不退回，零停止新增。取消不可逆。保留最后一个修订位给取消。重复命令按完整内容回读，版本冲突先查询。
- CLI 和 HTTP 回读会将同修订进度与控制历史核对。暂停后，已完成的终评经复核仍可显示，无法评分时的缺口、过期及复核诊断也可能保留。取消后仅显示取消、冲突复核或权限受阻的进度，可保留历史尝试、失败和会话，不再列出候选、报告、统计或缺口。若进度与控制矛盾，仅读取时省略该项的 `progress`，计划、控制、其他研究和原报告文件保持不变。下次授权同步可重新生成摘要。
- API 成功只证明本地登记。控制经下一次有权的 `sync` 送达，离线端在安全点或租约截止时退出。暂停后再恢复使用新修订，旧租约失效。同步在可选覆盖、周报与验证操作之前传送停止指令。即使另一计划发生版本冲突，也能按请求摘要独立撤回。普通页面与请求都不能恢复被降低的总额或提高节点本地硬限制。回退到旧设计需按其规范内容重新核实输入、许可和留出揭示史，必要时签发新版本，不能复活已取消版本。
- 本地收件箱和历史有界。到达容量后拒绝新版本，不截断既有历史。旧版本与审批留在原账本。需要扩容时先评估归档和独立索引，不用新根绕开历史。

## Drive 交换、授权与恢复

不提供 `--fixture` 时默认使用专用 Drive 配置。由 `--drive-config` 或 `FINANCE_RESEARCH_DRIVE_CONFIG` 指定，沿用[原有两个隔离角色](colab-research.md)和受限 rclone 接口。没有配置就停止。发布方可写输入，计算方只读输入并可写结果，观察者只读。权限由服务端与节点私有配置共同限制。禁止用公共共享链接、整盘访问、同步挂载上的 SQLite 或交易数据目录。输入区增加 `v2-` 前缀的控制、清单和摘要，结果区增添不可变尝试链、回执、揭示记录与可过期会话。分区内容沿用已有寻址方式。不要将旧控制端曾完整发布的留出数据暴露给新调参者。

`sync` 每次处理获准的收件箱，`--request` 可限制到一个摘要，`--observe-only` 禁止远端写入。`worker` 每次有限步数，启动即生成临时会话，不向派单服务或设备登记表注册。`inspect --brief` 只读发布者的增量摘要链，显示最近变化时间、修订、能力、覆盖、队列、证据、严重程度和待办。无变化不追加。发布前核对本轮初读的前驱，较慢的发布者不可把更新的报告改回旧状态。仅因本机余量不足无法复算时，完全匹配的既有报告可继续回读，本次命令单报 `verification_deferred`。摘要缺失、过期或需裁决时去掉 `--brief` 重建投影。最近成功观察时间以本地同修订投影为准。摘要不用于选择下一轮。

真实快照先按旧工具的点时导入规则校验并保存在独立受保护的 `--source`。只能引用匹配的 CPU 输入计划。发布者不读取最终分区。开发节点不提供 `--source`。每个角色通过自己的 `--grant` 提供仅所有者可读的 JSON，逐字段核对。

|私有批准字段|约束|
|---|---|
|`schema`、`request`、`snapshot`、`expires_at`|固定 `study-grant.v2`，绑定完整请求及快照摘要，有效期覆盖计划|
|`input`、`output`、`cohort`|批准的两个独立目录标识、跨版本稳定的研究总体摘要。不能通过改计划名或换日历截面重置已揭示窗口|
|`purposes`|只授所需用途。`publish` 发布，`research` 读取开发输入与计算，`report` 核对进度，`holdout` 最终评价，`gpu` 加速。发布并回读需发布和报告两项，验证者另需开发与最终评价许可|
|`derive_non_display`、`retain_outputs`、`cross_device`、`redistribute`、`sole_evaluator`|前三者须获准，禁止再分发。最终评价还须有独立审批指定唯一持久揭示账本和评价角色。审批者先核查既有研究揭示窗口，无法确认时不授予|

权限文件不上传。已撤权仍可由获准输入写者停止工作。使用输入方与结果方独立的文件 ID，按名称唯一解析、规范摘要和写后读回核对。增量缓存保留已见对象的身份和内容。元数据清单每轮全量核对，超过有界清单容量或发现同名、消失、改写时暂停相关工作。会话可清理，删除计划不会生成取消。可信控制历史缺失时必须从核实副本恢复，不能依赖全新设备发现一段被完整移除的历史。禁止把 Drive 当作防篡改数据库。

### 冲突与故障

- 批次身份绑定发布、轮次、候选和分支。实验身份只绑定影响计算的分区、口径、角色、算法、精度、成本和冻结权重。复用仍需当前许可与 CPU 复核。重试独立记账，终态回执按实验去重，异文和候选分叉进入复核。未完成轮次不展开下一轮。
- 各端从有效输入、角色授权和资源状态中选择任务。优先级与等待时间共同排序，同分偏好缓存和较小输入。不可用 GPU 不阻塞 CPU。每次尝试受本机和计划时限中更紧者约束，长任务在租约的部分周期复查并续租。时钟误差过大时不接单。回收等待偏差余量，过时尝试不得凭延迟送达的确认重新生效。
- 本地先记尝试和待上传字节，再逐件读回。失败保留原件并指数退避，下次启动时对账。发送尚未到达的验收记录前，在查重、核对控制和实际写入时复查业务健康与原时限。到期后保留待传和已耗尝试。重启先核对同名原件，已经到达且字节相同的只补记本地确认，不重复写入。周报将未确认验收单列，写后回读才计入已验收。当前有效租约内可在断网后完成已经开始的计算并保存本地检查点，无法确认领取时不开工。恢复后重新核实授权、依赖、指令和截止。已验证的完整候选或最终计算是最小检查点，内部未完成的运算重新开始。
- 最终计算前独立重算全部候选。在登记揭示和打开分区前分别重读实时指令、活动租约和候选证据，任一不一致即停止。揭示前同时检查本地事务账本和共享记录，按总体及时间交集拒绝复用。同一冻结选择的原样复算只算一次揭示。已公布报告引用与重新读取的回执和控制修订必须匹配。真实性依赖受控发布权限、完整历史与唯一获准的真实评价角色。普通文件服务不提供全局互斥或一次执行保证。
- 全部设备离线时状态保留。回退先暂停并同步，确认无新增尝试或等待租约失效，保存本地待传与原始证据。再恢复旧版工具和原有只读接口。旧计划不得向新协议转交审批、额度或未完成任务。历史审批资料只作独立复核输入。

## 本地资源与周报

业务健康输入可在原格式附 `valid_until`（正整数 UTC 秒，右端不含）。有明确截止的信号必须原值贯穿采样和派工。该期限与 `observed + max_sample_age` 同时约束可用期。采样不得刷新业务时间，连续健康次数不能跨过已失效的区间。传输后领取前、计算中、结果回读和确认前重新判断。过期先让出，等同一获批来源给出新样本。只有主机侧可信采样，不能由远端工作请求提供该字段。

真实工作使用现有私有 `--root`，显式 `--policy` 与 `--health`。字段与单位见[策略和观测结构](../python/fertile_finance/runtime/research/resources.py)。比例按基点，容量按字节，计时字段用名称所示单位。`measure --root "$ROOT" --signals "$SIGNALS" --policy "$POLICY"` 以一次有限 Linux 观测生成本地 `sample.json`。另由独立可信来源提供原始时间、时钟误差、挂载、用户、保护期、数据新鲜度、许可、I/O、积压、决策及可选加速观测。不能用研究请求或过时业务信号填充。测量与调度均需获准环境调用。

- 可按负载、时段或两者联合调度。交易、授权、磁盘、数据新鲜度和安全上限均有否决权。交易所保护按 XNYS 实际日历、时区、夏令时和短交易日核对。其他市场由外部业务保护信号否决，缺失不接单。持续健康后恢复，CPU 和 GPU 分开积累有效样本。
- 单根目录只允许一个本地计算进程。短时峰值先停止新任务，持续压力在安全点让出，撤权立即终止隔离计算。工作盘缺失不能新建替代根。共享只读分区的卸载、休眠与互斥挂载须由运行环境保证。空间告急先暂停、提示人工核查归档。没有删除原件、远程唤醒或磁盘管理权限。
- 每请求限制本地尝试数和单次时长，报告复算独立计次并复用已核实的同一冻结报告。可选限制本地缓存、开发输入总字节、CPU 与 GPU 用时、Swap 和行情年龄。新输入按最大分区预留，成功按实收字节登记。CPU 记录进程及子进程时间，GPU 记录该尝试的墙钟时间。均非供应商计费，输入流量不含元数据和协议开销。资源上限只管本地准入。硬隔离仍需系统执行环境。
- `qualify --root "$ROOT"` 仅用固定合成样本核对加速整数交叉积和 CPU 精确结果。输出应以所有者私有权限留在本地，由 `--proof` 使用。依赖版本、引擎和回执失配或过期即不采用。真实设备未跑过时不得声明加速通过。GPU 不淘汰候选，每个已运行候选均作 CPU 对照。
- `weekly --root "$ROOT" --start "$FROM" --end "$UNTIL" --cadence "$INTERVAL"` 用 UTC 秒的左闭右开区间。可重复传 `--paper`，可附 `--coverage` 指向同期间的受保护摘要。私有记录分角色和时段统计均值、分位数、峰值、缺测、净磁盘趋势、核算和未知项。采到样本不证明全时在线，计数器归零后不推算流量。只有真实记录的金额才进入本地成本字段。上层只传趋势、状态与摘要。周报不触发订阅、交易或资源调整。

## Agent 交接与验收

先读最新摘要和时间，再看阻塞、失败、反例和可用证据。疑似故障优先缩减到一条可重放追踪，比较初见数据与事后修订。研究卡固定假设、相反解释、推翻条件、数据版本、角色、可见时间、基线和预算。在同一候选集合上独立复算。记录不能解释的偏差及下次区分实验。研究结论不能自动升级为 Paper 运行版本。权限或配额不可见时填未知，默认只做隔离合成核查。

```bash
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_distributed*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_research_*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_paper_replay.py'
cargo test --locked -p finance-api --test research_plans
```

当前限制包括固定日线与单标的事件模板、有限候选、单一真实评价账本、单目标执行诊断边界和有限的市场日历。新增统计模型、多市场日历、供应商席位调整、严格共享额度和异构设备认证均需另行实现或验证。长期调度由总仓显式配置。未授权的策略、行情、账户、真实部署与付费服务不属于演练。

### 合成来源复核

`sh scripts/export-study-review-sources.sh` 从当前提交导出被表格检测命中的固定合成参数和测试源码。将标准输出保存在仓库外的临时目录，按 [来源清单](../.data-guard/sources.json) 核对六份源码原始字节的 SHA-256，再运行上述隔离测试。没有使用实收行情、账户或运行配置。

## 角色限定与独立回写

启用分工时，在 worker 的原参数上加 `--request "$DIGEST" --phase candidate`。该角色不接收 `--source`，合成试验也不打开留出。唯一评价者使用自己的持久根，指定 `--request "$DIGEST" --phase holdout --source "$VAULT"`。在所有候选冻结前不会领取。摘要先于待发记录重传过滤，角色在选取和领取时各核对一次。旧手动命令保留原行为。不同角色不得复用本地账本和配置。

优先撤回使用 `sync --stops-only`，不得合并观察或验证。此操作只检查停止指令并回读，不生成周报、不发布新版本。评价结束后在同一批准边界运行 `sync --verify --verify-existing --request "$DIGEST"`，沿用原 `--registry` 父目录和独立 `--root`、`--source`、`--drive-config`、`--grant`、`--policy`、`--health`。它只复核已存在的结果及相同控制修订，不发布请求或控制。只有与已完成结果匹配的摘要可写入输入区，另需发布许可。加 `--observe-only` 禁止全部远端写入，但仍写本地汇总。后续普通同步会核对同版控制、发布、冻结、回执和重建报告摘要。完全匹配时可保留本地已验结论，但不能以此代替独立评价者对远端发布。缺最终回执时不会生成通过报告。参阅 [ADR-0203](adr/ADR-0203-study-evidence.md)。
