# 宏观、消息和财报的时点归档

[finance-macro](../scripts/finance-macro) 支持离线研究及[获权单次采集与预期交接](macro-collection.md)。按来源核对 `macro-seed.v1`，将获准的 `macro.v1` 原行发布到两份历史存储，并按决策时点和可信检查点复算。仅显式启用的独立采集命令可请求官方接口。读取、手工导入和回测不会启动采集、委托或自动审批。旧 FRED 日表仍要求单一可见版本。设计见 [ADR-0202](adr/ADR-0202-macro-history.md)。

在已批准的来源上运行 `scripts/finance-macro --config "$CONFIG" --series "$ALIAS" resume`，可继续未完成的本地发布，或按序核对两端签名批次并恢复缺失索引。未发现批次返回 `empty`。缺副本、链不连续、许可过期和密钥不匹配都不会启动新链。已知检查点的人工恢复和后续审计仍使用下文命令。生产机可将这一步和已获权的消息、事件及宏观数据包导入放入异步循环。

## 从只读核账开始

在 Linux 上准备[锁定 Python 环境](build.md)和系统时区库。核账只用 Python 3.12 标准库。发布、恢复和查询使用同环境的 PyArrow。设置 `FINANCE_PYTHON` 选择解释器。以下路径仅为占位，使用工作树外的独立私有目录，目录 0700，文件 0600，禁止符号链接、公共副本和原地覆盖。测试入口只生成合成数据。

~~~sh
PYTHONPATH=python "$FINANCE_PYTHON" -B -m unittest discover -s tests -p 'test_macro*.py'
scripts/finance-macro --help
scripts/finance-macro audit-seed --archive "$ZIP" --output "$PRIVATE/audit.json"
~~~

[传输校验](../python/fertile_finance/data_layer/macro_seed.py)不解包到文件系统，不执行附件。接收单卷 ZIP、标准压缩或无压缩，禁止加密成员、重名、目录、链接、额外路径及文件。上限为包 512 MiB、目录 1 MiB、128 个成员、展开 4 GiB、单流 2 GiB、压缩比 256、一包 300 万行、单行含换行 64 KiB、每份旁文件 1 MiB。核账每次只处理一个流，保留复合键和行摘要用于碰撞核对。内存随单流不同观测数线性增长。发布时使用磁盘索引。

- `manifest.json` 包含 `schema=macro-seed.v1`、`edition`、`rows`、`streams`。各来源键对应同名 `streams/<source>.jsonl`。流记录包含 `source, path, package, bytes, rows, first_ns, last_ns, sha256, counts, evidence, skipped`。逐流重新核对字节、行数、哈希、可见时间最小值与最大值、事件种类和证据计数。传送方的排除数只核验结构和非负性，缺少原始上游时不能独立重算已排除的行。
- `sources.csv` 前五列为来源、原包、行数、最早和最晚 UTC 显示时刻，接受已有中文列名及 `source,package,rows,first_utc,last_utc`。整秒显示按向下取整比较。实际排序、查询和事件窗始终使用原始纳秒。可选 `checks/macro-replay.json` 重计各系列的一致与允许缺口总数。可选 `README.md` 仅核对压缩成员完整性。
- 明细只保存到指定的新私有文件，包含每流范围、排除、重复、逆序和公告计数。终端只显示状态、计数及脱敏错误定位。若提供独立传输摘要，用 `--archive-sha256` 核对全包。种子及其摘要只能证明传输结果。仅凭种子、历史原包、OAuth 或日历缓存均不能取得发表权限。不要把原包再次叠加到导入包。

独立核账不读取任何配置，不给 `--series` 时核对全包，给出时只接受包中真实来源名。配置核账须同时提供 `--config` 和 `--series`，按授权解析别名或来源名。两种核账均不打开缓存、挂载和远端，也不需要 PyArrow。

### 核对传输和隔离异常

`rows` 为核账原行数，`eligible` 为通过语义核对的行数，尚未去重。每个流的 `skipped` 是上游报告的排除项。归档端另计 `quarantined`，两种排除互不替代。日期、时区、字段类型、证据或流摘要不符直接拒绝。终端只给固定错误类别和可确定的成员、行号。压缩流损坏导致无法识别具体行时，位置指向解压失败时正在读取的行。

申报需有非空的表单、标签和分类，CIK 为至多十位且非全零的数字，`filed, period_start, period_end` 为有效日历日且期间不倒置。申报日期可与接收日不同。若历史期间终点晚于申报日期或 UTC 接收日，只保留原始证据并隔离该行。含隔离行的核账状态为 `checked_with_quarantine`，流内 `errors` 记录隔离总数，`future_fiscal_period_lines` 保留最先遇到的 4,096 个行号，行号从 1 开始，`locations_truncated` 标出截断。全量原行仍须逐字节、种类、计数、证据与时间范围通过传输验证。某一来源的整条流均被隔离时不可暂存。混合流只要包含首次出现的隔离证据，即使合格事件均已收录，也要保留该版全流。核账结果不能直接用作研究结论。

## 私有许可和发布

由有权批准的操作人确认[各项数据权利](data-guard.md)、独立故障域、地域、保留期限和密钥恢复。沿用[历史归档](history-archive.md)的两种 `storage` 格式。挂载目录预先创建，在可信加密卷上分别核对挂载身份。Drive 需要独立的两组 history 加密 remote 和不同根，不能复用交易、主机 setup、研究交换或普通灾备凭据。单写者共用本机同一个缓存根，不把 SQLite 或锁复制到远端。

以下为私有配置形状。占位密钥与过期时间不能直接使用。自行安全生成 32 字节随机密钥并写成 64 位小写十六进制，离线另存。所有许可须逐一确认，示例仅对合成产品成立。每个来源单独授予，别名和来源不得歧义。

~~~json
{
  "schema":"macro-config.v1",
  "cache":"/private/macro-cache",
  "max_bytes":8589934592,
  "catalog_key":"<私有随机密钥>",
  "storage":{"primary":"/private/mount-a","backup":"/private/mount-b"},
  "series":{"demo":{
    "source":"example","license":"synthetic","version":"example-v1",
    "expires_ns":"0","record_local":true,"derive_non_display":true,
    "archive_remote":true,"backup_personal_drive":true,"retain_news_text":false
  }}
}
~~~

`--data-root` 如给出，必须与配置中 `cache` 的绝对路径完全匹配。`--series` 或 `--source` 选择获准的别名或来源。传入新的来源版本须更新 `version`，批次中保留当时的版本、许可和来源版次。不同许可证分属独立历史。任何授权被撤回，立即停止相关任务，撤回配置并按协议处置所有副本。程序拒绝继续使用失效或运行中变化的授权，不会自动删除已存档历史。查询每次返回行、读到流末尾时都复核同一版许可，空结果也要复核。受许可的 CLI 输出在文件数据写入并同步后、向目标路径发布前，再次核对私有目录身份、配置版本和有效期。校验失败不生成目标文件。

~~~sh
scripts/finance-macro --config "$CFG" --series demo audit-seed --archive "$ZIP" --output "$PRIVATE/source.json"
scripts/finance-macro --config "$CFG" --series demo --data-root "$ROOT" import-seed --archive "$ZIP"
scripts/finance-macro --config "$CFG" --series demo publish --output "$PRIVATE/published.json"
scripts/finance-macro --config "$CFG" --series demo verify --output "$PRIVATE/verified.json"
~~~

`import-seed` 仅在本机校验并暂存选定流。相同复合键、相同规范行保持首次收录时间。仅 ZIP 重新打包允许续传。歧义版本、未知字段、JSON 重复键、未获准消息正文或格式损坏拒绝整批，先核查再另行提交。选中流的全量原行字节保存在 [Parquet 分区](../python/fertile_finance/data_layer/macro_partitions.py)的 `frame` 列，`available_ns` 为 int64，`row_sha256` 为原始 13 字段的规范 JSON 摘要。布尔列 `quarantined` 逐行标明隔离。研究索引、查询和计算只含未隔离的去重事件。独立的去重表 `quarantine_receipts` 只存隔离行的规范摘要，按认证分区中的原行重建。

`import-seed` 和首次 `publish` 按本批、`verify` 和 `restore` 按已核历史返回 `transport_rows, eligible, quarantined` 以及实际新增的可研究行数 `rows` 和新隔离证据数 `quarantine_added`。`rows=0, quarantine_added>0` 也会生成新检查点，重复导入不会改变既有事件的收录时间和版本。已提交的同流重导返回 `status=unchanged`。无论指针切换后暂存是否已清理，均保留本流的 `transport_rows, eligible, quarantined`，本次新增数 `rows` 和 `quarantine_added` 均为零。

每片至多 16,384 行、原行共 8 MiB、成品 16 MiB。单个暂存或重建目录受 `max_bytes` 限制，包括索引、分区和认证清单，磁盘达到 95% 暂停。为旧索引、新索引、故障重建时的第二个暂存目录和文件系统开销预留额外空间。

[MacroArchive](../python/fertile_finance/data_layer/macro_archive.py) 每个来源和许可在 `cache/macro-v1/<identity>/` 维护当前认证指针、清单、暂存和查询索引。在任何远端写入前，`publish` 验证暂存对象、本机索引、完整前驱链的权限和两端全部清单、回执及分区。对两个副本分别写入并读回新分区、带前驱和收录时刻的认证清单及顺序回执。提交前再次核验完整链和两端内容，然后原子切换本机指针。读回成本随历史字节数增长。保留 `published.json` 中的 `checkpoint`，用独立可信渠道交给复核端。旧检查点可查询，不能用旧检查点降级当前历史。仅具有私有密钥和许可的归档端执行该流程。远端没有全局锁，不支持多机并发发布。

~~~mermaid
sequenceDiagram
    participant I as 许可操作人
    participant A as 本机归档
    participant R as 两份独立副本
    participant D as 离线事件窗
    I->>A: audit-seed 核账原流及隔离项
    I->>A: import-seed 指定获准来源
    A->>A: 暂存全量分区、认证清单与去重索引
    I->>A: publish
    A->>R: 验证前驱，写入并读回分区和清单，提交顺序回执
    R-->>A: 完整链双副本核对
    A->>A: 原子切换本机指针
    A-->>I: 已发布检查点
    I->>A: read 指定检查点、截止时刻和可见性
    A-->>D: 未隔离的可见事件及首次收录证据
    D->>D: 冻结首报和事前快照，按可交易标记评价
~~~

## 决策时点与研究输入

~~~sh
scripts/finance-macro --config "$CFG" --series demo read --checkpoint "$CHECKPOINT" \
  --visibility public --cutoff-ns "$AS_OF" --event-series policy --measure change \
  --period 2030-02 --latest --output "$PRIVATE/as-of.ndjson"
~~~

不指定检查点时读取当前已发布版本。默认按时间返回全部可见版本。查询单次公告用 `--release-id`，查询每个观测和类别的最新可见版本用 `--latest`，两者互斥。可用 `MacroArchive(Path(cfg)).read("example", cutoff_ns=as_of, visibility="recorded", checkpoint=key)` 逐行消费。查询先验证投影摘要和认证前驱链，因此首次开销随索引字节数和批次数增长。对同一窗口一次读取，避免逐标记反复扫描大索引。

| 字段 | 规则 |
| --- | --- |
| `schema, source, series, measure, period, release_id, kind, evidence, available_ns, value, previous, unit, details` | 原始 13 字段。来源、系列、口径、目标期和类别区分观测，同一时间的内容歧义需隔离。按来源与公告聚合，同次公告可以修订多个期间。数值保留十进制文本或 null，百分比、单位和不等号不丢失。 |
| `recorded_ns, row_sha256, batch, source_version, license, checkpoint` | 首次收录 UTC 纳秒、规范行摘要、首次批次、来源版本、许可、本次读取的检查点。CLI 和跨接口时间均为十进制字符串。 |
| `public` 与 `recorded` | 两者均要求证据支持的 `available_ns ≤ cutoff_ns`，后者还要求 `recorded_ns ≤ cutoff_ns`。乱序、晚到、周末与无标的事件合法。观测期和文件物理顺序均不参与可见性计算。 |
| `published, date_only, archive_date, captured, accepted` | 分别表示有证据的公布时点、日期精度公布、档案日期、捕获快照和申报接收。日期级用 `evidence_date` 或对应来源的 `vintage_date, snapshot_day, as_of_date, release_date` 重新推算纽约次日零点，只校验已给出的时刻，不重复偏移。SEC 的 `accepted_at` 必须逐纳秒一致，只说明该申报可取。 |
| `omitted, resumed, inputs_only, display_change` | 空值/撤回保留为最新可见状态，中断前填。恢复、输入变化和显示变化各自保留，不冒充首报。观察基期、重述、调查、nowcast、事后共识与计划变动保留在其原口径。 |
| `details` | 有界的文本字典。消息 `category=news` 需要 `event_id` 与系列一致、`published_ns, captured_ns, source_tz, source_ref, symbols, revision`。标的是逗号分隔的代码或全市场 `*`。种类为 `news, correction, withdrawn`。同一来源下按稳定事件 ID 处理更正与撤回，即使改动目标期或口径也覆盖消息旧版。消息撤回不影响独立的预测。正文只用 `body` 并另需 `retain_news_text` 许可。来源须先由操作人核实，不直接导入日历候选。 |

## 合成意外值与可交易时点

[最小事件模板](../python/fertile_finance/domain/macro_events.py) 从决策时点可见的同源、同系列、同口径、同目标期间输入，取有发布证据的首报 `kind=first, evidence=published`。首报的 `category` 可省略或为 `macro, earnings` 之一，禁止同时给出预测形成、快照日或 SEC 接收证据。预测必须是当时实际捕获的 `kind=forecast, evidence=captured`，`details.category=forecast_snapshot`，`formed_ns ≤ available_ns < scheduled_ns`。若明确给出与公布或捕获证据对应的 `published_ns` 或 `captured_ns`，必须逐纳秒等于证据支持的可见时刻。先按所选口径找最早可见的首报，同时可见时采用较早的公开时刻。再仅从首报公开前严格可见的预测及中断中选择公开时刻最新的一项，同纳秒的中断优先。采用 `recorded` 时，收录恰在首报公开时或之后的补录、缺报和改期不改变原有预期，即使首报本身也延迟入库。未来目标期放在 `period`，不作预测形成时刻。EPS 还须同一非空 `issuer, fiscal_period, currency, split_basis, eps_basis`。币种用三位大写代码，明确声明的 CIK、发行人 ID、LEI、ISIN 或期间边界也要两边同时给出且一致。CIK 比较忽略前导零。调查、nowcast、申报、事后材料和不等式不能替代该模板所需的快照或首报。

输入独立授权并按交易日历筛选的单标的可交易时点文件，每行仅含 `ts_ns` 和 `price` 文本，按时刻严格递增，价格为正。CLI 读取的最小样例文件上限 1 MiB。事件及价格投影各至多 60,000 行，大历史按来源、标的和窗口预先投影。示例生成器见 [event / forecast / tape](../tests/test_macro_events.py)，端到端消费见 [CLI 回归](../tests/test_macro_archive.py)。

~~~sh
scripts/finance-macro --config "$CFG" --series demo evaluate --checkpoint "$CHECKPOINT" \
  --visibility public --cutoff-ns "$AS_OF" --event-series policy --measure change \
  --period 2030-02 --marks "$TAPE" --latency-ns 0 --window-ns 2 --cost-bps 10 \
  --output "$PRIVATE/result.json"
~~~

意外值为首报减快照。输入的整数和小数各最多 40 位，相减用 81 位十进制精度保留进位。先取首报可见时刻加延迟后第一个可交易标记，零延迟也至少晚一纳秒。再取入窗时刻加窗口后首个可交易标记。单窗 `return_net` 始终按多头计算。先从两点价差中减去入场价乘总成本基点除以一万，再除以入场价，按 34 位有效数字、同距取偶输出定点文本。分布式[事件研究](math-index.md#事件预测和修订)直接使用这两个原始价格，以意外值方向和基准方向分别计费。不得从已舍入的多头净回报反推价差。对第一版结果，后续修订不可替换已冻结首报。计算对事件和价格各做线性扫描，空间与可见事件数成正比。无可比快照、缺首报或窗口不完整返回 `pending` 和原因。单个窗口没有独立样本显著性、IC 或交易准入。

## 验证与修复

1. CLI 成功退出 0，校验或许可失败退出 1，参数错误或尚待数据退出 2。终端不回显来源、原行、输出路径、摘要或凭据。指定 `--output` 只接受新文件。先核对参数和私有配置，坏包按成员序号和行号私下核实。
2. 上传中断或回执丢失，保持挂载、密钥和来源版本不变，重试 `publish`。不得覆盖异文或清空待提交目录。挂载变更先复原原挂载。暂存后未解决的冲突保留现场，要求操作人核对受信检查点和副本。
3. 暂存分区、索引或单份认证清单损坏时，保持原版次和来源，使用同一原流重试 `import-seed`。程序核对旧承诺，在独立目录重新生成，只有新清单逐字节匹配已认证检查点才逐项原子替换损坏内容。成功修复返回 `repaired=true, changed=false`。首次收录时间、原包摘要及已写入的顺序回执均不改变。再执行 `publish`。指针切换后仍有 `pending` 或 `retiring` 时，先重试 `publish`。程序在核实当前历史和两份副本后，只回收指针中记录且摘要一致的上一份索引，并对照认证批次逐项清理已确认的临时文件。原始分区、清单和其他索引不参与回收。
4. 指针切换前后均检查目录成员和文件类型。若两份暂存凭据均无法认证、互相矛盾或有未知文件、链接或异常目录，立即停止写者，原目录只读隔离，保留所有现场。不要把未确认发布的传输包作为新批重试。先从独立渠道确认最后已发布检查点与远端回执，另用全新私有缓存恢复该检查点并核实双副本。无法确定未完成批次的真实首次收录时间时停止接续，须取回原认证凭据或已获确认的完整检查点。
5. 读坏或丢失本机索引、前驱清单时，在已核准的原缓存或空缓存执行 `scripts/finance-macro --config "$CFG" --series demo restore --checkpoint "$CHECKPOINT"`。有未完成暂存时，原缓存只允许修复当前已发布检查点，保留暂存后再重试发布。仅接受受认证的完整前驱链，按原批次恢复，逐行重算并核对流摘要、隔离位和隔离统计，成功后切换。可从健康副本恢复，恢复不改写损坏的远端，也不代表双副本已通过。
6. 执行 `scripts/finance-macro --config "$CFG" --series demo verify --sha256 "$CHECKPOINT"` 复核两份完整历史。若某份损坏，在独立维护流程修复并重新核查，禁止用传输包摘要、未知旧检查点或直接复制 SQLite 代替。密钥、可信检查点和全部健康副本丢失时停止依赖该历史的计算。

子进程退出回归见 [test_macro_recovery.py](../tests/test_macro_recovery.py)。使用合成证据，在两份独立挂载的分区、清单和回执各自安装后立即退出进程，另覆盖指针落盘和临时文件清理中断。该演练仅验证进程被中止时的接续，整机掉电后的持久性还取决于实际文件系统与挂载设置。
