# 本地行情 WAL、投影与封段接口

[F1 事件协议](market-protocol.md) 的生产者可以把已授权事件交给 `finance_collector::market_ingress::MarketIngress`。每个 source/product 有自己的 WAL 和投影游标。旧 `BarSource`、Nautilus bar catalog 和 [旧采集状态](../catalog/README.md) 继续使用原有路径。本接口供适配器、查询实现和 fertile 备份接入。[Binance 永续上下文](integrations/binance.md)使用独立 F3 产品记录 2.0 观测，Parquet 仍保留原始事件 JSON。 [Hyperliquid 永续上下文](integrations/hyperliquid.md)也通过 F3 发布 2.0 观测，同一产品的盘口与控制消息沿用 1.0。

[IBKR 历史期权流](option-flow.md) 通过相同入口发布 v3.0 原始逐笔证据。Parquet 与 SQLite 索引保留新种类及各自的流位置。

## 生产者与许可

- `MarketIngress::open(data_root, policy)` 接受调用方从已审核配置解析出的 `ProductPolicy`。策略绑定 `source`、`product`、`license` 以及 `display_live`、`record_local`、`derive_non_display`、`backup_personal_drive` 四个布尔值。项目禁用再分发。落盘前须准备数据根，打开时策略与该产品的 WAL 根绑定。权限或许可范围变动时，协调方应停写、按许可处置已有归档并选择新的数据根，再启用新策略。
- 写者重开时逐帧核对所有已提交记录的许可，包括已封段和活动段的持久前缀。任一记录与本次策略不符，写者在截断未确认尾部或推进代际前退出。
- `publish(event, instrument, capability)` 校验 F1 结构、标的、产品和精度，并核对许可标签。生产者负责 F1 协议序号的分配、上游连续性判断和缺口报告。重投沿用同一流分区、epoch、seq、cursor 和内容，接收时钟可以更新。本地 WAL 记录每次合规投递，接收顺序与 F1 流位置独立。
- `record_local=true` 时，`publish` 返回 `Staged(position)`。调用方按时间或批大小调用 `flush()`，用其返回的持久位置确认投递。文件达到滚动上限时写入端也会提交并封闭前一段，确认仍以成功的 `flush` 或 `seal` 返回值为准。`seal()` 提交当前批、封闭非空活动段并返回本地清单。`seal_for_backup()` 额外检查云备份授权。退出前调用方负责主动提交或封段。
- 仅展示的产品只在进程内提供 `display_events()`，窗口最多 5 秒、256 条并受 16 MiB 的编码大小约束。调用方可在空闲时调用 `expire_display()` 释放内存。此路径不创建任何行情文件或持久状态。缺少展示与落盘权限时返回 `Denied`。投影只把已获准落盘的事件转换为归档与查询索引，F6 等非展示计算由调用方另行检查 `derive_non_display`。
- `report_quality(QualityReport)` 记录流的 `channel`、`instrument_id`、含端点的 UTC 纳秒区间、原因、恢复类别与计数，重复报告同一区间和相同内容时幂等。原因包括 `license_skip`、`rotation`、`source_rate_limit`、`disconnected`、`source_gap` 和 `storage_unavailable`。恢复类别为 `tick_backfilled`（已逐笔补齐）、`bar_backfilled`（仅 bar 补齐）、`book_restored_from_snapshot`（从新快照恢复当前簿）、`history_unrecoverable`（历史缺口不可补）。`outcome: null` 表示待恢复，`count: null` 表示数量未知。计数为恢复的条目数，或不可恢复区间内已知缺失的条目数。有落盘权限的产品将报告保存在本机。其余产品仅在内存中保存最多 256 条，`MarketIngress::quality()` 只返回收到后 5 秒内的记录，期间的重复报告沿用首次到期时间。写入时清理过期质量记录，空闲适配器可调用 `expire_display()` 释放这些记录的内存。
- `report_quality_batch` 一次接收同一产品的多条报告。全批区间通过校验后，按首次出现顺序去重追加。已有报告及批内的重复项均跳过。落盘产品沿用 `quality.json` 数组格式，每批最多原子替换一次，重复整批不写文件。Binance、Hyperliquid 断线及恢复和期权历史核验按产品汇总同批报告。

`ibkr/nasdaq-totalview` 为仅展示产品。共享入口按产品拒绝开启本地记录、非展示派生或 Drive 备份的策略。深度适配器通过内存接口交付场所簿，无需实例化 WAL 入口或提供数据根。[Nasdaq TotalView 场所深度](integrations/ib.md#nasdaq-totalview-场所深度)

## WAL 格式与恢复边界

WAL 根为 `<data-root>/finance-state/market-wal`。产品目录为 `<source>/<product>`，两部分都使用 F1 标识。对一个产品只有一个进程可持有 `writer.lock`。每次获得写锁并成功打开后递增持久化写者代际。WAL 本地位置从 1 开始按投递递增，同一产品内以 0 表示起点。写者代际与 F1 事件的 epoch 是独立坐标。

F3 逐级打开真实目录并拒绝符号链接。WAL 写入和封段恢复检查数据根的祖先及每一级 WAL 目录中的 Git 工作树标记。打开后，读写由已打开的产品目录句柄定位。配置通用 F3 入口时，数据根使用工作树外的实际路径。

WAL 段、写锁和写入或恢复时读取的元数据须为单链接普通文件。只读元数据快照接受单链接普通文件，也接受打开后因原子替换失去最后一个链接的普通文件。读者继续从原描述符解码该已提交前缀，其他读者可打开新前缀。

段格式 v1 从 8 字节魔数 `FINWAL1\n` 开始，每个帧依次为：

| 字段 | 格式 |
| --- | --- |
| 帧正文长度 | 小端 `u32` |
| 帧校验和 | 长度字节与帧正文的 SHA-256，32 字节原始摘要 |
| 帧正文 | 小端 `u64` WAL 位置、小端 `u64` 写者代际、UTF-8 F1 事件 JSON |

单个 F1 JSON 上限 4 MiB，单段上限 64 MiB。写者在编码时限制事件长度，组装完整帧后将小帧合并为至多 64 KiB 的写入批次。达到 64 KiB 的单帧直接写入。丢弃写者不会重试未确认的批次。超限事件在封段和写文件前被拒绝，不占用位置，也不提交先前暂存的事件。段文件与目录实体同步后，通过原子替换和目录同步发布内部 checkpoint。读者可以在写者工作期间读取一致的已提交前缀。启动恢复将活动段截断到已发布的字节偏移，忽略未确认的完整或半条尾记录。已提交的长度、校验、位置或 F1 数据不合格时恢复报错。确认调用遇到 I/O 错误后，重新打开写者并按已确认位置重投，保留 F1 原位置和修订。

普通追加在每批落盘前核对设备、文件号、长度、链接数和变更时间，提交前再核对目录对应的文件。检测到外部改写时停止写入，不会用新的文件属性给旧偏移重新背书。文件属性无法识别所有介质错误，例如低分辨率时间戳下的等长改写。手动封段和自动换段在发布检查点前都会从头核验本段所有帧的边界、校验和、位置、写者代际、产品及许可，不使用偏移缓存。失败时保留原检查点和现场，停止写者并按恢复流程处理。

每段可附带一个本机 `<id>.seek` 缓存，每 128 条记录追加 16 字节，保存字节偏移与写者代际。提交新数据时更新 32 字节摘要，沿用已写入的偏移。读者核对缓存的 SHA-256、段文件身份、变更时间及已提交范围，命中后从游标前最近的偏移开始逐帧核对校验和、位置、代际与产品。缓存缺失、损坏或段文件已变更时从段首校验。旧段可直接读取，写者打开及封段恢复时仍逐帧完整校验并重建缓存。缓存不进入备份清单，写入失败不影响 WAL 提交。

分区查询按位置从新到旧选取记录。同一段只打开一次，使用经核对的同一份偏移表定位各目标所在的块，块内正向逐帧读取。没有可用的偏移表时保持顺序检查。较新记录足以填满本页后，立即释放更早的候选记录。约 16 MiB 的预算按编码后的帧大小累计，包含首次到达或超过预算的完整帧。解码后的内存用量还取决于事件结构。分区接口按时间筛选和续页的规则见[行情读取接口](api.md)。

`finance-market-wal` 是本地命令行工具，显式接受 `--data-root PATH`。下表除 `products`、`restore` 外都接受 `--source SOURCE --product PRODUCT`。标量位置以十进制字符串传输。读取一页时结果固定在该次调用选定的持久前缀。

| 命令 | 输出与行为 |
| --- | --- |
| `products` | 可读的持久产品列表，JSON 数组，每项有 `source` 和 `product`。 |
| `read [--after POSITION] [--limit N]` | JSON Lines，每行 `position`、`generation`、`event`。位置按升序，`after` 为排除式游标，默认 0。页记录数默认 512，范围 1–4096，且按约 16 MiB 的帧大小提前分页。 |
| `watermarks` | 四条水位 `source_latest`、`local_durable`、`projected`、`remote_verified`。 |
| `quality` | 查询该产品已记录的质量报告，JSON 数组。 |
| `manifest` | 返回已封段的可备份清单，写者运行中也可读取。 |
| `seal` | 写者停机时取得该产品的写锁、封段并返回可备份清单。 |
| `restore --manifest PATH` | 在隔离数据根中验证已复制的封段并激活该本地 WAL。 |

`read` 在输出第一行前，对返回页的全部事件与该产品持久策略逐条核对许可标签。页内任一事件不匹配，命令非零退出且标准输出为空。校验范围为本页，分页游标和稀疏定位规则保持不变。

`source_latest` 包含最后一次收到的事件的 `channel`、`instrument_id`、`epoch`、`seq`、`exchange_ts`、`receive_ts`。`MarketIngress::watermarks()` 在进程内报告当前所见事件，CLI 使用最后一条已持久记录作为离线观察，缺少记录时为 `null`。`local_durable` 和 `projected` 分别是本地已提交和投影已处理的位置，初始为 `"0"`。`remote_verified` 预留给 T2b 的远端校验回执，目前返回 `null`。这些位置不代表供应商逐笔覆盖，缺口情况查质量报告。

## T2b 封段清单 v1

显式调用 `seal()` 或 `seal_for_backup()` 时，写者先重新读取持久策略，核对许可及各项授权，并检查先前已封段的记录。策略不符时本次不提交待写批次。只读 `manifest` 在返回清单前，逐段核对已封前缀的 SHA-256、帧、位置、代际、产品和许可，开销随已封数据量增长。该清单不含活动段，读取时也不扫描活动段。段、检查点和清单的 v1 格式保持不变。

备份协调方应在写者运行时调用生产者的 `seal_for_backup()`，或停写后执行本地 `seal` 命令。`manifest` 可随时枚举上次封段的前缀。只有策略明确允许 `backup_personal_drive` 的产品能调用这些备份接口。清单格式如下。

| JSON 路径 | 约定 |
| --- | --- |
| `access` | 完整 `ProductPolicy`，用于核对持久化与备份范围。 |
| `wal.version` | JSON 整数 `1`，封段清单和文件格式版本。 |
| `wal.source`、`wal.product` | 源和产品标识。 |
| `wal.sealed_through` | 最后一个已封段的本地位置，十进制字符串，空清单为 `"0"`。可直接用作本产品的备份截点。 |
| `wal.segments` | 按 `first` 升序列出无缺口的已封段前缀，区间含两端。 |
| `wal.segments[].id` | 第一条本地位置左补零至 20 位，按 products 中的源和产品作用域解释。 |
| `wal.segments[].path` | 相对于 WAL 根的 `<source>/<product>/<id>.wal`。 |
| `wal.segments[].first`、`last`、`bytes` | 本地起止位置与文件字节数，十进制字符串。 |
| `wal.segments[].sha256` | 完整文件 SHA-256，64 个小写十六进制字符。 |

封段发布后文件保持不变。T2b 按同一源/产品的父清单和截点枚举新增段，并用长度、摘要及覆盖范围完成核验。仅复制当前清单列出的文件，活动文件、内部 checkpoint、锁和可重建投影不进入此 WAL 备份接口。质量记录是独立的本地状态。跨库清单、客户端加密、云端发布与远端已验证水位由 T2b 负责。封段 id 可以在独立的恢复分支复用，比较时同时核对摘要和恢复点父链。

先创建隔离数据根，将可信备份清单列出的封段复制成对应位置的独立普通文件，再执行 `restore --manifest PATH`。恢复以这个目录为边界逐级打开 WAL 目录，拒绝符号链接目录和文件，以及带多个硬链接的段文件或既有恢复元数据。恢复验证版本、产品、段范围、长度、SHA-256、逐帧数据和许可标签，然后发布策略绑定和截止于 `sealed_through` 的 checkpoint。相同封段清单可重试。目标产品已有其他活动或已提交内容时命令报错。随后运行投影重建 catalog 并核对水位。原数据根保留给恢复核验。

## 封段保留条件

WAL 当前保留所有已封段文件。未来自动清理需要对同一 `source/product` 的每个候选段同时核对三项条件。

1. 段出现在已发布的封段清单中，结束位置在 `sealed_through` 以内。
2. 已提交的 `projected` 水位覆盖整段，达到或超过其 `last` 位置。
3. `remote_verified` 已由远端校验回执回填，覆盖同一恢复链上的整段。回执须对应封段清单的范围、大小和 SHA-256。

`remote_verified` 目前为 `null`，因此本地继续保留已封段文件。未来的清理方案还需定义持久前缀、翻页游标、行情事件查询和恢复过程中读取已移出本地的段的方式。当前投影查询仍按索引指向的 WAL 位置读取事件和许可，清理前必须验证这些读取契约以及从远端重建的能力。

## Parquet 与投影游标

`python -m fertile_finance.market_projector --data-root PATH --wal-bin PATH` 轮询可读产品，`--once` 用于追平当前前缀后退出。默认每批 512 条，`--batch-size` 接受 1–4096，空闲等待由 `--poll-seconds` 设置，默认 1 秒。投影按产品加锁，先固定本批 WAL 位置范围，再原子发布 Parquet，最后提交 SQLite 游标和修订索引。文件发布后、游标提交前中断时，同一批次重放并校验已有文件。已有分区的内容或 schema 元数据不一致时，投影报错并报告待写入分区首行的 WAL 位置，已提交游标停在上一成功批次。目录分别为：

- `<data-root>/catalog/market-events/<source>/<product>/positions-<first:020>-<last:020>.parquet`。
- `<data-root>/finance-state/market-projection/<source>/<product>/`，包括 `projection.sqlite3` 和原子更新的 `watermark.json`。

命令接受绝对路径或相对当前工作目录的路径。投影器在查询产品前按原路径逐级检查数据根和祖先目录，拒绝符号链接、工作树和包含 `..` 的路径，`--once` 同样适用。采集器尚未创建数据根时，允许返回空的产品列表，投影器不会为此创建目录。状态目录及 Parquet 目录均使用工作树外的实际路径。发布 Parquet 时，临时文件、校验和原子替换都通过已打开的目标目录定位。状态路径校验使用 Linux 的 `/proc/self/fd`。SQLite 索引及其辅助文件须为单链接普通文件，投影器在读取 WAL 前后检查状态目录仍与持锁目录一致。

投影以 F1 流分区、epoch 和 seq 去重。同一秒或纳秒的不同 seq 分开保留，重复投递保留首次接收数据。位置相同却内容冲突、修订目标缺失、类型不符或修订号未递增时，该产品投影报错，游标停在上一成功批次。原事件与有效修订各自保留。完全重复的批次也推进 WAL 游标。

投影器对每条投递只调用一次 `Event.to_dict()`，将已校验的事件转换为字典。去重时浅拷贝顶层字段，从副本移除 `receive_ts` 后按键排序计算摘要。首次接纳时用原字典生成与 `Event.to_json()` 字节相同的 `event_json`，保留接收时钟、字段顺序和十进制文本。重投只核对摘要，不再次生成正文。各投递独立转换，不跨批次缓存。

Parquet schema 版本 `finance.market_projection.version=1`。文件含 WAL 位置、F1 产品、流、标的、种类、epoch、seq、revision、三个时钟、修订目标以及 `event_json`。位置、序号和时钟列为精确 `uint64`，行情价格与数量保存在 `event_json` 的原始十进制字符串中。读取端用 `projected_partitions(data_root, source, product)` 按 SQLite 已提交的范围枚举 Parquet。用 `read_latest_event(data_root, source, product, channel, instrument_id, epoch, seq)` 读取某原始位置的原事件或最新更正信封。需要重建时先停止该产品投影，保留旧投影供核对，在隔离根从已恢复的 WAL 重新投影。

投影器在 SQLite v1 追加分区目录、按分区和行情时间索引的位置表，以及专用索引水位。新批次的三者与原投影游标在同一事务提交。升级既有产品时，投影器持产品锁，按已提交的 Parquet 分区逐批回填并提交水位。进程重启或切回旧版后再升级，回填从该水位继续。回填期间，按分区查询报告已完成索引的前缀。读取记录时按定位结果打开涉及的 WAL 段，每段内依次核对记录。[分区查询契约](api.md#首批读契约)

重放校验与 `read_latest_event` 同步读取单个 Parquet 文件，关闭预读与并行列解码。最新事件查询在同一 SQLite 快照中读取提交水位、最新位置、种类、修订和分区范围，在解码文件前释放读锁。查询核对分区 schema 和行数，按精确 `uint64` 位置匹配唯一记录，再检查原事件键或更正目标、替换种类和修订。回归测试覆盖同一分区内 `2^64-2` 和 `2^64-1` 两个相邻 WAL 位置。

最新事件查询与旧索引回填都核对所用记录的来源、产品和全部结构化列与 `event_json` 的一致性。两者用事件自身的流、标的、epoch 和 seq 查询 `seen`，更正也用更正信封自己的键。去掉 `receive_ts` 后按键排序的紧凑 UTF-8 JSON 的 SHA-256 必须匹配已登记摘要，因而重投可以更新接收时间，价量字符串、许可和更正内容仍须一致。回填允许已被后续修订取代的原事件和中间版本，要求最新版的位置和修订号同时更大。

身份、位置、修订或摘要不一致会抛出 `ProjectionError`。回填失败时当前分区的变更会回滚，已完成的分区和原投影游标得以保留。恢复匹配的文件后重启投影器即可续填。这些核验依赖同一次投影留下的 SQLite 索引和 Parquet 文件。若两者的来源都无法确认，应在隔离根从已验证的 WAL 重建。

修复前，端到端测试 `committed_wal_projects_through_python_cli` 在 CI 中偶发以 `SIGABRT` 退出。修复后的循环回归测试共运行 50 轮，每轮启动 8 个独立的 Python 校验进程读取分区和最新修订，所有校验进程均正常退出。失败子进程的精确归因见 [#84](https://github.com/viramoon/finance/issues/84)。

finance-api 可查询已获准落盘的产品、WAL 持久前缀、水位和缺口。投影查询使用 SQLite v1 索引定位已提交的原事件或最新更正，再从 WAL 读取信封及其许可。传入 `through` 可固定 WAL 翻页截点，`projected_through` 则表示该次查询读取的投影提交水位。[REST 首批读契约](api.md#首批读契约)

Python 和 Rust 的投影读取要求数据根位于 Git 工作树之外。数据根本身及其下方的投影目录、SQLite 索引及附属文件、Parquet 分区和水位文件使用实际目录和普通文件。读取端拒绝符号链接，包括悬空链接，普通文件的原子替换仍可读取。Python 抛出 `ProjectionError`。HTTP 返回 500 `market_storage_error` 并说明路径限制，响应省略本地路径。部署时由可信进程管理数据根和投影目录，发布在同一目录内通过普通文件的原子重命名完成。

Rust 水位读取沿配置的数据根路径逐级打开目录，并拒绝数据根的父路径中的符号链接。进程内查询通过采集器已打开的 WAL 目录读取持久位置。
