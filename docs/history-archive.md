# 策略历史分区归档与按需读取

期货、指数与 Theta 各产品的[实际合约投影和恢复](market-contracts.md)需另外核对全部权限、双份回执和数据边界。旧股票数据集的解释不变。

[三源分工](adr/ADR-0298-three-source-l1.md)下股票新增只收 Databento。按[系列表](integrations/market-ingest.md)为 equs.summary、equs.mini 分开授权，MINI 的 bars.1m 与 SUMMARY 的 bars.1d 各有独立版本。原价为 raw_unadjusted，点时因子单独存。仅完整且核验过的分区可供绑定读取。原 IBKR 股票 split_adjusted、原始种子保留旧身份，只读核验。期货、指数用参考账本和 ingest.rows，过期期货的离线种子另存。Theta 的逐笔配对和日链、OI、分钟、Greeks 延续现有契约。

不接受 bars.1s、L1 热层、MBP-10 或 MBO 为长期归档通道。EQUS 写者独立执行双副本发布，旧 archive 命令不发布 EQUS。下方 IBKR equities 示例仅说明旧分区授权和兼容读取。

长期保留获准归档的历史，仅把近期常用和受保护的分区常驻本地。`finance-history` 负责导入、预取、检查和释放专用缓存。`finance-decision` 启动时按计划预热或重建已提交的历史，然后跟随本地新增行情。普通本地决策不需要配置本功能。

非交易日事件、多期修订及财报申报见[宏观事件归档](macro-history.md)。该入口复用下述许可和存储，独立管理版本及检查点。

[Drive 研究任务](colab-research.md) 只有在另获明文研究和托管执行许可后才能建立 `research-data` 投影。定向归档只处理目标交易日和代码。股票复用 `bars.1m`，指数、指定到期日的 VX 与 ThetaData 历史期权复用 `ingest.rows` 和签名索引。缺副本时从已认证的相同版本修复，冲突保留证据。普通归档与定向检查点串行追加，主备份配置及密钥不进入研究区。

## 先核对许可和存储

使用[源码构建环境](build.md)，将 `FINANCE_PYTHON` 指向该环境的 Python。使用 Linux 本地文件系统作为缓存，单机发布，支持同机多进程读取。配置、数据、持仓保护名单和远端凭据均用工作树外的绝对路径，私有文件权限 `0600`，目录 `0700`。生产上使用独立的归档账号和受限凭据。所有示例都是占位值，替换成已审核配置后使用。

按[数据防护规则](data-guard.md)逐项核对本地记录、非展示计算、云端长期归档和独立备份的许可。仅允许展示、本地保存或灾备时，不启用。现有市场雷达和 Paper Feed 的授权不自动扩展到历史仓库。数据方要求删除、到期终止授权或限制存储地域时，停用该系列，并按协议在独立运维流程处置所有副本。服务不自动变更订阅、调用收费下载接口或更改既有授权。

`history.json` 的一个最小示例如下。`catalog_key` 在本机从安全随机源生成 32 字节并以 64 个小写十六进制字符填写，单独保管恢复副本。这个密钥用于验证索引。离线灾备私钥不参与运行。

```json
{
  "version": 1,
  "cache": "/private/strategy-cache",
  "max_bytes": 53687091200,
  "watermarks": [70, 80, 90, 95],
  "catalog_key": "<替换为私有随机密钥>",
  "storage": {
    "rclone_config": "/private/history-rclone.conf",
    "timeout_seconds": 120
  },
  "protected": ["TEST.XNYS"],
  "held_file": "/private/held.txt",
  "series": {
    "equities": {
      "source": "ibkr",
      "product": "underlying",
      "license": "approved-example",
      "channel": "bars.1m",
      "version": "rth-v1",
      "basis": "split_adjusted",
      "hot_sessions": 30,
      "record_local": true,
      "derive_non_display": true,
      "archive_remote": true,
      "backup_personal_drive": true
    }
  }
}
```

- `series` 的别名只用于选择。来源、产品、通道、许可、版本、价格口径共同决定归档身份。别名和身份均须唯一。修订历史须发布新版本。`basis` 支持 `native`、`raw_unadjusted`、`raw_split_free_reviewed` 和 `split_adjusted`。默认 `native`。持久化窗口不属于版本身份，可以调整。
- `protected` 固定风控、重要策略的标的。`held_file` 每行一个大写标的或底层代码，来自已核对的本地持仓快照。两份名单都按最后一个点区分交易所，底层代码 `TEST.B` 可保护 `TEST.B.XNYS`。两项可选，没有配置时不推断账户持仓。若配置文件缺失、权限不符或内容不可读，拒绝回收。实盘风险控制和持仓所需历史应提前预取、固定并验证断网重启。
- **Google Drive** 支持两种 rclone 配置模式：
  - **明文模式（默认，对应 `#310`）**：在 `history.conf` 中配置 `type = drive` 的 `[history]` 主目录（携带独立 `root_folder_id`，无需 `crypt` 口令），可选增加独立目录的 `[history-backup]` 副本（两者 `root_folder_id` 必须不同）；离线验证亦支持受限本地 `type = alias` 目录。写入远端的 Parquet 与回执保持明文，无密钥研究端可直接读取并按 SHA-256 校验内容。
  - **旧版 v1.1.1 双加密兼容模式**：保留四段式配置（`history-drive`、`history-backup-drive` 均为不同 `root_folder_id` 的 `type = drive`，`history`、`history-backup` 为 `type = crypt` 且启用标准文件名与数据加密），用于兼容既有密文仓库与迁移期读取。两种模式均须保留可恢复凭据，不复用研究交接或灾备目录。
- **受保护的已挂载存储** 可将 `storage` 替换为 `{"primary":"/private/mount-a","backup":"/private/mount-b"}` 或仅配置单主目录 `{"primary":"/private/mount-a"}`。目录须不相互包含且与缓存隔离。要求 fsync 和不覆盖既有目标的[原子发布](../python/fertile_finance/core/atomic_file.py)。Linux 上优先将匿名临时文件链接到唯一目标名。不支持匿名文件时在同目录暂存，再用 `renameat2(RENAME_NOREPLACE)` 发布。发布中断后可按原内容重试，既有目标仍须读回核验。来源不明的多链接文件不能通过核验或下载。挂载模式以明文向文件系统写入，由挂载层负责加密。仅作本机演练时可以使用临时目录。首次使用前确认文件系统已正确挂载。缓存按路径保存首次绑定的设备号和目录 inode，重启也会核对。挂载丢失或目录被替换会阻止向该路径写入和依赖该副本的释放。恢复原挂载后复查。若确实迁移存储，先停写，独立验证密钥与内容，再以新的受控路径或空缓存重新绑定，保留旧目录直至读回验证完成。

## 存储格式与默认热窗口

一个分区覆盖单个系列、单个标的、一个纽约交易日。按 XNYS 日历识别假期和提前收盘，日期两端都包含。用于回放的原行保存在 Parquet 的二进制 `frame` 列，`exchange_ts`、`first_available_ts` 为 int64 纳秒，压缩为 Zstd。文件最长 8 GiB 且不超过本机缓存预算。输入为逐行 UTF-8 JSON，单行含换行最多 1 MiB。所有金额和数量使用精确十进制文本。

| 通道 | 默认本地保护 | 输入 |
| --- | --- | --- |
| `bars.1d` | 全部 | 完整 XNYS 会话的单根 F1 闭合 bar |
| `bars.1m` | 30 个交易日 | 常规时段每分钟一根 F1 闭合 bar |
| `option.trade_quote` | 7 个交易日 | 成交和当时或之前的对应报价 |
| `option.1m` | 30 个交易日 | 期权分钟聚合 |
| `option.chain` | 30 个交易日 | 每日期权链快照 |
| `option.oi` | 90 个交易日 | 持仓量快照及实际可用时间 |

`hot_sessions` 为 `null` 表示常驻，`0` 允许在没有其他保护时回收。以最新已收盘交易日计算，超过天数后只是可回收。云端没有缓存过期策略。期权合约到期不触发历史删除。

股票、ETF 须提供[完整 F1](market-protocol.md)，`instrument_id`、来源、许可、产品、通道须与归档匹配。检查开闭时刻、序号、完整常规时段。同一标的在一个分区或同一次策略预热中不能在股票和 ETF 之间切换。停牌、零成交等造成的缺分钟仍需由来源核实，不做零值填充。连续决策回放要求跨日序号也连续。

期权采用已获准且在上游规范化的单日数据。每行顶层字段固定为 `source`、`product`、`channel`、`license`、`instrument_id`、`contract`、`exchange_ts`、`first_available_ts`、`payload`。用底层标识分区，`contract` 保存合约标识。按事件时间非递减排列。`payload` 保留对应行的原始字段，成交报价至少含 `price/size/bid/ask/bid_size/ask_size/quote_ts`，分钟聚合含 `open/high/low/close/volume`，链快照含 `strike`，OI 含 `open_interest`。时间用 UTC 纳秒文本，快照用所属会话时刻和真实发布时间分别表达。成交报价必须属于同一纽约日，且报价时间不能晚于成交。缺报价和缺规模按实标记，不允许用矛盾的配对状态补齐。数据生产者负责确认逐笔、合约和报价配对完整性。归档不直接连接 ThetaData，也不把期权记录传入股票 SMA。

## 发布与预取

已开启[美股分钟补录和期权长期采集](integrations/market-ingest.md)时，用 `scripts/finance-ingest` 直接从私有账本发布。Databento 原始种子用 `raw_unadjusted`，IBKR 的 `TRADES` 用 `split_adjusted`。跨交接日使用 `read_sessions` 逐日读取带来源和口径的分区。

期权逐笔的 `quote_status=missing` 要求报价、数量和 `quote_ts` 均显式留空，`incomplete` 表示缺少报价规模，保留已知的买卖价和真实报价时刻。期权按纽约当日允许开盘前公布的 OI 和股票收盘后成交。保留迟到、更正和无盘口证据，不能将缺失报价用于推断方向。

```sh
export FINANCE_PYTHON=/path/to/source-built/venv/bin/python
cfg=/private/history.json
scripts/finance-history --config "$cfg" publish --series equities \
  --instrument TEST.XNYS --day 2025-11-28 --input /private/session.ndjson

scripts/finance-history --config "$cfg" prefetch --series equities \
  --instrument TEST.XNYS --start 2025-11-28 --end 2025-11-28 --hold-seconds 7200

scripts/finance-history --config "$cfg" status
scripts/finance-history --config "$cfg" trim
```

省略 `--input` 从标准输入读入完整交易日，生产者应在归档成功前保留可重试副本。相同版本重传先核对本地和两份远端的签名索引，拒绝冲突版本。若仅丢失一份索引，可重传与有效回执完全一致的原内容补齐。存在损坏或矛盾的远端签名时先隔离核对，不能用重传覆盖。预取仅下载缺失分区，默认保护一小时，最长七天。低频任务可在运行前调用预取。初始预算需容得下整个预取窗口。预取期间保护已取回的日期，从整批完成后计算保护期。在按需读取时，策略逐日处理，可让历史总量大于本机缓存。命令只打印计数、状态或错误类别。成功返回 0，操作失败返回 1，参数错误、检查发现临界磁盘压力或回收时副本无法验证返回 2。

从 [F11 历史目录](historical-pull.md)导入 IBKR 分钟线时，`TRADES` 的系列口径须选 `split_adjusted`。指定来源批次实际可用的 UTC 纳秒时刻 `AVAILABLE_NS`。使用已确认的来源记录，不能将收盘时刻直接当作补录批次的可用时刻。导入器在本机短暂持有共享锁，核对来源、精度规则与每笔时间，独立生成历史游标。它不连接 Gateway，不删除 catalog 文件。

```sh
scripts/finance-history --config "$cfg" import-ibkr --series equities \
  --data-root /private/history-data --instrument SPY.ARCA --asset etf \
  --start 2025-11-28 --end 2025-11-28 --available-at-ns "$AVAILABLE_NS"
```

## 策略使用方式

新 SMA 计划准备一个私有的 `window.json`。下面的窗口截止于 2025-11-28，后续本地文件从下一个交易日的第一根闭合 bar 开始。

```json
{"mode":"warmup","series":"equities","end":"2025-11-28"}
```

```sh
export FERTILE_DATA_ROOT=/private/strategy-one
scripts/finance-decision --plan /private/plan.json --replay /private/current.ndjson \
  --history-config "$cfg" --history-window /private/window.json --follow
```

- `warmup` 可以显式给出 `start`。省略时 SMA 从 `slow_period - 1` 根历史 bar 倒推完整交易日。连续输入要求时间、标的、资产、许可、通道和来源衔接，允许新的本地序列从头编号。预热数据只驱动求值器，首个可能产生目标的时刻来自本地文件。
- 新建 SMA 预热时，雷达的 IBKR 历史游标需有已确认的合约 ID，跨日和接到本地首根分钟线时都必须匹配。缺 ID 的旧雷达分区及不带 `historical/databento/checked/` 标记的旧种子游标不能用于新预热。旧种子复核后可通过 `read_sessions` 读取。已登记的归档标记不可换版。若需将旧种子用于新预热，在独立私有数据根用经审定的原始本地文件和原名录初始化，核验后发布到新的系列版本，无需重新下载。既有签名版本仍保留原字节。`committed` 按原检查点恢复，不补写或替换游标。
- 组合策略按 `warmup_sessions` 倒推，要求 `bars.1d`、已审核原始无拆股口径 `raw_split_free_reviewed` 和各历史会话开盘时已知的 `members`。系列 `version` 对应编译计划中的 `inputs.bars.id`，窗口 `universe` 对应 `inputs.universe.id`。例如一天的预热窗口可用 `{"mode":"warmup","series":"daily","end":"2025-11-28","universe":"example.us-cash-equities@1.0.0","members":{"2025-11-28":{"members":["TEST.XNYS"],"first_available_ts":"1764340200000000000"}}}`。须另配对应的 `daily` 系列。仅在本机构造不发信号的预热会话，真实现金、持仓、委托与计划均不上传。
- 预热输入与首个回放字节前的哈希一起绑定在决策库。重启必须提供相同逻辑窗口与版本，变更历史应另建数据根。消费检查点仍记录本地字节偏移。运行中的 `--follow` 循环不访问远端，不能把下载的补数追加到实时候选订单流。
- 只在本地命中时可以离线预热。某天缺失、文件损坏且两份副本均不可用、序号断裂或会话错位都会中止依赖该输入的启动，保留已提交状态。该进程当次也无法计算退出信号。已有仓位保护和独立风控不能依赖临时下载。

### 迁移已提交的 SMA 回放

1. 停止该输入的生产者和消费者，暂停对应执行，保留可验证的原始回放与决策库备份。选取从已审核起点开始且已提交的完整交易日。仅支持连续、闭合、无控制帧的常规时段 F1 股票或 ETF 文件。
2. 在私有目录创建单独的本地剩余文件。输入和原库不被切割命令修改。每一天独立发布，失败可用同样参数重试。
3. 将窗口设为 `{"mode":"committed","series":"equities","start":"2025-11-26","end":"2025-11-28"}`。使用同一计划、同一决策库与剩余文件，先在隔离副本上核对字节偏移、SHA-256 和目标，再切换输入和跟随进程。

```sh
scripts/finance-history --config "$cfg" split-replay --series equities \
  --instrument TEST.XNYS --start 2025-11-26 --end 2025-11-28 \
  --input /private/full.ndjson --tail /private/tail.ndjson

scripts/finance-decision --plan /private/plan.json --replay /private/tail.ndjson \
  --history-config "$cfg" --history-window /private/committed-window.json
```

`committed` 保留原有逻辑偏移与完整前缀哈希。归档长度不得超过已提交偏移。恢复时逐日读取，重建状态后接上本地剩余字节，达到旧检查点时核对哈希。即使剩余文件为空，也只在完整归档前缀匹配检查点后才能恢复旧版的回放许可记录。不要把剩余文件单独交给要求从第一帧检查全量输入的 `finance-paper-feed`。本功能不改写其受控输入或 F3 WAL。回滚时先停止写者和执行，使用保留的原文件与之后经审核的新增尾部恢复完整输入。

### 在自定义策略中读取

```python
from datetime import date
from pathlib import Path
from fertile_finance.data_layer.history_archive import History

archive = History(Path("/private/history.json"))
rows = archive.read("equities", "TEST.XNYS", date(2025, 11, 26), date(2025, 11, 28))
for frame in rows:
    # 只在完整窗口消费成功后才提交策略结果。
    consume_for_warmup(frame)
```

`read` 是逐日迭代器，返回精确的原行字节，消费到缺失分区时才取回。历史回测需传 `as_of=判断时刻的UTC纳秒整数`，判断时刻必须使用非负的 int64 纳秒整数，分区必须已收盘且全部行在当时可用。调用方应在整个窗口成功后统一发布结果，不使用失败前的部分结果。`lease` 可在上下文中固定单个 Parquet，`prefetch` 可提前取回指定窗口。既有审定回测快照和交易执行入口的校验保持原样。

## 故障与空间

每份内容按 SHA-256 定位。每日签名索引由系列身份、标的与日期寻址，绑定内容摘要、大小、行数及最晚可用时间。读时按本地、主存储、副本的次序核验。缓存根丢失时，用原密钥、相同系列定义及存储配置指向新的空缓存，即可按日重建。丢失索引密钥或加密口令无法保证恢复，须在上线前独立演练。

准入时综合检查下载后的预计磁盘用量与缓存预算。默认 80% 开始按最近最少访问顺序释放，目标 70%。90% 报告严重压力，95% 时若清理后空间仍不足则暂停下载。发布时也逐次检查临时 Parquet 的实际写入量，超过单分区预算或即将触及临界水位时会停止，清理临时文件并保留来源。无云盘访问的本地命中继续可读。`trim --all-cold` 可提前清理全部符合条件的冷分区。清理只删除 `cache/history-v1/objects` 下登记的副本，在用、预取保护期、热窗口、持仓及静态保护分区均跳过。删除前重新读回核对两份远端内容和索引，发生异常保留本地副本，检查 `unverified`。独立运维检查应关注可用容量、主副本读回成本及最慢启动时间。

这一版本没有远端删除命令。归档输入文件、原始 F11 目录、活动回放、交易账本和[本地 WAL](market-wal.md)的生命周期由其各自的生产者负责。自动清理的范围仅限本缓存。有关依据见 [ADR-0163](adr/ADR-0163-history-archive.md)。
