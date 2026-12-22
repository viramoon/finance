# 历史覆盖、席位与回测证据核对

研究前先明确要核对的资产、来源、时间范围和许可。分母只含清单内已到期的分区。即使覆盖率达到 100%，也无法据此推断全市场、期权全链或连续报价齐全。

## 本地核对及周报

在仓库的 Python 3.12 研究环境中运行。第一条命令在临时目录生成一个合成半日市，用[既有归档器](history-archive.md)打包后重新核对。第二条还需要可执行的 `finance-strategy`，可以用 `FINANCE_STRATEGY_BIN` 指定绝对路径。两条均无需网络、行情账号或经纪商连接。

```bash
export PYTHONPATH=python
python3 -B -m fertile_finance.runtime.research.coverage drill
python3 -B -m unittest discover -s tests -p 'test_research_coverage*.py'
```

以下命令中的变量都指向仓库外的独立私有位置。只接收当前用户所有的普通文件，权限为 0600，目录为 0700。分区来自获准用于研究的只读导出。勿将备份、原始行情、凭据或用来审批的文件提交到仓库。

```bash
python3 -B -m fertile_finance.runtime.research.coverage check \
  --manifest "$INVENTORY" --approval "$APPROVAL" --objects "$EXPORT" \
  --weekly "$REPORT_DIR/coverage-1.json"
python3 -B -m fertile_finance.runtime.research.distributed weekly \
  --root "$NODE_STATE" --coverage "$REPORT_DIR/coverage-1.json"
```

- 第二版起重复传入 `--previous`，按从新到旧提供已经核定的全部前版。核对第三版时传 `--previous "$SECOND" --previous "$FIRST"`。可选 `--seats "$SEATS"` 用于核对独立席位快照。省略 `--objects` 只核对元数据，无法证明行情文件可读。
- `check` 退出码 0 表示该分片已核对完整，1 表示有待复查、缺测或许可阻断，2 表示输入、读取或校验失败。标准输出只含固定状态、向下取整的万分比及问题枚举，异常时只返回固定错误。无分母时比例为 `null`，无报告时周报显示 `unknown`。
- 可选 `--weekly` 只在私有目录写入 `expected`、`verified`、`issues`、清单时点 `as_of_ns` 和清单摘要 `summary_ref`，同名内容必须一致。每个核对时点用新文件名。周报通过 `coverage.summary(record, start=start, end=end)` 仅接收这五个字段，按 UTC 秒核对左闭右开的时段。时点在窗外或缺少证据时为 `unknown`。输出去掉具体时间、摘要及绝对数量。受控进程可直接调用 [coverage.check](../python/fertile_finance/runtime/research/coverage.py) 查看含分区键、资产、系列、交易日和原因的缺口，以及历史首次出现且本次已验证的分区、有效关联与席位建议。这些明细留在本机。

## 清单与独立授权

清单是现有 [Series、Partition](../python/fertile_finance/data_layer/history_partitions.py) 与 [Receipt](../python/fertile_finance/data_layer/history_archive.py) 的受限投影。合成构造和真归档读回见[覆盖测试](../tests/test_research_coverage.py)。协议拒绝重复键、浮点、未知字段和相互冲突的身份。摘要为小写十六进制 SHA-256。JSON 内容摘要统一按 [encode](../python/fertile_finance/core/research_plan.py) 规范化，文件摘要按原始字节计算。

| 字段 | 口径 |
| --- | --- |
| `schema`、`revision`、`previous` | `fertile.finance/coverage/v1`，从整数 1 开始，首版前驱为 `null`，以后是前版清单摘要。版本连续，时点不回退 |
| `start`、`end`、`as_of_ns` | 首尾日期为 `YYYY-MM-DD`，UTC Unix 纳秒为十进制字符串。只计截止点前已经收市的 XNYS 会话，遵循半日市和夏令时 |
| `assets[]` | 稳定 `id`、`asset_kind`、`market`、`industry`、`calendar` 和 `history`。品类可为 `stock`、`etf`、`index`、`future`、`option`。只支持 XNYS 日历。对其他品类，这仅说明与该观察窗口的关系 |
| `history[]` | 按生效日期严格递增，每项有 `action`、`instrument`、`effective`、`available_ns`。支持 `list`、`rename`、`corporate_action`、`delist`，退市时标识为 `null`。变更与成分记录只追加，按当时已知信息选取当日标识 |
| `links[]` | `source`、`target` 均指向稳定 ID，另有 `kind`、布尔 `active`、`effective`、`available_ns`。区分直接关联 `direct`、代理 `proxy` 和成分 `member`。只有生效、已可见且双方均在册的关联有效 |
| `series[]` | `asset` 指向稳定 ID。沿用归档的 `source`、`product`、`channel`、`license`、`version`、`basis`，另带 `receipts`。许可只用引用。价格口径或修订变化须更新系列版本 |
| `receipts[]` | 直接采用 `vars(Receipt)` 的 `key`、`sha256`、`size`、`rows`、`available`。其中 `available` 沿用归档整数纳秒，表示分区内最晚的首次可见时点 |

单个清单最多 64 MiB，首尾日差最多 366 天，系列条目数乘已收市交易日数最多 30 万。按时期或资产拆分较大的任务。每个导出文件平铺在 `--objects` 下，文件名由 `Receipt.object` 生成。核对长度、摘要、Parquet 结构、行数、流身份和时间列，再检查收盘边界及完整分钟序列。同一交易日的同一标识只能对应一个稳定 ID，分区键不能重复。沿清单摘要链回溯至第一版，逐键核对稳定 ID 和完整回执的规范摘要。中间版遗漏某分区不会解除该约束。缺前版或同键换价会阻断。保留缺口和晚到数据，禁止拿后来的可见值填补过去。历史标识变化只用于匹配归档，价格复权、公司行动调整和市场整体代表性仍需独立验证。

本机 `--approval` 必须独立取得。它只含 `manifest_sha256`、`scope`、`grants`。每个 `grants[Series.identity]` 需给出布尔 `record_local`、`derive_non_display`、`cross_device`、`hosted` 和字符串 `expires_ns`。本地用途 `local` 要求前两项，跨设备用途 `cross_device` 还要求第三项，托管用途 `hosted` 要求全部为真。按实际核对时间判断有效期，许可缺失、过期或变更时停止相关读取。备份许可不授予研究权。

## 可选的私有清单交换

只在有明确元数据共享许可时，从专用的私有 Drive 输入目录交换指定版本。配置使用 [Drive](../python/fertile_finance/runtime/research/storage.py) 的 `research-in` 段。发布端与接收端各自用本地权限文件和持久化目录，独立从第一版逐版核对。一个跟踪标识只允许一个发布方。Drive 不提供跨机锁。

```bash
python3 -B -m fertile_finance.runtime.research.coverage publish \
  --state "$SENDER" --drive-config "$CONFIG" --manifest "$INVENTORY" \
  --approval "$APPROVAL" --permit "$PUBLISH_PERMIT"
python3 -B -m fertile_finance.runtime.research.coverage pull \
  --state "$RECEIVER" --drive-config "$CONFIG" \
  --approval "$LOCAL_APPROVAL" --permit "$PULL_PERMIT"
```

两端均要求 `scope=cross_device`。额外私有 `--permit` 必含 `schema=fertile.finance/coverage-transfer/v1`、随机生成的 64 位小写十六进制 `tracker`、目录 ID `input`、`action`（`publish` 或 `pull`）、`revision`、`previous`、本机许可规范摘要 `approval_sha256`、`expires_ns` 和 `metadata_only=true`。两份授权任一撤销即停止后续传送。授权必须覆盖整份清单及相应目录的访问人群。

先写内容并读回，再写不可变版本标记。中断后可按原许可重试，缺标记的孤立清单不可用。对前版远端标记进行核对，历版回执的见证从本地已保存的清单重建，无需重新下载旧清单。重复文件、摘要不符、标记冲突或缺失本地历史都会阻断。成功的 `metadata_verified` 只证明指定清单已核对。使用本地 `coverage-<清单摘要>.json` 和独立获准的行情导出再次执行 `check`。此路径不传输行情、许可、席位、账户或报告明细，也不执行托管计算。单机故障测试见[交换测试](../tests/test_research_coverage_exchange.py)。

## 分钟、期权和席位

[领域核对函数](../python/fertile_finance/domain/research_coverage.py) 可直接接收已有协议的输入。

- `resample` 使用同一来源和版本的 F1 闭合分钟。只在交易时段聚合为分钟组、日、完整周或完整月。同一会话内禁止混用 epoch 或复用序列号，相邻分钟序列须连续。稀疏数据允许按实际事件或分钟槽编号，序号增量不能大于相隔分钟数。跨交易日重新核对序列。窗口末端未闭合时不输出。缺分钟时保留缺口，只有供应商明确确认且已可见的无成交分钟才能传给 `empty_minutes`。指数不虚构量价。每分钟都有可验证的成交额时用成交额除以成交量，否则标记 `estimated_hlc3`，零量时 VWAP 为空。
- `audit_prints` 复用[归档期权的恢复与报价条件](integrations/option-history.md)，区分缺报价、缺尺寸、过期、不合格、顺序未知、修正与重复。成交前报价需要同一采集流的交付顺序，同毫秒且无顺序证据时保留未知。断流次数未知时传 `None`。全链、OI、逐笔和连续报价有不同分母，任何期权归档都保留 `option_scope` 复核标志。参见[敞口口径](option-exposure.md)。
- `seat_plan` 只预演。私有快照包含整数 `ceiling`、`external`、`reserve`，布尔 `single_owner`，纳秒字符串 `as_of_ns`、`expires_ns`、`retry_ns`，`active` 合约号列表，`cooldown` 为合约号与到期纳秒字符串的二元组列表，`requests` 为合约号与优先级的二元组列表。按 `holding`、`reference`、`fixed`、`dynamic`、`candidate` 排序，同合约只占一席，可选整数 `rotation` 轮换后两池。外部占用和预留先扣除，未确认取消的席位不能复用。保护不足、缺唯一所有者或退避中暂停调整。[既有调度器](integrations/ib-line-budget.md) 继续负责实际订阅。

## Paper v2 的独立证据

```bash
python3 -B -m fertile_finance.runtime.research.coverage match \
  --template "$TEMPLATE" --binding "$BINDING" --proof "$PROOF" \
  --report "$REPORT" --details "$DETAILS" --data "$DATA_MANIFEST"
```

重新编译 [Paper v2 模板](paper-strategies.md)，按版本、内容、绑定中的目标和全部参考角色匹配选中的回测。私有 `--proof` 含 `review_local=true`、`expires_ns`、`data_sha256` 和 `report_sha256`。报告索引含 `strategy_sha256`、与模板证据逐项相同的 `run` 和 `details_sha256`。核对索引、明细及输入文件或不可变输入清单的实际字节。只有匹配作者声明的 `historical` 时退出码为 0，合成证据保持 `synthetic`。摘要一致性无法证明数据来源、历史绩效真实性或交易授权。此步骤不会变更策略绑定或发起交易。
