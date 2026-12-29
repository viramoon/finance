# 一次性 FRED 采集与预期证据交接

[归档操作](macro-history.md) · [实现决定](adr/ADR-0256-macro-collection.md) · [变更范围](https://github.com/viramoon/finance/issues/256)

## 运行条件

采集默认关闭。仅在获权主机运行 `collect-fred`。Finance 不读取 Web 模型密钥，不注册定时器。回测无采集权限。日程、商业订阅和扩容都须另行确认。历史 `load_fred(as_of=...)` 与 `audit-seed`、`import-seed` 的操作保持不变。

先按[私有许可和发布](macro-history.md#私有许可和发布)建立单写者、两份独立存储与 `macro-config.v1`。确定所选来源（`fred`、`alfred` 或 `fred-alfred`）、许可 ID、失效时间和来源版本。逐序列核实存储、备份、衍生及后续用途。原响应留存需另行许可。主机上的配置、证据和独立密钥文件均位于仓库外私有目录，目录 0700 文件 0600，不接受符号链接。密钥文件只存官方分配的 32 位小写字母数字密钥，可含末尾换行。禁止在参数、URL、日志或研究工作包中传入密钥。

单次配置示例保持关闭。文件名、许可 ID 和日期均须按实际批准的范围填写。先备好所需目录、两份可用副本和受信检查点，再由操作人将 `enabled` 改为 `true`。

~~~json
{
  "schema": "fred-collector.v1",
  "enabled": false,
  "source": "fred",
  "license": "approved-product",
  "api_key_file": "/private/keys/fred",
  "series_id": "PCEPILFE",
  "observation_start": "2023-12-01",
  "vintage_start": "2024-03-01",
  "lookback_days": 7,
  "page_size": 500,
  "requests_per_minute": 30,
  "retries": 2,
  "retain_raw": false
}
~~~

~~~sh
scripts/finance-macro --config "$CFG" --series "$ALIAS" collect-fred \
  --settings "$PRIVATE/fred.json" --output "$PRIVATE/pass-001.json"
scripts/finance-macro --config "$CFG" --series "$ALIAS" verify --output "$PRIVATE/check-001.json"
~~~

成功退出 0，配置关闭时返回 `disabled`。失败退出 1，参数不合规退出 2。命令只显示状态和计数。每次 `--output` 指向新文件，保留其检查点供独立复核。默认一次运行仅选一个获批序列，首个配置采用核心 PCE 指数。更多序列需单独配置，操作人应控制共享 API 密钥的总请求节奏。

| 序列 | 原发布机构 | 频率与原单位 | 可派生口径 |
|---|---|---|---|
| `PCEPILFE` | BEA | 月、季调指数 | 环比百分数 |
| `CPIAUCSL` | BLS | 月、季调指数 | 环比百分数 |
| `PAYEMS` | BLS | 月、季调、千人 | 只保留就业水平 |
| `UNRATE` | BLS | 月、季调、百分数 | 无 |
| `DGS10` | Federal Reserve | 日、非季调、百分数 | 仅日频 |

## 请求、证据和断点

1. 使用 [series/vintagedates](https://fred.stlouisfed.org/docs/api/fred/series_vintagedates.html) 从上次核验版本日回看 0–366 天，最早为 `vintage_start`，上限为纽约当前日期。首次从指定版本日开始。按版本日逐次调用 [series/observations](https://fred.stlouisfed.org/docs/api/fred/series_observations.html)，实时起止均为该日，观察期从 `observation_start` 开始，使用 `output_type=1`、`units=lin` 和升序。每页 1–1,000 行，每批最多 100,000 项。观察期不能为空。出现 `.` 记录缺值，不能填零。已有观察期无故消失、日期倒序、部分页、页数漂移或未经批准的 ID 中止本轮。
2. 只连接固定官方 HTTPS 主机，不跟随重定向。每分钟 1–120 个请求，间隔按本次进程内所有尝试计。连接、超时、408、429 和暂时服务故障最多重试 0–5 次，采用指数退避及整数秒 `Retry-After` 的较大值。超过 300 秒或不明等待值时结束本轮。密钥或授权文件变化会停止后续请求。
3. 每次成功响应在来源私有缓存下 `fred/<任务摘要>/receipts` 保存带认证的参数、捕获 UTC 纳秒和原字节 SHA-256。仅 `retain_raw=true` 时按内容摘要将响应保存在同级 `responses`，不随分区同步。认证进度文件 `progress` 区分 `pending_vintage`、`fetched_vintage`、`verified_vintage` 和 `checkpoint`。完整抓取后才前移抓取游标，已核验水位须等到双副本提交成功。运行中断后使用原配置重跑。最小重取单位为一个版本日，续采按版本日排序。发现晚到前驱时，先固定其完整响应摘要，重算直到原核验水位的所有后继差分，再将修订合并提交。中途断页不会把前驱单独写成新的有效检查点。签名不匹配或副本有分歧时停止，按[恢复步骤](macro-history.md#验证与修复)处理。不能清除进度以跳过异常日。
4. 将同次修订按 `release_id` 聚合，期间独立保留。首次可见库存为 `archive_baseline`，后续增加、修订、缺值与恢复分别为 `new_period`、`revision`、`omitted`、`resumed`。重复值不制造新版本。指数水平 `level` 和 `derived_mom_percent` 采用不同口径。后者用同一版本相邻两个月的指数计算 `100 × (本月 − 上月) ÷ 上月`，34 位十进制有效数字，正中取偶。缺少任一指数或分母为零时无可用环比。公告表首报要求另有带公开时刻的原始证据，不能从上述序列倒推。
5. 归档行使用 `macro.v1`。日期级版本的 `available_ns` 采用纽约次日零点，`recorded_ns` 为本机首次暂存时刻。响应获取时刻和 API 请求记录放在独立回执中，避免重复下载改变原行。与 Drive 送达的完全相同的规范行共用第一次收录，冲突时整批隔离在发布之外。保留受控原包和受影响的版本摘要供人工复核。禁止通过修改旧值或切换来源消除冲突。

BLS 与 BEA 官方日历按来源和 UID 串联暂定、确认、改期、取消及恢复记录。按最新状态查询时，对同一 UID 只返回截至查询时点的最后一条可见记录。旧索引沿用同一读取规则，人工预测与实际观测仍相互独立。

### 无差分的版本与重试

每个版本日合并全部分页并校验观察期后，按完整的期间和值计算摘要，缺值也参与。暂存前在认证进度中固定 `pending_levels_sha256`。即使版本相对前一期没有变化，也在 `verified` 下保存独立的认证回执。再次抓取同一版本须匹配整表摘要。后发现的较早版本可以改变后续差分，但不能改写已核验的原始值或首次收录时间。

`verified_receipts` 指向最近核验日至此前 366 天（含两端）的回执，覆盖允许的最大回看期。旧进度首次升级时核对已有回执建立索引。调整回看天数不会删除签名证据。初次查询没有版本日时不推进进度。已核验版本从本次查询范围内消失、观察期为空、回执损坏或同日摘要不符时停止。先核对清单、分页、授权和来源证据，再用原配置恢复。

## 已复核预期的单快照交接

Web 的 `macro-candidates.v1` 仅作线索。获授权的复核人逐项核对原发布方、原文、许可、时间、期间、单位及口径后，按来源交付私有单快照 `macro-evidence.v1`。商业 API 后续也要通过同一受控边界。Finance 不主动向商业服务查询。以下只说明必需字段和可选项。

| 字段 | 说明 |
|---|---|
| `schema, source, license` | 固定版本与归档实际来源、许可 ID。使用真实数据提供方，不写搜索服务名 |
| `series, measure, period, release_id, snapshot_id` | 系列、口径、目标期、公告和原快照标识。同一来源、系列、口径、目标期、快照 ID 的内容不得在重传时改变 |
| `kind, method, value, unit` | 合格事前预测为 `forecast`，方法限定 `consensus, analyst_consensus, survey_consensus, market_consensus, estimate`。调查、模型及事后记录独立使用 `survey, nowcast, retrospective`。数值保留原十进制文本与单位。改期、撤回和缺失用 `schedule_moved, withdrawn, estimate_missing`，令值为 null |
| `publisher, source_ref, evidence_sha256` | 原发布方、无认证信息和查询参数的 HTTPS 稳定引用、已核实原始证据的小写 SHA-256 |
| `captured_ns, scheduled_ns` | 实际获取、计划发布时间。自带时区的原始时刻转换为 UTC 纳秒十进制字符串。可选 `published_ns` 是获证据支持的原文发布时间 |
| `reviewed, review_ref` | 必须显式为 true，附可追溯至获批复核记录的引用。搜索或模型输出无权自行确认 |
| `details` | 可选文本字典。改期须有 `previous_scheduled_ns`。可登记 `sample_size, basis, issuer, issuer_id, fiscal_period, currency, split_basis, eps_basis, cik, lei, isin, period_start, period_end` |

~~~sh
scripts/finance-macro --config "$CFG" --series "$ALIAS" import-evidence --archive "$PRIVATE/approved.json"
scripts/finance-macro --config "$CFG" --series "$ALIAS" publish --output "$PRIVATE/evidence-001.json"
~~~

第一步只暂存，第二步可交给独立异步发布。重传和修复参见[归档手册](macro-history.md)。错过的时间窗不得回填为事前观测。即使获准录入，意外值仍要求实际首报与预期同源、同口径、同单位、同目标期，并严格遵守真实发布时间和可见性。公示早于原计划的公告，晚到预期不会进入意外值。无预期时官方值与修订仍可独立发布。

## 研究投影和退订

将单个检查点的完整 `MacroArchive.read(..., latest=False)` 传给 `extract_macro_archive_records(events, audit=notes)`，其中 `notes` 是新建列表。核对并私下保存逐行回执。原始 `source, license, series, measure, unit` 加类别、标的组成 `series_id` 的摘要输入。`event_id` 由规范行摘要生成，可用回执追溯 `release_id` 和期间。`revision_seq` 在该检查点的系列、期间内按可得时刻从 1 编号，每次修订独立保留。不同前缀的顺序号不可拼接。已发布行映射为 `release_ts_ns=first_available_ts_ns=available_ns`。若原始捕获证据另有更早的公开时间，以 `published_ns` 作为发布时刻。`recorded_ts_ns` 始终来自首次收录。

研究投影只接收实际观测。已复核预期的撤回即使另有公开时刻，也只会中断预期，不能清除已发布的实际值。日期精度、公告时刻未知、不等号或非点值、无标的盈利记录及不支持的类别均保留归档证据并写入投影限制，不向研究表填入猜测的发布时间或精确值。省略 `audit` 时遇到限制直接失败。每次研究发布须连同已批准的用途和检查点记录绑定。许可撤回时先禁用来源，按回执中的来源、许可、检查点和行摘要定位并停用受影响的回放绑定。按具体条款另行处置原件、响应缓存、备份和衍生物，保留合规处置记录。此命令不会自行销毁已归档的历史。

## 离线验证与回滚

在源码树外的临时目录运行合成测试，见 [HTTP 替身、复核与故障](../tests/test_macro_collection.py) 和 [归档投影](../tests/test_macro_archive_projection.py)。从仓库根执行以下命令。

~~~sh
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_macro*.py'
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_fred_vintages.py'
~~~

真实版本日范围、目标期覆盖、来源单位与基期、限流、许可和双副本故障域须在获权环境复核。回滚时停止采集调度，设置 `enabled=false`，确认待提交批次已核验。保留认证水位和检查点，按许可将手工包继续交给原导入流程。旧客户端未识别预期撤回语义，涉及此类历史的研究查询须保持停用直至恢复兼容版本。
