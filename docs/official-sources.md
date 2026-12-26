# 官方日程、经济数据与法定财报

[来源扩展决定](adr/ADR-0257-official-feeds.md) · [宏观归档](macro-history.md) · [版本和预期](macro-collection.md)

## 运行单个获准来源

先核对使用、留存、备份、衍生和展示权限，按归档手册将一个来源登记到仓库外的私有 `macro-config.v1`。下例别名为 `labor`，来源为 `bls`。将单独的 feed 配置保存在 0700 目录中的 0600 实体文件。文件中的 `license` 必须与对应别名的许可 ID 一致，来源、权限、有效期和配置在每次请求前后核对。示例保持关闭。

~~~json
{"enabled":false,"source":"bls","license":"approved-labor","series":["CUSR0000SA0","CES0000000001","LNS14000000"],"years":2}
~~~

仅为实际获权且已核验的主机填入所需的 `key`。BLS 注册密钥可选，BEA 用户标识必填。禁止将密钥、SEC 联系方式、含密钥的请求地址或返回正文放入命令、日志、研究包或示例。禁用重定向，单次请求超时 25 秒，上限 32 MiB。单次运行没有自动网络重试。脱敏失败交给独立调度任务处理。核定注册到期日、每日请求数、限速、来源停更和单位漂移，按来源设置更严格的调度限额。SEC 每轮有两次请求，跨多个 CIK 还须由主机统筹总速率。

~~~sh
scripts/finance-official --config "$ARCHIVE" --series labor --settings "$FEED" --stage-only
scripts/finance-macro --config "$ARCHIVE" --series labor resume
scripts/finance-macro --config "$ARCHIVE" --series labor verify
~~~

`--stage-only` 写本机收件和首次收录时间。出现 `pending` 时继续核验既有批次。未指定该选项时，本次命令会一并尝试发布。两份存储读回成功后研究端才能看到新版本。相同内容再次取得返回 `unchanged`。检查回执中的来源、首收时间、单位、事件类型、响应摘要和双副本检查点。记录每次有变化的证据摘要，不持久化原始 HTTP 响应。拒绝不完整报文、格式不符和同批同键冲突。缺值符号按来源保留，不能补零。

## 来源与字段

所有来源都须显式设置 `source`、`license` 和 `enabled`。命令仅使用下表列出的官方端点。表中补充字段属于 feed 配置。

| 来源 | 端点与补充字段 | 证据边界 |
| --- | --- | --- |
| `bls-calendar`、`bea-calendar` | [BLS ICS](https://www.bls.gov/schedule/news_release/bls.ics)、[BEA ICS](https://www.bea.gov/news/schedule/ics/online-calendar-subscription.ics) | UID 固定事件，UTC 或明示美东时区的 DTSTART 转为 scheduled_ns。捕获、改期与取消分别记为 capture、schedule_moved 和 withdrawn。无时区、夏令时歧义或截断时拒绝。 |
| `bls` | [v2 时间序列](https://www.bls.gov/developers/api_faqs.htm)，`series` 为上例子集或增加未季调 CPI `CUUR0000SA0`，`years` 取 1 至 10，覆盖当前年度在内的回看期 | CPI 指数、非农就业水平（千人）、失业率（百分比）分开，保留季调和原值。跳过年度平均 M13。就业水平不能当作月增量。 |
| `bea` | [NIPA](https://apps.bea.gov/api/signup/)，`table` 取 T10101、T10105、T20100、T20600、T20304 或 T20305，`line` 为行号文本。GDP 查询季度，其他表查询月度，含当年和前一年 | 保留 SeriesCode、TimePeriod、表行、METRIC_NAME、UNIT_MULT、原值及行描述。季度年化率、水平、指数及自行计算的增长率独立。 |
| `fomc-calendar`、`fomc` | [会议页](https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm)和[货币政策 RSS](https://www.federalreserve.gov/feeds/press_monetary.xml) | 会议只登记日期和原日期范围。带明确发布时间的文件按官方链接去重，区分声明、执行材料、纪要和预测。无法识别的标题保留为 release，表格内容与生效时刻需另行复核。 |
| `sec` | [EDGAR](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)，`cik` 为十位文本，`contact` 为合规的机构名和联系邮箱 | 仅交叉匹配 Submissions.recent 的精确接收时刻与 Company Facts 的 10-K、10-Q 及对应 /A。分开基本与稀释 EPS，保留申报号、会计期间、申报日、表单、USD/shares 和更正记录。接收时刻不能替代企业最早公告时间。旧申报文件、其他准则与调整后 EPS 不在此范围。 |
| `spf`、`nyfed`、`cleveland` | [费城联储](https://www.philadelphiafed.org/)、[纽约联储](https://www.newyorkfed.org/)、[克利夫兰联储](https://www.clevelandfed.org/)的获准 CSV。指定站内绝对 `path`、`series`、`unit` 以及 `columns` 字典，将 period、value、formed、published 映射到文件列名 | 仅支持带时区的形成或问卷截止时刻和公开时刻。按预测目标期保留调查或模型预测。只有日期、仅发布工作簿或缺少许可时保持关闭，等待复核。 |

同一 UID 从暂定变为确认时保留两次日程证据。只有计划时刻变化才登记改期和原计划时刻。取消单独记录为撤回。

BLS 和 BEA 返回的是查询时的表格。相同观测期发生变化时保留旧值，同次抓取的观测共用批次。初次捕获不推断为首报。若要得到公告表首报，另按原始新闻稿核对发布时间与口径，再走获准的受控收件。已错过的预期保持缺失，跨来源不直接相减。

## 验收与回退

在隔离环境运行 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_official_macro.py`。测试只提供合成响应，覆盖日期、改期、取消、精确金额、重述、停权、截断、重放和断点发布。上线前还需核实官方接口、实际表号行号、文件格式、时区、注册有效期、站点条款和故障域。某来源不可用时只停用该来源。回退时先关闭调度和 feed 开关，核对或保留待发布批次、历史检查点和首次收录凭据，再恢复兼容的手工包路径。撤权后按许可处理副本与派生物。
