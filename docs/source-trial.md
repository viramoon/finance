# 商业预期样本的离线验收

[归档与回放](macro-history.md) · [预期证据交接](macro-collection.md) · [决策记录](adr/ADR-0264-source-trial.md)

`scripts/finance-source-trial` 一次评估一个已获权来源，在本机核对固定检查点。没有网络请求、购买、续费、定时器或跨源意外值计算。当前只做过合成样本验收，尚未验证真实账户、套餐可用性和生产覆盖。

## 先核产品和权利

以下是候选产品的核查问题。按采购时合同、账户回执和实际样本复核，不以历史日历长度推断公告前版本覆盖。

| 候选产品 | 核验重点 |
| --- | --- |
| [FMP Starter](https://site.financialmodelingprep.com/pricing-plans) | 逐端点确认经济及财报日历的一年历史限制、宏观预期是否提供、EPS 口径和更新频率。核对[条款 §6.4](https://site.financialmodelingprep.com/terms-of-service)、替代订阅数据库限制和到期删除例外。 |
| [Finnhub Economic-1](https://finnhub.io/pricing-economic-data-api) | 分别核对经济日历和按市场另购的 [Estimate-1](https://finnhub.io/pricing-stock-estimates)，复核季度收费与公告前版本。按[条款](https://finnhub.io/terms-of-service)确认终止订阅后的删除范围。 |
| [EODHD Fundamentals](https://eodhd.com/pricing) | 检查经济日历起始、可空的 estimate、调查口径和财报 EPS 的版本。复核[个人用途条款](https://eodhd.com/financial-apis/terms-conditions)、备份、托管和退订后留存。 |
| [Trading Economics](https://tradingeconomics.com/api/pricing.aspx) | 单独确认 Enterprise 日历、流式与[时点数据](https://docs.tradingeconomics.com/economic_calendar/point-in-time/)权限、精度、历史起点和留存。区分调查 Forecast 和厂商模型 TEForecast。 |

在写入任何试验数据前逐项确认本机保存、程序化非展示计算、异地备份、研究快照、托管和退订后留存或删除义务。未确认的用途关闭。未取得双副本授权时，禁止为验收把数据送入归档或 Drive。已有归档仍须通过原有许可和有效期检查，验收清单不能扩大权限。报告中的复核结果也不会开启上传、研究或托管。

## 准备独立样本

1. 用独立审核的公告记录确定事件清单，包含缺失事件。分别选核心 PCE、CPI、非农、利率决议和若干公司的财报。每个所选系列、指标及发行人至少需要两个不同观测期、发布标识和实际发布时间。只试一类产品时可提交该类，其他组的零样本不代表已验收。对照候选产品时保持相同样本和口径。
2. 在已获权的本机按[交接流程](macro-collection.md)复核、导入 `macro-evidence.v1` 并独立发布。不要把模型、调查、事后回填、撤回或缺值改写成一致预期。原始缺值用 `estimate_missing` 和空值记录，禁止用供应商的默认零意外值代替。改期沿用稳定 `release_id`，以 `schedule_moved` 记录前后时刻。
3. 每次复核保留独立 `snapshot_id`、证据摘要和审核引用。已提供的供应商快照版本、原始时区、样本数可放在 `details.snapshot_version`、`details.source_tz`、`details.sample_size`。均为字符串，时区用 IANA 名称，样本数为正整数。缺失保持未知，不能从捕获时区推定来源时区。
4. 将以下 `source-trial.v1` 示例替换为实际批准的私有 JSON，最大 1 MiB。时间均为 UTC 纳秒十进制字符串。原计划为 `scheduled_ns`，独立确认的实际发布为 `released_ns`。清单不接收实际值。各摘要填对应原始证据的 64 位小写 SHA-256。合同到期不得晚于归档授权，截止时刻不得晚于当前时刻。费用按月、币种为 USD 或 EUR，维护工时也按月，均使用非负精确十进制字符串。

~~~json
{
  "schema":"source-trial.v1",
  "source":"example",
  "license":"synthetic",
  "expires_ns":"1893456000000000000",
  "checkpoint":"<已核验的归档检查点>",
  "cutoff_ns":"1743465600000000000",
  "reviewed":true,
  "terms_sha256":"<合同核对凭证摘要>",
  "rights":{
    "local_storage":true,
    "non_display":true,
    "remote_backup":true,
    "research_snapshot":false,
    "hosted":false,
    "post_subscription":"delete"
  },
  "monthly_cost":"10.00",
  "currency":"USD",
  "monthly_hours":"2.75",
  "events":[
    {
      "group":"core_pce","series":"PCEPILFE","measure":"mom","unit":"percent",
      "period":"2025-01","release_id":"example-01","method":"survey_consensus",
      "basis":{"basis":"seasonally_adjusted"},
      "scheduled_ns":"1740749400000000000","released_ns":"1740749400000000000",
      "evidence_sha256":"<第一期实际发布时间证据摘要>"
    },
    {
      "group":"core_pce","series":"PCEPILFE","measure":"mom","unit":"percent",
      "period":"2025-02","release_id":"example-02","method":"survey_consensus",
      "basis":{"basis":"seasonally_adjusted"},
      "scheduled_ns":"1743165000000000000","released_ns":"1743165000000000000",
      "evidence_sha256":"<第二期实际发布时间证据摘要>"
    }
  ]
}
~~~

`local_storage` 和 `non_display` 必须明确为真。其他布尔项缺省为假。`post_subscription` 可填 `retain`、`delete` 或 `unknown`，缺省为 `unknown`，不构成留存授权。各清单的复核人负责实际凭据、费用、许可真实性及到期处置。以报告中的许可、检查点和各行 `batch` 追踪受影响的归档批次。

`group` 支持 `core_pce`、`cpi`、`payrolls`、`policy_rate`、`eps`。期望方法可为 `survey_consensus`、`analyst_consensus`、`market_consensus`、`consensus` 或 `estimate`。每次要求完全匹配。宏观 `basis` 对象标明口径，例如季调环比。EPS 对象须填 `issuer`、`issuer_id`、`fiscal_period`、`currency`、`eps_basis`、`split_basis`，财期和 `period` 一致。对应字段须与预期快照的 `details` 相符。

## 执行与解释

按[源码构建](build.md)准备 `FINANCE_PYTHON`。输入、输出均使用仓库外私有绝对路径。父目录 0700，文件 0600。报告必须是新文件，不能放进缓存或副本目录。

~~~sh
scripts/finance-source-trial --config "$CONFIG" --series "$ALIAS" \
  --review "$REVIEW" --output "$NEW_REPORT"
~~~

成功只向标准输出写状态及报告摘要。固定输入字节与归档检查点，改用新输出路径重跑即可比对摘要。失败先核对权限、有效期、清单及本机已认证检查点。工具不会从远端恢复、接管未发布批次或改写缓存。

- `sample_size` 包括没有合格快照的事件。用 `captured_before_release` 和 `recorded_before_release` 分别除以样本数。前者要求实际发布前已捕获，后者另需当时已经在本机收录。边界等时不计入。各类分子和分母单列于 `by_group`，分母为零时不计算比例。
- 仅使用检查点内截至 `cutoff_ns` 已收录的记录。逐条判断发布前最后可见快照。撤回、缺值或改期会中断旧预测；需要同口径新快照才能恢复。独立保留未通过的口径、单位、证据冲突和事后到达记录。相同供应商版本或证据摘要出现冲突时核查原文和审核回执。
- `history` 保留每次快照的行摘要、版本、证据和时点。捕获减供应商发布为 `delivery_delay_ns`，发布时间未知时留空。收录减捕获为 `recording_delay_ns`。实际发布减捕获为 `capture_lead_ns`。报告不含预期值、实际值或意外值。比较覆盖、改期、有效修订、实际延迟、月费、维护工时和复验结果后，另行审批是否试订。

离线验证使用 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_source_trial.py`。
