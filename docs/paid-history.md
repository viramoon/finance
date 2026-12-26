# Databento 付费历史补数

[决策记录](adr/ADR-0258-paid-history.md) · [本机历史与副本](history-archive.md) · [源码构建](build.md)

这是独立的人工任务。只有 `scripts/finance-paid-history quote` 和 `download` 可以发出历史请求。普通读取、回测、页面、优先级调整、实时订阅、IBKR 执行和历史归档均没有调用入口。未配置时无外部请求。

## 启用前验收

当前验证仅使用合成响应。获权主机的操作人须另行确认以下项目，验收前保持关闭。

1. 以供应商确认的账户核对密钥归属、历史费率、税费及平台预算限制。分别确认报价、付费历史、本地存储、保留或删除、备份、衍生用途。实时权限不能代替历史权限。核对 [metadata.get_cost](https://databento.com/docs/api-historical/metadata/metadata-get-cost) 与 [timeseries.get_range](https://databento.com/docs/api-historical/timeseries/timeseries-get-range) 当前参数、响应格式及计价单位。接口在客户端报价和实际扣费之间没有原子锁价保证，必须另设供应商侧限额或取得等效保障。
2. 取得单个季度月 ES 或 NQ 的实际定义，审核原始代码、到期、挂牌区间、乘数、最小跳动、交易所日历与夜盘。逐一校验允许的 schema。只按单个合约、单个连续缺口估价。连续合约、价差、指数、VX、无定义的推测代码和未来区间不可用。
3. 单主机、单一账本、同一操作账户。使用 Linux 本地持久磁盘并验证文件锁、原子发布、目录同步、空间和恢复演练。仓库外用绝对路径，私有目录 0700、文件 0600，不接受符号链接。JSON 和证明文件各不超过 1 MiB。账本、来源证据和对账材料一起按许可保护。不得建立第二套账本绕过未决请求。

## 清点与计划

用已核验的导出制作 `$C/scope.json`。时间均为整数 UTC 纳秒，左闭右开。示例均为合成输入，过期日期、占位标识和散列须按实际审核替换。

~~~json
{"dataset":"GLBX.MDP3","symbol":"ESZ5","contract_month":"2025-12","schema":"ohlcv-1m","start_ns":1762182000000000000,"end_ns":1762182600000000000}
~~~

支持 `ohlcv-1m`、`trades`、`mbp-1`、`definition`、`statistics`。原始代码采用季度月字母与一位或两位年份，用 `contract_month` 和时间范围防止跨年代误配。报价直接传递经核对的原码。以分钟终点标记的回放输入必须先按对应交易时段转为供应商的起始时间范围。

分别查阅获权研究快照、已验收历史副本和本机清单，生成 `$C/snapshot.json`、`$C/replica.json`、`$C/local.json`。每份报告对应不同来源。附上相应清点凭证，包含许可版本、合约定义、检查点、校验结果和可交易窗口。将原始凭证保存为同目录下的 `<proof_sha256>.proof`。没有归档也须有经核验的空清单。人工复核负责验证凭证的真实性和语义，程序核对文件摘要、报告身份、许可标识、时效及区间。未经核验、权限不明、分区离线或检查点不可确认时停止。

~~~json
{
  "format":"paid-coverage.v1",
  "source":"snapshot",
  "scope":{"dataset":"GLBX.MDP3","symbol":"ESZ5","contract_month":"2025-12","schema":"ohlcv-1m","start_ns":1762182000000000000,"end_ns":1762182600000000000},
  "license_id":"synthetic-history",
  "reviewed":true,
  "checked_ns":1762182660000000000,
  "expires_ns":1762186260000000000,
  "proof_sha256":"<该来源独立清点凭证的 SHA-256>",
  "segments":[[1762182000000000000,1762182600000000000,"missing"]]
}
~~~

`segments` 须按时间无重叠、无遗漏地覆盖整个请求。每段标明已覆盖 `covered`、非交易区间 `closed` 或确实缺失 `missing`。只取三方均明确缺失的交集，绝不把空响应推断为缺失。报告从检查起最多有效 24 小时。计划不读密钥，不接触供应商。空计划即终止。每个 `gaps` 键为一项独立的 `gap_id`。

~~~sh
scripts/finance-paid-history plan --coverage "$C"
~~~

## 估价与单次授权

首次初始化仅运行一次，`$L` 为尚不存在的私有账本路径，父目录须已建好。单独保管返回的随机 `ledger_id` 和后续最新账本备份。指定项目 Python 的环境变量为 `FINANCE_PYTHON`。

~~~sh
scripts/finance-paid-history init --ledger "$L"
~~~

`$K` 仅保存密钥原文，可带一个末尾换行。禁止把密钥放在命令参数、日志、仓库或环境变量中。将剔除末尾换行后的 SHA-256、账户别名、许可和单笔美元上限绑定到 `$G` 私有授权文件。账户别名及许可标识只用小写字母、数字、点、连字符和下划线，以字母数字开头，最长 64 字符。示例保持禁用。

~~~json
{
  "format":"paid-grant.v1",
  "ledger_id":"<初始化返回的标识>",
  "enabled":false,
  "account":"synthetic-alias",
  "license_id":"synthetic-history",
  "credential_sha256":"<密钥摘要>",
  "expires_ns":1762186260000000000,
  "rights":["estimate","record_local","paid_history"],
  "ceiling_usd":"1.00"
}
~~~

只有 `estimate` 权限时可在明确启用后估价。下载还需 `record_local` 和 `paid_history`。授权内容发生变动须重新估价。确认有真实缺口且授权估价后执行以下命令。

~~~sh
scripts/finance-paid-history quote --ledger "$L" --coverage "$C" --grant "$G" --credential "$K" --gap-id "$GAP"
~~~

操作人核对返回的完整请求、美元报价、上限和失效时间。单独复核付款后才可形成 `$A`，不得从估价输出自动生成批准文件。示例中的 `quote_id` 绑定账本、账户、凭据、许可、精确合约、schema、范围、三份清点结果与本次估价回执。即使为零报价也须批准。金额均使用非负十进制字符串，最多 16 位小数。授权上限不得低于报价，不得高于账户单笔上限。有效期不得超过报价后 15 分钟。

~~~json
{"format":"paid-approval.v1","action":"DOWNLOAD_ONCE","quote_id":"<复核通过的报价摘要>","maximum_usd":"0.30","expires_ns":1762182960000000000}
~~~

仅在独立审批完成后执行一次。再次核价有变化时停止并重新审批。网络请求直连固定 HTTPS 主机，不跟随重定向，不自动重试。发出可能计费的调用前先将意图、授权及复核估价同步到磁盘。

~~~sh
scripts/finance-paid-history download --ledger "$L" --coverage "$C" --grant "$G" --credential "$K" --quote-id "$QUOTE" --approval "$A"
scripts/finance-paid-history status --ledger "$L"
~~~

## 隔离、对账与回退

- `estimate-*` 及 `cost-*` 记录估价请求和金额回执，`quote-*` 固定可审核报价。只有报价没有下载意图时未调用下载接口。
- 已产生 `attempt-*` 且无可信 `result-*` 时，状态为 `unknown`。超时、进程终止、存储异常、错误响应和交付身份不符均可能导致这种状态。禁止自动重试、拆成重叠请求或更换别名重下。价格复核通过后到请求发出前的中断也按未知处理。
- `received` 表示已下载至 `quarantine-<quote_id>.dbn`，核对了 DBN v2/v3 元数据、首条记录长度、请求身份并记录字节数和摘要。仍须独立复核交付完整性、扣费、逐条合约、精度、日历和许可。此步骤不发布任何行情，也不更新回放水位。
- 对未知结果，人工查阅供应商账单、请求历史及支持回复。取得按账户和区间明确对应的证明后，在凭证旁保存 `$R` 对账 JSON。凭证名使用 `<proof_sha256>.proof`。若已扣费使用 `charged` 和实际金额，并走供应商恢复流程，禁止再购。只有明确未收费且未交付才允许填 `no_charge` 和零金额。未收到确认应继续等待。

~~~json
{"format":"paid-reconciliation.v1","quote_id":"<未决的报价摘要>","account":"synthetic-alias","reviewed":true,"reviewed_ns":1762183260000000000,"outcome":"no_charge","actual_usd":"0","proof_sha256":"<供应商对账证据摘要>"}
~~~

~~~sh
scripts/finance-paid-history reconcile --ledger "$L" --receipt "$R"
~~~

对账仅写入结果。确认未收费后仍须再次清点、重新估价和明确授权。回退时禁用授权并收回密钥，保留账本、隔离件及证明，按许可处理。磁盘损坏、最新性不明或主机丢失时先停用，核对外部备份和账单后整体恢复，不能用空账本或旧快照重跑。

离线验证使用 `PYTHONPATH=python python -B -m unittest discover -s tests -p test_paid_history.py`。测试通过依赖注入和模拟 HTTPS 响应完成，无真实凭据、真实计费、生产发布或交易验收。
