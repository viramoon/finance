# 历史研究卡、时点输入与独立回执

从 [模块地图](agent-map.md) 或 [部署协议](distributed-research.md) 进入。版本决策见 [ADR-0203](adr/ADR-0203-study-evidence.md)，统计边界见 [数学索引](math-index.md)。以下接口供离线研究，不接账户或下单端。默认不调度、不取私有数据。

## 在新目录内复算一份事件报告

仓库根使用锁定的 Python 3.12 和已构建的 `finance-api`。以下 Bash 例子使用本地合成传输，五个目录权限仅当前用户可见。只有这个例子允许相同 OS 身份模拟多个角色。

```bash
set -eu
umask 077
export PYTHONPATH="$PWD/python"
run_study() { python -B -S -m fertile_finance.runtime.research.distributed "$@"; }
area=$(mktemp -d)
mkdir "$area/registry" "$area/vault"
run_study example --template event-surprise-v1 > "$area/document"
finance-api research preview "$area/registry" < "$area/document" > "$area/preview"
finance-api research register "$area/registry" < "$area/document" > "$area/entry"
digest=$(python -c 'import json,sys;print(json.load(sys.stdin)["plan"]["digest"])' < "$area/entry")
fixture=(--fixture "$area/share" --request "$digest")
run_study sync "${fixture[@]}" --registry "$area/registry" --root "$area/publisher"
run_study worker "${fixture[@]}" --phase candidate --steps 4 --root "$area/compute"
run_study worker "${fixture[@]}" --phase holdout --source "$area/vault" --root "$area/evaluator"
run_study sync "${fixture[@]}" --registry "$area/registry" --root "$area/evaluator" \
  --source "$area/vault" --verify --verify-existing
finance-api research list "$area/registry" > "$area/index"
python - "$area" <<'PY'
from hashlib import sha256
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
item, = json.loads((root / "index").read_text())["items"]
p = item["progress"]
assert (p["status"], p["verdict"]) == ("complete", "simulation")
data = (root / "evaluator" / ("report-" + p["report"] + ".json")).read_bytes()
assert sha256(data).hexdigest() == p["report"]
report = json.loads(data)
assert report["request"] == item["plan"]["digest"]
assert report["plan"]["runner"] == p["event_finding"]["code_sha256"]
assert report["schema"] == "event-evidence.v1"
print(report["schema"], p["event_finding"]["evaluated"])
PY
```

`registry` 是收件箱的**父目录**。请保留整个临时目录直至复核。换模板时重新执行完整示例，使用全新目录。`example --template event-surprise-v1 --expires-at 4102444800` 的规范内文摘要为 `6be7a11f06a10a6b68b02c491955e67132c989d2d5d78a77f6ba2e3e1cca4f28`。改变一个纳秒应得到另一个摘要。盘中和到期合成示例只取 2023 年完整 XNYS 交易日，跳过休市和提前收盘，固定日历由锁定环境的测试核对。真实投影始终读取实际交易日历。重复键、未知参数、浮点、非规范纳秒和路径均须拒绝。过期的声明不能登记或领任务。

## 从资料到实证

1. 阅读服务保存版本化卡片、原文段落、表格区域和私有标识。登记前审核假设、反例、基线、许可、样本、冻结切分与缺失分区。保留有向关系 `(research_id, card_digest) → (version, request) → snapshot → study / holdout → selection → receipt → report`。回查时按摘要和修订定位，不能使用同名最新项代替旧证据。来源许可、阅读许可、派生授权、研究授权、发布许可、交易批准相互独立。
2. `research.v2` 仍使用 `daily-ridge-v1`、原始字节和工作包。`research.v3` 复用 19 个已有声明字段，新增下表 11 项。`snapshot` 为 `synthetic` 或已编译计划的 SHA-256。`example` 输出含 `content` 的外层 JSON，`project` 和 `review-input` 要求**内层** ASCII 排序紧凑 JSON 文件，无换行。保留未经解析的编辑文本，先预览差异，再用本人确认的同一文本登记。浏览器不能授予本地读取权。
3. `template` 和 `category` 必须匹配。`method`、整数种子、成本、候选集合、试验数、批宽、切分和全部作用域参与设计摘要。`EvidencePlan` 额外绑定投影字节、许可、分片索引、源检查点、工作包和各段日期。`experiment` 再绑定选择与计算输入。`v3-release-` 单独发现，旧节点只接原日线任务。新节点仅执行本机版本白名单里的 CPU 代码，`data_local` 必须已有所有开发片。`exclusive` 缺少全局所有权证明时阻塞。
4. 关联真实报告不改变阅读卡的历史状态。待数据的研究保留原结论、未结算和缺失原因。资料复述、等式核账、独立复算、反证和人工通过分别记录。实验替身永远显示 `simulation`。不从历史表导出可执行程序。

|字段|边界|
|---|---|
|`card_digest`|私有版本的 SHA-256，生产来源须在受保护清单中能反查。合成例用模板派生的样本摘要|
|`category`、`verification`|按下表选择，核实级别只允许 `historical` 或 `verified`。宏观、财报和新闻强制后者，候选日历不能进入|
|`source_id`、`instrument`|匿名来源和事前固定的单标的映射。版本、发行人身份及许可留在受控凭据与投影，不传真实账户或文件路径|
|`visibility`、`as_of_ns`、`timezone`|`public` 依据有证据的首次可见时刻，`recorded` 还要求当时已收录。全局截止不得晚于声明到期且真实数据不得来自未来。时区固定 UTC|
|`window_ns`、`latency_ns`|正窗口最多 366 日，延迟最多一日。UTC 纳秒均为无领先零十进制文本，范围 0 至有符号 64 位上限。可交易入场最早比信号晚 1 ns|
|`baseline`|默认 `matched-direction-v1`，区间预测可选 `equal-width-v1`，回撤概率可选 `matched-probability-v1`。配对比较必须同目标、同已知信息、同结算|

## 投影字典

按 `(decision_ns, ref)` 严格递增写规范 JSONL，每行含末尾换行最多 64 KiB。每条都含 `ref`（原件定位及版本的 SHA-256）、`source_id`、`instrument`、`available_ns`、`recorded_ns`、`decision_ns`、`through_ns`、`settled_ns`、`benchmark`（事前冻结的方向整数 -1 或 1）和 `observation`。所有时刻以十进制文本保存，费用用基点文本，价格与概率为非负十进制字符串。普通量最多 18 位整数、16 位小数，宏观原值按来源另行保真。原文、链接、账户、路径不能进入投影。

决策输入必须已可见，`decision_ns < through_ns ≤ settled_ns`。训练与验证各按 UTC 决策日期数切分，每段标签最晚至下段首个 UTC 日前一纳秒。留出可在最后一个决策日后结算，但不得超过 `as_of_ns`。跨段标签应清除并按缺口登记。显式空缺只准 `{"gap":"unsettled"}` 这类单字段结构，其他枚举为 `unscored`、`missing_partition`、`withdrawn`、`insufficient_evidence`、`untradable`。不得携带尚未结算的目标值。不得把空缺视作输或零收益。

|模板与类别|`observation` 的精确组成|实际可回答的问题及限制|
|---|---|---|
|`prediction-audit-v1` / `prediction`|`origin,posted_ns,revised_ns` 加 `low,high,center,center_ns,close`。方向模式改用 `prediction,outcome`|原帖 `original` 和重建 `reconstruction` 分组。自报 `self_report` 不计入。发帖、修订、可见、决策依次不减。等宽基准的中点至迟在决策时可得。若收盘价到中点的距离乘二不超过原区间宽度，基准命中。按来源比较命中率与基准，不推算交易盈亏|
|`drawdown-audit-v1` / `drawdown`|同样的来源三项，加 `spot,peak,probability,reference,outcome`。方向模式把两种概率替换为 `prediction`|按现值相对当时历史峰值的回撤分组。浅档不足 5%，中档从 5% 到不足 10%，深档从 10% 起。概率模式比较同一二元目标的两份事前概率。原研究使用的扩展窗、资格筛选与分桶算法仍需从来源逐项重建核账。模板不从汇总表反推出训练样本|
|`expiry-pricing-v1` / `expiry`|`spot,strike,iv,rate,bid,ask,size,tick,right,quote_ns,expiry_ns,settlement`。`right` 为 `call` 或 `put`|指数欧式单腿、同日常规收盘到期。以 ask 买入，验证 IV 价格包络、最小价位及整数可用量。短腿、多腿同步深度、冲击和净信用须另有逐腿证据。仅有汇总时保留待数据|
|`intraday-direction-v1` / `intraday`|`prediction,entry_ns,entry,exit,session_close_ns`|严格半小时，入场满足延迟，分美东时段。投影端从锁定 XNYS 取实际开收市，包括提前收市。跨段、重叠与延迟缺口单列|
|`event-surprise-v1` / `macro` 或 `earnings`|`events,marks`。价格点只有 `ts_ns,price`。事件含 `macro.v1` 和本次归档注记|同源同序列、单位、期间和口径。只比事前快照与已核实的首报。调查、事后共识、SEC 接收、不同拆股口径不足以建立这对证据|
|`decision-window-v1` / `macro`|`events,marks`。同一利率序列在该时刻共同公布的决定和每个指标严格在公布前可见的最近观测|仅核对利率决定。上调对应 -1，下调对应 +1。同批指标方向须一致。无变化、非点值、单位或前值不符、缺报均不入有效样本。不能解释为公告意外值|
|`news-window-v1` / `news`|`prediction,entry_ns,entry,exit,event`|消息的目标、核验、修订、撤回和可见性随记录核查，内容正文不进入分发。信号由事前固定的获准方法提供，不执行文本或新闻脚本|

单独的 `prediction` 方向为 -1 或 1，`outcome` 允许 0 表示无方向，概率的 `outcome` 必须为 0 或 1。研究员须提供可核对的原始时间、当时基准和报价，不可把今天的选择回填进早期记录。`train`、`validation` 的日期间允许为最长标签留出空档。用经过核准的交易带证明可成交性，普通收盘序列不能冒充当时买卖盘。

## 有许可的本地编译

```mermaid
sequenceDiagram
    participant I as 离线输入审核
    participant A as 两份历史归档
    participant P as 开发发布者
    participant W as 研究节点
    participant H as 唯一评价者
    I->>A: 固定检查点、来源、可见时点
    A-->>I: 决策时已经可见的版本
    I->>P: 仅开发分区与计划
    I->>H: 单独保管留出
    P->>W: 先发布分片索引的依赖，再交清单
    W-->>H: 开发候选回执与冻结
    H->>H: 全量 CPU 复算，登记揭示，计算留出
    H-->>P: 复核已有最终回执，回写相同修订
```

在获批的本机输入边界运行以下命令。`run_private_study` 使用有日历和 Parquet 的锁定环境。所有路径为私有绝对路径，目录 0700，文件 0600。`SPEC` 是已审核的内层声明，暂将 `snapshot` 填为 64 个零。只有投影完成后返回的内容才可提交。

```bash
run_private_study() { python -B -m fertile_finance.runtime.research.distributed "$@"; }
run_private_study macro-input --spec "$SPEC" --tape "$TAPE" --tape-sha256 "$TAPE_HASH" \
  --config "$ARCHIVE" --checkpoint "$CHECKPOINT" --output "$RECORDS"
run_private_study review-input --spec "$SPEC" --records "$RECORDS" --input-sha256 "$INPUT_HASH"
run_private_study project --spec "$SPEC" --records "$RECORDS" --approval "$PROJECTION_GRANT" \
  --source "$DEV_VAULT" --holdout-source "$FINAL_VAULT" > "$BOUND"
python -c 'import json,sys;print(json.dumps({"content":json.load(sys.stdin)["content"]}))' \
  < "$BOUND" > "$DOCUMENT"
finance-api research preview "$REGISTRY" < "$DOCUMENT"
```

- 仅宏观、新闻、财报使用首行。先按 [宏观归档](macro-history.md) 审核和发布，分开种子校验和已提交检查点。交易带行含通用字段，去掉 `available_ns,recorded_ns`，增加 `series,measure,period,event_sha256`，并从 `observation` 去掉 `event` 或 `events`。工具从双副本核实该时点的公告与历史版本，输出到全新文件。`TAPE_HASH` 及 `INPUT_HASH` 必须分别与已复核的带和结果文件一致。新回填不能换入旧报告。同一决策纳秒的指标使用已审核的原始 `ref` 作为稳定次序，首报摘要与检查点保存在事件内，不能用新摘要重排样本。
- 投影只接受 [分发字段白名单](../python/fertile_finance/domain/event_disclosure.py) 中的事件维度与核验字段。使用短标识表示序列、指标、期间、公告、发行人及口径。新闻的 `source_ref` 只发送来源引用的 SHA-256。归档保留获准的原行。离线联接去除新闻正文、标题和额外说明时，`details.archive_sha256` 保留原行摘要，`row_sha256` 另核算实际交付内容。直接提交含自由文本、路径或未摘要来源引用的投影会被拒绝。财报按首报和身份核定类别，事前行保留 `forecast_snapshot`，比较前须核对同一发行人、财期、币种、拆股和每股口径。
- 政策决定每个公布时点只给一条市场带记录。`event_sha256` 指向其中一个已公布决定。编译器从整个获准序列中找出同一时刻的所有指标及对应前值，不能择取利率走廊的一侧。只接受本次和上次均为 `decision` 且有 `published` 证据的点值。利率单位保持原始文本，配对时完全一致，不换算百分数和基点。预先审核该序列确实表示利率。按 `recorded` 模式，新收录的历史不能充当当时已知的前值。新闻在可见时刻按稳定事件身份应用更正和撤回，即使观测期间发生变更。
- `review-input` 只校验格式、文件身份和输入摘要并报告设计摘要、观察数、期限。它不会授予权利。人工复核内容和授权后，单独提供紧凑规范 `projection-grant.v1`，严格包含 `schema,design,input_sha256,license_digest,record_local,derive_non_display,cross_device,retain_outputs,redistribute,expires_at`。记录、派生、跨设备及保留为真，再分发为假。许可摘要绑定同一版获批条款，许可期限覆盖研究有效期。投影结束前再核对同份清单与声明。
- 每段最多 192 片、每片至多 1 MiB、每段最多一百万行，`event-slices.v1` 固定阶段、设计、许可和有序的 `[sha256,字节数,行数]`。逐片核对哈希，索引最后提交。开发者只拿 `DEV_VAULT`，留出只在 `FINAL_VAULT`。编译由获准接触两段的离线身份进行。旧日线的 16 MiB 和 60,000 条限制不变。
- 编译器在记录文件旁的私有临时目录校验两段逐条结构、时间、证据和边界，不累计或输出任何留出成绩。验证完毕才锁定两个目标目录，交付每片前后复查原始批准、声明和时限，最后提交计划。失败只撤回本次新增内容，保留过去已发布的相同片。断电可能留下无计划的片或编译暂存。核对授权后按同输入接续，按许可处理暂存。发布者重新检查开发段，不能读取留出。最终评价者只有在冻结、独立重算候选并登记揭示后才可打开留出。
- 只在核对预览后用同一 `DOCUMENT` 登记。每种角色再独立匹配 `study-grant.v2` 与真实远端。一次性配置、传输、业务信号、发布与评价后回写的参数见 [角色限定](distributed-research.md#角色限定与独立回写)。移除发布者的留出权限，计算机不接触收件箱。`inspect --brief` 只读，`sync --observe-only` 仍需本机写权限。

## 重启和复核

同一内容重编译所得摘要应一致。切分、成本、时点政策、窗口、代码或授权变化均应重新审查。索引未提交时不要挑散片计算。断电后从同一份受审输入重跑，片哈希冲突先隔离。缓存被逐出后按索引从批准的输入区重取。撤权立即停发、撤回、封存或按许可清理缓存。不可回退披露历史。机器时间、健康、数据盘或额度异常时先修复根因并重新采样。

更新事件计算代码会改变七种模板共用的工作包摘要 `plan.runner` 和清单的 `engine`，日线包独立。更新前暂停新增，保存原清单、控制、报告及计费和揭示账本。发布端、轻节点和评价端使用同一获准版本。各端启动时固定白名单工作包源码、搜索代码与隔离入口。发布、领取、揭示和核验都按文件内容检查本机依赖。引擎摘要使用同一份工作包字节，缓存不会跳过这些检查。

启动时逐个记录不可用的计算依赖。文件缺失、目录占位、不可读或运行中版本变化时，受影响的任务提示 `restart_required`。日线专用代码和事件专用代码分别检查，共用计算依赖影响两者。停发并从已核准、完整的安装目录重新启动，核对部署版本与审批后再继续。即使在第一次计算前补回文件，原进程也不能恢复该模板。重启后，计算节点会跳过与本机版本不符的清单并标记 `incompatible`。

在控制协议与交换目录可用时，纯暂停、取消及降额（含降至正数）可独立[同步并读回](distributed-research.md#角色限定与独立回写)。获准查看报告的角色仍可用 `inspect --brief` 读取简报，无需加载计算模块。

核对摘要中的 `event_finding.code_sha256` 与评价根原报告的 `plan.runner`。这里的 `plan` 是编译后的 `EvidencePlan`。对于投影，还可按声明中的 `snapshot` 在开发输入区查 `plan-<snapshot>.json` 的顶层 `runner`。CLI 和 HTTP 登记条目的 `plan` 是声明预览，不含 `runner`。独立核验即使已有缓存也要检查本机包和引擎，缓存只对应同一清单、冻结选择和最终回执。

旧报告保留原始字节及原有判定。若原版出现概率得分接近零、等宽区间临界、回撤接近 5% 或 10%、费用接近打平，先按原工作包和回执还原历史结论，再按[配对与收益公式](math-index.md#事件预测和修订)独立复核。核对验证段的全部候选、冻结窗长和留出结论。不可就地修正旧分数或改用新工作包签收旧回执。要按新版计算时，重新审核输入和权限、编译快照、登记新版本。已揭示的留出不能再次用作新版本的独立验证。缺少获准的新留出时保持阻塞。回退时先停发，再恢复同版代码和配套原件，保留完整账本与控制历史。

`complete` 的事件摘要必须至少有一个有效留出观察。若只剩一条，命中率和适用的收益仍能读回，滚动评分 `score` 留空。若一条也没有，只有 `blocked/no_score` 的缺口诊断可以展示。读端忽略把这类摘要写成完成、或同时附带两种结果的损坏记录，保留原计划供重新核对。

概率模式的 `brier` 和 `baseline_brier` 分别是有效观察的两项平均损失。滚动评分使用同一观察的精确损失差，只有完整窗才参与。两侧命中率仍按概率大于等于 0.5 判正。区间和方向模式使用配对命中差。核对分组计数时读评价根的 `final.out_of_sample.groups`，每组依次是有效数、预测命中数、基准命中数。CLI 和 HTTP 的 `event_finding` 提供总量及得分，保留十进制原文和科学计数法。对这两种预测模板，投影留出分数为零或负值记 `rejected`，正值或有观察但缺完整窗记 `inconclusive`。内置模拟完成后仍标为 `simulation`。

单笔回报按精确净额判号，打平不命中。训练、验证和留出各段从每笔原净额与入场价计算等权均值，汇总后才取 34 位十进制有效数字、最接近且同距取偶。切勿从已经显示的单笔回报重算报告。遇到 `unresolved_mean` 时，按[均值边界](math-index.md#事件预测和修订)核查原始分子、分母和指数范围。保留原尝试和揭示记录，不填零、不删样本、不据此作出反证结论。

读回时，设有效数为 n，沿用上述十进制规则。从两种命中率反推整数命中数 a、b，重新计算 a/n、b/n 必须分别得到原值。共同失效次数介于 `max(0, n-a-b)` 和 `n-max(a,b)` 之间，包含两端。例如一条有效观察不可能有 50% 命中率，三条命中一条可以保留舍入后的三分之一。另核对真实报告的反证结论与配对差、净收益符号。摘要矛盾时核对同版原始回执和许可，在获准范围内重新同步，不手工改计数。

`event-evidence.v1` 包含全部候选、诊断、冻结和最终回执。`report-<摘要>.json` 只留在评价根，HTTP 只返回摘要和受限统计。先核对 `spec,request,release,selection,receipt`，再看 `final.out_of_sample` 的 `groups,reasons`、收益与配对差。非正优势或非正平均净收益构成反证。正值或样本不足最多记 `inconclusive`，不可解释为显著。无法形成验证窗口时不可选择最优。验证段没有可评分窗口或留出全部排除时，受权读端在复核当前回执后提供 `blocked/no_score` 与 `event_gaps`。其中 `phase` 区分 `validation` 和 `holdout`，`evaluated,excluded,exclusions` 仅为缺口诊断。候选共享的日期只计一次。缺留出回执时不展示留出统计。诊断不生成通过结论或报告。回执不同、最终缺失或审批过期都必须查明，不得改账本强制完成。

```bash
PYTHONPATH=python python -B -S -m unittest discover -s tests -p test_event_predictions.py
PYTHONPATH=python python -B -S -m unittest discover -s tests -p test_event_returns.py
PYTHONPATH=python python -B -S -m unittest discover -s tests -p test_research_identity.py
PYTHONPATH=python python -B -m unittest discover -s tests -p test_event_projection.py
PYTHONPATH=python python -B -m unittest discover -s tests -p test_distributed_evidence.py
PYTHONPATH=python python -B -m unittest discover -s tests -p test_factor_store.py
cargo test --locked -p finance-api --test research_plans
```
