# 离线因子评价与研究登记

F8 提供 Python 研究接口。调用方显式传入固定快照或合成数据，由同一组输入复算报告和回测选用状态。研究报告只评估历史假设，运行时不接行情源或交易账户，也不写入研究 catalog 目录。复测命令见 [运行手册](../RUNBOOK.md#离线因子研究验收)。

[日内期权候选因子与标签](option-factor-research.md) 说明精确合约的特征发布、可交易性、逐组移除与费用压力复算。

## 因子定义与真实可见时间

`fertile_finance.research_factors.FactorDefinition` 固定 `factor_id`、`version`、计算定义、参数、单位、资产范围、`data_version`、可见时间规则、缺值策略、预热会话数与许可。参数使用字符串、布尔值、整数或有限 `Decimal`。改变定义、规则或数据版本时登记新版本。调用方为输入记录保留来源和许可证明，并使用源数据确认时间。

- `FactorObservation` 区分 `observation_ts` 与 `first_available_ts`。财报用实际披露时间，OI 用当时可获得的业务日时间。修订保存为同一观测时点的新发布版本。
- `UniverseMembership` 区分 `effective_ts` 与 `first_available_ts`。历史成分进出、行业和规模信息均依此按时点读取。代码使用统一标的 ID，规模在同一比较口径下传入正数 `Decimal`。
- `PointInTimeFactor(definition, observations, membership).snapshot(decision_ts)` 从生效且可见的成分中选择每个标的最新可见的观测期和修订。时间必须携带时区，内部归一为 UTC。恰好在决策时点生效且可见的记录可用。事后修订不会改写先前决策。
- `validate_factor_snapshot(definition, decision_ts, observations, membership)` 校验提交的单个截面。超出决策时点的披露或成分抛出 `FactorLookaheadError`。完整历史序列则通过 `PointInTimeFactor` 回放，各决策只看当时可见的部分。
- `missing_policy="exclude"` 将缺观测、已失效（达到 `valid_until_ts`）、缺值或未达预热的标的留在覆盖分母中，其得分为空。`history_sessions` 由调用方按该版得分实际使用的已完成会话填报。历史 Ken French 和 FRED 读取接口继续保留原始日期和版本字段。可见时间未知时须先取得独立的发布时间证据才能构造 PIT 记录。
- 依赖盘口深度或逐单信息的因子，在因子 DAG 上声明粒度需求，回测前按[盘口粒度预检](book-granularity-alignment.md)逐用途核对历史源和目标实时源，换源后用共同决策时点对照信号。

## 报告与复算

`fertile_finance.factor_evaluation.evaluate_factor(factor, sessions, windows, *, cost_bps, quantiles=5, peers=(), horizons=(1, 5, 20))` 生成 `FactorEvaluation`。每个 `EvaluationSession(session, decision_ts, closes)` 含交易会话日期、决策时间和截至该时刻可用的收盘价映射。会话日期与决策时间的 UTC 日期一致。价格使用正数 `Decimal`，采用固定且一致的复权口径。按升序提供研究日历的完整会话序列，缺行情的会话保留日期和缺口。

`EvaluationWindow(name, phase, start, end)` 指定含首尾的会话范围。依次提供 `train`、`validation` 和一个或多个 `out_of_sample` 窗，各窗不重叠，未来收益的价格端点限在同一窗内。调用者在样本外验证前冻结定义、参数和研究协议。此接口使用给定得分计算指标。

| 报告字段 | 计算口径 |
| --- | --- |
| `ic`、`ic_pairs` | 在 PIT 截面上配对有得分及两端价格的标的，以平均秩处理并列，计算得分与未来收益的 Spearman 相关。期限缺省为 1、5、20 个输入会话。可给 `evaluate_factor` 或 `evaluate_fixed_window` 显式传入 `horizons=(2, 7, 13, 37)` 等互异的正整数期限。期限只影响 IC 评价，不改变逐期组合估值或既有独立准入门槛。窗口汇总包含均值、样本标准差和 ICIR（均值除以样本标准差）。 |
| `quantiles`、`benchmark` | 按可用得分升序切分等权分位组，同分按标的 ID 排序，不能均分的余数依次分给靠前组。得分和当期定价均可用的标的数少于组数时，各分位组保留现金。基准是决策时有定价的合格成分等权组合。 |
| `gross_information`、`net_information` | 最高分组相对基准的逐期收益差均值除以样本标准差，再乘以 √252。分别比较两边的费前和费后收益。 |
| `factor_coverage`、`scored_coverage` | 将可用得分数、可用得分且有当期定价的标的数分别除以全部合格成分数，在窗内先合计分子与分母。逐期提供缺值原因、得分分布与期限配对数。 |
| `redundancy` | 对同一时点两因子均有得分的标的计算截面秩相关，按期保留结果并汇总。 |
| `industry_weights`、`weighted_mean_size` | 每组的行业目标权重和有规模值标的的加权平均规模，分别附可用信息覆盖权重。 |

分位组和基准以决策收盘价到下一会话收盘价估值，每个窗从现金开始。以下计算使用报告中的 `target_weights`、上期收益漂移后的 `prior_weights` 与 `asset_returns`。

```text
gross_return = mean(asset_returns)
turnover     = Σ|target_weight - prior_weight|
fee_fraction = turnover × cost_bps / 10000
net_return   = (1 + gross_return) × (1 - fee_fraction) - 1
累计收益      = Π(1 + 逐期收益) - 1
```

等权组合直接取持有标的收益的算术平均值，避免报告中 `1/N` 的舍入影响跟踪误差。空仓的费前收益为零。费用为零时费后收益沿用费前值。分位组和基准逐期同涨同跌且涨跌幅相同时，费前跟踪误差为零，信息比率为 `null`。

换手计入初始建仓和调仓两边，窗末不补造平仓。`total_fee_fraction` 是各期费用比例之和。缺少持有标的的下一期定价时，该期组合收益及依赖它的上期权重留空。窗口累计值要求完整链路，样本数也随结果输出。无法计算的相关或比率以 `null` 表示。该成本模型用于研究，收盘估值不含委托、成交和整股处理。

复算采用项目 34 位、半偶舍入的 Decimal 上下文。`FactorEvaluation.as_dict()` 将价格相关计算结果和其他 Decimal 值保留为十进制字符串，日期和时间为 ISO 文本，可用 `json.dumps` 导出。保留各窗报告和固定输入，就能比较覆盖、得分分布漂移、滚动 IC、换手和费用。

## 因子版本与状态

`FactorResearchCatalog` 位于 `fertile_finance.research_catalog`。本机审核人应在查看样本外结果前按[审批规则](../python/fertile_finance/domain/factor_approvals.py)调用 `register(definition, approval_horizon=7)`，给这个因子版本固定唯一的验收期限。单位是输入的交易会话，取值为 1 至 4,294,967,295 的整数。省略时沿用 1 会话，旧登记也按 1 会话重放。用 `get(factor_id, version).approval_horizon` 核对。重试须使用相同定义和期限，更换任一项都要另登记新版本。

`transition(factor_id, version, state, reason=..., evidence_ref=..., report=...)` 只接受相邻状态迁移。迁移中不能指定新期限，退回研究或观察后也保留首次登记的期限。评价可以计算多种期限，审批只用预先指定的一种，不按结果挑选。

| 迁移 | 所需证据 |
| --- | --- |
| `research` → `out_of_sample_validation` | 理由和冻结的研究协议引用。 |
| `out_of_sample_validation` → `observe_only` | 理由、报告引用、同一因子定义及数据版本的评价报告。至少一个样本外截面有验收期限的有效秩 IC。 |
| `observe_only` → `backtest_selectable` | 理由、审核报告引用和同版本样本外评价。至少一个截面在验收期限上同时有有效秩 IC 和超过九个配对资产。 |
| 退回前一级 | 记录退回理由。退回 `observe_only` 立即停止新选用，历史引用和迁移记录保留。 |

设验收期限为 `h`，从决策到收益终点至少要在同一样本外窗口内有 `h + 1` 个按序会话。审核核对会话边界、决策时点、该期限的逐期 `ic` 和同一截面的 `ic_pairs`。有效秩 IC 须为 [−1, 1] 内的有限 Decimal，至少两个配对，配对数不得超过可评分数。常量序列没有有效 IC。零值或负值仍是有效观测，研究结论由审核人独立判断。分组日收益、其他期限的配对数、跨窗拼接和窗口均值都不能替代同一截面的证据。例如选择 7 会话，1 会话有十对、7 会话只有九对且 IC 有效，只能获准观察。

研究者仍可只评价 2、7、13、37 会话。转入 `out_of_sample_validation` 时可随协议引用传入 `report` 存档，持有者经单独发布审批即可在因子页查阅获准摘要、训练和验证序列。以上步骤均不要求报告包括验收期限。若登记了 7 会话，上述评价满足样本外条件即可申请后两次晋级。未指定期限的旧版本申请晋级仍须提交 1 会话证据。

F7 的新选用入口可调用 `select_for_backtest(factor_id, version)`，只有 `backtest_selectable` 返回定义。目录随调用实例保存在内存中。跨进程复核使用下方的独立审批账本。历史复现继续读取原定义和报告引用。登记、计算完成或获得展示许可都不会自动晋级。任何研究状态均不授予交易权限。

## 跨进程保管独立审批

使用 [DurableFactorCatalog](../python/fertile_finance/runtime/research/factor_store.py) 复用上表的领域校验。它在独立的 0700 目录保存 `factor-review.v1`，没有在线审批开关。持有审核根写权限的本机研究审核人须逐项核实证据，另存最新 head 作为恢复参照。reviewer 为本机审核角色代号，不能替代操作系统身份或授权。以下片段使用全新目录，示例停在观察期。先准备 `factor` 及其定义，在独立核准的样本外评价环节再使用 `sessions` 和 `windows`。

```python
from decimal import Decimal
from fertile_finance.domain.factor_approvals import ResearchState
from fertile_finance.factor_evaluation import evaluate_factor
from fertile_finance.runtime.research.factor_store import DurableFactorCatalog, EMPTY

store = DurableFactorCatalog(audit_root)
definition = factor.definition
head = store.register(definition, expected=EMPTY, reviewer="research", approval_horizon=7)
key = definition.factor_id, definition.version
head = store.transition(
    *key, ResearchState.OUT_OF_SAMPLE_VALIDATION,
    expected=head, reviewer="protocol-review",
    reason="冻结方案及样本边界", evidence_ref="protocol-v1",
)
report = evaluate_factor(
    factor, sessions, windows, cost_bps=Decimal("0.15"), horizons=(2, 7, 13, 37)
)
head = store.transition(
    *key, ResearchState.OBSERVE_ONLY,
    expected=head, reviewer="independent-review",
    reason="独立核对同一版样本外截面", evidence_ref="evaluation-v1", report=report,
)
review = DurableFactorCatalog(audit_root).read(expected=head)
assert review.catalog.get(*key).approval_horizon == 7
assert review.catalog.get(*key).state == ResearchState.OBSERVE_ONLY
```

审核账本的首次 `register` 动作存入非默认 `approval_horizon`。显式 1 和缺省都沿用原字节，旧登记及其摘要无须改写。恢复含自选期限的账本需使用支持该字段的审核程序。外部保管的 head 可核对这本账内登记和迁移的先后，无法证明其他账本、程序或人员此前未看过结果。审核人仍须在独立的受权环境核对事前协议、数据许可、留出揭示记录、交易日历及逐标的原始配对，按原版输入复算。缺少必要证据时停止审批。

每项写入均在本机锁内比对前驱，先写评价及关联证据，再提交审核项。日志上限 10,000 项，每项最多 64 KiB。关联日线研究报告仍限 16 MiB。私有评价按原带类型编码保存，审核项的 `evaluation` 与读页的 `evaluation_id` 均为整份编码的 SHA-256。

- 不超过 16 MiB 的评价仍直接保存为 `evaluation-<整份摘要>.json`，历史文件无须转换。
- 较大的评价上限 64 MiB，依次写入最多四个 `evaluation-part-<分块摘要>.bin`。除末块外每块恰为 16 MiB。逐块回读核对后在上述 JSON 路径写入 `factor-evaluation-parts.v1` 清单，记录总字节数和有序分块摘要。该清单最多 64 KiB。
- 提交审核项前、重开账本和发布时均校验分块数、长度、分块摘要和整份摘要，再按类型白名单解码并复核审批。缺块、乱序、截断或摘要不符时停止。中断后未进入审核链的文件不参与发布，按原前驱和原证据重试时只复用逐字节一致的内容。私有清单、分块和逐标的明细不进入 API 读目录。

只读检查可以省略 head，恢复验收必须带异地核实的最新摘要，防止截短日志被误作当前版本。恢复时先停止写入，按许可还原同一代审核目录、全部私有报告及分块、外存 head，再逐条核验，最后核对已发布摘要。旧版审核程序无法重放含分块的账本，回退时须保留可核验完整历史的审核程序。

关联已获准的真实日线研究时，可将上例中本次迁移的 `evidence_ref` 换成 `study=raw_report_bytes`。要求数据版本与 `plan.source_sha256` 相同，来源为已审核的 Parquet，结论没有被否定。输入完整的 `study-evidence.v2`，按候选重建冻结、胜出窗口、回执和报告，逐字节相符后产生 `study:<报告 SHA-256>`。仍需在原评价环境验证数据、授权与 CPU 回放，离线内容核对不认证操作者或市场数据真实性。需要 `FactorEvaluation` 的步骤仍须另给同定义的评价记录。[单资产事件](study-evidence.md) 的命中与收益不具备截面资格。

### 公开入口和旧工作器的兼容性

在 `fertile_finance.factor_evaluation` 调用 `evaluate_factor` 或 `evaluate_fixed_window`。公开入口复用原来的逐日估值和证据类型，自选 IC 由 `domain/factor_horizons.py` 在每个独立窗口内部按实际会话计算。原有期限与自选期限可并用，缺少未来会话的配对不会跨窗借值。未传期限时返回原评价，费用、基准、分组和审批口径保持一致。

分布式日线协议的工作器直接封装 `domain/factor_evaluation.py` 的原始源字节，旧报告以其固定摘要核验。该归档不装入本地自选期限和展示投影。复核兼容性时同时运行 `test_distributed_evidence` 和 `test_factor_horizons`。

## 发布 API 读快照

离线调用方用 `publish_factor_read_snapshot` 把已审核的版本和评价摘要发布到显式指定的 `data_root`。每次发布替换完整快照，API 读取 `finance-state/factor-research/read-v1.json`。首次发布前 API 返回空列表。索引上限 4 MiB，大评价按 SHA-256 拆入 `evaluations`，在原授权通过后按需加载，每条至多 16 MiB。训练、验证按每个期限和分组独立保留最近 1,500 个可计量的逐期值，超量标记 `series_truncated`。没有逐期留出揭示凭据时不展示留出曲线。参见[序列、截面和矩阵](research-views.md#评价筛选和矩阵)。发布临时文件以 `0600` 创建并原子替换，API 进程需要可读权限。部署按产品许可安排文件可见范围。[REST 契约](api.md#首批读契约)

```python
from fertile_finance.factor_read import (
    FactorReadEvaluation,
    FactorReadPermission,
    publish_factor_read_snapshot,
)

key = (definition.factor_id, definition.version)
publish_factor_read_snapshot(
    data_root,
    as_of=publication_time,
    permissions={key: FactorReadPermission(definition.license, True, True)},
    factors=[catalog.get(*key)],
    evaluations=[FactorReadEvaluation("fit-1", report)],
)
```

调用方提供已有绝对路径、带时区的发布时间及其实际审核过的权限。每个因子版本和评价中的关联因子都需匹配许可，允许本地记录和非展示派生，项目禁止再分发。快照只包含因子定义、状态迁移、可见的证据引用与窗口汇总。逐标的研究输入和详细账本留在原研究环境中。使用 `historical_repo_root` 可纳入下方的已验证历史登记，权限表另需列入该登记的 `(id, version)`。

每份评价通过 `peer_definitions` 声明关联因子，各 `(factor_id, version)` 必须唯一。同一键已登记或曾在审核中被引用时，审批和日志重放均核对完整定义。独立授权的未登记关联因子可按原版本引用，变更定义须另建版本。全量发布核对所提供的完整定义，合并旧快照和读取时还要核对主记录与所有关联记录中保留的数据版本和许可。各窗口 `redundancy` 的 `factor_id@version` 键必须精确匹配同一份评价中已授权的声明。发布器在写文件前拒绝缺失声明、版本不匹配、重复声明或许可不符的评价。有此类问题的既有快照在读端返回 `500 / factor_snapshot_invalid`，需从审核通过的报告重新发布。有效的评价响应通过 `peer_factors[].access` 展示对应许可。

经审核的增量发布使用 `distributed factors`。单独的许可文件须位于读目录之外，当前用户所有并限制为 0600。顶层只含 `schema="factor-publication.v1"`、`head`、`prior_digest`、`as_of`（含时区且非未来）、`expires_at`（UTC 秒）和 `items`。每项给出 `factor_id,version,license,record_local,derive_non_display,redistribute`，最后三个布尔值依次为真、真、假。首发用 64 个零作为 `prior_digest`，后续取完整旧文件原始字节的 SHA-256。审核许可须覆盖新旧版本与所有关联因子。在发布锁内核对旧证据与历史前缀，保留其他已发布项。同步临时文件后再核对授权，有冲突或权限改变时不替换。撤权先隔离读服务与相关快照，按条款由审核人以完整获准集合重新发布，不能借旧摘要继续分发。

```bash
export PYTHONPATH=python
python -B -m fertile_finance.runtime.research.distributed factors --root "$AUDIT" --head "$HEAD_SHA"
python -B -m fertile_finance.runtime.research.distributed factors --root "$AUDIT" \
  --data-root "$FERTILE_DATA_ROOT" --approval "$APPROVAL"
python -B -m unittest discover -s tests -p 'test_factor_store*.py'
python -B -m unittest discover -s tests -p test_factor_approval_horizon.py
```

用本地已构建的同版二进制核对[合成长窗](../tests/test_factor_store_dense.py)时，设置 `FINANCE_API_BIN` 为 `finance-api` 的绝对路径后再运行上述单测。测试在临时目录登记训练和验证各 1,537 个会话的报告，以新进程复核审批并发布，再通过隔离的环回 API 分页和按摘要查详情，逐点比对日期、IC 和净值。不设置该变量时只跳过 HTTP 验证。

读回私有 `GET /api/v1/factors` 时按 `factor_id,version` 查历史引用。普通因子从 `details.approval_horizon` 读取冻结期限，字段缺省为 1。保留 `details` 中除 `history` 以外的全部字段核对 `object_ref` 摘要，不能在计算摘要前补写默认值。历史研究登记没有验收期限。该字段只描述审批规则，不携带留出得分、配对明细或曲线。关联日线研究时再核对 `/api/v1/research/plans` 的同一报告摘要。不得把同名、同窗口或最新计划当成一份证据。

## 月频动量

`fertile_finance.historical_research.load_factor_momentum_registration(repo_root)` 从指定仓库读取 `research.factor-momentum@1.0.0`，校验登记的原报告、来源说明和审计账本哈希，返回 `research_only`。登记不进入因子状态流转。Python 查询的 `selectable_for_backtest` 和 `tradable` 均为 `False`。F2 也保留该策略 ID，拒绝其进入现金权益编译与版本绑定。[历史登记](../strategies/registry/factor-momentum-v1.json)

原门槛要求主规格在同一 25 bp 成本下，相对静态等权常多的月 RF Sharpe 差在最长样本、主发表后窗口和辅助发表后窗口均严格为正。最长窗显示值为 **0.4024 对 0.7680**，原结论为**不通过**。登记从原报告读取完整精度、规则和结论。原研究沿用有符号的因子名义、现金抵押和净结算账本。[原研究](../strategies/2026-11-25-factor-momentum/README.md) · [原始报告](../strategies/2026-11-25-factor-momentum/results/summary.json)
