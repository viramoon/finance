# 私有研究与账户的只读快照

Finance 在开发端做离线计算和审批，在本机 API 读取已提交的版本。Web 单独核对持有者身份。以下接口不授予访客行情、因子、策略、计划或账户明细，不更改订阅、运算额度、交易权限和执行开关。提交及撤回研究仍走 [Drive 输入区](colab-research.md)。本地 CLI 只能审核既有结果的展示与采信。

## 先核对来源和权限

本文用 `D` 表示 `FERTILE_DATA_ROOT`，用 `Q` 表示 `FERTILE_RESEARCH_ROOT`，用 `V` 表示 `FINANCE_RESEARCH_VIEWS_ROOT`。三者均为受信绝对路径，运行数据位于 Git 工作树外。没有设置 `V` 时，API 在 `Q` 读取运行快照。配置独立调度器时，只把它已经获准的运行目录传给 `projection_root`，让 API 通过 `V` 只读该目录。不要给调度器增加对 `Q` 的写权限。目录及新发布文件分别使用属主私有的 `0700`、`0600`，不经软链接。

| 读取位置 | 生产者和使用范围 |
| --- | --- |
| `D/finance-state/factor-research` | [F8 发布](factor-research.md)、[筛选、矩阵和血缘发布器](../python/fertile_finance/runtime/research/factor_views.py)。只有明确授权的因子版本和评价可以展示 |
| `Q/catalog` 或 `Q/releases/<active>/catalog` | 当前目录及血缘索引。活动版本指针优先。核对来源、开发分区、质量、许可期限、依赖许可和撤销状态 |
| `Q/drive-colab/colab-tasks-v1.sqlite` | Drive 任务及来源进度。只读现有受限列，不读载荷、标的清单或文件标识 |
| `Q/research-v2/requests.sqlite` | 原有研究的登记和汇总。API 不创建数据库，不改签名原文 |
| `V/plan-views`、`V/capacity/dispatcher.v1.json` | [调度器](../python/fertile_finance/runtime/research/dispatch_views.py)在实际运行、回收、阻塞时写入的观察记录 |
| `Q/plan-metadata` | 外层课题与计划关联。摘要不匹配的标签无效，单独加标签不会产生计划 |
| `Q/plan-findings`、`Q/plan-reviews` | 分开的展示审批和采信记录。各自的 `-records` 目录按 SHA-256 保存不可变历史，最后原子更新当前指针 |
| `D/private-accounts/ledger.sqlite3` 和原有子账户归因账本 | [账户对账](accounts.md)与原有执行回执。只有持有者能查看逐日明细 |

`object_ref` 的 `kind`、`id`、`version`、`digest` 四项要一起核对。版本以文本展示，摘要是 `sha256:` 加 64 位小写十六进制。不能按同名、最新版本或相近日期关联。F8 定义为 `factor_definition`，评价为 `study_run`，评价 ID 包含因子和评价两段。计划为 `study_plan`，v4 的 ID 为 `plans/<research_id>/<request_id>`。不符合引用规范的旧 Drive 名称保留在预览，引用 ID 使用 `drive/<plan.digest>`。旧快照缺少引用时沿用原查询。

金额、收益率、IC、权重、相关系数、损失和算力余额都传精确十进制字符串。调用方保留原串，禁止通过浮点转换做比较、排序、换算或舍入。计数、序号、轮次及 UTC 整秒为整数。没有证据的新增字段可以缺省。空桶、未到期收益、未获授权、未揭示留出和旧快照缺失不能按零解释。

## 评价、筛选和矩阵

`evaluate_factor` 和 `evaluate_fixed_window` 均从 `fertile_finance.factor_evaluation` 导入，接受 `horizons=(2, 7, 13, 37)` 这样一组互异的正整数输入会话。缺省保持 `(1, 5, 20)`。这只决定按期限统计的 IC，不改变组合每日记账，也不放宽历史批准或交易准入要求。[F8 的窗口、成本和许可](factor-research.md)仍生效。

`GET /api/v1/factors/{id}/evaluations` 在训练和验证窗口给出 `rolling_ic_series` 与 `quantile_equity_series`。前者按实际决策截面计算 Spearman IC，逐日按期限列出，有效配对不足则缺项。后者按组从净值 1 开始，在下一估值日计入本期费后收益。缺少收益会截断该组后续净值。F8 没有独立的逐期留出揭示凭证，所以不发布留出曲线。每个期限和每个分组分别保留最近 1,500 个有效点。仅超量时给出 `series_truncated=true`。五组都齐备时同一窗口有 7,500 个净值点。

小报告沿用 v1 内联格式。大报告先写 `evaluations/<sha256>.json`，核对完整内容后才替换 4 MiB 授权索引。每次查询先重读索引并核对所有因子和同行许可。API 从同一个已安全打开的文件读取长度和内容，单份上限 16 MiB。入页时核对实际长度、文件摘要、全部概要字段和逐点约束。若有 `object_ref`，还按发布器的键序从校验过的字段和逐点原文重算对象摘要。

单页以 8 MiB 为目标，按 `version@evaluation_id` 的文本顺序放入完整评价。首份超过 8 MiB 时单独成页。下一份装不下时推迟到续页读取和校验正文。当前页读取成功只证明本页通过核验。即使返回条数少于 `limit`，也要保持筛选条件，把非空的 `next_cursor` 传给 `after` 续读。遇到 `factor_snapshot_invalid` 时核对同一索引及其引用的文件，不能跳过错误报告拼接后续页。

`publish_screener` 接受有时区的 `as_of`、当前 `catalog`、`checked_ns`、`rankings` 和 `sections={ref: {universe: scores}}`。`scores` 覆盖整个合格截面，缺值用 `None`。`GET /api/v1/factors/screener` 排行保留各池信息与全量分布，明细分开存放。将 `factor_id`、固定 `version` 和 `universe` 三者一起传回才能取该池前 512 名。第 513 名以后仍参与分箱。同分按标的名排序。旧内联快照在原有边界内继续可读。

`publish_correlations(data_root, bundle, catalog=catalog, checked_ns=now_ns)` 只发布已有的精确重算结果。分片和汇总必须都有 `decimal_exact` 及通过核验的证据。缺少分片证据的复用块不能发布。`GET /api/v1/factors/correlations` 必填 `corr_matrix_ref`，值为已做 URL 编码的 `factor_corr_matrix` 固定版本规范 URI。必须编码 URI 中的 `#`。`row_start` 和 `column_start` 是全局零起始序号，`limit` 默认 32，范围 1 至 64。`rows`、`columns` 给出有序因子轴。`cells` 仅含 `row <= column` 且有证据的相关系数。单元缺省没有数值。API 在读块前核对矩阵、因子和依赖的当前展示许可。非法查询、无权、固定版本文件缺失及损坏分别返回 400、403、404、500。

新 `histogram_bins` 和 `trial_score_histogram` 对非空样本各给 32 个连续正宽度的箱，允许读取 24 至 64 箱及旧单值等界单箱。每箱左闭右开，最后一箱含上界。极小范围或常量使用一箱一个精确末位刻度扩展绘图区间，达到正上界时向左扩展。样本不重复，常量只有一个非空柱。空箱的零是真实计数，补宽的端点不代表极值。无样本不给出分布。

## 课题关联、进度和算力

`GET /api/v1/research/plans` 支持 `schema`、外层 `state`、`study_id`、`limit` 和 `after`。`schema` 取 `research.v2`、`research.v3`、`research.v4` 或 `colab-task.v1`。每页默认且最多 64 条，另有约 8 MiB 的整条记录预算。续页原样传入 `next_cursor` 并保留筛选条件。游标失效需重新查询。结果可能来自 Drive、原登记库、调度器观察或明确获批的 SDK 结果，同一规范摘要只出现一次。

受权发布者可把明确的课题 ID、轮次、父计划和中文说明写到外层，不改变 `plan.canonical` 或 `plan.digest`。`study_id` 和 `round_number` 成对，轮次为 1 至 999999。标题和假设分别至多 160、512 个字符，禁止账号、控制字符、载荷路径及执行指令。`parent_plan_digest` 与自身不同。`plan_digest` 使用接口返回的裸小写 SHA-256。Drive 的 `manifest_sha256` 单独标识原清单，不能代替计划摘要。

```python
from fertile_finance.runtime.research.plan_views import publish_plan_metadata

publish_plan_metadata(
    research_root, plan_digest,
    study_id=study_id, round_number=round_number,
    title=title, hypothesis_summary=hypothesis,
)
```

`stage_timestamps` 只记录实际观察到的阶段，使用 UTC 整秒。`held_reasons` 只给受限原因码。`ParallelColabDispatcher(..., projection_root=views_root)` 在实际调度时发布分片进度。主机无任务或暂停时也用本轮回收器报告调用 `publish_dispatcher_capacity(views_root, status, accepting=accepting, now_ts=now)`。未走调度入口的阻塞由主机调用 `publish_held_plan(views_root, plan, reason=outcome.status, now_ts=now)`。不向这些入口传自由文本诊断。机器计算完成只表示待复核，状态为 `review/no_score`。权限撤回屏蔽结果。

`GET /api/v1/research/capacity` 的调度器和节点可给出 `active_plans`。仅在同一观察时刻、相同计划摘要及租约、有效档位和相符的硬件证据同时存在时显示。超过 300 秒、缺失一份记录、租约到期或节点验证失效都清除活动绑定。计划进度只列最先到期的在跑档位，容量按档位和租约分别列分片数。已知完成、失败、总分片数与历史时间仍可追查，不能把过期绑定当作正在运行。

Drive 进度的 `frequency`、`start_date`、`end_date`、`instrument_count` 来自已核验的清单。`source_coverage` 与旧 `coverage` 同事务核对，按 `source` 给出 `required`、`verified`、`state` 及可选受限 `code`。已验证、待补、部分完成和阻塞分别为 `ready`、`pending`、`partial`、`blocked`。排除标的不算已完成。未记来源的旧任务只给旧汇总，IB 股票历史不能归入 IB 参考合约。没有足够凭证时不猜来源。

## 实测结果与独立采信

`research.v4` 的 `search_space.trials` 是预算。新获批的 `observed_trials` 是有证据的实际次数，范围 1 至 4096 且不超预算。`accepted` 为对应的从 1 开始的试验号，可以不连续。已有签名汇总不能自行写入这些展示字段，旧完成记录继续按原预算和尝试规则校验。

- `ResearchAgentSDK.execute_plan` 在执行完成、临时数据清理和目录校验后，尝试在该次运行目录生成 `observations.v1.json`。挖掘用实际候选及其验证分数。组合搜索只用满足约束且有验证分数的参数，`weight_0` 等下标指向请求中原有的零起始因子顺序。相关性块没有试验分数。单个训练模型只占一次实际试验，训练轮数单列。
- 托管神经网络在控制端以原算法做本机重放，核对模型、分数和分片回执。实际 `trial-evidence` 与调度摘要互相绑定。未获展示许可的输入不写候选曲线。调度器不能签发研究结果或采信。
- `top_trials` 最多 16 行，按原目标的优化方向及同分时试验号升序排列。`trial_score_histogram` 基于全量有分数的合格样本。`loss_curve` 最多 256 个实际 epoch，训练和验证损失均非负。试验和损失值可有 48 位整数和 80 位小数。v4 原主指标保留原精度，SDK 写主指标时按原规则以 12 位小数半偶舍入，试验明细不受影响。
- 展示许可和独立采信由不同记录承载。`pending_review` 表示主动登记待审，`adopted_to_validation` 只表示纳入验证，`rejected_counterexample` 记录反例，`deflated_below_threshold` 表示多重检验修正后低于门槛。没有明确记录就没有 `dispositions`。任何一种状态都不能授予交易。

### 本地审核操作

操作者先核对既有受权 SDK 运行结果。使用 `execute_plan` 回执 `data.request_digest` 作为 `PLAN_SHA`，`data.study_run_ref.digest` 去掉 `sha256:` 后作为 `RESULT_SHA`。`EMITTED_URI` 来自该回执 `data.emitted_refs` 的一个确切对象，可由 `ObjectRef.from_dict(ref).canonical_uri` 得到。`WORKSPACE` 是原受控工作区，`Q` 是独立受控发布目录。接口只在当前目录能复核所有固定对象时展示。若二者不同，先经既有目录发布流程把相同对象及依赖纳入 `Q` 的获准版本。不得复制原始工作区、留出或凭据到 Web。

以下命令只用于有本地审核职责且拥有目录权限的操作者。首条只适用合成结果。真实开发数据须按独立核验结论选择 `inconclusive`、`rejected` 或 `candidate_verified`。审核命令会复查既有队列、清理状态、实际试验与结果文件、开发目录和展示许可，不触发执行。

```sh
review_existing_study() {
    python -B -m fertile_finance.runtime.research.review_study \
        --research-root "$Q" --plan "$PLAN_SHA" --result "$RESULT_SHA" "$@"
}
review_existing_study approve-sdk-display --workspace "$WORKSPACE" --verdict simulation
```

另有独立审核结论时才执行下面的登记命令。同一笔审批中重复 `--decision` 可列多个对象，本次记录完整替代上一份采信列表。引用必须是当前结果实际产出的对象。

```sh
review_existing_study record-review --decision "$EMITTED_URI" pending_review
```

只撤回采信或撤回整个展示审批按需分别执行。撤回展示后，不再接受基于该审批的采信。重新审批同一结果也不会沿用旧采信记录。

```sh
review_existing_study withdraw-review
review_existing_study withdraw-display
```

登记库和托管控制端通过 [plan_views](../python/fertile_finance/runtime/research/plan_views.py) 的 `publish_matrix_result` 录入已经独立核验的 `StudyRequestV4`、`MatrixResultManifestV4`、`catalog`、`expected_result_digest`、`approved_at` 与 `verdict`。登记库须另给对应试验或损失证据，API 再逐项匹配原终态。托管任务传 `controller_views_root`，由发布器读取实际控制端证据，不能自行填写试验。`dispatch-report.v1` 不能替代矩阵结果。`publish_plan_reviews`、`revoke_plan_reviews` 和 `revoke_matrix_result` 分别登记采信、撤回采信与撤回展示。

读取时再次核对规范计划、报告、已发表记录、开发对象和依赖许可。旧汇总缺少新审批时仍只给原汇总。未审批的 SDK 工作区不出现在计划页，私有 `catalog/object_catalog.v1.json` 只用来核对获批结果，不对通用目录或血缘接口开放。损坏、撤销、更换摘要和同名异版本不能转移采信。应先检查当前目录、审批指针、两份结果摘要与正在使用的发布目录。不要手工编辑摘要或直接搬用别的运行记录。

## 血缘、期权、账户与缺口

`publish_lineage_metadata` 将明确给出的开发验证分数、修正分数、依赖边权重、缺口计数和区间写入新版本 `catalog/object-metadata.v1.json`。只接受实际依赖边的权重，不覆盖已有版本。`GET /api/v1/research/lineage` 在邻居上提供 `primary_metric`、`validation_score`、`deflated_score`、`gap_count`、`combination_weight`。仅在同一固定对象及其完整依赖链均可展示时给出定量摘要。未知缺口数不能从区间时长推断。

`GET /api/v1/market/radar/option-overlay` 使用原查询同一时点可见且有展示许可的合约。`term_structure` 需要正的参考现价，按到期选择最接近平值的正隐波观测，同距离按行权价和方向排序。`smile_points` 最多 128 个到期日、每期 64 个正隐波观测，按到期日、行权价和方向输出。没有现价时不造平值，不做跨时点插值、不换源或新增订阅。

账户 `AccountDay.net_cash_flow` 是本期已核实外部净流量。`twr_return_pct` 从首个正基准估值出发按期末流量口径连乘 `(本期净值 − 本期净流量) / 前期净值`，最终减一并乘 100，最终以 32 位小数半偶舍入。基准为零收益，首点没有本期流量。不可估值或缺少现金流证据时不续算。保留最近 1,500 个估值点，截窗由 `history_window` 提示。首估值和日终估值可能是同一 UTC 日期，消费者应保留两个点。

`GET /api/v1/accounts/subaccounts/{account_id}` 先汇总各 UTC 日期和子账户的全部归因事件，再分页。`daily_sub_account_id` 只过滤逐日序列，`daily_limit` 为 1 至 1500，默认 1500。`daily_attribution_series` 每页按日期和别名升序，首屏为最近一页。用 `daily_attribution_next_cursor` 作为 `daily_after` 取更早记录。单日多条事件可能汇入一个桶。同日的不同账户不可互相覆盖。`signal_hypothetical`、`backtest`、`simulation`、`paper` 和 `live` 保持独立。没有历史估值证据的未实现盈亏留空。

`GET /api/v1/market/radar/coverage` 和研究元数据可给出 `gap_spans`。每段为 UTC 半开区间 `[start,end)`。`market_closed`、`settled_sparse`、`pending_backfill`、`not_subscribed` 分别表示明确休市、已核实稀疏、等待补采和未订阅。不能把未来分钟、未知来源和未经确认的缺口当成零成交。

## 离线复现

从仓库根、锁定解释器与依赖环境执行。全部用临时目录和固定合成输入，适用受权控制器和 HTTP 读取。无须登录供应商、创建订阅或连接真实账户。

```sh
export PYTHONPATH=python:tests
python -B -m unittest test_factor_projection test_factor_horizons test_factor_views \
    test_ingest_plan_views test_research_dispatch_views test_research_study_reviews
FINANCE_F8_TEST_PYTHON="$(command -v python)" \
    cargo test --locked -p finance-api --test factor_read --test visual_projections -- --include-ignored
cargo test --locked -p finance-api --test read_contract --test subaccount_execution_api
```

`sh scripts/export-view-review-sources.sh` 导出本提交中两个固定测试的原始字节。把输出放到仓库外，再按[来源清单](../.data-guard/sources.json)核对摘要。账户和分钟覆盖的固定输入分别使用 `scripts/export-account-review-sources.sh` 与 `scripts/export-ingest-review-sources.sh`。导出器不包含本机数据文件。

[读接口](api.md) · [因子评价](factor-research.md) · [研究计划协议](research-v4-protocol.md) · [自动化验收](../crates/finance-api/tests/visual_projections.rs)
