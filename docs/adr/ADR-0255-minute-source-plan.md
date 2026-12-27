# ADR-0255 分钟历史按来源和交易日冻结分区

状态为提议，日期为 2026-12-26。适用于 Finance 数据准备层。关联 [#255](https://github.com/viramoon/finance/issues/255)、[ADR-0156](ADR-0156-event-driven-radar.md)、[ADR-0163](ADR-0163-history-archive.md)、[ADR-0166](ADR-0166-market-ingest.md) 和 [ADR-0202](ADR-0202-macro-history.md)。

## 背景

原始分钟账本按交易日切换本地种子和经纪商，无法同时记录同一标的同一天的两种产品。两者成交量范围与价格口径也未必相同。旧研究转换器会把供应商数据标为时点拆股调整，还会将纽约夏令时的开盘映射到错误的 UTC 时刻。数据已采集、两份归档已核验、研究快照已发布需要各自的证据。

核对时本地 Finance 起点为 `672814a`，本分支从已合入主线 `342dc90e` 创建。Fertile `591c3875` 仍锁定 Finance `8e3bc9dd`。以下事项在 2026-12-26 核对时均开放，本实现没有引用其未合入代码。

- [Finance #244](https://github.com/viramoon/finance/issues/244) 和 [PR #246](https://github.com/viramoon/finance/pull/246) 负责 Drive 研究任务与按需补录。任务可在准备阶段构造需求，保留 IBKR 股票、ThetaData 期权和独立宏观包的现有分工。提高优先级不会触发付费。
- [Finance #245](https://github.com/viramoon/finance/issues/245) 单独定义外部清洗回执。归档水位不能证明统计有效。
- [Fertile #150](https://github.com/viramoon/fertile/issues/150) 和 [PR #151](https://github.com/viramoon/fertile/pull/151) 保留生产调度、负载与许可门禁。解析器不读 Drive 任务，不启动托管计算，不改生产配置。

## 决策与备选

保留原始签名、分区与写入器。将交接规则提取成旧账本策略。新读取先对本地候选集按 F1 身份、能力、许可、时间和口径生成不可变计划，再逐分区复核并读取。多条合格来源同时存在时，要求明确产品和数据流。遇到缺口保留原原因。自动切源或拼补分钟会使策略对口径的假设失效，也会妨碍重放审计。

采集键加入产品、流、供应商代码、系列与日历区间。内容版本单独以 ObjectRef 固定。新版键与跨夜区间先用于内存合成测试，避免原地扩展旧主键、390 分钟上限或 xnys-history-v1 签名。发布按源按日独立完成，区分未复权种子和经纪商拆股调整。缺少公司行动和修订证据时禁止提升到时点调整口径。

## 影响与验证

保留既有采集、实时订阅、期权、宏观与委托路径。解析和覆盖检查没有供应商客户端，也没有恢复、付费或订阅副作用。授权恢复与上游补数分别发起。新快照的对象 ID 留在 feeds/ 命名空间，旧四源 HTTP 水位不聚合这些对象。使用[合成验收](../integrations/minute-source-plan.md)核对交接、回执冲突、同日双源、跨午夜、许可和发布。回滚时停用新解析及发布调用，保留已经核验的原件和结果。

## 后续工作

接入真实 ThetaData 股票和 Databento GLBX 前，Finance 需分别验证授权、时段、成交量覆盖、费用和供应商代码映射。跨夜交易日的权威日历、持久化新版键、双写迁移与对外水位字段需另行评审。
