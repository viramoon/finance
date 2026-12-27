# 编码 agent 工作规范

涉及订阅、Web 权限、研究或装机时，先读配套的 `fertile/AGENTS.md`，核对[用户操作共识](https://github.com/viramoon/fertile/blob/main/AGENTS.md#先核对用户怎样操作)与开发部署约定。区分所选匿名账户的原币净值（含持仓市值）、每日盈亏金额与收益率。每笔交易完全平仓后才成对提供开平仓日期与收益率，禁止公开真实账号、持仓、交易对应标的、逐笔金额、成交细节、因子、策略和研究计划。游客市场温度仅限 NDX、SPX、INDU、RUT、VIX 指数。逐项核实公开展示许可，无许可或缺数据时不提供数值，不能用私人行情补齐。选股和个股行情仅供持有者使用，浏览不改变采集范围。选源规则随代码维护。向持有者按标的、类型和用途说明产品、许可、可见时间与缺口，零连接也能指出所需凭据类型。按通道和账户隔离计划与委托授权。区分课题、计算、分片及尝试，保留计划摘要和执行证据，不从完成状态推断采信。

行情改动先按[来源与粒度矩阵](docs/integrations/minute-source-plan.md#能力矩阵)和[总仓 IBKR 三项订阅边界](https://github.com/viramoon/fertile/blob/main/AGENTS.md#ibkr-订阅边界)核验。按[参考合约映射](crates/finance-ib/src/market/reference.rs)区分 VIX 指数与 VX、VXM 定月期货，分别核对 NYSE 和 Nasdaq 的 TICK、TRIN、AD、VOL。道指用 INDU，DJI 是交易所标识。游客五项名单独立维护，不能从[雷达参考指数列表](crates/finance-ib/src/market/mod.rs)生成。不能从交易所代码推断订阅，不能把宽度分量当作报价。实时一档与历史分钟分别核验，缺口不换源、不自动扩订。仅凭这三项订阅禁止将 IBKR API 行情用于游客展示、共享盘或第三方可访问的系统，详见[官方使用说明](https://www.interactivebrokers.com/docs/market-data/faq)。

[模块与验证地图](docs/agent-map.md) · [数学工具](docs/math-index.md) · [四仓入口](https://github.com/viramoon/fertile/blob/main/docs/agent-map.md)

本规范从初始化 PR 起生效。开始工作先读本文件、关联 issue 的最新方案和本仓库文档；issue #1 的「方案 v2」优先于正文 v1。

## 任务与交付

- 一个任务对应一个 issue；一个 agent 会话只做一个 issue，越界改动另开 issue。
- 分支命名为 `issue-<号>-<简述>`；本次初始化使用 `issue-1-init`。禁止直接推送 `main`，所有变更必须走 PR，CI 必须通过后才能合并。
- 开发中测出的问题在本分支修复到测试通过，不另开 issue；issue 只记录需求和现网问题。
- PR 描述必须含 `Closes #<号>`、改动说明、测试结果以及开发中问题的解决过程。逐条核对 issue 的验收标准。
- 代码变更必须在同一个 PR 同步更新文档；仓库文档是当前事实（current truth），仓库之外不维护第二份文档。
- 方案改版以 issue 评论追加，写明改了什么、为什么，保留原文作为历史；重大决策使用 [ADR 模板](docs/adr/TEMPLATE.md)。

## 硬规则

- 不许为了让测试通过而削弱、删除、绕过或改写测试；修复导致失败的问题。
- 生成的文件（OpenAPI 快照、生成的客户端等）只能通过生成器或导出流程修改，禁止手改。
- 不做与本 issue 无关的顺手重构。
- finance、web 的价格、数量、金额等交易相关数值必须用精确类型（定点 / Decimal / 项目领域类型），不用浮点；跨接口传输也必须保留精度。
- 本仓库专属 Codex skill 放在 `.agents/skills/<名字>/SKILL.md`，元数据必含 `name` 和 `description`；通用 skill 在 [agent](https://github.com/viramoon/agent/tree/main/skills) 维护，不在各仓库复制。

## 初始化范围与校验

下面的实现范围限制仅用于已完成的 issue #1。后续 issue 按各自的最新审定方案实施，常设的依赖、评审、数据和精度要求继续适用。

issue #1 只写中文文档和仓库组织结构，允许最小文档检查 CI；不写 Rust / Python / TypeScript / JavaScript 实现，不添加 Cargo.toml、package.json、pyproject 等构建配置。未来目录只放 README 说明，未定项写 `TBD` 并说明要填什么，不能把设计占位当成已运行的能力。

提交前检查必需文件、非空内容、相对链接、YAML 格式、文档一致性和 `git diff --check`；PR 上的文档检查必须通过。详细知识放置规则见 [docs/README.md](docs/README.md)。

## finance 专属规则

- Nautilus 从公开镜像 viramoon/nautilus_trader 以 vendor/nautilus_trader 源码 submodule 引入，按 ADR-0003 锁定提交并从源码构建。发布监测与标签核验使用官方 nautechsystems/nautilus_trader。先查配置、扩展点和上游修复。不得直接修改 vendor 或引用未推送对象。必要补丁先在公开镜像的独立分支审查，验证后推送 fertile/main，登记补丁及移除条件，再经 PR 更新指针。匿名递归克隆必须可用。
- 价格、数量、金额必须用定点 / Decimal / Nautilus 精确领域类型，不用浮点；序列化也保留精度。
- IBKR 默认 `IB_ACCOUNT_MODE=paper`。受管 Gateway 的 `live` 仅用于只读访问，必须配置单账户 `IB_ALLOWED_ACCOUNT`，并由 fertile 校验 Gateway 的 `ReadOnlyApi=yes`。仅 [独立执行通道](docs/target-execution.md#独立-live-执行) 可使用专门的 Live 委托网关，要求显式临时授权，禁止自动启用或复用采集连接。账户号、凭据和原始报文不得入仓，操作输出须脱敏。
- 测试不得依赖真实账户环境变量、实盘账户或真实下单；使用隔离配置和可控替身，当前联调仅限另行授权的 paper 环境。
- 先阅读 [Nautilus 边界](docs/nautilus.md)、[连接职责](docs/connectivity.md) 及 [依赖 ADR](docs/adr/ADR-0002-nautilus-dependency.md)。本 issue 不新增任何交易实现或自研核心 crate。

- 改动[自动采集和恢复](docs/integrations/market-ingest.md)时，用 `cargo test --workspace --locked` 和 `PYTHONPATH=python python -B -m unittest discover -s tests -p "test_*ingest*.py"` 核对调度与合成归档。测试目录须在源码树外。
