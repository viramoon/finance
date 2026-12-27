# 按改动范围验证 Finance

[Finance CI](../.github/workflows/ci.yml) 是 PR 入口。每次运行保留文档、相对链接、YAML、Skill 元数据、关联 issue 与 PR 描述检查，以及 Repository Data Guard 对历史、净差异和钩子的检查。按事件 SHA 核对合并提交及两个父提交，在完整检出中比较基准树和合并树。路径以 NUL 分隔，重命名拆成删除和新增，所有命中的作业取并集。具体路径以[分类器](../.github/ci.py)为准。

| 改动 | 在必查项以外运行的作业 |
| --- | --- |
| L0 普通说明文档、AGENTS.md、Skill 说明 | 无。不会拉取 Nautilus 子模块或启动编译。编辑标题、正文或转为待评审时只复查轻量项，修改目标分支会重新分类。 |
| L1 可独立测试的事件收益、事件窗、宏观事件、因子图等模块，分层与数据防护逻辑 | unit 在锁定 Python 上运行 Ruff、格式基线、分层及不依赖原生扩展的模块测试。 |
| L2 读流、指标与部分独立 Rust 测试 | [api](../.github/workflows/api.yml) 运行工作区构建、格式、Clippy 和单测，重复导出 OpenAPI 和读流并比对版本化契约。协议目录还选中 unit。 |
| L2–L3 其他涉及 Rust 与 Python 的模块、SQL 迁移、交易风险、许可、账户、恢复 | api 加 [source](../.github/workflows/nautilus-source.yml)，保留源码构建与缓存核验、全部 Python 单测和静态检查、行情投影、HTTP、故障恢复、策略回放、隔离的 Paper 与 Live 离线校验。 |
| 构建或发布输入、分类器、工作流、未映射路径、特殊文件模式或空差异 | 运行上述全部作业、[双模式 Wheel 和比较](../.github/workflows/nautilus-wheel.yml)、[上游评估](../.github/workflows/nautilus-upstream.yml)。 |

无法读取完整差异或核对提交身份时，分类失败。在数据防护通过的前提下，缺少选择结果默认运行对应任务。即使这些任务全通过，分类失败仍会阻断汇总。数据防护失败时不启动后续构建。汇总要求计划完整、选中的作业成功、复用工作流的末尾步骤给出完成标记，只有计划外作业可以跳过。取消、失败、缺失和意外跳过都会阻断汇总。

## 并发与合并检查

并发组由仓库、工作流、PR 编号和事件类别组成。新提交只取消同一 PR 旧代码检查。手动重跑用运行 ID 单独分组，不取消最新提交的检查。正文修改使用独立组和独立的 Finance PR metadata 汇总，以免覆盖同一 SHA 的 Finance CI summary。

既有子作业名称可能增加调用方前缀。启用必检时，先在普通和纯文档 PR 验证 Finance CI summary 始终返回结果，保留文档与数据检查。若已配置旧必检，由管理员核对新旧名称映射后并行启用，再移除已覆盖的旧名称。不要要求仅在编辑时出现的元数据汇总在每次提交都存在。

## 证据、回放与回退

原有 ha-runthrough 推送仍执行 api、source，二者也可分别手动运行。上游评估保留每周及手动入口。正式 Wheel 仍在 main 的构建输入变更或手动触发时独立运行，保持 ci-pr、release 和比较作业，按原名保留五份制品。总仓仅接受精确 main 提交的独立 Wheel 运行，PR 中的复用工作流仅供审查。准备发行版、打标签、发布与部署分别授权。

在仓库根目录用已安装 PyYAML 的 Python 运行回归。最后一行可用两份本地 Git 引用回放实际净差异。

```bash
python3 -B -m unittest discover -s .github/tests -v
python3 -B -m unittest discover -s tests -p test_data_guard.py -v
actionlint .github/workflows/*.yml
git diff --check
PYTHONPATH=.github python3 -B -c 'import ci; print(sorted(ci.changed_jobs("origin/main", "HEAD")))'
```

后续按层级和运行尝试分别记录样本数、排队与执行耗时、端到端中位数及 P95、各作业累计分钟、取消次数和源码缓存命中。未执行的作业不计为缓存命中。回退时通过新 PR 一起还原入口、子工作流、分类与对应测试及文档，复核旧必检名称，确认 API 和源码构建恢复逐 PR 执行。保留已有 Wheel 证据，不调整正式依赖锁。
