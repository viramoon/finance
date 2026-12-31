# Finance 日常检查与版本验收

[Finance CI](../.github/workflows/ci.yml) 在 PR 及 main 推送时只申请一个运行器。普通提交沿用 `Finance CI summary`。新提交取消同一 PR 的旧代码检查。修改标题、正文或转为待评审单独显示 `Finance PR metadata`，只复查必查项。改目标分支重新分类。手动重跑与每次 main 推送分别保留自己的检查范围。

## 日常检查

先用基准提交的受信规则对提交历史和净差异做 [Repository Data Guard](data-guard.md) 检查，并回归钩子和拒绝行为。PR 核对合并树的基准、来源与事件提交，main 推送核对 before、after 和检出提交。每次检查必需文档、相对链接、YAML、Skill 元数据和工作流测试。PR 还要核对关联 issue、测试结果和初始化分支的范围。

[分类器](../.github/ci.py) 读取完整 Git 差异，按 NUL 分隔路径，把重命名视作删除加新增。混合改动取并集。

| 改动 | 必查项之外的检查 |
| --- | --- |
| 普通说明文档、AGENTS.md、Skill 说明 | 无 |
| Python、SQL、配置、导出脚本、CI、构建输入或未映射路径 | Ruff、格式基线、分层、独立模块和 Nautilus 构建规则单测，使用独立 SDK 与合成输入验证账户、Paper 和 Live 执行逻辑 |
| Rust 代码、crate 文件或 Rust 工具链 | 加跑格式检查和行情协议测试 |
| Finance API、行情协议 crate、协议目录、工作区 Cargo 清单或锁 | 再测 OpenAPI 兼容与重复导出、读流和期权流的 WS/SSE 契约及快照 |

空差异和特殊文件模式至少运行 Python 检查。差异不可读、身份不符、计划缺项、检查失败或意外跳过都会阻断汇总。数据防护和文档仍须通过，各自的结果可在同一作业的步骤中查看。日常 CI 不递归检出 Nautilus，不启动源码构建、双模式 Wheel、Rust 全工作区构建或重型端到端验收。

## bumpversion 与手动完整验证

准备总仓版本时，先确定准备锁定的 Finance main 提交。在 Actions 选择 main 并手动发起下列两项。记录各自的运行链接和实际提交号，逐一核对与候选 SHA 相同且已成功。若分支在两次触发之间前进，不能把不同提交的结果合在一起采信。

1. [Finance 完整验证](../.github/workflows/full.yml) 调用 [API](../.github/workflows/api.yml)、[源码构建](../.github/workflows/nautilus-source.yml) 和[上游审计](../.github/workflows/nautilus-upstream.yml)。包含 Rust 工作区构建、测试与 Clippy，重复导出及制品，Nautilus 源码与缓存复验、完整 Python 测试和类型检查、行情投影、HTTP、故障恢复和策略回放。汇总要求三项都成功且末步完成。子工作流保留手动入口，上游只读审计另保留每周检查。
2. [Nautilus 双模式 Wheel](../.github/workflows/nautilus-wheel.yml) 独立构建 ci-pr 和 release，精确比较业务结果并保留[原有五份制品](build.md#独立-wheel-与验收)。总仓按工作流路径、main、提交号、运行与制品摘要核验来源。日常检查及完整验证的汇总都不能替代这份正式证据。

手动排查也可单独运行上述工作流。完整验证和生成制品不会修改总仓版本或锁，不会发布、部署或执行真实交易。

[IBKR 回执测试](../tests/test_accounts_ibkr_reports.py)只在回放时加载 `ibapi.decoder`。源码环境未安装 `ibapi` 时，仍收集全部用例，跳过依赖 SDK 的回放并运行时间解析测试。独立执行环境使用[锁定的 SDK](../scripts/requirements-paper.txt) 和离线传输替身运行全部用例。

## 本地回归

在仓库根目录使用安装了 PyYAML 的 Python、jq、Git 和 actionlint。最后一条命令可替换为要回放的两份本地引用。

```bash
python3 -B -m unittest discover -s .github/tests -v
python3 -B -m unittest discover -s tests -p test_data_guard.py -v
actionlint .github/workflows/*.yml
git diff --check
PYTHONPATH=.github python3 -B -c 'import ci; print(sorted(ci.changed_jobs("origin/main", "HEAD")))'
```

账户注册管道测试在同一解释器中调用通常独立运行的工具。测试结束时恢复原日志设置，避免影响后续研究委托状态投影的告警检查。安装测试依赖后可在同一进程用合成输入按以下顺序复验。

```bash
PYTHONPATH=python:tests python3 -B -m unittest -v test_accounts_channels test_research_dispatch_views
```
