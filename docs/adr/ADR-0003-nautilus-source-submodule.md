# ADR-0003　Nautilus 源码、补丁与独立 Wheel

已采纳。取代 [ADR-0002](ADR-0002-nautilus-dependency.md) 的依赖获取方式。最初决定见 [#3](https://github.com/viramoon/finance/issues/3)，按 [#192](https://github.com/viramoon/finance/issues/192) 修订镜像、验收及分发约束。

## 决策与边界

使用公开的 https://github.com/nautechsystems/nautilus_trader.git 作为 vendor/nautilus_trader submodule，基线 v1.231.0 对应 27a8e54e7ac3c57d6cbf8891f0283dfbaee97317。上游仍将项目标为 Beta。保留精确 gitlink、工具链、依赖锁和构建实参。Python 通过 uv path source 解析依赖，由上游 PEP 517 后端从隔离的 Git 归档构建 Wheel。禁用从 PyPI 获取 Nautilus Wheel 的回退。Rust 若直接依赖核心 crate 也使用同一份 path 源码。

无源码补丁时不建立长期分叉。配置、扩展点及上游修复优先。旧决策提议首次补丁切私有镜像，会使公开递归克隆和 CI 依赖额外凭据，现予替代。只有上游可用性或必要补丁要求时才评估公开镜像 viramoon/nautilus_trader。分离只读上游引用、补丁分支与经评审的 fertile/main。补丁先推送并经测试合入，再更新公开 gitlink。禁止在 vendor 工作目录改动后依赖本地对象。具体登记、回归、移除和回切流程见 [维护手册](../nautilus.md)。

## 理由与代价

源码与工具链可核查，代价是冷构建的 CPU、内存和空间。将上游 Wheel 与应用迭代解耦。构建身份区分模式、补丁、工具链、依赖锁、平台和 Python ABI。实际 SHA-256 区分同一配方的不同二进制。命中仍核验来源、实参、高精度、安装后的扩展字节和业务结果。双模式独立运行，金融字段及独立预期精确一致才可进入主仓验收。release 使用 panic=abort，进程恢复是验收项。CI 产物不直接等同正式发布。只有主仓经批准提升相同摘要的优化产物。

## 升级和分发

只读评估稳定版与预发布差异、锁和安全公告。独立升级 PR 重放必要补丁、验证历史数据、API、交易事件、回测、性能和恢复。保留旧 gitlink、Wheel、报告、工具链及隔离恢复点。对外分发执行 [LGPL 和第三方检查](../nautilus.md#分发检查)，包含精确对应源码、版权与许可、替换或重新链接能力，不能仅提供改动部分。

实操见 [构建文档](../build.md)。
