# ADR-0003　Nautilus 源码、补丁与独立 Wheel

已采纳。取代 [ADR-0002](ADR-0002-nautilus-dependency.md) 的依赖获取方式。最初决定见 [#3](https://github.com/viramoon/finance/issues/3)，按 [#192](https://github.com/viramoon/finance/issues/192) 修订镜像、验收及分发约束。

## 决策与边界

使用自维护的公开镜像 `https://github.com/viramoon/nautilus_trader.git` 作为 `vendor/nautilus_trader` 的 submodule 来源。锁定官方 v1.231.0 对应的 `27a8e54e7ac3c57d6cbf8891f0283dfbaee97317`，补丁修订为 0。官方 `nautechsystems/nautilus_trader` 是发布监测、标签核验与候选版本对比的依据。两个仓库的默认分支都不参与版本选择。

保留精确 gitlink、工具链、依赖锁和构建实参。Python 通过 uv path source 解析依赖，由上游 PEP 517 后端从隔离的 Git 归档构建 Wheel。禁用从 PyPI 获取 Nautilus Wheel 的回退。Rust 若直接依赖核心 crate 也使用同一份 path 源码。

本次修订将镜像作为常规获取渠道，即使补丁为空也保持该来源。配置、扩展点及上游修复优先。分离只读上游引用、补丁分支与经评审的 fertile/main。补丁先推送并经测试合入，再更新公开 gitlink。禁止在 vendor 工作目录改动后依赖本地对象。具体登记、回归、移除和升级流程见 [维护手册](../nautilus.md)。

## 理由与代价

公开镜像让维护人控制基线的保留和补丁评审，同时保持匿名递归克隆及 CI 可用。维护人承担镜像同步、对象可达性和官方安全公告跟踪责任。构建身份包含公开来源 URL 和 `.gitmodules` 摘要，切换获取渠道时即使提交相同也需重新构建、验收。冷构建需要额外的 CPU、内存和空间。

将上游 Wheel 与应用迭代解耦。构建身份还区分模式、补丁、工具链、依赖锁、平台和 Python ABI。实际 SHA-256 区分同一配方的不同二进制。命中仍核验来源、实参、高精度、安装后的扩展字节和业务结果。双模式独立运行，金融字段及独立预期精确一致才可进入主仓验收。release 使用 panic=abort，进程恢复是验收项。CI 产物不直接等同正式发布。只有主仓经批准提升相同摘要的优化产物。

## 升级和分发

只读评估稳定版与预发布差异、锁和安全公告。独立升级 PR 重放必要补丁、验证历史数据、API、交易事件、回测、性能和恢复。保留旧 gitlink、Wheel、报告、工具链及隔离恢复点。对外分发执行 [LGPL 和第三方检查](../nautilus.md#分发检查)，包含精确对应源码、版权与许可、替换或重新链接能力，不能仅提供改动部分。

实操见 [构建文档](../build.md)。
