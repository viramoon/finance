# NautilusTrader 源码维护

当前来源：[上游 v1.231.0](https://github.com/nautechsystems/nautilus_trader/releases/tag/v1.231.0)，commit 27a8e54e7ac3c57d6cbf8891f0283dfbaee97317，submodule 路径 vendor/nautilus_trader。GitHub 将该 release 标为 Latest 且 prerelease=false，名称仍含 Beta。gitlink 锁 commit，不能用 master / develop 的移动头代替版本。

```sh
git clone --recurse-submodules https://github.com/viramoon/finance.git
cd finance
bash scripts/build.sh
bash scripts/smoke.sh
```

源码构建、缓存与持久路径见 [build.md](build.md)。Nautilus 提供 Strategy / Actor、TradingNode、Backtest、风险 / 执行、IB adapter、Parquet catalog 和 Python API；当前 [API](api.md) 已提供只读示例回测查询，包装此处同一上游示例生成 JSON；本次验收只用离线合成数据。Nautilus 源码没有修改。

## 日线时间戳下界

finance 在有符号时间戳进入 Nautilus 前校验 Unix epoch 下界。1970-01-01T00:00:00Z 及之后的有效时间戳可用。预 1970 历史不可进入研究 catalog 或回测，最长回测样本从首条可用观测计算。

源码构建的 v1.231.0 回归测试中，原生 `BarDataWrangler.process` 将 1969-12-31T00:00:00Z 转成 `18446657673709551616`。按原始顺序写入时 catalog 拒绝乱序，按转换后的时间排序后却能写出带错误时间的 Parquet，随后 `catalog.bars()` 解析文件名失败。原生 `BacktestEngine.add_data()` 接收并重排这批数据，`run()` 抛出 `OutOfBoundsDatetime`。finance 的检查在转换前拒收，显式丢弃后 epoch 及次日的两个 bar 均可写入、读回并完成回测。接口与行为见 [Python 研究与分析](../python/README.md#unix-epoch-边界)。

## 版本唯一来源

fertile/deploy/toolchain.env 为维护源，finance 的 toolchain.env、rust-toolchain.toml、.python-version、.uv-version 是派生文件。运行 `python scripts/sync-toolchain.py /path/to/fertile/deploy/toolchain.env` 同步，--check 校验；uv.lock 通过 uv lock 生成，禁止手改。选择的 Rust 1.97.1 与上游精确一致，uv 0.11.33 符合上游 required-version，Python 3.12.13 落在 >=3.12,<3.15 内；LLVM 22.1.8 提供 clang / lld，满足上游未指定最低版本的编译器要求。finance CI 可独立读取派生文件，不需跨私有仓库 token；系统集成时必须与 fertile 维护源核对。

## 更新检查和升级

[只读工作流](../.github/workflows/nautilus-upstream.yml) 每周一 04:17 UTC、手动及相关 PR 运行。也可以在已加载固定工具链的 finance 根执行以下命令。在仓库外新建空目录存放报告。

```bash
out=$(mktemp -d)
bash scripts/nautilus-audit.sh "$out"
cat "$out/upstream.md" "$out/security.md"
```

每次都使用新的空报告目录和独立临时 `CARGO_HOME`。脚本只对当前两份 `Cargo.lock` 执行 `cargo fetch --locked`，填充 crates.io 索引再调用固定的扫描器，退出时清理临时缓存。所用 Linux 目标为 `x86_64-unknown-linux-gnu`。这一步需要联网，另留约 1 GiB 临时空间，本次实测注册表缓存约 771 MiB。索引缺失时，即使扫描器退出码与漏洞数相符，仍然可能漏报撤回版本。JSON 模式存在错误输出、命中数不符、公告库为空、忽略公告、来源未覆盖或锁文件条数不符均中止。修复网络或工具后换空目录重跑，不能拿旧报告补缺项。

`security.json` 的 `registry` 逐仓列出锁中 crates.io 包版本总数和已撤回的精确版本。撤回、停止维护和 unsound 警告与漏洞分列，均需要人工复核。2026-12-21 用 RustSec `068bac9e95e91bee1954a626d600301380d8cbe2` 从空索引复核，Nautilus 的 862 个包版本中有 5 个撤回，分别为 `chacha20 0.10.1`、`pin-project-lite 0.2.17` 和 `serde`、`serde_core`、`serde_derive` 的 `1.0.229`。Finance 的 195 个包版本中无撤回，另有两条未维护警告。发现撤回需核对上游原因、构建链路、历史归档及替换版本，不得自动改锁。

核对 `/releases/latest` 的正式标记、标签剥离后的 commit、上游 URL、本地 gitlink、补丁版本和构建元数据。若原标签移动，检查直接失败。预发布只作观察。临时裸库只读本地对象、抓取差异，绝不检出或执行候选。保留 JSON 的依赖、profile、构建文件摘要、变更路径数与 Markdown 对比链接。构建树审计在 finance 工作目录独立执行，不继承上游忽略项。扫描异常和命中公告分别处理。维护人必须分析每条命中、可达性、缓解措施、修复版本及复查时间。检查任务无写权限，不改依赖、不自动开升级 PR、不部署。

2026-12-21 核查时 GitHub Latest 仍是上述锁定提交，差异为 0。观察到的 v2.0.0rc11 有 6,897 个变更路径（不折叠重命名），项目元数据迁到 python/，构建后端改为 maturin，Python 要求变为 >=3.13,<3.16，Rust 为 1.100.1，许可声明变为 LGPL-3.0-only。须重新评估 API、构建、许可、持久格式和适配器，不能直接切换。当前 finance 的 Rust 工作区没有直接引入其 crate，Python 层通过原生模块使用模型、引擎、目录与适配器。现有边界校验继续留在 finance。

同日 cargo-audit 0.23.0 与 RustSec 数据库 `6fe4086e32f60eab01f048dee05c271c9b681994` 检查到上游锁 908 项中有 33 条漏洞公告，其中 21 条对应这次 Linux 的普通或构建依赖树。另有 15 条未维护、18 条 unsound、5 条撤回警告。finance Rust 锁未命中漏洞。uv 检查 32 项，fsspec 2026.2.0 的两条记录关联同一 CVE-2026-104851。限制为受信本地路径，拒绝外部引用模板和不可信协议。命中依赖树无法证明业务可达性，也不能据此豁免。评审状态仍为 `review_required`，发布前须复核当期报告及处置记录。

升级由维护人开独立 issue 和 PR，先看上游变更及公告，再同步版本源、公开 gitlink、补丁基线、编译器摘要与锁。对照旧版测试历史目录读写、交易日历、金额边界、API 与合成委托回放。运行 [双模式验收](build.md#独立-wheel-与验收) 和主仓 T3、T7、Paper、恢复、安装与回滚。各仓 CI 通过后按依赖顺序合入，主仓才锁对应提交。回退使用旧公开提交及旧版已验收 Wheel 和对应环境，复核清单及业务状态。存在格式变更时先从备份恢复到隔离目标并对账，不能只换库。

## 镜像与补丁

[ADR-0003](adr/ADR-0003-nautilus-source-submodule.md) 保留上游公开 submodule。当前没有必须修改核心的需求。建立长期分叉会增加同步、安全修复、发布及许可审查负担，私有 URL 还会阻断匿名 clone。用对应源码归档、已验收 Wheel 和只读镜像应对可用性风险。只读备份可以独立维护，不能把访问凭据写入 URL。

1. 先用配置、插件、现有扩展接口或向上游提交修复。只有阻断性缺陷、监管要求或上游不可用时才评估建立公开的 viramoon/nautilus_trader。公开前确认再分发权，不把私有补丁或凭据带入镜像。
2. 保留 upstream remote，按原对象同步标签及只读上游引用。独立分支 `fertile/patch/<issue>` 从精确基线创建，PR 评审后进入 `fertile/main`。禁止改写已发布的基线或补丁历史。对新基线用新集成分支重放仍有必要的补丁。
3. [补丁登记](../patches/nautilus.json) 当前为修订 0、空列表。首次补丁必须同时提交登记格式校验与测试。每项包含独立编号、基线、分支和已推送的 commit、责任人、原因与备选方案、上游 issue 或 PR、回归用例、性能数据、许可影响、移除条件和复查日期。每次改变补丁集增加修订号，重新构建并验收。当前入口拒绝任何未支持的补丁集。
4. 匿名从新目录递归 clone 并验证镜像对象可达后，才允许在 finance PR 同步 URL、gitlink、审计逻辑及派生版本。上游合入修复后按移除条件复测，删除多余补丁。最后一个补丁移除时切回公开上游。禁止依赖 vendor 工作目录、未推送对象、私有凭据或移动分支。

## 分发检查

本基线按 [LGPL v3](https://www.gnu.org/licenses/lgpl-3.0.html) 或其后续版本声明。参照 LGPL 第 2、4、5 条和 [GPL v3 第 6 条](https://www.gnu.org/licenses/gpl-3.0.html#section6)。本清单供工程评审，实际分发方式由发布负责人和法律人员复核。

- 分发源码时保留版权、许可证、免责声明及原文件通知，修改版标明改动和日期，按适用条款提供完整源码。单纯内部运行与对外提供副本的义务不同。
- 分发 Wheel 或组合制品时显著说明使用 NautilusTrader，随附 GPLv3、LGPLv3 和通知。提供与二进制精确对应的完整库源码、必要依赖、所有修改、构建及安装脚本和锁文件。网络分发应在下载处提供等价、无额外费用的对应源码获取方式并保持可用。不能只给最新分支、补丁或仓库首页。
- 组合使用应允许用户修改库及为调试修改进行逆向工程。优先使用兼容的可替换共享库。若具体链接方式不满足条件，随附最小对应源码和可重链接的应用代码、材料及必要安装信息。对 Rust 静态链接进扩展的部分也要审查。官方安装核验仅用于鉴别官方产物，保留从源码构建、在独立环境替换兼容库和重打包的能力。
- 同时复查 PyPI、Cargo、Node、Python 运行时及捆绑工具的许可证与再分发条件，保留软件清单。源代码、通知或重链接条件缺失时停止对外发布。
