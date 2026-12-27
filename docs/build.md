# 源码构建与回测冒烟

## 前置与一条命令

在云盒子先按 fertile 的 scripts/bootstrap-box.sh 安装锁定工具并 source /home/box/fertile/env.sh。然后在 finance 执行 `bash scripts/build.sh`，它使用 uv.lock、uv path source 和上游 PEP 517 backend 构建本地 wheel，再安装到持久虚拟环境。没有 PyPI Nautilus wheel 回退。第三方 Python 依赖可以使用 uv.lock 中锁定的普通 wheel。

默认 BUILD_MODE=ci-pr，使用上游 ci-pr-wheel profile，减少骨架验证的构建成本；优化生产构建可显式 BUILD_MODE=release，缓存键会变化。本 issue 不把 CI profile 当作正式发布产物。Rust 数字版本由 rust-toolchain.toml 锁定；上游 build.py 的 RUSTUP_TOOLCHAIN 仅接受 stable/nightly，因此入口清掉继承的同名覆盖，让 cargo 读取锁文件。

源码从 gitlink 指向的 commit 用 git archive 解出。每次未命中时使用独立的源码树与 Cargo 目标目录，完成后清理两者。不得编辑 vendor，补丁流程见 [nautilus.md](nautilus.md)。

## 自维护源码的首次拉取

在 Finance 根目录执行以下命令。已有工作树先同步子模块地址，以免继续从旧地址拉取。Cargo 将 [ibapi 补丁](adr/ADR-0038-ibapi-market-data.md) 缓存在当前 `CARGO_HOME` 的 Git 目录中。首次拉取需能访问两个公开仓库，离线构建时保留 Git 和注册表缓存。

```bash
git submodule sync --recursive
git submodule update --init --recursive
cargo fetch --locked
cargo tree --locked --offline -p finance-ib -i ibapi
cargo test --locked --offline -p finance-ib
```

Nautilus 源码构建使用独立的 Cargo.lock 和 crates.io 版 ibapi，须按[源码构建流程](nautilus.md)另行准备。

## 精简研究工具链

Ubuntu 24.04 x86_64 上可以使用 [bootstrap-research.sh](../scripts/bootstrap-research.sh)。它使用 `toolchain.env` 中锁定的 Rust、rustup、uv、Python 和 LLVM 版本，通过 apt 准备系统编译与下载依赖，并复用源码构建的 LLVM 安装脚本。精简入口跳过 PostgreSQL、Node.js 和 pnpm。

```bash
bash scripts/bootstrap-research.sh --dry-run
bash scripts/bootstrap-research.sh
source "${FINANCE_RESEARCH_TOOLCHAIN_ROOT:-$HOME/.local/share/finance-research}/env.sh"
bash scripts/build.sh
```

`--dry-run` 只显示版本、软件包和目标路径。正式安装会联网，apt 需要系统安装权限。工具默认位于 `$HOME/.local/share/finance-research`，可通过 `FINANCE_RESEARCH_TOOLCHAIN_ROOT` 指定绝对路径。默认构建根为该目录的 `build/`，也可在 bootstrap 时设置绝对路径 `FINANCE_BUILD_ROOT`。生成的环境文件指定 `FINANCE_TOOLCHAIN_ENV`，源码构建优先加载这个环境文件。

安装器使用 `UV_PYTHON_PREFERENCE=only-managed` 选取研究目录中的受管 Python，查找时忽略当前项目和已激活的虚拟环境。同一版本再次执行会复用已安装的解释器。任一步骤失败时保留原有的 `env.sh`。使用锁定的 uv 运行 `bash tests/bootstrap-research.sh` 可在临时目录验证首次下载、离线复用和失败处理。该测试以替身隔离 apt、Rust 和 LLVM。

研究分析依赖按 [Python 研究环境](../python/README.md#研究环境) 安装到已构建的回测 venv。

## 行情投影的 SQLite 依赖

`scripts/build.sh` 按 `uv.lock` 安装 APSW。行情投影使用其 SQLite VFS 接口固定索引目录，依赖 Linux 的 `/proc/self/fd`。升级时使用本次构建的 Python 环境，投影读写在同一进程内都使用 APSW，以共享 SQLite 文件锁管理。现有 SQLite v1 索引格式不变。目录要求和恢复顺序见[本地行情 WAL](market-wal.md)。

## 核对依赖范围

按[上游更新检查](nautilus.md#更新检查和升级)运行 `bash scripts/nautilus-audit.sh "$out"`，使用空目录、固定扫描器和同一公告库，准备临时索引后分别检查 `vendor/nautilus_trader/Cargo.lock` 和本仓锁文件，并用 `uv audit --frozen` 检查 Python 锁文件。空缓存直接执行 `cargo audit` 可能遗漏撤回版本，不能替代完整检查。记录检查日期、工具和库版本，区分安全公告、撤回版本与维护状态。用编译日志核对上游工作区的实际构建依赖，单凭锁文件无法判断某条路径是否会被服务调用。

本仓 Rust 工作区锁定 serde_json 1.0.157，保留原始数值和任意精度特性。变更后用 `cargo test --workspace --locked` 复查精确数值、行情协议与 API，再导出 OpenAPI 和读流样本做字节比对。此处的更新不改变 Nautilus 源码构建使用的独立依赖。

上游 v1.231.0 有单独的 Rust 公告，Python 依赖也约束了 fsspec 2026.2.0。本仓行情和研究目录使用本地文件路径，不接收外部文件系统协议或引用模板。维护时继续使用可信本地目录和合成测试数据。涉及上游版本或补丁时按 [源码升级流程](nautilus.md) 重新构建并做回测与连接回归，不要直接改写 vendor 工作树或跳过上游版本约束。

## 缓存、来源与空间

默认 FINANCE_BUILD_ROOT=/home/box/fertile/cache/finance；内含 wheels、uv-cache、venv、sources 和 logs。旧 cargo-target 目录不参与上游构建。所有运行缓存、生成文件与编译产物位于持久根。CI 显式覆盖为 runner 临时目录，Linux x86_64 / Ubuntu 24.04 是当前验证平台。CARGO_BUILD_JOBS 默认 2、C 扩展编译串行，避免小内存 runner 同时编译大量模块。

缓存键包含 Nautilus commit、实际 Rust / clang 版本、Python ABI、构建模式、high precision、toolchain.env、uv.lock 和构建脚本。缓存 wheel 的摘要与 source-commit 每次核对；安装时明确传 file:// 本地 wheel，verify-source.py 验证 direct_url 和已安装的 .so 扩展位置。日志输出 SOURCE_COMMIT / SOURCE_WHEEL / BUILD_CACHE_HIT / BUILD_SECONDS，可证明来源和冷 / 热耗时。

`research` 依赖组与源码构建共享 `uv.lock`，以统一 NumPy、pandas 等公共依赖版本。CI 在完成两次源码构建与缓存校验后同步该组，再执行研究测试。研究组进入锁文件会改变源码 wheel 和 GitHub 编译缓存键，后续更新该组的锁文件也会使这些缓存失效。

本地实测（Ubuntu 24.04 x86_64、3 vCPU、约 9.7 GiB 内存、ci-pr profile）：完整源码构建与安装 2171 秒（36 分 11 秒），其中 Rust 阶段 17 分 11 秒；不含前置工具链安装。编译后 cargo-target 约 8.7 GiB、隔离 worktree 约 6.9 GiB、已安装虚拟环境约 4.1 GiB，wheel 658 MiB。不同硬件不可直接套用这些耗时，GitHub 冷 / 热运行另见 PR 与 artifact。应预留至少 40 GiB 可用磁盘和 8 GiB 内存，用于完整 Python / Rust 构建、下载与缓存临时文件；清理缓存只删除确认不再使用的旧 key，不删除数据 catalog 或订单状态。保留上次可用 wheel 可加快回退。

## 官方最小示例

执行 `bash scripts/smoke.sh`，通过与示例回测作业共用的 `run_sample` 包装运行 vendor 内的 `examples/backtest/example_01_load_bars_from_custom_csv/run_example.py`。使用上游自带 CSV 和计数策略，核对 BacktestEngine 实际处理了 9 根 bar。包装在 wrangler 转换前拒收预 1970 时间戳，正常运行只生成 smoke 日志。该步骤全程离线，使用模拟账户和上游策略。

CI 使用 GitHub 托管 ubuntu-24.04 runner，checkout submodules，缓存 LLVM、Cargo 下载与源码构建 wheel；setup-uv 的缓存目录与构建入口的 uv-cache 一致。首次构建后立即第二次验证 wheel 缓存，之后的 CI 运行可恢复 GitHub cache；日志、回测与两次耗时上传 artifact。缓存命中仍运行来源校验和上游回测。

源码 CI 在 runner 临时目录准备隔离的样例仓库。它复制锁定的上游示例和策略入口，使用 [合成样本生成器](../tests/backtest_sample_fixture.py) 生成 9 根 bar。冒烟、示例摘要与作业恢复都从该目录运行，保留原引擎、来源校验、HTTP 检查、进程回收和超时断言。源码构建与缓存校验仍从干净的主 checkout 执行。

首次 CI 源码构建与安装 1457 秒（24 分 17 秒），同一 job 的第二次安装与校验 3 秒；这两项不含前置 LLVM 安装、GitHub 缓存传输和 runner 准备时间。该次源码构建、回测及编译缓存保存成功，setup-uv 的默认缓存路径与入口不一致导致收尾失败，已统一路径；最终完整 CI 与跨运行缓存恢复证据见本 issue 的 PR。

## 源码构建 CI 的系统编译依赖

`nautilus-source.yml` 的「系统编译依赖」步骤仅为 apt 的 `update` 和 `install` 指定 runner 的 `/etc/apt/sources.list.d/ubuntu.sources`，沿用其中的 Ubuntu 镜像、更新套件与签名配置。两条命令均排除其它源文件，包括可能返回 HTTP 403 的 `packages.microsoft.com`，并配置 `Acquire::Retries=5`。源文件缺失或为空、官方索引更新有错误、依赖安装失败都会使该步骤失败。apt 继续校验仓库签名和软件包，runner 的全局源配置无需修改。

文档 CI 使用既有的 PyYAML 解析工作流，并用合成替身离线执行 apt 步骤，核对两条命令的源选项、重试上限、软件包清单和失败传播。在已有 PyYAML 和 jq 的环境中可运行 `python3 -B -m unittest discover -s .github/tests -v`。

## 故障与恢复

下载失败重跑同一命令，保留 uv / Cargo 缓存；版本不符先同步派生文件，不能放宽版本检查。源码构建失败修复根因，不回退 PyPI wheel。发现 vendor 脏修改时停止，在镜像按流程提交后更新指针；缓存损坏清理该 key 后重新构建。uv.lock 通过 uv lock 生成，生成文件只经生成器更新。

安装后的调用使用入口输出的 FINANCE_PYTHON 或持久 venv/bin/python；若使用 uv run，带 --no-sync，避免它绕过 wheel 缓存入口重新同步 path 依赖。构建缓存的入口始终是 scripts/build.sh。

## 独立 Wheel 与验收

本地源码构建默认使用 `BUILD_MODE=ci-pr`。普通 PR 和 main 推送只跑[日常检查](ci.md)，完整构建与双模式验收由版本准备人手动启动。显式 `BUILD_MODE=release` 选择上游优化配置，两者都要求 `HIGH_PRECISION=true`。拒绝空值、未知模式、关闭精度或覆盖 RUSTFLAGS、CFLAGS 和 Cargo profile。上游脚本直接运行的默认模式是 release，其他未知值会落入非优化分支，必须经本仓入口。入口仅为上游 Cargo 命令补上 `--locked`，在独立树记录 PyO3 的 rustc 及 model/objects.c 的 clang 与链接实参。校验工具使用 [nautilus_wheel.py](../scripts/nautilus_wheel.py)。两类扩展均验证 16 位小数及 16 字节定点存储。

| 选项 | ci-pr | release |
|---|---|---|
| Cargo | ci-pr-wheel 继承 dev | release |
| Rust opt-level / 声明的 LTO / codegen-units | 0 / false / 1 | 3 / fat / 1 |
| panic / strip | unwind / debuginfo | abort / symbols，附加链接 -s |
| debug assertions / overflow checks / incremental | 均关闭 | 均关闭 |
| Cython 扩展 | 沿用 Python 与编译器默认优化，实测末尾 -O3 | 末尾 -O2，-pipe，函数与数据分段，链接回收、as-needed 和不可执行栈，上游 strip |

Debian 12 上的 ci-pr 实参含 `debug-assertions=off`、`-fuse-ld=lld` 和 `-Wl,-z,norelro`，对应上游 Linux 链接配置。实际 PyO3 ELF 缺少 GNU_RELRO。release 的 RUSTFLAGS 覆盖了该组链接选项，111 个原生扩展都有 GNU_RELRO 和不可执行栈，其中一个启用 BIND_NOW。禁止把 ci-pr 的链接配置用于生产。使用高精度的前提下仍需分别检查 Rust 核心和 Cython 扩展的优化选项。

实参需要单独审计。2026-12-21 在 Debian 12 对锁定源码、Cargo 与 rustc 1.97.1 的记录显示，上游为 nautilus_pyo3 同时请求 rlib 和 cdylib。此时 release 的 rustc 收到 `-C opt-level=3 -C panic=abort -C codegen-units=1 -C strip=symbols -C link-arg=-s`，未收到 `-C lto=fat`。在相同工具链上的最小对照中，仅构建 cdylib 才出现显式 fat LTO。验收核对混合输出的实参，不能依据 Cargo.toml 宣称已启用跨 crate 的 fat LTO。clang 收到 Python 的两次 -O3，release 扩展最后的 -O2 生效。使用 readelf 对安装后的每个扩展记录动态依赖、不可执行栈、RELRO 与立即绑定数量，拒绝内嵌运行时搜索路径。生产要求每个扩展有 RELRO，不允许用开发配置的链接选项替换。

`build.json` 中的 build_id 是构建输入的规范化 SHA-256。包含 gitlink、补丁修订和登记摘要、模式、平台、发行版、libc、Python ABI 和默认选项、Rust、Cargo、uv、LLVM、链接器、关键系统开发包、构建脚本与依赖锁摘要。不同构建机路径、构建时刻等仍可能造成二进制差异。发布与回退必须同时锁定 build.json 和 Wheel 的实际 SHA-256。构建目录上锁，完整成功后才原子发布。损坏的缓存拒绝使用，人工隔离对应 key 后重新构建，不覆盖现有运行环境。

[独立工作流](../.github/workflows/nautilus-wheel.yml) 在两个隔离的 Debian 12 容器分别冷构建和再次复用。运行器清理闲置 SDK 后检查可用内存与磁盘，未达要求直接失败。保留 90 天的 nautilus-ci-pr 和 nautilus-release 各含一个 Wheel、build.json、SHA256SUMS、source-commit。evidence-ci-pr 与 evidence-release 提供冷、热时间、单进程峰值 RSS 和回放记录。只有比较作业通过才有 nautilus-comparison。运行有过期时间，正式发行由主仓保留相同字节和来源，禁止用同版本重编结果替代。重新构建必须重新验收。

可在已经加载锁定环境的 Linux 上用以下方式复现。双模式必须使用独立绝对目录。用同一检出、同一台空闲主机依次采样，记录环境与争用。指定不同的 `FINANCE_RESEARCH_TOOLCHAIN_ROOT` 时，加载其 env.sh 后显式设置 `FINANCE_TOOLCHAIN_ENV=/dev/null`，避免再次加载覆盖路径。

```bash
set -euo pipefail
out=$(mktemp -d)
export FINANCE_TOOLCHAIN_ENV=/dev/null HIGH_PRECISION=true
for mode in ci-pr release; do
  export BUILD_MODE="$mode" FINANCE_BUILD_ROOT="$out/$mode"
  bash scripts/build.sh | tee "$out/$mode.log"
  wheel=$(sed -n 's/^WHEEL_DIR=//p' "$out/$mode.log")
  "$FINANCE_BUILD_ROOT/venv/bin/python" -I -B scripts/nautilus_acceptance.py run \
    --manifest "$wheel/build.json" --output "$out/$mode.json"
done
python3 -I -B scripts/nautilus_acceptance.py compare "$out/ci-pr.json" "$out/release.json" \
  --output "$out/accepted.json"
```

外部复用在相同构建平台设置绝对路径 `FINANCE_WHEEL_DIR` 和独立核准的 `FINANCE_WHEEL_MANIFEST_SHA256`，再调用构建入口。不能从未受信下载目录自行取摘要当信任锚。此路径仍核验配方、实际编译参数、文件名、安装来源及全部原生扩展，不重新编译。换平台、参数、锁或缺失任一信任输入均失败。生产机器从主仓已验证包离线创建独立环境。

回放使用固定时钟、种子 137、合成双股票和期权、净额账户，每次成交收 1 美元。比较订单事件和次序、修改和撤单、部分及全部成交、价格、数量、时间、持仓、费用、现金、权益、盈亏、回撤和完整报告。排除每个订单事件的 event_id UUID，以及报告的 machine_id、instance_id、run_id、run_started、run_finished。保留模拟时长、订单和成交编号。浮点统计序列化为文本并精确比较，金额和数量使用定点与 Decimal，无浮点容差。进程退出后新进程反序列化成交并重建持仓和现金，不重发委托。固定预期由独立账本计算，禁止只比较两个引擎是否相同。

默认预热后 7 轮各 20,000 条行情。吞吐分母为引擎 run 耗时。信号回调耗时与相邻回调间隔按最近秩记录 p50、p95、p99，后者不代表交易所网络延迟。CPU 为进程 CPU 时间与墙钟比，启动包含新解释器导入引擎。可在 run 命令加 `--soak-seconds 86400 --interval 30` 并使用全新输出路径，每轮写入 .samples，记录 RSS、CPU、延迟、结果摘要和跨进程恢复。出现漂移或异常退出则失败。只有实际满 86,400 秒才标记 completed_24h，另需主仓系统服务故障恢复与数据库观察。

## 同机回放基线

2026-12-21 在 Debian 12 x86_64、4 个 CPU 配额、16 GiB 内存、Python 3.12.13、Rust 1.97.1、Clang 22.1.8 上测试。对应本仓回放程序提交 `9640161a37cc079d7c33a669d9e08e743e9c8089` 和上游 `27a8e54e7ac3c57d6cbf8891f0283dfbaee97317`，两套独立 venv 均开启高精度。先 ci-pr 再 release，7 轮各 2 万条行情，中位吞吐分别为每秒 45,928 和 152,680 条。反向顺序复测，使用 `--rounds 11 --quotes 100000`，结果如下。

| 实测项 | ci-pr | release |
|---|---:|---:|
| 10 万条引擎中位耗时，毫秒 | 2,232.38 | 619.57 |
| 中位吞吐，条/秒 | 44,795 | 161,401 |
| 新解释器导入中位数，毫秒 | 4,213.22 | 1,013.88 |
| 业务回放中位耗时，毫秒 | 20.15 | 12.20 |
| 信号 p50 / p95 / p99，纳秒 | 1,071 / 2,033 / 5,288 | 861 / 1,152 / 2,604 |
| 回调间隔 p50 / p95 / p99，纳秒 | 15,312 / 39,379 / 116,883 | 5,048 / 7,080 / 29,974 |
| 引擎 CPU，占单核 | 99.39% | 99.57% |
| 进程峰值 RSS，KiB | 1,546,000 | 522,896 |
| Wheel 字节数 | 689,685,662 | 188,974,466 |
| 热缓存安装与校验，秒 | 12.73 | 4.86 |
| 冷构建单进程峰值 RSS，KiB | 5,599,816 | 3,181,100 |

两批均通过独立预期和逐字段比较，规范化业务摘要为 `3f6cb3dbfb7c92e89cb99157e9f973cfbe4555265107115d3aa8bbeb0bdd93bd`。本地 Wheel 的 SHA-256 分别为 `fefdfc98ea9f4a35f6f7780e41ec779717cd929405a98c98b2bd9eb2463ff52a` 和 `dd5aff75d3ffe1fa0c16e811e991baf11e384614f28241a929bc459b90dd940d`。正式核准以主仓锁定的独立工作流产物为准，禁止把本地摘要跨构建套用。

本次上游脚本内部冷构建耗时分别为 37 分 11.43 秒和 59 分 1.54 秒。外层 ci-pr 含封装、安装与验证耗时 40 分 23.58 秒。release 首次外层耗时 59 分 41.23 秒，因早期验证器只接受 linux 标签而中止，修正为校验实际 manylinux 标签后复用原字节完成安装及校验。两次构建存在短时并发，ci-pr 编译期间还清理了已完成阶段的中间文件，冷构建开销仅用于容量规划。后续 CI 以全新容器冷构建和同容器重复安装计时。

综合两次回放、峰值内存、包体和 RELRO，生产选择通过完整业务验收的 release。这里测的是单引擎合成负载和回调，实际吞吐受模型、CPU、数据和并发影响。另需观察长期资源趋势、数据库与整栈恢复，短时回放不能替代 24 小时验收。
