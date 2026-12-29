# NautilusTrader 源码维护

Finance 从[自维护的公开镜像 viramoon/nautilus_trader](https://github.com/viramoon/nautilus_trader) 拉取 `vendor/nautilus_trader`。gitlink 锁定 `27a8e54e7ac3c57d6cbf8891f0283dfbaee97317`，与[官方 v1.231.0](https://github.com/nautechsystems/nautilus_trader/releases/tag/v1.231.0) 指向同一提交。补丁修订为 0，源码未改动。镜像默认分支和官方开发分支的变化不会升级 Finance。

```sh
git clone --recurse-submodules https://github.com/viramoon/finance.git
cd finance
bash scripts/build.sh
bash scripts/smoke.sh
```

已有独立克隆在切换来源后执行下列命令。使用多个 Git worktree 时，先检查共享的子模块配置，避免将仍依赖旧地址的工作树一起切换。

```sh
git submodule sync -- vendor/nautilus_trader
git submodule update --init --recursive -- vendor/nautilus_trader
git -C vendor/nautilus_trader remote get-url origin
git -C vendor/nautilus_trader rev-parse HEAD
```

构建前校验 `.gitmodules` 声明的路径和公开 URL、gitlink、源码 HEAD 及补丁清单。发布环境可复用没有 origin 的本地 Git 对象缓存。Wheel 构建身份包含 `source_url` 和 `.gitmodules` 的 SHA-256。切换来源时要重新构建、验收并核准新清单，旧缓存不能用于新配方。详见 [build.md](build.md)。

Nautilus 提供 Strategy / Actor、TradingNode、Backtest、风险 / 执行、IB adapter、Parquet catalog 和 Python API。当前 [API](api.md) 提供只读示例回测查询，包装同一上游示例生成 JSON。验收只用离线合成数据。

## 日线时间戳下界

finance 在有符号时间戳进入 Nautilus 前校验 Unix epoch 下界。1970-01-01T00:00:00Z 及之后的有效时间戳可用。预 1970 历史不可进入研究 catalog 或回测，最长回测样本从首条可用观测计算。

源码构建的 v1.231.0 回归测试中，原生 `BarDataWrangler.process` 将 1969-12-31T00:00:00Z 转成 `18446657673709551616`。按原始顺序写入时 catalog 拒绝乱序，按转换后的时间排序后却能写出带错误时间的 Parquet，随后 `catalog.bars()` 解析文件名失败。原生 `BacktestEngine.add_data()` 接收并重排这批数据，`run()` 抛出 `OutOfBoundsDatetime`。finance 的检查在转换前拒收，显式丢弃后 epoch 及次日的两个 bar 均可写入、读回并完成回测。接口与行为见 [Python 研究与分析](../python/README.md#unix-epoch-边界)。

## 版本唯一来源

fertile/deploy/toolchain.env 为维护源，finance 的 toolchain.env、rust-toolchain.toml、.python-version、.uv-version 是派生文件。运行 `python scripts/sync-toolchain.py /path/to/fertile/deploy/toolchain.env` 同步，--check 校验；uv.lock 通过 uv lock 生成，禁止手改。选择的 Rust 1.97.1 与上游精确一致，uv 0.11.33 符合上游 required-version，Python 3.12.13 落在 >=3.12,<3.15 内；LLVM 22.1.8 提供 clang / lld，满足上游未指定最低版本的编译器要求。finance CI 可独立读取派生文件，不需跨私有仓库 token；系统集成时必须与 fertile 维护源核对。

## 更新检查和升级

[只读工作流](../.github/workflows/nautilus-upstream.yml) 每周一 04:17 UTC、手动及[完整验证](ci.md#bumpversion-与手动完整验证)时运行。也可以在已加载固定工具链的 finance 根执行以下命令。在仓库外新建空目录存放报告。

```bash
out=$(mktemp -d)
bash scripts/nautilus-audit.sh "$out"
cat "$out/upstream.md" "$out/security.md"
```

每次都使用新的空报告目录和独立临时 `CARGO_HOME`。脚本只对当前两份 `Cargo.lock` 执行 `cargo fetch --locked`，填充 crates.io 索引再调用固定的扫描器，退出时清理临时缓存。所用 Linux 目标为 `x86_64-unknown-linux-gnu`。这一步需要联网，另留约 1 GiB 临时空间，本次实测注册表缓存约 771 MiB。索引缺失时，即使扫描器退出码与漏洞数相符，仍然可能漏报撤回版本。JSON 模式存在错误输出、命中数不符、公告库为空、忽略公告、来源未覆盖或锁文件条数不符均中止。修复网络或工具后换空目录重跑，不能拿旧报告补缺项。

`security.json` 的 `registry` 逐仓列出锁中 crates.io 包版本总数和已撤回的精确版本。Finance 的 `ibapi` 由自维护的 Git 仓库提供，按 `Cargo.toml` 和 `Cargo.lock` 核对 URL、版本和完整提交，在 `registry.finance.git_packages` 单列。Nautilus 的独立锁文件没有该例外。撤回、停止维护和 unsound 警告与漏洞分列，均需要人工复核。

2026-12-21 用 RustSec `068bac9e95e91bee1954a626d600301380d8cbe2` 从空索引复核，Nautilus 的 862 个包版本中有 5 个撤回，分别为 `chacha20 0.10.1`、`pin-project-lite 0.2.17` 和 `serde`、`serde_core`、`serde_derive` 的 `1.0.229`。当时 Finance 的 195 个包版本中无撤回，另有两条未维护警告。发现撤回需核对上游原因、构建链路、历史归档及替换版本，不得自动改锁。

发布监测始终查询官方 `nautechsystems/nautilus_trader` 的 `/releases/latest`、近期发布和标签。核对正式标记、标签剥离后的 commit、镜像声明、本地 gitlink、补丁版本和构建元数据。若官方锁定标签移动，检查直接失败。预发布只作观察。评估脚本在临时裸库中从官方仓库抓取基线和候选对象，绝不检出或执行候选。`upstream.json` 用 `source_url` 和 `upstream_url` 分别记录构建镜像和官方仓库，另保留依赖、profile、构建文件摘要、变更路径数与 Markdown 对比链接。

构建树审计在 finance 工作目录独立执行，不继承上游忽略项。扫描异常和命中公告分别处理。维护人必须分析每条命中、可达性、缓解措施、修复版本及复查时间。检查任务无写权限，不改依赖、不自动开升级 PR、不部署。

2026-12-21 核查时 GitHub Latest 仍是上述锁定提交，差异为 0。观察到的 v2.0.0rc11 有 6,897 个变更路径（不折叠重命名），项目元数据迁到 python/，构建后端改为 maturin，Python 要求变为 >=3.13,<3.16，Rust 为 1.100.1，许可声明变为 LGPL-3.0-only。须重新评估 API、构建、许可、持久格式和适配器，不能直接切换。当前 finance 的 Rust 工作区没有直接引入其 crate，Python 层通过原生模块使用模型、引擎、目录与适配器。现有边界校验继续留在 finance。

同日 cargo-audit 0.23.0 与 RustSec 数据库 `6fe4086e32f60eab01f048dee05c271c9b681994` 检查到上游锁 908 项中有 33 条漏洞公告，其中 21 条对应这次 Linux 的普通或构建依赖树。另有 15 条未维护、18 条 unsound、5 条撤回警告。finance Rust 锁未命中漏洞。uv 检查 32 项，fsspec 2026.2.0 的两条记录关联同一 CVE-2026-104851。限制为受信本地路径，拒绝外部引用模板和不可信协议。命中依赖树无法证明业务可达性，也不能据此豁免。评审状态仍为 `review_required`，发布前须复核当期报告及处置记录。

升级由维护人开独立 issue 和 PR，先看上游变更及公告，再同步版本源、公开 gitlink、补丁基线、编译器摘要与锁。对照旧版测试历史目录读写、交易日历、金额边界、API 与合成委托回放。运行 [双模式验收](build.md#独立-wheel-与验收) 和主仓 T3、T7、Paper、恢复、安装与回滚。各仓 CI 通过后按依赖顺序合入，主仓才锁对应提交。回退使用旧公开提交及旧版已验收 Wheel 和对应环境，复核清单及业务状态。存在格式变更时先从备份恢复到隔离目标并对账，不能只换库。

## 镜像与补丁

[ADR-0003](adr/ADR-0003-nautilus-source-submodule.md) 采用自维护的公开镜像。保持公开对象可获取，留存对应源码归档和已验收 Wheel。维护人需跟踪官方安全修复、发布和许可变化。

1. 先用配置、插件、现有扩展接口或向上游提交修复。确需修改核心时，先确认再分发权，不把私有补丁或凭据带入镜像。
2. 保留 upstream remote，按原对象同步标签及只读上游引用。独立分支 `fertile/patch/<issue>` 从精确基线创建，PR 评审后进入 `fertile/main`。禁止改写已发布的基线或补丁历史。对新基线用新集成分支重放仍有必要的补丁。
3. [补丁登记](../patches/nautilus.json) 当前为修订 0、空列表。首次补丁必须同时提交登记格式校验与测试。每项包含独立编号、基线、分支和已推送的 commit、责任人、原因与备选方案、上游 issue 或 PR、回归用例、性能数据、许可影响、移除条件和复查日期。每次改变补丁集增加修订号，重新构建并验收。当前入口拒绝任何未支持的补丁集。
4. 匿名从新目录递归 clone 并验证镜像对象可达后，才允许在 finance PR 同步 gitlink、审计逻辑及派生版本。上游合入修复后按移除条件复测，删除多余补丁。补丁全部移除后，仍从公开镜像获取与官方基线相同的提交。禁止依赖 vendor 工作目录、未推送对象、私有凭据或移动分支。

## 分发检查

本基线按 [LGPL v3](https://www.gnu.org/licenses/lgpl-3.0.html) 或其后续版本声明。参照 LGPL 第 2、4、5 条和 [GPL v3 第 6 条](https://www.gnu.org/licenses/gpl-3.0.html#section6)。本清单供工程评审，实际分发方式由发布负责人和法律人员复核。

- 分发源码时保留版权、许可证、免责声明及原文件通知，修改版标明改动和日期，按适用条款提供完整源码。单纯内部运行与对外提供副本的义务不同。
- 分发 Wheel 或组合制品时显著说明使用 NautilusTrader，随附 GPLv3、LGPLv3 和通知。提供与二进制精确对应的完整库源码、必要依赖、所有修改、构建及安装脚本和锁文件。网络分发应在下载处提供等价、无额外费用的对应源码获取方式并保持可用。不能只给最新分支、补丁或仓库首页。
- 组合使用应允许用户修改库及为调试修改进行逆向工程。优先使用兼容的可替换共享库。若具体链接方式不满足条件，随附最小对应源码和可重链接的应用代码、材料及必要安装信息。对 Rust 静态链接进扩展的部分也要审查。官方安装核验仅用于鉴别官方产物，保留从源码构建、在独立环境替换兼容库和重打包的能力。
- 同时复查 PyPI、Cargo、Node、Python 运行时及捆绑工具的许可证与再分发条件，保留软件清单。源代码、通知或重链接条件缺失时停止对外发布。

## Web3 多账户执行与断流保护

[槽位路由器和看门狗](../python/fertile_finance/runtime/web3_venues.py)以 v1.231.0 高精度源码构建为边界。原生多账号 NETTING 隔离、同簿回测和交易所续期回执跟踪 [#247](https://github.com/viramoon/finance/issues/247)。当前不改 vendor。公开行情采集仍使用原入口，执行凭据另见 [Hyperliquid](integrations/hyperliquid.md) 和 [Binance](integrations/binance.md)。

- 每个执行账户独占中性槽位和一个独立的原生 StrategyId，避免同标的在原生 NETTING 缓存里抵消。组协调器在上层统一计算敞口。使用 `NautilusSlotRouter.for_nautilus` 注入专用空执行引擎、已校验凭据、每槽位策略、原生 InstrumentId 和引擎组件。调用方须核对 F3 标的和原生标的映射。实盘和测试网使用各自明确的环境，模拟和 Paper 禁止构造网络客户端。
- 直接调用两家工厂，以完整槽位名生成 ClientId。借助 `register_venue_routing` 在 `SLOT_<大写槽位>` 逻辑场所键注册，不向物理场所或默认客户端挂路由。订单仍使用真实标的，指令显式传 ClientId。专用引擎只允许本路由器调用，禁止额外注册物理场所路由。原生订单与回报按槽位、策略及订单号分别核对。
- 所有新增订单使用[持久化执行门禁](target-execution.md)。改单走撤后重挂，旧单撤销未确认时返回 False，等终态后按最新行情重算。撤单始终允许。发送超时保留尝试过的预留，冻结全组，只释放确定未发的腿。网络接口返回成功不等于已成交。只有离线传输可在同步确认撤销后直接返回 True，异步路径等回报。
- 装配 `DeadMansSwitchSupervisor` 后先为每侧输入完整的买卖顶档，再从独立定时器调 `tick(now_ns)`，逐帧调 `on_frame`，连接断开立刻调 `disconnect`。首次挂单前和活跃期默认每 10 秒经注入的 `renew` 续期未来 60 秒。Hyperliquid 使用 `scheduleCancel`，Binance USD-M 使用 `/fapi/v1/countdownCancelAll`。后者按标的撤单，前者涉及账户全部订单，需隔离用途。签名、传输超时和交易所回执由部署方传输实现负责，只有明确确认才返回 True。Binance 现货只支持本地主动撤单，进程崩溃时不具备期货倒计时保护。
- gap、reset、连接降级、超龄、续期失败或定时器错过有效窗口会触发停发和跨槽位撤单。停止时调用 `stop`。故障后须全部场所重新桥接、确认撤单及账户一致性，人工解除相应围栏后再调用 `resume(now_ns, reconciled=True)`。单个增量不能恢复盘口，自动恢复也不会替操作人解锁。
- 原生策略按标记价、资金费率和 Binance 组合更新的 `ts_init` 判断数据先后，以处理回调时的策略时钟核对盘口年龄。积压期间盘口已经过期时，迟到的更新不能触发补挂。离线 F3 回放仍使用帧的可见时间。
- `for_nautilus` 使用传入的原生时钟。每腿交给传输前，路由器重新核对授权、围栏和完整在途预留，再读取时钟核对行情与撤单保护有效期。若续期、落盘或前一腿的同步回调期间出现超龄、撤销或停发，阻断后续发送，只释放确定未发的腿。已尝试的腿仍须按交易所回报核对。离线替身可注入同样的时钟，缺省按调用方提供的事件时间推进。
- 监管暂停时立即撤全组报价。未获终态的订单继续占用预留。后续行情和独立定时器共用 `cancel_retry_ns` 重试间隔（默认 1 秒），到期仅向仍有挂单报价的槽位重发撤单。显式撤单与停机可立即执行。早于暂停时刻的积压快照不能用于恢复。恢复后再次断流会立即撤单。
- 门禁用 SQLite 部分索引按市场查找未终结的委托。在同一预留事务里，自成交检查按市场维护最高买价和最低卖价，涵盖同市场其他组及本批已检查的委托。保证金与敞口检查仍读取本组全部在途预留。首次打开旧库时自动建立索引，需预留启动时间和磁盘空间。

## Web3 F3 回放与永续资金费

[加载器](../python/fertile_finance/data_layer/f3_nautilus_loader.py)的 `load_f3_archive(data_root, products)` 按显式选择的 `(source, product)` 读取 [F3 已提交投影](market-wal.md)。只接受本地记录和非展示计算均获准、许可标签一致的产品。投影与采集共用[原子水位写入](../python/fertile_finance/data_layer/watermark_io.py)，投影的读写和故障恢复无需加载 Nautilus。读取归档需要 PyArrow 和 APSW，直接向 `merge_f3_events(*streams)` 传入已授权的有序 [F1 Event](market-protocol.md) 时无需这些依赖。两者都按 UTC 纳秒 `first_available_ts` 归并，等时保留输入顺序。时钟回退或分区断序会中止回放。

|来源与产品|回放内容|
|---|---|
|`hyperliquid/perp-public`|book 全量快照、trades 逐笔成交、perpetual_context 的费率、持仓量和 USD 标记价|
|`binance/spot`、`binance/usdt-perp`|depth 从已桥接快照开始，增量为绝对数量，零量删除档位。trades 保留源端成交口径|
|`binance/usdt-perp-context`|funding_rate 和 open_interest 分流。前者可带 `next_funding_ts`。这份归档**不含标记价**，须从另一个获准来源按可用时钟注入，禁止用盘口、成交价或事后观测倒填|

[回测装配器](../python/fertile_finance/runtime/web3_backtest.py)只接收 `simulate` 策略组。每槽位绑定一个产品和原始 F1 标的，拥有独立现金、持仓和逻辑场所。重复订阅同一物理市场的槽位各自收到行情。现货不计资金费。

- 离线调用 `replay = Web3Backtest(group)`，以 `replay.replay(frames, on_frame=handler)` 驱动策略。将真实可见的外部标记价经 `replay.update_mark(slot_id, mark_price, observed_ns)` 按序穿插到帧之间，已确认的模拟成交经 `replay.record_fill(slot_id, side, qty, price, observed_ns=ts, maker=False, fee=None)` 入账。同一纳秒先逐槽调用 `update_mark`，该调用仅结算更早时点。同刻费率由 `replay` 批量装入，再统一结算。无帧时以 `advance_to(ts)` 或成交结束当前批次。进入更晚纳秒也会先结清上一批，后到价格不会改写已结期间。跨槽位结算或成交失败时，模拟器回退该次调用的账本、模拟现金与时钟，补齐后可重试。外部回调的副作用由调用方处理。回放器不从公共成交推断己方成交，也不会开启执行门禁。用 `replay.advance_to(end_ns)` 结算到指定截止时刻。
- 可用时钟先结算严格早于当前批次的各期，再应用本批上下文、结算到当前纳秒，最后按序回调策略。到期成交先结算旧持仓。Hyperliquid 每 UTC 整点结算。Binance 优先用已公布的下一结算时间，未获下一期时间时回到 UTC 00、08、16 时网格。迟到的过期公告不改写历史。沿用最近可见费率及标记价，资金上下文发生 gap 或 reset 后清除旧值。到期有仓而缺少有效观测时以 `missing_funding_context` 停止。
- `CryptoFundingSimulationModule` 按 `-持仓数量 × 标记价 × 合约乘数 × 资金费率` 计算，使用槽位内唯一结算时刻去重。多头在正费率时支付，空头收取。结算现金与 `AccountSlotLedger.record_funding_settlement` 同步，账本保留毫秒时间和独立 `funding_pnl`。平仓且汇率不变时，净值变化等于双边已实现价差减手续费、加返佣及资金费净额。不同结算币先按组估值政策折算。
- 旧 F3 多档账本的原生离线回放使用锁定的高精度 Wheel 和全新账本。调用 `instruments = replay.add_venues(engine)` 后，每槽位有独立 `Venue(slot_id)`、NETTING 账户和 L2 撮合簿。按产品及原标的匹配槽位，向 `to_nautilus(frame, instruments[slot_id].id)` 传入对应逻辑标的，按标的和类型分别 `engine.add_data`。每个交易标的须提供 L2 数据。Hyperliquid 的 USD 报价按线性合约的 USDC 单位结算，原始报价币保存在标的 `info`。Binance 另传 `MarkPriceUpdate`，其 `ts_init` 是可用时间。
- `SimulationModule` 适配器在消息总线上接收标记价、费率和该逻辑标的的成交，使用模拟时钟和 `SimulatedExchange.adjust_account` 记账。超出原生定点能力的金额拒绝写入。运行 `engine.run(end=end_ns)` 时由引擎独占时钟和成交，禁止同时驱动离线回放。原始 `F3Frame` 仍须在可见时刻交给策略或看门狗处理持仓量及 gap、reset 等控制消息，不能只保存原生价量数据。

[合成回归](../tests/test_web3_funding.py)覆盖双边价差、返佣、手续费、跨期结算与净值对账。各逻辑场所独立消耗流动性，不能评估多个账户竞争同一盘口的冲击。同簿多账户撮合和原生永续资金费统计由 [#247](https://github.com/viramoon/finance/issues/247) 跟踪。
