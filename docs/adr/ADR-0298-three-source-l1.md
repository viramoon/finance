# ADR-0298 三源行情分工、静态参考合约与分钟归档

状态：已采纳

日期：2026-12-27

适用范围：Finance 的采集、许可、分区、只读 API 和研究任务，以及 Fertile 生产宿主边界

关联：[总纲 #298](https://github.com/viramoon/finance/issues/298)。本决定取代 [ADR-0156](ADR-0156-event-driven-radar.md) 的动态席位、[ADR-0166](ADR-0166-market-ingest.md) 的全市场 IB 股票补录和 [ADR-0255](ADR-0255-minute-source-plan.md) 的股票候选源计划。沿用 [ADR-0163](ADR-0163-history-archive.md) 的双副本和 [ADR-0219](ADR-0219-drive-colab-tasks.md) 的任务边界。

## 背景

同一股票的综合成交量、盘中可见量、供应商拆股调整价与未复权价格不能互补。旧的扫描、股票轮询、期权轮转和深度占用共享行情线。直接关闭雷达又会切断 Theta 逐笔、参考合约分钟写入和私有读接口。实际许可、可用起点、交易所附加条件、覆盖率和全市场吞吐均须在授权环境核验，产品名不能证明 entitlement 或数据完整。

## 决策与备选

[规格勘误 #446](https://github.com/viramoon/finance/issues/446) 删除原表中的 SUMMARY 分钟授权。[SUMMARY 规格](https://databento.com/docs/datasets/equs-summary)未列出 `ohlcv-1m`，盘中统计不能还原分钟 OHLCV。MINI 下限采用[产品公告](https://databento.com/blog/databento-us-equities-mini-now-available)日期，未以付费账户核验。

| 资产 | 唯一新增采集源 | 可核对的口径 |
| --- | --- | --- |
| 全美股票、ETF | Databento US Equities Standard | SUMMARY 从 2018 起按 T+1 取日线，价格限常规时段，综合量含盘前盘后。MINI 从 2023-03-28 起取 1m，盘中和日内回测均锁 MINI，原生 side 不推断。Definitions 以当时可见的有效期含退市记录，行动、因子独立版本化 |
| 美股和指数期权 | ThetaData Options Pro | 本机 Terminal 独占流。实收 trade_quote、option.1m、日链、公布日 OI、EOD 与二阶 Greeks 保留各自可见时刻与授权 |
| 到期月期货、指数、宽度 | IBKR | 最多 100 条共享线扣 reserve 后静态订阅。分别批准实时清单和历史起点，禁自动换月 |

长期主干是闭合的 `bars.1m`，保留明确的日线和期权事件例外。按各自交易日历对齐实际时间戳，休市、未报告和无成交分开。禁止用加总两种量、跨口径连续合约、全市场秒柱或多档簿来掩盖缺口。

四个生产入口同时冻结。

1. 可执行程序不装配 PaperSubscriptionOwner。20 秒 OPRA/OI/Greeks 轮换、TotalView、深度预算及旧权限扫描均不能触发真实请求。保留合成回放和原有只读空态。
2. 普通 collector 只接 replay。ib、ib-delayed、九股分钟 CLI、旧股票订阅在入口或真实连接边界拒绝。独立加密入口也只接顶档及既有非深度事件。
3. 雷达忽略旧 scanner、盘前、到期、异动抢席和股票 backfill。实时与逐分钟历史各自按批准参考清单过滤，拒绝从持仓、关注、期权或历史目录推断权限。
4. automatic 不下载 Nasdaq 名录。分钟库只新增参考合约工作，生产研究任务把股票缺口交给 EQUS 单独队列。Theta stocks 的 nqb、utp_cta、nasdaq_basic 冻结，旧合成样本仅用于协议回归。

## 影响与验证

| 风险 | 实现与离线验收 |
| --- | --- |
| 一停全停 | serve-radar 继续持有目录锁、tape-v1.sqlite、minutes-v1.sqlite 和 radar.sock。EQUS 子进程独立锁与库，失败单独重试。equity_writer 验证子进程退出后 GET 仍为 200，test_ingest_three_sources 验证周期检查不抢锁 |
| 丢失 L1 | 雷达行添加可选 l1。收齐 bid/ask、双方量、last、last_size、累计量。单调段内做差，倒退、时段或会话重置先建基线，隔离 delayed。见 radar/tests/reference_cases.rs |
| 宽度误判 | 只有 TICK-NYSE/NASD 放行零和负值。AD/VOL 的 BidPrice、AskPrice、BidSize 分别映射涨、跌、平并刷新活性，不能当报价或虚构 last。见同组 Rust 回放与 test_ingest_references |
| 跨夜与老合约 | 合约到期日、交易所、乘数均须匹配。期货 useRTH=0，纽约前日 18 时至当日 17 时，常规 1380 分钟。交易日期独立于 XNYS。超过到期两周年返回 outside_lifecycle，转显式 DBN/CSV 种子。见 minute_sync/reference_tests.rs 与 test_ingest_references |
| 价格、量与版本漂移 | Databento 固定九位小数由整数和十进制文本直接转换。raw_unadjusted、公司行动版本、旧 split_adjusted 分开。计划、请求、归档和研究文件均绑定产品。见 test_ingest_databento 与 test_ingest_three_sources |
| 秒级膨胀 | 1s 与近期 L1 只进有界本地列式缓存。L1 历史计划最远 12 个月，缓存更短。最多 32 只、5 个交易日、16 GiB，超限先淘汰未保护项，无空间拒写。测试覆盖越界、保护、精度、缺口、双副本和禁跨流 |

**精度边界**　Finance 不对金融值做浮点运算。锁定的 rust-ibapi 在 Extended 历史接口中已把 OHLC 和量解码成 binary64，Finance 在 SDK 边界立即转文本，并拒绝无法安全解释的手数。无法由此证明上游原始十进制无损。既有文本快照接口固定 RTH，不能代替跨夜请求。该限制不适用于 Databento 整数路径。

**切换与回滚**　先验证私有授权、磁盘余量、旧库一致备份与双副本。升级在原 SQLite 事务中扩展旧 390 根约束，旧股票页保留原来源，禁止强删或重建目录。撤销 EQUS 配置可单独停流。整版回滚使用总仓上一受信版本和对应版本库备份，先禁用旧股票入口，避免旧二进制自动恢复轮询。不要让两代写者共用目录。

## 后续工作

- Fertile 维护单一 `sudo ./install.sh production`。发布时更新 Finance 指针和锁定环境，保留 production_service.py 的 automatic、checkpoint、archive 和受控重启。现有至少一个 IB/Theta 授权会启动雷达。仅 EQUS 的独立宿主编排仍须由总仓支持。
- 总仓基线 403bee3 的 scripts/production_policy.py 第 623 行仍注入 scanner={}。移除此默认值，改显式 core、locked、full_market.references。scripts/market_seats.py 的五池收敛到静态去重数与 reserve，Web 不再给冻结池分席。旧有效配置可过渡，Finance 不分配动态席位。
- 授权运维核对点时名录、公司行动更新、供应商硬费用上限、全市场实测容量、特殊休市与到期日。期货采用 CMES 模板，CFE 和具体产品的特殊时段应另核。缺乏完整证据的分区仍标缺口。上游若提供保留原始文本的扩展时段快照，复核后单独升级。
