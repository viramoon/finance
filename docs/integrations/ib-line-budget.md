# IBKR 参考额度与旧接口

受管生产按[共享峰值、交接预留和有限历史](../market-contracts.md)动态求解。额定 100、最多常驻 95，实际可用更少时收紧。历史登记窗口和同时在途请求独立限制。以下静态条目只用于兼容旧配置。

[ADR-0298](../adr/ADR-0298-three-source-l1.md) · [私有配置](market-radar.md) · [分钟采集](market-ingest.md)

## 预算与轮询

账户最多 100 条共享线，TWS 和其他客户端计入 reserve。静态额度为 lines 减 reserve，core、locked 的获准参考合约去重后必须能容纳。IB 历史请求另受配速限制。股票、ETF、OPRA、TotalView 分配均为零，不能借用余量。保留旧合法 profile 的解析，实际写者不启用扫描或动态池。

总仓 scripts/production_policy.py 原第 623 行的 scanner={} 及 scripts/market_seats.py 五池只作升级兼容。旧主机只发静态参考清单、起点及总额、预留。修改授权后按总仓生命周期受控重启，保留 Theta、私有 socket 和两套归档触发条件。

## 共享事件与覆盖查询

旧 `LineScheduler`、`DepthBudget`、20 秒驻留、焦点簿和 PaperSubscriptionOwner 仅保留合成回放与旧查询模型。独立 API 不装配它们，真实传输拒绝。需求 GET 和合法 PUT 返回 disabled 与空需求。未装配读源的接口保持原有 503 或空态。已知的历史覆盖区间按原本地回调解释，未知、未覆盖和真实零值不同。

## 集成与数据去向

参考 L1 见雷达行 l1，历史分钟在 minutes-v1.sqlite。不要添加第二个订阅所有者、深度许可或轮转守护进程。股票用 EQUS，期权用 Theta。故障时核对权限、是否为实时数据、最后回调、连接代次与 pacing。

## 两日持仓量与 0DTE

现行查询使用雷达 interest 接口和 Theta 公布的 OI。按实际根、到期日、行权价和方向对照两日，未报告不补零。T+1 OI 不得回填为当日已知。保留旧 OPRA 观测结果仅供历史核验。
