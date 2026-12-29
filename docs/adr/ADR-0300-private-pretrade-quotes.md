# ADR-0300 本机下单前报价和期权预检

状态为已采纳，日期为 2026-12-28。适用于 Finance 的 Paper、独立 Live 入口和期权雷达。依据 [#300](https://github.com/viramoon/finance/issues/300)、[v2](https://github.com/viramoon/finance/issues/300#issuecomment-8123871152) 和 [v3](https://github.com/viramoon/finance/issues/300#issuecomment-8123910633)。

## 背景

执行前需要当前可成交的对手价和双方挂单量。最后一笔成交可能已经很久，交易发生时附带的顶档也可能已变动。生产上股票、期权的行情分工见 [ADR-0298](ADR-0298-three-source-l1.md)。执行连接继续独立核验账户、计划、持仓、委托和临时授权。

## 决策与备选

1. 股票仅使用本机 EQUS.MINI 的 `mbp-1`。保留独立模拟用的外部文件。Paper 与 Live 命令只允许通过 `ibkr-frozen` 显式选择被冻结的 IB 报价路径。未配置本机执行许可就停下。提交期间不请求采集和付费补数。信号参考价与已审定的最大偏离决定区间，买入比较卖一，卖出比较买一。限价同时满足价差、最小变动单位、订单和会话限制。成交价不决定放行。EQUS.MINI 和 SMART/Paper 的可见盘口可能不同，按原委托引用另行核对实际成交偏差。
2. Theta Terminal 的唯一连接持有者仍为 `serve-radar`。在原 TRADE 流上按合约申请 [QUOTE](https://thetadata.net/docs/Streaming/US-Options/Quote-Stream.html)，每条请求使用递增 ID 并核对[确认](https://thetadata.net/docs/Streaming/Verify-Stream-Requests.html)。优先级为持仓、在途挂单、私有静态清单、限时候选。合约过期或退出集合则退订。独立内存槽只保留最新值，私有查询队列有上限，慢读者不占用成交队列。期权委托仍禁用。未采用独立 WebSocket 或交易进程冷启动拉价。
3. 股票和期权执行预检都要求事件与本机接收时间在 3 秒内，纽约正常时段内，代次、序号、双边价量和时间经复读保持一致。Theta 连接连续 10 秒无有效流量即重连，重连后清空并逐一确认。心跳不能延长安静合约的报价有效期。未获确认的合约无值。[全市场成交流](https://thetadata.net/docs/Streaming/US-Options/Full-Trade-Stream.html)也包含 QUOTE，协议帧没有逐条订阅来源标签。仅主动订阅确认后收到、事件时间不早于本次确认的更新有资格进入内存槽，不从成交记录或历史配对提取校验价。无法仅凭这一帧证明由哪项订阅触发。
4. 行情目录须为同用户 0700，私有 socket 为 0600。执行进程没有新增跨用户读权限。不同 uid 时停止，禁止给执行目录放宽权限、跨用户复制原始行情或将本地接口暴露到 Web。执行机与采集机由不同账户持有时由总仓另审最小权限代理。私有 socket 的同用户进程属于同一信任域，须限制登录和本地程序。持仓与挂单更新只发送合约集合，不传账户或数量。
5. Theta 实际可用的订阅上限及带宽仍待持有者在已获权环境核验。默认不开通，配置后本地默认上限 16，不能据此声称有额度。未来期权交易仍须独立审定价差绝对值与比例、中价起挂和让价规则、标的报价与 Greeks 口径，冷启动 snapshot 也需单独审定。

## 影响与验证

[执行手册](../target-execution.md)和[雷达说明](../integrations/market-radar.md)分别列出启用条件和错误表现。检查 `test_pretrade_execution.py` 和 Rust `radar::quote_stream` 合成回归，核对关闭、超限、重连、权限、报价变动、满负荷下成交落账。合成测试不证明实盘授权、真实行情时效或吞吐上限。

## 后续工作

总仓接入私有配置与受控重启，同时核对同用户限制。现有盘中 IB 股票信号上游仍停用。本次不恢复该链路，不自动开启交易或改变任何授权。
