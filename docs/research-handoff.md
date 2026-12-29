# 在本地核对研究交接的五项证据

一份回测汇总、一组耗时和几天例子可能足以查报价端点。要复核连续资金，还需把原日历、全部逐日记录、
原始数量依据与执行假设联系起来。生成信号又需要独立的模型、特征和预测证据。
[离线核对器](../python/fertile_finance/domain/research_handoff.py) 分开给出五项结果，每项包含
`verified`、`missing`、`first_affected` 和 `passed`。保留缺口之后仍可单独核实的案例。

| 项目 | 实际检查范围 | 不能推断的内容 |
|---|---|---|
| 文件 `files` | 独立锁定的清单、对象 kind/id/version/digest、本地内容、上游依赖和当前许可 | 清单里没提到的一天是否空仓 |
| 案例 `cases` | 精确合约身份、方向、进出时刻、指定新鲜度内可见的独立报价 | 原始申报量、成交及收益 |
| 原计划 `plans` | 每天的决策或未出手原因、现金、固定张数或原数量规则、限价、费用、时延和流动性 | 原预测是如何得到的 |
| 信号 `signals` | 可见特征、训练输入及截止、冻结的模型与参数版本、逐日预测摘要和方向 | 模型重训一致性或任意黑盒策略 |
| 资金 `ledger` | 重新计算逐日现金、余仓、费用、风险、成交审计和日末摘要 | 券商确认、未平仓的最终收益 |

## 最小例子

取三天独立给定的交易所日历，只收到中间一天的一笔案例。它有准确的合约、方向、决策、进出时刻和两端合格报价，
缺张数和执行配置。文件可通过，案例只覆盖中间一天。第一和第三天为 `missing_day`，中间一天为
`missing_quantity` 与 `missing_execution`。不能用统一压力张数补齐原委托。

补齐全部显式状态、初始可用美元、原始计划和费用后，才能沿同一账户复算。再提供逐日原账摘要才能对账。
没有特征和预测时保留“信号依据不足”。只改方向会破坏原清单摘要。在另一份完整清单里，也需独立核对方向与预测是否匹配。
只改日末摘要影响账本结论，不能改写独立的计划回放结论。

```bash
PYTHONPATH=python:tests python -B -S -m unittest test_research_handoff test_window_attribution test_option_replay
```

[合成示例](../tests/test_research_handoff.py) 中的 `complete` 构造原始输入，`scope` 构造隔离的授权目录。
在获准进程内按下列方式核对。由接手人从独立记录锁定 `manifest` 和交易所日历，不能用待核实包自行重算期望摘要。

```python
from fertile_finance.domain.research_handoff import PrivateInputs, inspect_handoff
from fertile_finance.runtime.research.handoff import save

inputs = PrivateInputs(catalog, local_objects, permitted, now_ns, blind_start_ns)
report = inspect_handoff(
    inputs,
    manifest,
    calendar=calendar,
    endpoint_age_ns=endpoint_age_ns,
)
name = save(private_local_store, report)
```

## 交付与权限

- [输入类型](../python/fertile_finance/domain/handoff_evidence.py) 复用
  [不可变目录](research-data-contracts.md)。`Handoff` 以 `study_plan` 锁定
  `content` 的规范字节。提供交易所会话及半日市、样本范围、模式、账户和一日一条 `Record`。
  每条明确给出不交易原因或 `Case`，且订单键唯一。方向、日期、合约、进出时刻、报价版本、张数依据、
  最低佣金、模型、预测及原日末凭证都进入清单。计划级授权与每份外部证据分别核对。
- 原始行情与模型保留在现有获准环境。`local_objects` 只接受本地映射，按精确引用提供内存中的
  受控对象或已验证的上游字节。使用相同规范化规则锁定 `factor_panel`、`model_artifact`，
  `dataset_options` 使用从原始不可变区间重构的时间轴摘要。核对者传入的映射必须来自可信本地读取器。
  已有外部格式需先在获准端做明确适配及版本登记。仅有路径、外部引用、摘要或自报成功都不足以认定可复现。
- 只检查开发集。对清单及每个依赖先检查目录、时点、质量、许可有效期与当前任务授权，遇到留出、撤权、
  不可访问或摘要不符即停止使用相应数据。每次复核重新检查，不执行包里的代码，不创建传输或训练服务。
  [保存操作](../python/fertile_finance/runtime/research/handoff.py) 使用已有私有 `Local`，
  按运行和结果摘要写入并读回。报告只存日期、固定原因码、范围、模式、核对状态和摘要，不附原始价格、
  账户、路径、策略参数、受限模型或凭据。仍需按权限控制报告本身。
- `complete`、`selected_cases` 和 `summary_only` 分开。`locked_plan` 只能证明固定计划。
  `regenerate_signal` 必须实际重算指定的开发集方向信号并逐日对上才能认定原信号通过。
  `replacement_data`、`replacement_strategy` 与 `stress_quantity` 必须标明父清单摘要，
  运行身份不同，不能作为原实验的证明。父摘要只用于追溯，原实验仍须单独按原清单核验。
- 当前最小执行器沿用[现金账本](window-attribution.md)的单腿日内多头，每个交易日最多一笔。
  端点核对使用单独的年龄限制，成交按原计划送达时钟和报价有效期。未决退出可验证当日余仓，
  后续资金路径被阻断。不能跨缺口推定持仓为零。原始日末凭证由原运行端调用 `closes(path)` 冻结。
- 最小信号执行器为固定单特征阈值方向模型，按 `prediction` 绑定特征、决策时刻、模型版本及方向。
  它检查原模型的逐日预测，不重训、不替代合约生成器。其余模型、缺失报价或不支持的交易语义须保留缺项，
  不把补设规则升级为原策略。
