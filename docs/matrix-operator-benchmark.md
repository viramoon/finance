# 矩阵研究的算子归属与离线规模测试

[矩阵任务](matrix-research-tasks.md) 的设备请求、实际执行算子和最后得到的研究结果需要分别核实。
本页的 [基准入口](../python/fertile_finance/runtime/research/matrix_benchmark.py)
只生成无量纲数列，只在本进程运行。不会读取行情或账本、分配云端机器、发起付费会话或产生正式研究排名。

## 先看实际算子

- 分片、汇总、SDK 挖掘报告和节点自检记录 `operator_routes`、`fallback_reasons`。
  每对值依次是执行者和实际算子。多种执行者可以共存。兼容字段 `actual_backend` 在单一路由时给出实际后端，
  混合时只代表主路径或首分片。遇到空路由、未执行或复用，设备名本身不足以证明发生过计算。
- [算子实现](../python/fertile_finance/domain/matrix_operators.py) 对完整支持的滚动和、滚动均值、
  时序排名及截面排名使用真正的 torch 张量，验证结果设备。保留预热期、掩码和同值平均排名。
  含不支持节点的整个 DAG 使用 NumPy 或 Decimal，记录 `unsupported_tensor_dag`。
  多标的截面交集回到标准库，有效掩码不同的 Spearman 对在主机上重新取交集和排名。
- 默认任务只记录执行者。基准才逐段同步。主机时钟记录 `stages_ns`，CUDA 事件另记 `cuda_events_ns`，
  同步等待为 `sync_ns`，`peak_device_bytes` 是 torch 分配器观察到的峰值。设备、等待和主机时间可能重叠，
  禁止直接相加。CPU 端没有设备事件或设备内存，空值不能换成零字节显存。
- 交易域保留 Decimal、整数及原有精度约束。只有无量纲矩阵和训练进入浮点运算。
  所有主链测量都与同一输入的 NumPy FP64 首次结果逐格比较掩码、排名摘要、有效配对、相关值、预测、方向和整数回放分数。
  另用 Decimal 抽检两个因子的三个完整截面和三个因子对。误差上限为绝对值 1e-8，排名、空值、计数、方向和分数必须一致。
  同一后端重跑须有相同输出摘要。独立 FP32 控制组使用不同精度口径，不能放宽主链验收。

## 在隔离机器上复算

使用项目 Python 环境和 NumPy。可选 torch 需与机器匹配。将输出保留在获准的仓库外临时目录。
运行大组前检查内存。仅 FP32 原始矩阵就有 390 MiB，还需容纳临时张量、CPU 参考和主机副本。

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH=python:tests
python -B -m unittest test_matrix_benchmark test_matrix_factor_mining_and_corr
python -B -m fertile_finance.runtime.research.matrix_benchmark --suite smoke
python -B -m fertile_finance.runtime.research.matrix_benchmark --suite ladder --seed 278 --repeats 2 --retries 1
python -B -m fertile_finance.runtime.research.matrix_benchmark --suite large --repeats 1
python -B -m fertile_finance.runtime.research.matrix_benchmark --suite masked --repeats 5
python -B -m fertile_finance.runtime.research.matrix_benchmark --suite gram --repeats 5
```

- `smoke` 是阶梯中的最小组。默认用独立的固定种子整数网格、同值、约 5% 缺失及下一期目标。
  `ladder` 分别增大时间长度 T、资产 N、因子 F 和每次读取的试验数 B，另有两组相同 TNF。
  `large` 对照 64 × 32,768 与 256 × 8,192。输入生成不计入计时，读取为本地内存字节流并核对摘要。
  使用四期均值、截面排名、带掩码的 Pearson 相关、按时间切分并隔开一个预测期的岭回归。
  每个 B 改变惩罚参数，训练输入为空时按中心值填补，只用后续合成整数目标做方向回放。
- 每轮交替先后顺序，对照每次重建掩码和一次准备后复用。仅一个尝试内同一不可变数据块可以命中，
  换块、结束或失败即失效。两臂都重新做相关性、训练和验收。不跨授权、任务或进程共享客户数据。
  B 为 1 时没有第二次可复用的计算。按输入、规则、版本、后端和规模分组，保留首轮启动、失败与重试。
- `masked` 单独对照预加载 Decimal 单块，只在复用臂保留准备结果，矩阵计算每次重做。
  首轮准备耗时随预热行一同记录。后续交替配对，要求计数和输出逐次相同。这里只报告单块核心耗时。
  `gram` 单独对照预加载 FP32 面板，按每个时点的截面标准化，再求归一化 Gram 矩阵。
  乘加工作量约 2TNF²。对照完整 NumPy 矩阵及前四个因子的 FP64 结果，上限 5e-5，禁用降精度矩阵乘。
  两项对照都使用一次预热和指定次数的正式测量。
- `matrix-benchmark.v1` 每行记录形状、尝试和上次尝试、输入和输出摘要、首次导入、读回、准备、
  主机与设备传输、算子、回放、验收和本地释放。以所有尝试的 `duration_ns` 之和除以通过验收的
  `effective_trials` 之和。也可以对一个成功的逻辑任务直接用末次 `ns_per_effective_trial`，
  其中已包含此前失败时间。不得把重试累计字段重复相加。分母为零时不计算。
- 无 GPU、缺依赖或无可核验托管回执时输出 `unmeasured` 与原因。尝试失败记录类型，不带上游报文。
  本地释放只包括暂存块的清理。队列时间、真实远端读取、租用与回收、美元和 CU 没有证据时保持未知。
  真正比较托管路径时，还要把同一清单的授权、排队、启动、上传下载、结果验证及确认回收并入总时长。
  费用也须包含失败尝试并除以有效试验数。会话探活或设备申请成功不能充当测量。

## 单条计算图的面板峰值

NumPy 与 torch CPU 按同时存活的输入和节点结果估算面板峰值。先计入已准备的所有输入，每次生成结果后、释放已用完的参数前再计数。所有面板形状和类型相同，最高数量乘以单面板字节数即为下方脚本输出的 `panel_peak_bytes`。这项估算不包含算子内部临时数组。CUDA 路径仍读取 torch 分配器的实测峰值。分片回执的 `peak_memory_bytes` 取 Python 跟踪峰值与各候选向量路径峰值中的最大值。

[离线微基准](../tests/benchmark_factor_dag.py)对 128 行、16 列无量纲整数连续应用 16 或 256 次绝对值，分别核验 Decimal 和可选 NumPy FP64 的逐格结果。单链每步只需一张输入和一张结果，两种深度的 NumPy 面板峰值均应为 `2 × 128 × 16 × 8 = 32,768` 字节。

向量结果转回 Decimal 时，每个输出面板单独复制一次 34 位上下文。有限值仍从浮点数的往返字符串构造，按半偶舍入至小数点后 12 位并去除末尾的零。非有限值仍记为缺失。舍入标志不会传回调用方。

对照不同版本时用同一个脚本，把 `PYTHONPATH` 指向待测版本的 `python` 目录。每组预热一次，取五次进程 CPU 耗时中位数。另测一次 `tracemalloc` 峰值，覆盖求值和返回值转换，排除定义构造与原始输入生成。

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 PYTHONHASHSEED=0
PYTHONPATH=python:tests python -B -m unittest test_factor_dag_execution
PYTHONPATH=python python -B tests/benchmark_factor_dag.py
```

## 一次本地测量

共享 CPU 上用 Python 3.12.13、NumPy 2.5.4 和 torch 2.9.1 CPU，按以上方法限制线程。
下表是阶梯两轮共四次的总耗时除以有效试验数，单位毫秒，含首次导入。后台同时有源码构建，不能据此作采购决策。

| T × N × F | B | NumPy | torch CPU |
|---|---:|---:|---:|
| 32 × 6 × 4 | 1 | 801 | 10391 |
| 32 × 128 × 4 | 1 | 1604 | 905 |
| 512 × 6 × 4 | 1 | 579 | 637 |
| 32 × 6 × 32 | 1 | 333 | 440 |
| 32 × 6 × 4 | 4 | 24 | 30 |
| 64 × 32 × 8 | 2 | 567 | 518 |
| 64 × 8 × 32 | 2 | 504 | 1150 |

56 次本地运行通过验收，最大绝对误差小于 4.45e-15。另有 14 条未测。大组只测 NumPy，使用
`measure(shape, repeats=1, backends=("numpy",))` 遍历 `LARGE`，每次两个试验。
64 因子时两臂全流程耗时分别为 158.12 秒和 149.78 秒，256 因子时为 188.94 秒和 213.80 秒。
两组掩码阶段均缩短，但总耗时受其他阶段及主机争用影响。先检查重复准备、Decimal 转换与回传，
再用相同的获准输入和有效试验口径判断是否值得试用 GPU。当前没有可核验的 GPU 临界规模或托管加速比。


两项独立控制均为一次预热后五次取中位数，单位秒。主机并发负载变化较大，只在相同形状的同一对照中解释。

| Pearson 单块 F × 观测 | 重建耗时 | 准备阶段占比的中位数 | 复用耗时 |
|---|---:|---:|---:|
| 64 × 32,768 | 23.093 | 75.0% | 3.825 |
| 256 × 8,192 | 15.726 | 57.2% | 7.489 |

两臂输出和有效配对数一致。复用列不含预热中的首次准备。

| FP32 面板 T × N × F | NumPy 标准化 | NumPy Gram | torch CPU 标准化 | torch CPU Gram |
|---|---:|---:|---:|---:|
| 390 × 1,024 × 256 | 10.898 | 3.336 | 35.230 | 8.211 |
| 390 × 256 × 1,024 | 4.178 | 6.027 | 41.964 | 26.976 |

输入体积相同，第二行矩阵乘的理论工作量是第一行的四倍。两组实测绝对误差均小于 1.85e-6。
