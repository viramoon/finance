# 价格指标扩展

本页记录 v1.0.0 单标的价格工具所用的变体。周期以实际收到的闭合 K 线计数。API 目录提供完整组件 ID、参数、输出列和默认值。公式中的价格及前置递推值沿用同一条序列的价格基准。预览、批量、增量和重启使用[统一指标内核](indicators.md)。递推状态保留 64 位小数，展示时按指标输出精度舍入。

## 动量和区间位置

| 组件名 | 口径 |
| --- | --- |
| `smi` | Blau 随机动量。分子为收盘减区间中点，分母为高低区间宽度。两边分别执行两次 `fast_period` EMA 后相除再乘 200。主线的 EMA 形成信号线。 |
| `tsi`、`smi_ergodic` | 价格变化与绝对变化分别用慢、快周期 EMA 平滑。比值乘 100，另输出主线 EMA 及主线减信号的柱值。这两个名称共享同一计算口径。 |
| `stochastic` | 在 `period` 范围内算收盘百分位置。以 `fast_period` SMA 得到 K，再以 `signal_period` SMA 得到 D。 |
| `kdj` | 同一收盘百分位置用系数 `1/fast_period` 和 `1/signal_period` 递推 K、D，两者初值为 50。J 为 `3K−2D`。 |
| `williams_r` | `100 × (收−窗口最高) ÷ 窗口高低差`。 |
| `stoch_rsi` | 以 `period` 计算 Wilder RSI，再用 `fast_period` 的 RSI 高低区间求百分位置，并用 `smooth_period`、`signal_period` 两级 SMA 得到 K、D。 |
| `roc`、`momentum` | 与 `period` 根前收盘比较，分别输出百分收益和绝对价差。 |
| `ppo`、`macd_v` | 快慢收盘 EMA 的差除以慢 EMA 或慢周期 Wilder ATR，再乘 100。另给出主线 EMA 和主线减信号的柱值。 |
| `cci` | `(典型价−均值) ÷ (0.015 × 典型价窗口平均绝对偏差)`。 |
| `cmo` | `100 × (窗口涨幅和−窗口跌幅和) ÷ (窗口涨幅和+窗口跌幅和)`。涨跌幅使用收盘差值的绝对量。 |
| `ultimate_oscillator` | 分别对 7、14、28 根求买入压力之和与真实波幅之和的比值，以 4、2、1 加权。买入压力为收盘减当根最低价和前收盘中较低者。 |
| `trix` | 串联三个同周期收盘 EMA，输出第三级相对上根的百分变化。 |
| `kst` | 10、15、20、30 周期 ROC 分别经 10、10、10、15 周期 SMA，按 1、2、3、4 加权求和。信号为主线 SMA。 |

EMA 使用完整窗口均值为种子。各平滑层依次预热。先有足够观测，再遇零分母时返回 `undefined`。平滑输入的无定义读数保留缺值。KST 的任一 ROC 分母为零会重新预热该分支及合成信号。

## 均线、趋势与水平位

| 组件名 | 口径 |
| --- | --- |
| `wma`、`rma` | WMA 按 1 到周期数由远及近线性加权。RMA 用 Wilder 系数 `1/period`，以首窗均值初始化。 |
| `dema`、`tema` | 一级到三级同周期 EMA 记为 E1、E2、E3。DEMA 为 `2E1−E2`，TEMA 为 `3E1−3E2+E3`。 |
| `hma` | 对 `2 × WMA(半周期) − WMA(全周期)` 再算平方根周期 WMA。半周期与平方根周期向下取整且最少为一。 |
| `kama` | 净位移绝对值除以窗口内逐根绝对位移之和得到效率比。在慢周期 30 和快周期 2 的 EMA 系数之间插值并平方，用它递推均线。第一个完整变化窗口用其前收盘作种子。 |
| `dmi_adx` | Wilder 平滑正向和负向移动及真实波幅，得两条方向线。ADX 为相对方向差的 Wilder 平滑。相等的高低延伸记零，零波幅或零方向线总和给零。 |
| `donchian`、`keltner` | Donchian 为包含当前根的窗口最高、最低及中点。Keltner 以收盘 EMA 为中轨，两侧加减两倍同周期 Wilder ATR。 |
| `supertrend`、`chandelier_exit` | Supertrend 递推高低中点两侧三倍 ATR 的跟随带。收盘越过当前带时换边。Chandelier 分别取窗口最高减三倍 ATR、窗口最低加三倍 ATR。 |
| `parabolic_sar` | 由最早两根收盘和高低点决定初始方向、止点和极值。按 0.02 起步、每次突破趋势极值增加 0.02、最多 0.20 的加速因子追踪极值。 |
| `aroon`、`vortex`、`choppiness` | Aroon 基于最近的窗口极值距今根数。Vortex 对本根高与前根低、前根高与本根低的绝对差分别求和并用真实波幅之和归一化。Choppiness 将真实波幅之和除以窗口高低差后取对数，再以周期对数归一化。 |
| `ichimoku` | `tenkan`、`kijun` 为 9、26 根高低中点，`senkou_a` 为两者均值，`senkou_b` 为 52 根高低中点，`chikou` 为现收盘。API 输出观测时点的原值，绘图的前移与后移是展示变换。 |
| `pivot_points` | 以最近一个已结束的观测交易日的高、低、末收点计算经典枢轴及三对水平位。跳过无观测的交易日。 |
| `linear_regression_channel` | 以 K 线序号对收盘价做最小二乘拟合。中轨为当前拟合端点，上下轨加减两倍总体残差标准差。 |

## 波动率

- `bollinger_percent_b` 和 `bollinger_bandwidth` 复用布林带的总体方差与双倍标准差口径，从原始窗口计算比值。带宽是两个外轨的差。%B 用收盘减下轨除以带宽，BandWidth 用带宽除以正中轨。%B 的带宽为零或 BandWidth 的中轨非正时无定义。
- `atr_percent` 用 Wilder ATR 除以正收盘价，再乘 100。
- `parkinson_volatility` 取 `ln(高/低)^2 ÷ (4 ln 2)` 的窗口均值的平方根。`garman_klass_volatility` 从高低对数变化平方的一半减去按 `2 ln 2−1` 加权的开收对数变化平方，再对窗口均值开方。
- `rogers_satchell_volatility` 对每根计算 `ln(高/收)ln(高/开)+ln(低/收)ln(低/开)`，再对窗口均值开方。`yang_zhang_volatility` 用隔夜与开收收益的样本方差，加权组合 Rogers–Satchell 项和开收方差后开方。四种估计均未年化。所需价格非正时窗口无定义，直到该观测离开窗口。

[Blau SMI](https://www.tradingview.com/support/solutions/43000707882-stochastic-momentum-index-smi/) · [Ergodic](https://www.sierrachart.com/index.php?page=doc/StudiesReference.php&ID=142) · [布林派生量](https://www.bollingerbands.com/bollinger-band-rules) · [OHLC 波动率估计](https://cran.r-project.org/web/packages/TTR/refman/TTR.html)
