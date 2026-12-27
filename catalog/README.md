# 行情采集、历史数据与 Parquet 目录

finance-collector 在数据根的 catalog 下写入 Nautilus v1.231.0 可直接读取的 Bar，finance-api 读取同一数据根的 collector 状态。配置和启动命令见 [运行手册](../RUNBOOK.md)。测试数据源用 config/collector/replay.csv 的十进制 OHLCV 形成合成行情，用于持续演练。replay 状态不可用作真实市场行情。

获准持久化的 F1 多事件流使用独立的 [WAL 与市场事件 Parquet](../docs/market-wal.md)，投影目录位于 `catalog/market-events`。

数据根与研究根应位于 Git 工作树之外。回放 CSV 属于 [已登记的合成 fixture](../.data-guard/sources.json)。实际行情、数据库和导出文件的目录约定见 [数据入仓防护](../docs/data-guard.md)。

## 输入与恢复

BarSource 按标的订阅、接收闭合 bar，并支持按时间区间回补。输入标识为完整 Nautilus 标的 ID，如 SPY.ARCA。价格与数量从源到存储均为十进制字符串 / 定点对象，时间为 UTC 纳秒。单个 writer 按标的、bar 规格和 UTC 日期分组。Nautilus v1.231.0 在 data/bar/<完整 bar type> 下扫描时间区间文件，跨日拆文件，文件名使用上游生成的起止时间。

writer 是通过 finance 构建入口安装的 Nautilus Python 包及其原生扩展，直接使用上游 ParquetDataCatalog.write_data。Rust 采集进程复用该持久子进程，每批确认后才更新已落盘进度。这样能使用已锁定版本的高精度 Arrow schema 与文件命名，避免重复链接另一套上游 persistence / DataFusion 依赖。目标 catalog 所在文件系统的暂存区写入完成并 fsync 后，原子 rename 发布文件，再同步父目录并原子更新 finance-state/collector/watermarks.json。每个实时采集存储区同时只允许一个 writer 持有排他锁。每个标的跳过已确认时间戳，批内去重按时间排序。停采后再做 catalog 和 finance-state 的一致备份。

启动时，writer 按 Nautilus 固定宽度的 UTC 文件名选择每个标的起始时间最晚的 Parquet 文件，同时检查其起点严格晚于其他文件名记录的所有终点。文件区间含首尾，允许相邻区间和间隔。只读取这一份尾文件的正文。writer 核对 Bar 列类型、标的、bar 规格和价格与数量精度，调用 Nautilus 的原生 Bar 解码器校验定点价量的范围与哨兵值，按文件内的原始顺序检查非空记录、严格递增的 UTC 纳秒以及相等的 `ts_event` 和 `ts_init`。首末行必须位于同一 UTC 日期并与文件名区间一致。所有标的通过后，writer 按实际末行重建水位，再向采集进程确认启动。因此文件已发布而旧水位尚未更新的中断仍可恢复。

任一尾文件校验失败，writer 会在握手前报错退出，保留已发布的文件、旧水位和中断的暂存文件。停采后保留故障目录，在隔离根从一致备份恢复并核对后再启用。恢复时不会自动合并或清除重叠文件。更早文件的正文完整性、早期区间之间的重叠、时间区间内的缺口和价量内容的正确性仍须单独核验。

[历史价量批任务](../docs/historical-pull.md) 使用相同 bar 格式和 writer，在按来源和周期隔离的历史 catalog 中按实际行修复水位之前的缺口。逐笔日归档单独存放，按标的和原生 ID 标识成交。

## 本地运行

在 finance 仓库根目录完成 bash scripts/build.sh 与 cargo build --locked -p finance-collector，加载盒子的 env.sh。示例使用默认 127.0.0.1:8082、数据根 /home/box/fertile/data。FINANCE_BUILD_ROOT 指向包含 venv 的编译目录，也可用 FINANCE_PYTHON 显式指定源码 wheel 对应解释器。

collector 从仓库根按脚本路径启动 `python/fertile_finance/collector_store.py`。writer 从自身路径找到项目包，无需设置 `PYTHONPATH`，并和模块调用共用 Unix epoch 校验。

```sh
cargo run --locked -p finance-collector
curl -sS http://127.0.0.1:8082/healthz/live
curl -sS http://127.0.0.1:8082/healthz/ready
curl -sS http://127.0.0.1:8082/status
curl -sS http://127.0.0.1:8081/api/v1/market/status
```

FERTILE_PROFILE 选择 config/collector/cloudbox.yaml 或 stable.yaml。配置包含标的、bar_spec、catalog、写入周期、关闭超时与每次回补区间。相对 catalog 路径从 FERTILE_DATA_ROOT 解析。FINANCE_CONFIG_DIR 可替换 config 目录，FINANCE_COLLECTOR_CONFIG 可指定具体 YAML，FINANCE_COLLECTOR_BIND 可覆盖监听地址。默认每 60 秒回放一次，首个实际时间点持久保存于 finance-state/collector/replay-origin.json。两次启动使用同一 origin、标的、bar_spec、fixture 和间隔时得到同一序列，断线或重启先按水位回补，补齐后转实时。修改输入语义或在回放与真实 IB 之间切换时使用独立数据根、分开备份。catalog 和状态目录持久记录同一来源、bar_spec 和 UUID，拒绝在 replay 水位上改采 IB，或把已绑定的状态目录指向另一 catalog。

ready 逐项检查数据源连接、回补完成、catalog 实际能创建临时文件、每个标的的最后持久 bar 及年龄。任一失败返回 503；live 只检查进程。每秒原子替换 finance-state/collector/status.json，finance-api 的只读 market/status 计算当前年龄，超过 10 秒未更新显示 expired，缺文件为 missing，不能解码为 invalid。正常 SIGTERM/SIGINT 会停止接收、flush 当前缓冲、等待 writer 退出并发布 stopped 状态。SIGKILL 后复用原路径启动，自动从 catalog 复查水位并修复断点。清理演练数据须先停止 collector 并确认该路径为专用临时数据根；不可只删水位或手改 Parquet 文件。

## 复现兼容性及故障测试

```sh
source /home/box/fertile/env.sh
cargo build --locked -p finance-collector
export FINANCE_PYTHON="${FINANCE_BUILD_ROOT:-/home/box/fertile/cache/finance}/venv/bin/python"
PYTHONPATH=python UV_PROJECT_ENVIRONMENT="$(dirname "$(dirname "$FINANCE_PYTHON")")" uv run --no-sync --with pytest==8.4.2 --python "$FINANCE_PYTHON" python -m pytest -q tests/test_collector_store.py tests/test_collector_recovery.py
FINANCE_COLLECTOR_BIN="${CARGO_TARGET_DIR:-target}/debug/finance-collector" "$FINANCE_PYTHON" tests/collector_drill.py
```

故障测试启动真实子进程，使用独立临时目录和可加速的有限 CSV 回放。它在非空缓冲时发送 TERM，之后用 KILL 中断和重启，再等数据陈旧，验证 ready 从 200 转 503。最后使用 Python ParquetDataCatalog.bars() 核对每个预期时间戳及高精度价格。跨日分组、排他锁、迟到重复数据和水位替换失败后恢复另由 test_collector_store.py 覆盖。

## 官方回测与时间边界

官方回测导入器把经许可并审核的 NYSE 股票或 ETF 日线写入独立、不可变的 [研究 catalog 快照](../docs/historical-backtest.md)。快照接收经复核无拆股的原始日线。日线时间戳使用交易所会话收盘，导入拒绝负数纳秒、预 epoch 日线、重复日和非交易会话。1970-01-01T00:00:00Z 与之后的有效纳秒可通过底层时间范围校验。

应用端应在构造 Bar 或调用 wrangler 之前检查有符号时间戳。显式丢弃模式返回条数及最早、最晚被丢弃时间，接口见 [Python 研究与分析](../python/README.md#unix-epoch-边界)。系统从首根被接受的 bar 起计算最长可用行情区间，官方作业从 warmup 后的第一条净值起算绩效。`^GSPC` 始于 1927 年的 98.89 年原始历史不能作为已回测覆盖，SPY 约 33.81 年的数据也不能称作 50 年回报。满窗最多允许起始边界缺五个交易日，窗口内部及末端应完整。详见 [日线窗口](../python/README.md#日线窗口)。

## 公开历史数据

`HistoricalCatalog` 使用 `data_root/catalog/historical`。`data_root` 可由调用方传入，也可用 `FERTILE_DATA_ROOT` 配置，默认是 `/home/box/fertile/data`。Ken French 使用固定分区 `daily`，FRED 按 series ID 分区。各分区的 `current` 指向当前版本，目录结构如下。

```text
catalog/historical/french/daily/current
catalog/historical/fred/DGS10/current
```

每个版本都是独立的 Nautilus catalog。自定义数据的 `data/` 类名目录和 Parquet 文件名由 `ParquetDataCatalog.write_data` 生成。研究 API 在读取同一版本期间持有共享锁。写入按序列持有排他锁，在暂存目录构建并读回验证新版本，再原子切换 `current`。后续写入同一序列时会清理过期版本。备份或复制时暂停对应写入，保留 `current` 及其目标目录。

- `append` 在传入区间与当前序列覆盖首尾相交时抛错，含边界重叠。计算原覆盖范围时同时计入主记录和事件日期，因此范围内缺少记录的日期仍计入覆盖。
- `replace` 重写指定的闭区间。区间外原有记录保留，区间内原有的观察值与事件按日期整体替换。传入记录须在指定范围内。省略边界时使用传入主记录和事件共同覆盖的首尾，详细签名见 [Python 研究接口](../python/README.md)。
- Ken French 和 FRED 加载器共用 [Unix epoch 校验](../python/README.md#unix-epoch-边界)，默认 `pre_epoch="reject"`，拒绝早于 1970-01-01 的样本。调用方可显式指定 `pre_epoch="drop"`，查看 `dropped_pre_epoch` 的 `count`、`first`、`last`，分别对应丢弃数、最早和最晚日期。`WriteReport.first` 和 `last` 报告此次实际写入主记录的首尾，区间含两端。没有主记录的输入无法提交。

公开历史分区不注册可下单工具。回测不得通过可变版本指针绑定利率或价格。

### 日线时间戳

日线回放以锁定的 XNYS 日历核对纽约当地会话与 UTC 收盘。闭合时间不代表本地收录时间。

| XNYS 会话日期 | 收盘 UTC | 情况 |
| --- | --- | --- |
| 2024-01-02 | 21:00 | 标准时间全日市 |
| 2024-07-01 | 20:00 | 夏令时全日市 |
| 2024-07-03 | 17:00 | 夏令时半日市 |
| 2024-11-29、2024-12-24 | 18:00 | 标准时间半日市 |

Ken French 和 FRED 使用观察日期的 UTC 00:00 作为存储索引。`ts_init` 在这些归档中等于 `ts_event`。判断当时是否已发布需要单独的发布时间证据。

### 存储 schema 与价格口径

宏观因子使用 Nautilus 自定义数据。时间戳列 `ts_event`、`ts_init` 为非负 `int64` UTC 纳秒，日期列为 ISO `YYYY-MM-DD` 字符串，金额、价格、成交量、收益与因子使用精确十进制字符串，Python 加载与读取接口返回 `Decimal`。拆股比例两端和源事件秒数用整数保存。允许缺失的字段以空值保存。每版 `dataset.json` 记录 schema 版本、来源、序列 ID 和口径元数据。以下业务字段随 Nautilus 的 `type`、`ts_event`、`ts_init` 通用列保存。

| 数据类型 | 字段与含义 |
| --- | --- |
| `DailyQuote`（回放内存） | 会话、闭合、可得、收录纳秒和精确 OHLCV |
| `KenFrenchDaily` | `session`、`mkt_rf`、`smb`、`hml`、`rf`、`mom`（日收益率小数）、`available_on`（源文件没有可用日期，返回空值） |
| `FredDailyObservation` | `observation_date`、`value`（源单位）、`realtime_start`、`realtime_end`（若源文件提供） |

交易数据只使用[经审核的内部快照](../docs/historical-backtest.md#准备数据)。缺失不补零。参考指数始终独立于可交易资产。

### 既有 SPY 固定 21:00 UTC 数据

识别旧数据时先核对来源和价格口径，再以 XNYS 会话表比对多个交易日。若冬令时、夏令时及半日市的日线均标为 21:00 UTC，则符合旧路径的固定时点特征。一条冬令时记录不足以区分两种约定。旧数据的时间和复权口径应保留在原分析记录中。

旧数据原样保留。使用[中立时点审计](../docs/historical-pull.md)检查证据。旧包迁移单独立项，禁止改交易场所或根据文件名猜测原价。
