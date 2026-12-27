# 历史价量批任务

**旧股票分钟命令已停用。** [ADR-0298](adr/ADR-0298-three-source-l1.md) 起，Python 的 `ibkr-minute` 与 Rust 的 `historical-minute` 在校验数据根、启动外部工具或连接前拒绝。旧的下载参数不能恢复访问。新股票、ETF 分别按授权核对 [Databento EQUS](integrations/market-ingest.md#databento-股票与-etf) 的盘中 MINI 和 T+1 综合量 SUMMARY。保留原 IBKR 归档和断点，禁止重标来源或合并成交量。

F11 提供按日期补拉闭合 bar 和导入 Binance 公开 Spot 逐笔日归档的命令。仅在获准访问源、保存该产品并使用指定本地数据根的部署中运行。每次命令须给出 `--allow-download`，Binance 还须给出 `--enable-binance`。启用 Binance 之前，命令返回 `disabled_by_profile`，网络和数据根均不会被访问。Binance HTTP 451 会结束本次任务并报告 `region_restricted`。

| 来源 | 默认标的 | 口径 |
| --- | --- | --- |
| `hyperliquid` | BTC、ETH、SOL | 公共 `candleSnapshot`，USD 永续，`1m` 或 `1d` |
| `binance` | BTC、ETH、SOL | Binance Spot 对 USDT 的公共 K 线，`1m` 或 `1d` |
| `binance-trades` | BTC、ETH、SOL | Binance Spot 对 USDT 的公共 daily `trades` ZIP 与 SHA-256 校验，按 UTC 日导入原生逐笔 |

历史 IBKR 归档的美股标识用 `SPY.ARCA` 和其余八个 `.XNAS` 标识。加密分别用 `BTC-USD-PERP.HYPERLIQUID` / `BTCUSDT.BINANCE` 等场所标识。各源独立保存。股票日线须通过[研究目录](historical-backtest.md)独立审核导入，批任务不下载日线。

## 命令

在 finance 仓库根执行。先准备 [源码构建的 Python](build.md)。`FERTILE_DATA_ROOT` 或 `--data-root` 必须是明确的绝对路径，且位于 Git 工作树之外。示例中的路径和日期由运维按授权替换。

保留旧 F11 和 F12 的共享历史限速目录、预约和锁。不要删除或重建历史状态来重试。旧版恢复前先停写，核对来源、目录权限和对应的版本锁。

```sh
export PYTHONPATH=python
export FINANCE_PYTHON=/path/to/source-built/venv/bin/python
export FERTILE_DATA_ROOT=/path/to/authorized/history-data

"$FINANCE_PYTHON" -m fertile_finance.historical_pull hyperliquid \
  --allow-download --interval 1d --symbol BTC --start 2024-11-25 --end 2024-11-29

"$FINANCE_PYTHON" -m fertile_finance.historical_pull binance \
  --allow-download --enable-binance --interval 1m --start 2024-11-29 --end 2024-11-29

"$FINANCE_PYTHON" -m fertile_finance.historical_pull binance-trades \
  --allow-download --enable-binance --start 2024-11-29 --end 2024-11-29
```

`--symbol` 可重复。`--start` 和 `--end` 都包含所给 UTC 日期。对 bars 按闭合时刻选取，日线加密在下一天 00:00 UTC 闭合。逐笔归档按成交发生的 UTC 日期选取。`--interval` 默认 `1m`，只对加密 K 线生效。加密只发布已闭合的分钟或日 bar。

## 进度与断点

- bar 使用 `BarSource` 的七个闭合记录字段和 `collector_store.py` 的 Nautilus 写入、单写者锁、暂存、`fsync`、原子发布与水位重建。Python 有限批次按闭合时间用双闭区间扫描。目录为 `$FERTILE_DATA_ROOT/catalog/historical/<source>/<bar-spec>`，含 `data/bar/<instrument>-<bar-spec>-EXTERNAL/`。`$FERTILE_DATA_ROOT/finance-state/historical/<source>/<bar-spec>` 保存按标的和请求起止时间划分的扫描游标及水位。
- bar 输出逐标的的 `scanned_through_ns`、`watermark_ns` 和缺口列表。每个缺口给出实际缺少的预期 bar 数及首末闭合时刻。美股预期时刻来自锁定的 XNYS 会话日历，按 UTC 24 小时网格检查加密。休市和当前未闭合的区间不产生缺口。上市前、IBKR 留存限制、停牌、零成交以及明确无数据的响应可能留下缺口，输出只证明缺少预期时间戳。权限失败或无法识别的响应终止本次任务。
- 同一参数重跑时先处理上次遗留的缺口，再从扫描游标推进。网络失败和写入失败会保留已提交进度。扫描游标在 Parquet 发布后更新，重启会先按实际 Parquet 行查缺。需要核对恢复后的文件、切换查询范围或从起点复核时可加 `--rescan`。既有行保持不变，补入缺口时按原文件区间原子发布，最大水位不回退。
- 逐笔使用 `$FERTILE_DATA_ROOT/catalog/historical/binance-spot-trades/<instrument>/<UTC-date>.parquet`。每个已校验的日文件是一个恢复单位。原生 `trade_id` 和价格、数量、quote quantity 为字符串，`ts_ns` 为 UTC 纳秒，保留 maker 标记并附来源 URL 和 SHA-256 元数据。2025-01-01 起 Spot 文件时间戳按微秒处理，更早的文件按毫秒处理。导入时验证日内原生 ID 严格递增，重跑跳过已提交的 UTC 日期。同一时间戳可以有多笔成交。日归档 404 会列入 `missing_days`，下次运行继续尝试。损坏归档不会发布。

命令在 stdout 输出 JSON。退出 `0` 对应已完成当前闭合窗口、尚无已闭合窗口或 Binance 已禁用。退出 `2` 表示报告中仍有缺口，命令行参数错误也使用 `2` 并在 stderr 给出用法。退出 `1` 表示运行失败。读取 bar 用现有 `ParquetDataCatalog` 接口。批任务对账时核对扫描进度、实际水位、缺口与退出状态。

## 已收盘的 IBKR 分钟归档

获准进行异地归档的 IBKR 分钟数据可通过 [finance-history import-ibkr](history-archive.md) 只读导出。它核对来源、精度策略、会话完整性及批次实际可用时刻，逐日发布和校验，不改变本目录的水位、可补拉范围或交易权限。

## 读取 Binance 逐笔日归档

日归档是 F11 独立发布的本地 Parquet。用 PyArrow 读取，以文件元数据的 `instrument_id` 和行中的原生 `trade_id` 标识成交。与 [F3 WAL](market-wal.md) 的接入留给后续项。

将 `archive_path` 设为已导入的某个日文件的绝对路径。下例读取首批成交。

```pycon
>>> import pyarrow.parquet as pq
>>> with pq.ParquetFile(archive_path) as archive:
...     instrument_id = archive.schema_arrow.metadata[b"instrument_id"].decode("ascii")
...     trades = next(archive.iter_batches(batch_size=1024, columns=["trade_id", "ts_ns", "price", "quantity"]))
>>> trades.num_rows > 0
True
```

## 预计耗时与连接约束

| 来源 | 估算方式 |
| --- | --- |
| Hyperliquid / Binance K 线 | 单次窗口上限分别为 5,000 / 1,000 根。Hyperliquid 只提供最近约 5,000 根，分钟线约 3 天半，远端保留期以实际返回为准。Binance 三个标的 30 天分钟线约 132 个请求。先试一天，用请求数和实际响应耗时估算。 |
| Binance 逐笔 | 每个标的每个可用 UTC 日获取校验和及 ZIP。下载、解压和 Parquet 时间取决于成交量与带宽，先试最近已归档的一个 UTC 日。 |

## IBKR 分钟线精度

旧 F11 归档使用的 ibapi 3.2.0 公开历史接口以 binary64 提供 OHLC 和成交量。线上 protobuf 的成交量是十进制文本，SDK 的公开历史 bar 无法取得该原文。F11 为九只 USD 美股和 ETF 声明历史存储网格，价格步长 `0.0001` USD，成交量步长 `0.00000001` 股。读回前须确认当时 Gateway 按股返回美股历史成交量。场所订单最小价位另由标的定义。SDK 值经最短十进制表示进入 Decimal，按最接近网格、正中取偶舍入一次，输出十进制字符串。输入绝对值达到 `2^52` 个声明步长、非有限值或舍入到零的价格会被拒绝。该口径只覆盖 SDK 已交付的值。

核对历史 catalog 的 `.finance-collector/source.json` 和状态目录的 `catalog.json` 中的 `source_metadata.decimal_policy`。未标注或精度策略不符的旧 catalog 需隔离核验，不能与有标注的批次混写。

批任务没有服务端口、定时器和数据库迁移。线上流协议见 [行情协议](market-protocol.md)。

## 已审核日线的精度与时点核对

`python -m fertile_finance.convert_research_csv INPUT.csv --instrument IBM.XNYS --source NAME --asset-type stock --raw-split-free-reviewed --output OUTPUT.csv` 仅接受已取得使用许可且经人工核对原始未复权、无拆股的 USD 日线。输入列依次为 `date`、`open`、`high`、`low`、`close`、`volume`。可用 `--start` 和 `--end` 同时限定日期。已复权、口径不明或仅有旧专用归档时不可使用本命令。

必须在 UTC 纳秒计的实际会话收盘后转换。先核对源 OHLC 区间，再用 Decimal 取最近美分，偏差超过 0.00002 USD 即拒绝。保留整股零量，空白全行报价只计入缺口或非会话空行，部分缺失拒绝。核对标准输出的输入、输出摘要和规范化字段数后，另走[研究目录](historical-backtest.md)准入。转换器不授予回放许可，不覆盖已有文件。

对有权读取的原生 Parquet 日线，可向 `fertile_finance.historical_equity.audit_fixed_close(bars, instrument)` 传入该标的原生柱，仅诊断旧固定 21:00 UTC 标签。标准时间、夏令时和提前收市样本缺一即拒绝。结果仅指明可疑的时间戳、日历和缺口，不生成新时间戳或行情。保持原始交易场所，禁止用重打标签代替独立迁移。
