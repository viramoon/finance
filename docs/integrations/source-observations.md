# 按来源核对运行与采集证据

Finance 输出本机的请求和持久化证据。Fertile 负责采样主机、验证摘要、留存及按独立授权同步。外部 Agent 负责分析和评价。此功能默认关闭，沿用[行情采集](market-ingest.md)的只读与许可边界，不创建连接、调度、订单或研究结论。

## 开关与读取

为获准的服务用户预建独立的本地目录，属主为该用户、模式 0700。部署者在需要观测的进程启动前设置下列环境变量。不要指向 Drive 挂载、交易凭据、研究输入输出、行情库或源码树。不得将原文件加入普通 Agent 可读目录。原有诊断、加密日志和权限检查照常运行。

```sh
export FINANCE_SOURCE_OBSERVATIONS="$FERTILE_DATA_ROOT/private-diagnostics/sources"
install -d -m 0700 "$FINANCE_SOURCE_OBSERVATIONS"
```

应用写入 `sources-<UTC Unix 小时>.jsonl`，仅允许本属主的 0600 单链接普通文件。Rust 使用 1024 条有界后台队列。Python 在请求边界单次追加，不逐条记录报价。两端使用非阻塞文件锁，每小时最多 8 MiB。文件锁竞争、容量耗尽、权限错误或进程突退可丢样，写入失败每进程每小时最多提示一次 `source_observation_dropped`。此时必须结合受保护的本机日志核对，计数只代表已落盘证据。无需为记录失败重试业务。私有目录若独立运行需自行配置轮换，至少保留待汇总的窗口与之前一小时，最坏每日 192 MiB。禁用时移除该变量并按既有流程重启对应进程，旧文件保留待核查。回滚程序也无需迁移行情账本。

以下命令读取最近结束的一小时。时间单位为 UTC 毫秒，左闭右开，一次最多 24 小时。使用部署版本自带的 Python，源码树内可按示例设置模块路径。摘要仅写到标准输出。小时或每日定时执行与远端目录授权均由部署者在 Fertile 决定。

```sh
end=$(( $(date -u +%s) / 3600 * 3600000 ))
PYTHONPATH=python python -B -m fertile_finance.runtime.source_observations \
  --root "$FINANCE_SOURCE_OBSERVATIONS" --data-root "$FERTILE_DATA_ROOT" \
  --start-ms "$((end - 3600000))" --end-ms "$end"
```

可单独指定 `--history-cache-root`（History 本机缓存根）、`--snapshot-state-dir`（已有发布水位库）、`--research-dev-root`（仅受权开发快照元数据）及 `--macro-index-path`（本地宏观投影 SQLite）。优先用水位库，避免递归遍历开发清单。禁止传留出目录。未配置时对应水位置空。省略 `--data-root` 仅汇总事件。

## 哪些调用被统计

| 来源 | 观测边界 |
| --- | --- |
| `ibkr_gateway` | 连接管理器只读握手、账户确认后的连接结果与心跳，雷达的已校验启动和会话中断 |
| `ibkr_subscription` | 雷达 L1 从发起到首次收到实时类型或确认拒权、节流、静默超时、断开。未确认即取消不计成功 |
| `ibkr_history` | 获准的参考合约分钟页，旧股票分钟请求已冻结。分钟库提交后另计新增、重叠、复用和替换 |
| `thetadata` | 雷达 HTTP、全市场流订阅确认与中断、Terminal 历史及日链/OI 下载、逐笔批次提交。HTTP 472 单列未找到，不能据此认定无交易 |
| `google_drive`、`colab` | 已接入的 History、研究快照、研究交换和策略库交换的 rclone 调用，以及单会话和并行 Colab CLI 封装。按外层命令计，无法从 CLI 成功推断明细内容正确、每次内部重试或 VM 已可用 |
| `binance`、`hyperliquid` | 公共 REST 或元数据、WebSocket 连接及断开，维持既有 Nautilus 传输和重连逻辑 |
| `nasdaq`、`databento` | Nasdaq 名录下载冻结。Databento 独立记录授权历史询价、下载、可测字节、写入及失败分类，旧种子仍可核对。无事件不能推断流覆盖 |
| `fred`、`sec`、`bls`、`bea`、`fed`、`macro` | 当前仅按获准的本地宏观暂存结果记新增与复用。非枚举来源收敛到 macro。在途官方 HTTP 采集器合入时可在实际传输边界使用 `with observe("fred")` 等，未接线前请求数保持未知 |

### 摘要口径

`finance.sources.v1` 顶层含 `start_ms`、`end_ms`、`sources`、`collection`、`missing_hours`、`invalid_records`。小时文件不存在、为空、越限或权限不合格计入缺时。坏行、截断、接近容量上限和账本读取失败记为异常证据。观测文件存在不能证明完整采样。没有观测的接口或指标为 `unknown` 或 `null`，错误分布和状态分布只列实测类别。空列表表示未获证据。读取器仅读本窗和前一 UTC 小时，按时间重排同小时记录。重复执行不追加事件。

- `requests` 为本窗内成功及失败的已结束尝试总数。连接边沿和持久化记录不占请求分母。成功率 `success_ppm` 为成功数乘一百万后整除请求数。延迟按单调钟取整毫秒，`p50_ms`、`p95_ms` 使用已测样本最近秩，样本量为 `latency_count`。跨窗按完成时间计。只汇总有显式标记的 `retries`。错误仅允许网络、超时、限频、权限、拒绝、未找到、格式、服务、本地、数据异常及未知的固定代码。
- `connection` 表示该来源最近可观测到的连接或请求可达性，不保证其所有子连接仍在线。连续断开只计一次，`recovery_ms` 为本窗最近一次恢复与首个断开之差。`last_success_ms` 与 `continuous_failure_since_ms` 是可见范围内的时间，长故障的实际起点可能更早。未见恢复时不估算耗时。不能将没有请求视为健康。
- `backlog` 优先取最近显式积压，缺少时取 IBKR 历史或 Theta 分片的待处理量。`new_rows`、`reused_rows` 是各写者可确认的新增和复用行数。IBKR 修订或跨采集日替换按整页重新准入，`revisions` 计这些页数。`duplicate_downloads` 计同口径分钟重叠行，含必要的稀疏复核。`duplicate_writes` 计 Theta 去重拦截的重复行，`conflicts` 计逐笔冲突。不能将所有重叠视为浪费。`download_bytes` 仅在传输层可直接测得正文长度时记录。

### 覆盖与验证

`collection` 是读取时的本地账本快照，跨小时不得累加。期权分片仅统计拆分后的叶任务。各组先排除不早于窗口右端的时刻，再取最后可见记录，缺失时返回空。仅 `completed_in_window` 按本窗计算仍在账本上的终态完成数，可除以实际窗长得补数速度。历史补跑不能恢复已被覆盖的旧状态。单库 SQL 限时，无法完成时保留其他来源并增加异常数。

- `ib` 按已规划 IBKR 标的日，`options` 优先按期权工作分片，没有分片库时按日链与 OI 根日。`expected` 是账本计划数，不推断名录之外的应有量。`actual` 仅计有实收数据的分区，部分覆盖也已实收。`tape` 按实际逐笔标的日，`events` 按宏观事件，两者没有可靠的预期分母。无证据时不推断更多分区。
- `states` 将尚未采集、失败、确认无交易、明确休市、拒权、部分覆盖、未核验、已有归档回执及未知分开。`causes` 只投影固定原因。休市仅在账本明确标注时出现，日历未排程不算缺口。单次空页、缺少分区和停牌不能推断为零交易。期权工作分片的空结果也可能来自未发布的 OI 或缺少 Greeks，仅在明确确认后才算无交易。所有行的 `statistical_validity` 保持 `not_evaluated`，后续清洗与统计验证由外部角色负责。
- `first_day`、`last_day` 是账本可见范围，`latest_data_ms` 与 `freshness_ms` 反映已记录的采集、完成或持久化时刻及其距窗末的间隔，不能代替逐笔交易所延迟。`archived` 为有本机回执标记的数量，`verified_archive_ms` 只投影 History 缓存回执的可用时刻，`research_snapshot_ms` 仅来自开发快照元数据。三层互不替代，本工具不会访问远端重新验签。

## 离线复现

运行 `cargo test --workspace --locked` 及下列命令。使用测试依赖与源码构建的 Nautilus，所有测试目录在源码树外。合成时钟下向同一私有目录写入超时和重试，再由新进程读取。

```sh
PYTHONPATH=python python -B -m unittest discover -s tests -p 'test_*ingest*.py'
PYTHONPATH=python python -B - <<'PY'
from pathlib import Path
from tempfile import TemporaryDirectory
from fertile_finance.core.source_events import record
from fertile_finance.runtime.source_observations import summarize
with TemporaryDirectory() as d:
    root = Path(d)
    start = 1800000000000
    record("ibkr_history", "timeout", root=root, at_ms=start, latency_ms=300)
    record("ibkr_history", "success", root=root, at_ms=start+1000, retry=True, latency_ms=50)
    result = summarize(root, start, start+3600000)
    print(next(s for s in result["sources"] if s["source"] == "ibkr_history"))
PY
```

应见 `requests=2`、`success_ppm=500000`、`retries=1`、`p95_ms=300` 和一次超时。此例只演示聚合。真实接口错误分布、采集延迟增量、磁盘压力和归档授权需在另行批准的环境验收。
