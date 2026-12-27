# 配置分层设计

部署配置按 base → 选定 profile 覆盖 → 受控环境变量加载。API 使用 `api.bind_host`、`api.port` 和 `paths.data_root`。collector 的数据源、标的、刷新和补数参数从 `config/collector/` 加载，IBKR 会话使用共享 `ib` 段。Binance 公共行情单独读取 `config/binance/<profile>.yaml`，内置配置默认关闭，按源和产品显式授权。[API](../docs/api.md) · [Binance 接入](../docs/integrations/binance.md)

- `base.yaml`：跨环境字段、单位、默认值和验证规则。
- `cloudbox.yaml`：云电脑根目录与网络参数覆盖。
- `stable.yaml`：稳定机器路径和网络覆盖。
- `FERTILE_PROFILE`：仅 cloudbox / stable。环境与运行模式是两个独立维度：Backtest / Sandbox / Live；paper 和实盘属于 Live 的账户配置。

## IBKR 只读配置

`finance-ib` 在连接前验证账户模式、地址、client ID 与超时。账户模式与部署 profile 独立。下列设置用于获准的只读连接。普通 collector 仅允许 `replay`。旧 `ib` 和 `ib-delayed` 模板保留用于旧版识别，当前会拒绝两种来源。新接入见[三源手册](../docs/integrations/market-ingest.md)。

| 环境变量 | 配置规则 |
| --- | --- |
| `IB_ACCOUNT_MODE` | 对应 `ib.account_mode`，缺省 `paper`。`live` 需要显式选择，只允许只读访问。 |
| `IB_ALLOWED_ACCOUNT` | 单个账户号，`live` 必填且匹配 `^U[0-9]+$`，`paper` 可选且配置时须以 `DU` 开头。 |
| `IB_GATEWAY_ADDRESS` | `host:port`，对应 `ib.address`。省略时 `paper` 为 `127.0.0.1:4002`，`live` 为 `127.0.0.1:4001`。 |
| `IBKR_USERNAME` / `IBKR_PASSWORD` | 由 fertile 交给 IBC 登录。`live` 使用独立的第二用户名。 |

实际账户号与凭据只保存在 `$FERTILE_ROOT/secrets/ibkr.env`，权限设为 `0600`。由 fertile 加载该文件并验证 Gateway 的 `ReadOnlyApi=yes`。`paper` 仍兼容只含用户名和密码的 `secrets/ibkr-paper.env`，`live` 只接受 `secrets/ibkr.env`。finance 从部署传入的环境变量读取账户设置。仓库模板仅含占位符。[ibkr.env.example](ibkr.env.example) · [IBKR 校验与探针](../docs/integrations/ib.md)

## 规划字段

以下为字段说明用 YAML，TBD 的项目待 Nautilus 版本锁定和联调后填充；字段名属于本项目设计，不宣称与某个上游构造函数同名。

```yaml
profile: cloudbox
paths:
  root: /home/box/fertile
  catalog: /home/box/fertile/data/catalog
  state: /home/box/fertile/data/finance-state
  logs: /home/box/fertile/logs/finance
  backtest_results: /home/box/fertile/data/backtests
  backups: /home/box/fertile/backups/finance
runtime:
  mode: Live # Backtest / Sandbox / Live，与 profile 独立
  account_kind: paper # 账户模式独立于部署 profile
  account_secret_ref: TBD # 账户凭据仅引用，不存值
ib_gateway:
  host: TBD # 部署配置确认的 Gateway 地址
  port: 4002 # paper Gateway API 端口，连接前验证配置
  client_ids:
    trader: TBD # 各进程唯一，联调分配
    collector: TBD
  read_only: TBD # 此处是规划字段，现行只读校验见上节
  subscriptions: TBD # 账户权限、标的、行情种类
connectivity:
  heartbeat_interval_ms: TBD
  read_timeout_ms: TBD
  reconnect_initial_ms: TBD
  reconnect_max_ms: TBD
  reconnect_jitter: TBD
  resubscribe: true
  historical_backfill: TBD # 数据范围、限流和断点
reconciliation:
  enabled: true
  startup_timeout_ms: TBD
  recover_open_orders: true
  snapshot_sources: TBD # 账户、持仓、订单、成交核对
risk:
  max_market_data_age_ms: TBD
  pause_on_uncertain_orders: true
  resume_after_reconciliation: true
catalog:
  format: parquet
  writer_ownership: collector
  backup_schedule: TBD
  retention: TBD
api:
  bind_host: 127.0.0.1
  port: 8081
  auth_secret_ref: TBD
health:
  path: /healthz
  live: process
  ready_dependencies: TBD
observability:
  metrics_address: TBD
  log_level: TBD
  redact_fields: TBD
```

上述路径均为配置默认值。规划字段的实际命名和优先级在实现时验证。测试使用隔离配置和可控替身。profile 只覆盖部署差异。
