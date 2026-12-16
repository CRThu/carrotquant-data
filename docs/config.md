# Config 统一配置规范 (`cqdata.yaml`)

> **导航**：[Wiki 首页](README.md) | **Config 配置规范** | [CLI 命令行指南](cli.md) | [Python SDK 指南](sdk.md) | [REST API 指南](rest_api.md) | [Schema 与数据结构](schema.md) | [Web 终端指南](web.md) | [Living 实时服务](living.md)

CarrotQuant.Data 采用**显式统一配置文件驱动**，`offline` 与 `living` 共用同一份 `cqdata.yaml`，系统仅保留单一环境变量 `CQDATA_CONFIG`（若当前工作目录存在 `.env`，启动时会自动加载供 YAML 插值使用）。

---

## 1. 配置定位与优先级

| 环境变量 | 作用 | 说明 |
| :--- | :--- | :--- |
| `CQDATA_CONFIG` | 指定统一 YAML 配置文件路径 | CLI 未传 `-c / --config` 时读取此环境变量；SDK `import cq.data` 初始化时若已设置则自动加载 |

**生效优先级（由高到低）**：
1. CLI 显式 `-c / --config`，或 Python 代码调用 `cq.data.configure(path)` / 修改 `cq.data.settings.*`；
2. 环境变量 `CQDATA_CONFIG` 指向的 YAML 文件；
3. （仅 `offline`）内置默认值（`data/offline`、`logs`、`INFO`）。`living` 无隐式默认配置文件，必须通过 `-c` 或 `CQDATA_CONFIG` 显式指定。

### YAML 环境变量插值语法

- `${VAR}`：读取环境变量 `VAR`（未设置且无默认值时抛错）；
- `${VAR:-default}`：若 `VAR` 未设置或为空，则使用 `default`。

---

## 2. 统一配置契约 (`config/cqdata.yaml`)

参考模板位于 [config/cqdata.yaml](../config/cqdata.yaml)，顶层 `root`、`logs`、`proxy` 与 `providers` 由 `offline` 与 `living` 共同继承（子段可局部覆写合并）：

```yaml
root: "."

# 统一日志配置（offline 与 living 共享，按服务名落盘至 logs/sync.log, logs/server.log, logs/living.log）
logs:
  dir: "logs"
  level: "INFO"
  console: true
  file: true
  max_size_mb: 50
  rotate_daily: true
  compress: true
  retention_days: null        # null 表示永久保留不清理
  max_message_chars: 8192     # 内存广播与接口单条日志最大字符数；0 表示不截断
  buffered: true              # true: 后台 Queue-Drain 合批刷盘; false: 逐条立即 flush

mounts:
  - "data/offline"
  - "data/living"

# 全局代理配置（offline 与 living 自动继承；仅对显式声明 proxy: true 的数据源生效）
# proxy:
#   type: "http"                  # http | https | socks5 | socks5h
#   address: "127.0.0.1:7890"
#   # env: false                  # true 时直接使用系统环境 HTTP_PROXY/HTTPS_PROXY

# 全局共享数据源连接参数（offline 与 living 自动继承，子段可局部覆写）
# providers:
#   qmt:
#     url: "http://127.0.0.1:18800"
#     token: "${QMT_GATEWAY_QUOTE_KEY}"
#     timeout: 30.0
#     max_retries: 3          # 离线同步 REST 最大尝试次数（含首次，默认 3，指数退避；设为 1 关闭重试）

offline:
  storage:
    dir: "data/offline"

  # 声明式离线批量同步预设（运行 `cqdata sync -c cqdata.yaml` 不传 -t 时按顺序执行；完整 41 表见 schema.md）
  # sync:
  #   - table: "ashare.kline.1d.raw.qmt"
  #     formats: ["parquet"]
  #     partition: "year"       # 可选: year / month / auto
  #     batch_size: 100         # 可选: 批处理大小
  #     enabled: true
  #   - table: "aindex.kline.1d.raw.qmt"
  #     enabled: true
  #   - table: "ashare.kline.1m.raw.qmt"
  #     partition: "month"
  #     enabled: true
  #   - table: "ashare.adj_factor.qmt"
  #     enabled: true
  #   - table: "ashare.xdxr.qmt"
  #     enabled: true
  #   - table: "ashare.basic.qmt"
  #     enabled: true
  #   - table: "aindex.basic.qmt"
  #     enabled: true
  #   - table: "ashare.sector.qmt"
  #     enabled: true
  #   - table: "ashare.basic.baostock"
  #     enabled: false

  # 数据源驱动专有参数 (透传至各 Provider)
  # providers:
  #   baostock:
  #     timeout: 30
  #   eastmoney:
  #     rpm: 45
  #   tdx:
  #     mode: "local"
  #     vipdoc_dir: "C:/new_tdx/vipdoc"
  #   stockdb:
  #     host: "127.0.0.1"
  #     port: 7899
  #   yahoo:
  #     proxy: true                       # true 启用顶层 proxy（顶层未配则继承环境代理）；false 强制直连
  #     timeout: 15.0
  #     max_retries: 3
  #     min_interval: 0.2
  #   fred:
  #     proxy: true                       # 免 API Key，代理开关规则同 yahoo
  #     timeout: 15.0
  #     max_retries: 3
  #     min_interval: 0.2

  # 动态加载的外部自定义 Provider 插件 (Python 模块名或 .py 文件路径)
  # plugins:
  #   - "my_pkg.custom_provider"
  #   - "./plugins/my_provider.py"

living:
  server:
    ws: "ws://127.0.0.1:8765/ws"
    # token: "${CQ_WS_TOKEN:-}"
  storage:
    enabled: true
    dir: "data/living"
  # calendars / symbols / limiters / streams / events / timeseries / fields 详见 living.md
```

---

## 3. 顶层 `logs` 与 `offline` 配置字段详表

| 字段路径 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `root` / `offline.root` | `string` | `"."` | 基准根目录，所有相对路径（`storage.dir`、`logs.dir`、`mounts`、`.py` 插件路径）均基于此目录解析 |
| `logs.dir` | `string` | `"logs"` | 统一日志目录（所有入口按 `{service}.log` 写入，如 `sync.log`、`server.log`、`living.log`） |
| `logs.level` | `string` | `"INFO"` | 日志级别：`DEBUG` / `INFO` / `WARNING` / `ERROR` / `CRITICAL` |
| `logs.console` | `bool` | `true` | 是否启用控制台输出 |
| `logs.file` | `bool` | `true` | 是否启用文件落盘（延迟建目录与文件） |
| `logs.max_size_mb` | `int` | `50` | 单日志文件大小上限 (MB)，`0` 表示不按大小切分 |
| `logs.rotate_daily` | `bool` | `true` | 是否跨天自动归档 |
| `logs.compress` | `bool` | `true` | 归档旧日志是否自动 gzip 压缩 |
| `logs.retention_days` | `int \| null` | `null` | 归档保留天数；`null` 或 `<= 0` 表示永久保留不清理 |
| `logs.max_message_chars` | `int` | `8192` | 内存广播与接口单条日志最大字符数；`0` 表示不截断 |
| `logs.buffered` | `bool` | `true` | 后台写盘是否启用 Queue-Drain 合批刷盘（`false` 时严格逐条 `flush`） |
| `offline.storage.dir` | `string` | `"data/offline"` | 离线主数据根目录（唯一可读写目录，对应 `settings.offline.storage.dir`） |
| `offline.sync` | `list[object]` | `[]` | 声明式离线同步任务预设列表（项含 `table`、`formats` 默认 `["parquet"]`、`partition`、`batch_size`、`enabled` 默认 `true`）；运行 `cqdata sync` 不传 `-t` 时自动按顺序执行所有已启用项 |
| `proxy` | `object \| null` | `null` | 顶层全局代理节点（`type`: `http`/`https`/`socks5`/`socks5h`，`address`: `host:port` 不含协议头，`env`: `bool` 直接使用系统环境代理，可选 `username`/`password`）；所有数据源默认 `proxy: false` 强制直连（不读取系统 `HTTP_PROXY`/`HTTPS_PROXY`），仅在 `providers.<source>` 中显式配置 `proxy: true` 时启用 |
| `providers` / `offline.providers` / `living.providers` | `dict` | `{}` | 各数据源驱动 KV 参数字典；顶层 `providers` 自动按源名二级合并继承给 `offline` 与 `living`（通过 `settings.get_provider_config(source)` / `living_cfg.get_provider_config(source)` 读取） |
| `offline.plugins` | `list[string]` | `[]` | 启动/配置刷新时自动导入的外部 Provider 模块名或 `.py` 文件路径 |
| `mounts` | `list[string]` | `[]` | 顶层额外**只读**挂载的数据根目录列表；表发现时主库优先，跨目录重复表记录警告并选用首个有效目录 |

---

## 4. `living` 配置结构

`living:` 段包含 `living.root`（默认继承顶层 `root`）、`living.server`、`living.logs`（默认继承顶层 `logs`）、`living.proxy`（默认继承顶层 `proxy`）、`living.providers`（默认继承顶层 `providers`）、`living.storage`、`living.calendars`、`living.symbols`、`living.limiters`、`living.streams`、`living.events`、`living.timeseries`、`living.fields`，完整字段契约与示例请参阅 [Living 实时服务](living.md#二配置文件契约规范-cqdatayaml-living-段)。
