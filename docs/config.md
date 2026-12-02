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
3. （仅 `offline`）内置默认值（`data/offline`、`logs/offline`、`INFO`）。`living` 无隐式默认配置文件，必须通过 `-c` 或 `CQDATA_CONFIG` 显式指定。

### YAML 环境变量插值语法

- `${VAR}`：读取环境变量 `VAR`（未设置且无默认值时抛错）；
- `${VAR:-default}`：若 `VAR` 未设置或为空，则使用 `default`。

---

## 2. 统一配置契约 (`config/cqdata.yaml`)

参考模板位于 [config/cqdata.yaml](../config/cqdata.yaml)，顶层 `root` 由 `offline` 与 `living` 共同继承（子段也可显式声明 `root` 局部覆写）：

```yaml
root: "."

offline:
  storage:
    dir: "data/offline"

  mounts:
    - "data/living"

  log:
    dir: "logs/offline"
    level: "INFO"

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

  # 动态加载的外部自定义 Provider 插件 (Python 模块名或 .py 文件路径)
  # plugins:
  #   - "my_pkg.custom_provider"
  #   - "./plugins/my_provider.py"

living:
  server:
    ws: "ws://127.0.0.1:8765/ws"
    # token: "${CQ_WS_TOKEN:-}"
  log:
    dir: "logs/living"
    level: "INFO"
  storage:
    enabled: true
    dir: "data/living"
  # calendars / symbols / limiters / streams / events / timeseries / fields 详见 living.md
```

---

## 3. `offline` 配置字段详表

| 字段路径 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `root` / `offline.root` | `string` | `"."` | 基准根目录，所有相对路径（`storage.dir`、`log.dir`、`mounts`、`.py` 插件路径）均基于此目录解析 |
| `offline.storage.dir` | `string` | `"data/offline"` | 离线主数据根目录（唯一可读写目录，对应 `settings.data_dir`） |
| `offline.log.dir` | `string` | `"logs/offline"` | 离线日志持久化目录（对应 `settings.log_dir`） |
| `offline.log.level` | `string` | `"INFO"` | 日志级别：`DEBUG` / `INFO` / `WARNING` / `ERROR`（对应 `settings.log_level`） |
| `offline.providers` | `dict` | `{}` | 各数据源驱动 KV 参数字典（通过 `settings.get_provider_config(source)` 读取） |
| `offline.plugins` | `list[string]` | `[]` | 启动/配置刷新时自动导入的外部 Provider 模块名或 `.py` 文件路径 |
| `offline.mounts` | `list[string]` | `[]` | 额外**只读**挂载的数据根目录列表；表发现时主库优先，跨目录重复表记录警告并选用首个有效目录 |

---

## 4. `living` 配置结构

`living:` 段包含 `living.root`（默认继承顶层 `root`）、`living.server`、`living.log`、`living.storage`、`living.calendars`、`living.symbols`、`living.limiters`、`living.streams`、`living.events`、`living.timeseries`、`living.fields`，完整字段契约与示例请参阅 [Living 实时服务](living.md#二配置文件契约规范-cqdatayaml-living-段)。
