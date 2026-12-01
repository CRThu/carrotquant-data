# CarrotQuant.Data CLI 命令与 YAML 配置全量指南

> **导航**：[Wiki 首页](README.md) | **CLI 与配置指南** | [Python SDK 指南](python_sdk_guide.md) | [REST API 接口指南](rest_api_guide.md) | [Living 实时行情与 WS 协议](living.md) | [数据字典与 Schema 规范](schema_reference.md) | [Web 终端指南](web_terminal_guide.md)

本文档为 `cqdata` 命令行工具与 YAML 配置文件（`offline.yaml` / `living.yaml`）的权威参考手册。

---

## 1. 配置文件体系与环境变量约定

CarrotQuant.Data 采用**显式配置文件驱动**，系统仅保留两个配置文件定位环境变量（若当前工作目录存在 `.env`，启动时会自动加载供 YAML 插值使用）：

| 环境变量 | 作用 | 默认回退路径 |
| :--- | :--- | :--- |
| `CQDATA_OFFLINE_CONFIG` | 指定离线模块 YAML 配置文件路径 | `config/offline.yaml`（若存在） |
| `CQDATA_LIVING_CONFIG` | 指定 Living 实时模块 YAML 配置文件路径 | `config/living.yaml` |

### 1.1 YAML 环境变量插值语法

所有 YAML 配置文件（`offline.yaml` 与 `living.yaml`）均共用统一解析器，支持以下环境变量插值语法：
- `${VAR}`：读取环境变量 `VAR`（若未设置则保留空字符串或原样占位，建议配合默认值使用）；
- `${VAR:-default}`：若 `VAR` 未设置或为空，则使用 `default` 作为默认值。

### 1.2 离线配置契约 (`config/offline.yaml`)

主配置模板位于 [config/offline.yaml.sample](../config/offline.yaml.sample)，默认加载 [config/offline.yaml](../config/offline.yaml)：

```yaml
offline:
  # 相对路径解析基准根目录 (默认 "." 即当前工作目录；支持 ${VAR:-default} 插值)
  root: "."

  # 离线主存储配置 (唯一可读写主库目录)
  storage:
    dir: "data/offline"

  # 离线运行日志配置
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
  #     vipdoc_dir: "C:/new_tdx/vipdoc"
  #   stockdb:
  #     host: "127.0.0.1"
  #     port: 7899

  # 动态加载的外部自定义 Provider 插件 (Python 模块路径或 .py 文件路径)
  # plugins:
  #   - "my_pkg.custom_provider"
  #   - "./plugins/my_provider.py"

  # 只读挂载的外部标准化数据根目录 (按顺序查找，要求表目录内包含 metadata.json)
  # mounts:
  #   - "D:/Quant/shared_offline_data"
```

#### `offline` 配置字段详表

| 字段路径 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `offline.root` | `string` | `"."` | 基准根目录，所有相对路径（`storage.dir`、`log.dir`、`mounts`、`.py` 插件路径）均基于此目录解析 |
| `offline.storage.dir` | `string` | `"data/offline"` | 离线主数据根目录（唯一可读写目录，对应 `settings.data_dir`） |
| `offline.log.dir` | `string` | `"logs/offline"` | 离线日志持久化目录（对应 `settings.log_dir`） |
| `offline.log.level` | `string` | `"INFO"` | 日志级别：`DEBUG` / `INFO` / `WARNING` / `ERROR`（对应 `settings.log_level`） |
| `offline.providers` | `dict` | `{}` | 各数据源驱动 KV 参数字典（通过 `settings.get_provider_config(source)` 动态读取） |
| `offline.plugins` | `list[string]` | `[]` | 启动/配置刷新时自动导入的外部 Provider 模块名或 `.py` 文件路径 |
| `offline.mounts` | `list[string]` | `[]` | 额外**只读**挂载的数据根目录列表；表发现时主库优先，跨目录重复表记录警告并选用首个有效目录 |

> [!NOTE]
> **离线配置生效优先级（由高到低）**：
> 1. CLI 命令行显式参数（如 `--output`、`--data-dir`、`--log-dir`、`--log-level`）或 Python 代码修改 `cq.data.settings.*` / `cq.data.configure(path)`；
> 2. 环境变量 `CQDATA_OFFLINE_CONFIG` 指向的 YAML 文件；
> 3. 当前目录下的 `config/offline.yaml`；
> 4. 内置默认值（`data/offline`、`logs/offline`、`INFO`）。

### 1.3 `metadata.json` 与 `provider` 权威声明

每张离线表目录下的 `metadata.json` 包含 `"provider"` 字段：
- `"provider": "baostock"` 等非空字符串：表示该表由对应数据源同步维护；执行 `cqdata sync` 或 `cq.data.sync()` 时若遇到 `provider` 缺失、未注册或与目标表 ID 末段不匹配，系统将记录 `WARNING` 并跳过更新，防止误覆盖外部数据。
- `"provider": null`：表示静态表或外部导入表（如 `cq.data.write()` 写入或 `cqdata metadata generate` 生成），不参与 `sync` 自动更新。

### 1.4 实时配置契约 (`config/living.yaml`)

Living 实时守护进程配置支持 `living.root`、`living.server.ws`、`living.server.token`、`living.log`、`living.storage`、`living.calendars`、`living.symbols`、`living.limiters`、`living.streams`、`living.events`、`living.fields`，完整契约与示例请参阅 [Living 实时行情与 WS 协议](living.md#二配置文件契约规范-livingyaml)。

---

## 2. `cqdata` 命令行全量参考

安装后可直接使用 `cqdata`（或源码环境下 `uv run cqdata`）：

```bash
cqdata --help
```

### 2.1 命令总览

| 命令 | 说明 |
| :--- | :--- |
| `cqdata sync` | 触发离线数据增量/全量同步流水线 |
| `cqdata server` | 启动 FastAPI REST API 服务与内置 React Web 终端 |
| `cqdata wizard` | 启动终端交互式同步向导 |
| `cqdata tables` | 查看本地主库与 `mounts` 中所有已存在的数据表 |
| `cqdata sources` | 列出所有已注册数据源驱动及其支持的数据表 |
| `cqdata info <table_id>` | 查看指定数据表的行数、代码数、时间范围与 Schema |
| `cqdata tdx download` | 下载通达信日线 `hsjday.zip` 并解压至 `vipdoc` 目录 |
| `cqdata metadata generate <table_dir>` | 为外部或本地已落盘的数据表目录显式生成 `metadata.json` |
| `cqdata living run` | 前台启动 Living 实时行情采集与 WebSocket 广播服务 |
| `cqdata living probe` | 检测 Living 配置中所有实时数据源的连通性与延迟 |
| `cqdata living status` | 查看当前 `living.yaml` 配置的流、事件表与维度表摘要 |

---

### 2.2 `cqdata sync` — 离线数据同步

```bash
cqdata sync [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--tables` | `-t` | `str` | **必填** | 需要同步的表 ID，多表用逗号分隔（如 `ashare.kline.1d.raw.baostock`） |
| `--formats` | `-f` | `str` | `"parquet,csv"` | 落地存储格式，逗号分隔（`parquet`、`csv` 或 `parquet,csv`） |
| `--start` | `-s` | `str` | `None` | 起始日期（`YYYY-MM-DD`） |
| `--end` | `-e` | `str` | `None` | 结束日期（`YYYY-MM-DD`） |
| `--force` | - | `bool` | `False` | 是否强制全量覆盖刷新水位线 |
| `--batch` | - | `int` | `None` | 批处理聚合长度（默认 100） |
| `--limit` | - | `int` | `None` | 限制同步的证券数量（常用于冒烟测试） |
| `--partition` | `-p` | `str` | `None` | 指定 Parquet 分区策略：`year`（按年）、`month`（按月）或 `auto`（自动推导；增量更新时默认继承既有分区） |
| `--output` | `-o` | `str` | `None` | 自定义存储根目录（覆盖 `settings.data_dir`） |
| `--log-dir` | - | `str` | `None` | 日志持久化落盘目录 |
| `--log-level` | - | `str` | `None` | 日志输出级别（`INFO`/`DEBUG`/`WARNING`/`ERROR`） |
| `--local` | - | `bool` | `False` | TDX 驱动专用：使用本地 `vipdoc` 离线模式 |
| `--tdx-vipdoc` | - | `str` | `C:\new_tdx\vipdoc` | TDX `vipdoc` 目录路径 |

#### 常用示例

```bash
# 1. 增量同步 Baostock A 股日线（仅输出 Parquet）
cqdata sync -t ashare.kline.1d.raw.baostock -f parquet

# 2. 同步多张表并限制 10 只标的快速验证
cqdata sync -t "ashare.kline.1d.raw.baostock,ashare.adj_factor.baostock" -f parquet --limit 10

# 3. 使用通达信本地 vipdoc 同步 1 分钟线，采用月度 Hive 分区
cqdata sync -t ashare.kline.1m.raw.tdx -f parquet -p month --local --tdx-vipdoc D:/new_tdx/vipdoc
```

---

### 2.3 `cqdata server` — 启动 REST API 与 Web 终端

```bash
cqdata server [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--host` | `-h` | `str` | `"0.0.0.0"` | 监听主机地址 |
| `--port` | `-p` | `int` | `8888` | 监听端口号 |
| `--reload` | - | `bool` | `False` | 是否开启 Uvicorn 热重载（开发调试用） |
| `--open` | `-o` | `bool` | `False` | 服务启动后自动打开默认浏览器访问 Web 终端 |
| `--config` | `-c` | `str` | `None` | 加载指定离线 YAML 配置文件路径 |
| `--data-dir` | - | `str` | `None` | 覆盖数据存储根目录 |
| `--log-dir` | - | `str` | `None` | 覆盖日志存储目录 |
| `--log-level` | - | `str` | `None` | 覆盖日志记录级别 |

```bash
# 启动服务并自动打开浏览器 (http://localhost:8888)
cqdata server --port 8888 --open

# 指定配置文件并开启热重载
cqdata server -c config/offline.yaml -p 8888 --reload
```

---

### 2.4 `cqdata wizard` / `tables` / `sources` / `info`

| 命令 | 语法与参数 | 说明 |
| :--- | :--- | :--- |
| `cqdata wizard` | `cqdata wizard` | 启动终端交互式同步向导 |
| `cqdata tables` | `cqdata tables [-f auto\|parquet\|csv]` | 按 `timeseries`、`events`、`fields` 分类列出本地主库及 `mounts` 中的所有数据表 |
| `cqdata sources` | `cqdata sources` | 列出所有已注册数据源（含 `plugins` 加载的自定义源）及其支持的数据表 |
| `cqdata info` | `cqdata info <table_id> [-f auto\|parquet\|csv]` | 查看指定表的总行数、代码数、时间跨度、Schema 与代码示例 |

---

### 2.5 `cqdata tdx download` — 通达信离线日线包下载

```bash
cqdata tdx download [--vipdoc <path>]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--vipdoc` | `-v` | `str` | `C:\new_tdx\vipdoc` | 下载 `hsjday.zip` 并解压 `lday` 数据的目标 `vipdoc` 目录 |

---

### 2.6 `cqdata metadata generate` — 外部/本地表元数据生成

为外部迁移或手工整理的 Parquet/CSV 表目录扫描物理文件并生成标准 `metadata.json`（自动推导 `format`、`schema`、`partition`、`statistics`）：

```bash
cqdata metadata generate <table_dir> --category <timeseries|events|fields> [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `table_dir` | 位置参数 | `str` | **必填** | 目标数据表目录路径（如 `data/offline/custom.kline.1d.parquet`） |
| `--category` | `-c` | `str` | **必填** | 显式指定表类别：`timeseries`、`events` 或 `fields` |
| `--table-id` | `-t` | `str` | `None` | 显式指定表 ID（默认从目录名去除 `.parquet`/`.csv` 后缀推导） |
| `--provider` | `-p` | `str` | `None` | 数据源驱动标识（默认 `null` 表示只读/静态外部表） |
| `--market` | - | `str` | `None` | 数据集所属市场维度属性（如 `ashare`、`aetf`、`us`、`crypto`） |
| `--domain` | - | `str` | `None` | 数据集所属业务域属性（如 `kline`、`adj_factor`、`concept`） |
| `--freq` | - | `str` | `None` | K 线频率维度属性（如 `1d`、`5m`、`1m`） |
| `--adj` | - | `str` | `None` | 复权维度属性（如 `raw`、`adj`） |
| `--attr` | - | `List[str]` | `None` | 额外自定义属性键值对（`key=value` 格式，可多次传入） |

```bash
# 为外部 Parquet 表生成只读元数据并写入结构化 attrs (provider=null)
cqdata metadata generate D:/Quant/shared/my_crypto.parquet -c timeseries --market crypto --domain kline --freq 1d --adj raw --attr exchange=binance

# 为可同步表显式生成元数据并绑定 baostock
cqdata metadata generate data/offline/ashare.kline.1d.raw.baostock.parquet -c timeseries -p baostock
```

---

### 2.7 `cqdata living` — 实时行情守护进程命令组

详细架构与 WebSocket 协议请参阅 [Living 实时行情与 WS 协议](living.md)。

| 子命令 | 参数 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `cqdata living run` | `-c, --config` | `None` | 配置文件路径（未指定时读 `CQDATA_LIVING_CONFIG` 或 `config/living.yaml`） |
| | `-r, --root` | `None` | 覆盖 `living.root` 运行时基准根目录 |
| | `-s, --stream` | `None` | 仅运行指定数据流表名或别名 |
| | `--ws` | `None` | 覆盖 WebSocket 监听地址（如 `ws://0.0.0.0:8765/ws`） |
| | `--token` | `None` | 覆盖 WebSocket 握手鉴权令牌 |
| | `--log-dir` | `None` | 覆盖日志持久化目录 |
| | `--log-level` | `None` | 覆盖日志级别（`INFO`/`DEBUG`/`WARNING`/`ERROR`） |
| | `--data-dir` | `None` | 覆盖数据持久化根目录（`living.storage.dir`） |
| | `--no-storage` | `False` | 禁用 Parquet 持久化落盘，仅保留内存缓存与 WS 广播 |
| `cqdata living probe` | `-c, --config` / `-r, --root` / `-s, --stream` | `None` | 执行各数据源连通性、延迟与数据格式探针检测 |
| `cqdata living status` | `-c, --config` / `-r, --root` | `None` | 查看当前配置中 WS 地址及流/事件/维度表数量摘要 |
