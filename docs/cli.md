# CLI 命令行全量指南 (`cqdata`)

> **导航**：[Wiki 首页](README.md) | [Config 配置规范](config.md) | **CLI 命令行指南** | [Python SDK 指南](sdk.md) | [REST API 指南](rest_api.md) | [Schema 与数据结构](schema.md) | [Web 终端指南](web.md) | [Living 实时服务](living.md)

安装后可直接使用 `cqdata`（源码环境下 `uv run cqdata`）。环境路径、日志级别、数据源专有参数统一在 `cqdata.yaml` 中配置（详见 [Config 配置规范](config.md)），CLI 通过 `-c / --config` 或环境变量 `CQDATA_CONFIG` 显式加载。

---

## 1. 命令总览

| 命令 | 说明 |
| :--- | :--- |
| `cqdata sync` | 触发离线数据增量/全量同步流水线 |
| `cqdata server` | 启动 FastAPI REST API 服务与内置 React Web 终端 |
| `cqdata wizard` | 启动终端交互式同步向导 |
| `cqdata sources` | 列出所有已注册离线与 Living 实时数据源及支持表（支持 `-c` 加载外部插件） |
| `cqdata info [table_id]` | 查看本地配置与所有表概览，或指定表的详细 Schema 与统计（支持 `-c` 查看挂载表） |
| `cqdata tdx download` | 下载通达信日线 `hsjday.zip` 并解压至 `vipdoc` 目录 |
| `cqdata metadata generate <table_dir>` | 为外部或本地已落盘的数据表目录显式生成 `metadata.json` |
| `cqdata living run` | 前台启动 Living 实时行情采集与 WebSocket 广播服务 |
| `cqdata living probe` | 检测 Living 配置中所有实时数据源的连通性与延迟 |
| `cqdata living status` | 查看当前配置中 Living 服务状态、启用通道与本地实时表水位线 |

---

## 2. `cqdata sync` — 离线数据同步

```bash
cqdata sync [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--tables` | `-t` | `str` | `None` | 需要同步的表 ID，多表用逗号分隔（如 `ashare.kline.1d.raw.baostock`）；未指定时按配置文件 `offline.sync` 预设执行 |
| `--formats` | `-f` | `str` | `"parquet"` | 落地存储格式，逗号分隔（`parquet`、`csv` 或 `parquet,csv`） |
| `--start` | `-s` | `str` | `None` | 起始日期（`YYYY-MM-DD`） |
| `--end` | `-e` | `str` | `None` | 结束日期（`YYYY-MM-DD`） |
| `--force` | - | `bool` | `False` | 是否强制全量覆盖刷新水位线 |
| `--batch` | - | `int` | `None` | 批处理聚合长度（默认 100） |
| `--limit` | - | `int` | `None` | 限制同步的证券数量（常用于冒烟测试） |
| `--partition` | `-p` | `str` | `None` | 指定 Parquet 分区策略：`year`、`month` 或 `auto`（增量更新时默认继承既有分区） |
| `--config` | `-c` | `str` | `None` | 加载指定统一 YAML 配置文件路径（未指定时读环境变量 `CQDATA_CONFIG`） |

```bash
# 按配置文件 offline.sync 预设一键批量同步（不传 -t）
cqdata sync -c config/cqdata.yaml

# 增量同步 Baostock A 股日线（默认仅输出 Parquet）
cqdata sync -c config/cqdata.yaml -t ashare.kline.1d.raw.baostock

# 同步多张表并限制 10 只标的快速验证
cqdata sync -c config/cqdata.yaml -t "ashare.kline.1d.raw.baostock,ashare.adj_factor.baostock" --limit 10
```

---

## 3. `cqdata server` — 启动 REST API 与 Web 终端

```bash
cqdata server [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--host` | `-h` | `str` | `"0.0.0.0"` | 监听主机地址 |
| `--port` | `-p` | `int` | `8888` | 监听端口号 |
| `--reload` | - | `bool` | `False` | 是否开启 Uvicorn 热重载（开发调试用） |
| `--open` | `-o` | `bool` | `False` | 服务启动后自动打开默认浏览器访问 Web 终端 |
| `--config` | `-c` | `str` | `None` | 加载指定统一 YAML 配置文件路径（未指定时读环境变量 `CQDATA_CONFIG`） |

```bash
cqdata server -c config/cqdata.yaml --port 8888 --open
```

---

## 4. `cqdata wizard` / `sources` / `info`

| 命令 | 语法与参数 | 说明 |
| :--- | :--- | :--- |
| `cqdata wizard` | `cqdata wizard` | 启动终端交互式同步向导 |
| `cqdata sources` | `cqdata sources [-c <yaml>]` | 分栏列出所有已注册离线数据源（含 `-c` 加载的 `plugins` 自定义源）与 Living 实时源及支持表 |
| `cqdata info` | `cqdata info [table_id] [-f auto\|parquet\|csv] [-c <yaml>]` | 不传 `table_id` 时按分类列出本地主库及 `mounts` 中的所有表概览；传 `table_id` 时查看该表的行数、代码数、时间跨度、Schema 与代码示例 |

---

## 5. `cqdata tdx download` — 通达信离线日线包下载

```bash
cqdata tdx download [--vipdoc <path>]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--vipdoc` | `-v` | `str` | `C:\new_tdx\vipdoc` | 下载 `hsjday.zip` 并解压 `lday` 数据的目标 `vipdoc` 目录 |

---

## 6. `cqdata metadata generate` — 外部/本地表元数据生成

为外部迁移或手工整理的 Parquet/CSV 表目录扫描物理文件并生成标准 `metadata.json`（自动推导 `format`、`schema`、`partition`、`statistics`）：

```bash
cqdata metadata generate <table_dir> --category <timeseries|events|fields> [OPTIONS]
```

| 参数 | 短选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `table_dir` | 位置参数 | `str` | **必填** | 目标数据表目录路径（如 `data/offline/custom.kline.1d.parquet`） |
| `--category` | `-c` | `str` | **必填** | 显式指定表类别：`timeseries`、`events` 或 `fields` |
| `--table-id` | `-t` | `str` | `None` | 显式指定表 ID（目录内已存在含有效 `table_id` 的 `metadata.json` 时可省略并复用，否则必填） |
| `--provider` | `-p` | `str` | `None` | 数据源驱动标识（默认 `null` 表示只读/静态外部表） |
| `--market` | - | `str` | `None` | 数据集所属市场维度属性（如 `ashare`、`aetf`、`us`、`crypto`） |
| `--domain` | - | `str` | `None` | 数据集所属业务域属性（如 `kline`、`adj_factor`、`concept`） |
| `--freq` | - | `str` | `None` | K 线频率维度属性（如 `1d`、`5m`、`1m`） |
| `--adj` | - | `str` | `None` | 复权维度属性（如 `raw`、`adj`） |
| `--timezone` | `--tz` | `str` | `None` | 表级市场时区（IANA 格式；未指定时继承注册表或已有元数据，`timeseries`/`events` 表缺失时严格报错，`fields` 表默认 `"UTC"`） |
| `--attr` | - | `List[str]` | `None` | 额外自定义属性键值对（`key=value` 格式，可多次传入） |

```bash
# 为外部 Parquet 表生成只读元数据并写入结构化 attrs (provider=null)
cqdata metadata generate D:/Quant/shared/my_crypto.parquet -c timeseries --market crypto --domain kline --freq 1d --adj raw --tz UTC --attr exchange=binance
```

---

## 7. `cqdata living` — 实时行情守护进程命令组

详细架构与 WebSocket 协议请参阅 [Living 实时服务](living.md)。

| 子命令 | 参数 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `cqdata living run` | `-c, --config` | `None` | 配置文件路径（未指定时读环境变量 `CQDATA_CONFIG`，禁止隐式回退） |
| | `-s, --stream` | `None` | 仅运行指定数据流表名或别名 |
| `cqdata living probe` | `-c, --config` / `-s, --stream` | `None` | 执行各数据源连通性、延迟与数据格式探针检测 |
| `cqdata living status` | `-c, --config` | `None` | 查看当前配置中 WS 地址、启用通道及本地实时表水位线 |
