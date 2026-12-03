# CarrotQuant.Data (cqdata) 文档中心 (Wiki)

欢迎来到 **CarrotQuant.Data** 文档中心。本 Wiki 覆盖离线批量数据引擎与 Living 实时多模态行情服务的全量配置、命令行、SDK、REST API、数据结构、Web 终端与实时协议。

---

## 1. 架构定位速览

| 维度 | 离线批量引擎 (`offline`) | 实时行情守护 (`living`) |
| :--- | :--- | :--- |
| **定位** | 历史 K 线、复权因子、龙虎榜、板块成分股批量同步与切片读取 | 盘中高频快照采集、多源顺位容错、盘后原子归档与 WS 广播 |
| **配置文件** | 统一 `cqdata.yaml` (`CQDATA_CONFIG`，`offline:` 段) | 统一 `cqdata.yaml` (`CQDATA_CONFIG`，`living:` 段) |
| **存储目录** | `data/offline/{table_id}.{parquet\|csv}/` + 只读 `mounts` | `data/living/{table_id}/`（盘中 `.staging/` 微批，盘后归档 `data.parquet`） |
| **日志目录** | `logs/`（`sync.log` / `server.log`） | `logs/`（`living.log`） |
| **主要入口** | `cqdata sync/server/wizard/tables/sources/info/tdx/metadata`<br/>Python SDK (`cq.data.*`) · REST API (`/api/v1/*`) | `cqdata living run/probe/status`<br/>WebSocket 网关 (`ws://127.0.0.1:8765/ws`) |

---

## 2. Wiki 章节导航

| 章节 | 适用对象 | 核心内容 |
| :--- | :--- | :--- |
| **[1. Config 配置规范](config.md)** | 所有用户 / 运维 | 统一 `cqdata.yaml` 结构、`CQDATA_CONFIG` / `.env`、`${VAR:-default}`、顶层 `root` 继承、`mounts` / `plugins` / `providers` |
| **[2. CLI 命令行指南](cli.md)** | 运维 / 命令行用户 | `cqdata sync`、`server`、`wizard`、`tables`、`sources`、`info`、`tdx`、`metadata`、`living` 全量命令与选项 |
| **[3. Python SDK 指南](sdk.md)** | 量化研究员 / Python 开发者 | `cq.data.timeseries`/`events`/`fields` 三模态访问、动态后复权、`read`/`scan`/`write`/`sync`/`configure`/`register_provider` |
| **[4. REST API 指南](rest_api.md)** | 跨语言服务端 / 前端集成 | FastAPI 全量端点（`/timeseries`, `/events`, `/fields`, `/tables/{table_id}/data`, `/write`, `/sync`, SSE 推流等） |
| **[5. Schema 与数据结构](schema.md)** | 数据分析 / 策略研发 | Table ID 规范、Hive 物理布局、`metadata.json` 协议、双时间轴、全量内置表与字段字典 |
| **[6. Web 终端指南](web.md)** | 可视化交互 / 前端开发者 | React Web 金融终端功能视图、TradingView 3-Pane 图表与全栈热重载调试 |
| **[7. Living 实时服务](living.md)** | 实盘交易 / 行情订阅端 | 交易日历与时段门控、主备熔断、内存帧、`CarrotQuant Realtime Protocol v1` 纯 WebSocket 协议与二级落盘 |

---

## 3. 按使用场景快速上手

1. **首次初始化与同步历史数据**：
   - 阅读 [Config 配置规范](config.md) 准备 `cqdata.yaml`（通过 `-c` 传入或设置 `CQDATA_CONFIG`）；
   - 运行 `cqdata sync -c config/cqdata.yaml -t ashare.kline.1d.raw.baostock -f parquet` 或 `cqdata wizard` 启动交互向导。
2. **Python 策略回测读取数据**：
   - 参阅 [Python SDK 指南](sdk.md) 使用 `cq.data.timeseries.read(market="ashare", domain="kline", adj="adj")` 或 `cq.data.read()`；
   - 字段含义请参阅 [Schema 与数据结构](schema.md)。
3. **启动 Web 终端或跨语言调用 HTTP 服务**：
   - 运行 `cqdata server -c config/cqdata.yaml --port 8888 --open` 启动内置终端；
   - 外部服务对接请参阅 [REST API 指南](rest_api.md)。
4. **接入自有离线数据目录或自定义数据源**：
   - 使用 `cqdata metadata generate <table_dir> -c timeseries` 生成元数据，并在 `cqdata.yaml` 的 `offline.mounts` 中只读挂载，详见 [Config 配置规范](config.md) 与 [CLI 命令行指南](cli.md)。
5. **实盘日内实时行情采集与订阅**：
   - 运行 `cqdata living probe -c config/cqdata.yaml` 检测公网行情源，再运行 `cqdata living run -c config/cqdata.yaml` 启动采集与 WebSocket 广播，详见 [Living 实时服务](living.md)。
