# CarrotQuant.Data 文档中心 (Wiki)

> **导航**：**Wiki 首页** | [CLI 与配置指南](cli_and_config_guide.md) | [Python SDK 指南](python_sdk_guide.md) | [REST API 接口指南](rest_api_guide.md) | [Living 实时行情与 WS 协议](living.md) | [数据字典与 Schema 规范](schema_reference.md) | [Web 终端指南](web_terminal_guide.md)

欢迎来到 **CarrotQuant.Data (`carrotquant-data`)** 官方文档中心。本文档体系按**配置与命令行、编程接口、实时流、数据协议与前端终端**五个维度组织，所有参数、路径与接口均与当前代码实现保持 1:1 同步。

---

## 1. 系统双轮架构概览

`carrotquant-data` 采用 **EOD 盘后离线批量同步 (Offline Batch)** 与 **Living 日内实时多模态行情 (Living Daemon)** 双轮驱动架构，共用统一的 Polars 列式计算引擎、Hive Parquet 存储布局与 `metadata.json` 元数据契约：

| 维度 | 离线批量引擎 (`offline`) | 实时行情守护 (`living`) |
| :--- | :--- | :--- |
| **定位** | 历史 K 线、复权因子、龙虎榜、板块成分股批量同步与切片读取 | 盘中高频快照采集、1 分钟/多源顺位容错、盘后原子归档与 WS 广播 |
| **配置文件** | `config/offline.yaml` (`CQDATA_OFFLINE_CONFIG`) | `config/living.yaml` (`CQDATA_LIVING_CONFIG`) |
| **存储目录** | `data/offline/{table_id}.{parquet\|csv}/` + 只读 `mounts` | `data/living/{table_id}/`（盘中 `.staging/` 微批，盘后归档 `data.parquet`） |
| **日志目录** | `logs/offline/` | `logs/living/` |
| **主要入口** | `cqdata sync/server/wizard/tables/sources/info/tdx/metadata`<br/>Python SDK (`cq.data.*`) · REST API (`/api/v1/*`) | `cqdata living run/probe/status`<br/>WebSocket 网关 (`ws://127.0.0.1:8765/ws`) |

---

## 2. 文档地图 (Documentation Map)

| 文档 | 适用对象 | 核心内容 |
| :--- | :--- | :--- |
| **[CLI 与 YAML 配置指南](cli_and_config_guide.md)** | 所有用户 / 运维 | `offline.yaml` 与 `living.yaml` 完整配置规范、`${VAR:-default}` 插值、`mounts` / `plugins` / `providers`、`cqdata` 全量命令行与选项 |
| **[Python SDK 全量指南](python_sdk_guide.md)** | 量化研究员 / Python 开发者 | `cq.data.ashare/aetf/aindex` 链式访问、动态后复权、`read`/`write`/`sync`/`configure`/`register_provider` 签名与示例 |
| **[REST API 详细接口指南](rest_api_guide.md)** | 跨语言服务端 / 前端集成 | FastAPI 全量端点（`/query`, `/data/{market}/{category}`, `/tables/detailed`, `/write`, `/sync`, `/tdx/*`, SSE 推流等）与 JSON 契约 |
| **[Living 实时行情与 WS 协议](living.md)** | 实盘交易 / 行情订阅端 | `living.yaml` 契约、日历与交易时段门控、内存数据帧、`CarrotQuant Realtime Protocol v1` 纯 WebSocket 协议与二级落盘 |
| **[数据字典与 Schema 规范](schema_reference.md)** | 数据分析 / 策略研发 | 全量 24 张内置表索引、`timeseries`/`events`/`fields` 分类、双时间轴、跨源字段基准与各源特化列定义 |
| **[React Web 终端指南](web_terminal_guide.md)** | 可视化交互 / 前端开发者 | `cqdata server --open` 一键启动、全栈热重载调试、5 大核心视图与 TradingView 3-Pane 图表说明 |

---

## 3. 按使用场景快速上手

1. **首次初始化与同步历史数据**：
   - 阅读 [CLI 与 YAML 配置指南](cli_and_config_guide.md) 配置 `config/offline.yaml`（或设置 `CQDATA_OFFLINE_CONFIG`）；
   - 运行 `cqdata sync -t ashare.kline.1d.raw.baostock -f parquet` 或 `cqdata wizard` 启动交互向导。
2. **Python 策略回测读取数据**：
   - 参阅 [Python SDK 全量指南](python_sdk_guide.md) 使用 `cq.data.ashare.kline.get(adj="adj")` 或 `cq.data.read()`；
   - 字段含义请参阅 [数据字典与 Schema 规范](schema_reference.md)。
3. **启动 Web 终端或跨语言调用 HTTP 服务**：
   - 运行 `cqdata server --port 8888 --open` 启动内置终端；
   - 外部服务对接请参阅 [REST API 详细接口指南](rest_api_guide.md)。
4. **接入自有离线数据目录或自定义数据源**：
   - 使用 `cqdata metadata generate <table_dir> -c timeseries` 为外部 Parquet/CSV 表生成元数据，并在 `offline.yaml` 的 `mounts` 中只读挂载，详见 [CLI 与 YAML 配置指南](cli_and_config_guide.md)。
5. **实盘日内实时行情采集与订阅**：
   - 运行 `cqdata living probe` 检测公网行情源，再运行 `cqdata living run` 启动采集与 WebSocket 广播，详见 [Living 实时行情与 WS 协议](living.md)。
