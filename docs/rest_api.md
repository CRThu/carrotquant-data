# CarrotQuant.Data REST API 详细接口使用指南

> **导航**：[Wiki 首页](README.md) | [Config 配置规范](config.md) | [CLI 命令行指南](cli.md) | [Python SDK 指南](sdk.md) | **REST API 指南** | [Schema 与数据结构](schema.md) | [Web 终端指南](web.md) | [Living 实时服务](living.md)

`cqdata server`（默认监听 `0.0.0.0:8888`）提供了基于 FastAPI 的 RESTful HTTP 接口，方便 Web 前端、微服务架构与非 Python 语言客户端（如 Go, C++, Rust, Node.js, Java）快速集成金融数据同步与切片查询服务。

> [!NOTE]
> 项目内置了官方标准 React Web 前端实现（位于 `web/` 目录），基于该 REST API 提供了 TradingView 3-Pane 强同步 K 线与板块概念 0 延时穿透。详情请参阅 [Web 终端指南](web.md)。

---

## 1. 核心设计原则与数据响应协议

### 1.1 纯 HTTP GET 切片查询
- 所有元数据探查与数据切片查询统一使用 `HTTP GET` 请求，方便浏览器直接调试与 HTTP 缓存控制。

### 1.2 高性能 2D List 矩阵 JSON 响应协议
为了显著降低网络传输 Overhead，三模态查询接口（`/timeseries`、`/events`、`/fields`）与物理表直读接口（`/tables/{table_id}/data`）统一输出 **`columns` (表头一维数组)** 与 **`data` (数据二维矩阵数组)**：
- **体积优势**：与传统 KV 对象数组相比，Payload 体积减小 **50% ~ 65%**。
- **无缝集成**：可直接挂载至 Apache ECharts (`dataset.source`)、TradingView 或前端 Canvas 图表渲染引擎。

### 1.3 HTTP 状态码规范
所有 REST API 节点严格遵循 HTTP 语义化状态码分发：
- **`200 OK`**: 请求处理成功。
- **`400 Bad Request`**: 请求参数校验失败（如传入非法的参数类型、时间格式或缺少必填 Query 参数）。
- **`404 Not Found`**: 请求的数据表或元数据不存在。
- **`405 Method Not Allowed`**: 使用错误的 HTTP Method（例如用 `POST` 请求 `GET` 节点）。
- **`409 Conflict`**: 同一 `table_id` 的后台同步任务正在运行中，拒绝重复并发触发。
- **`500 Internal Server Error`**: 未捕获的服务器内部未知异常。

### 1.4 线程池并发与主事件循环 (Event Loop) 非阻塞架构
FastAPI 路由对于包含 Polars DataFrame 切片处理与磁盘文件 IO 的只读查询端点（如 `/query`, `/tables/detailed`, `/tables/{table_id}/boards`），采用标准 `def` 同步声明。
- **底层机制**：FastAPI 自动将这些同步 IO 密集型操作派发至底层的 Worker 线程池并发执行，使主事件循环（Event Loop）保持空闲与自由。
- **并发优势**：即使在进行大表数据切片读取时，系统依然能够以 `< 1ms` 的极速响应 `/health` 健康检查与 `/sync/status` 同步状态轮询，杜绝线程卡顿与网络假死。

---

## 2. API 端点全量概览表

基准 URL (Base URL): `http://<host>:<port>/api/v1`

| 分类 | 端点路径 | HTTP 方法 | 功能说明 |
| :--- | :--- | :---: | :--- |
| **前端 UI 托管** | `/` | `GET` | 内置托管的 React Web 金融终端主界面（支持 SPA 路由） |
| **系统探针** | `/health` | `GET` | 服务运行状态探针与 `data_dir` 探查 |
| | `/sources` | `GET` | 列出系统当前已加载/注册的所有数据源驱动清单及其支持的数据表列表 |
| **元数据探查** | `/tables` | `GET` | 列出本地所有数据表清单（平铺对象数组，含 `category` 分类） |
| | `/tables/detailed` | `GET` | 获取所有数据表及其各格式 (Parquet/CSV) 独立水位线与条数的详细元数据 |
| | `/tables/{table_id}/boards` | `GET` | 极速获取板块概念/行业列表及各板块成分股计数 (轻量 20KB 响应包) |
| | `/tables/{table_id}/formats` | `GET` | 获取某数据表本地拥有的格式列表 (如 `["parquet", "csv"]`) |
| | `/tables/{table_id}/symbols` | `GET` | 获取某数据表已落地的证券/代码唯一清单 |
| | `/tables/{table_id}/time_range` | `GET` | 获取某数据表覆盖的全局时间起止跨度 |
| | `/tables/{table_id}/schema` | `GET` | 获取某数据表的字段列名与 Polars/数据类型映射字典 |
| | `/tables/{table_id}/row_count` | `GET` | 获取某数据表在物理存储中的记录总条数 |
| | `/tables/{table_id}/data` | `GET` | **【物理表直读】** 按 `table_id` 直接浏览原始存储数据，支持分页与列裁剪 |
| **数据写入与导入** | `/write` | `POST` | 写入/导入自定义结构化数据，自动生成与原子化更新 `metadata.json` |
| **三模态数据查询** | `/timeseries` | `GET` | **【时序模态】** 时序数据强契约查询，支持语义寻址与动态后复权 (`adj`) |
| | `/events` | `GET` | **【事件模态】** 离散时间戳事件流查询（复权因子、龙虎榜、机构交易等） |
| | `/fields` | `GET` | **【截面模态】** 无时间轴静态/截面映射查询（概念板块、行业分类等） |

| **同步任务控制** | `/sync` | `POST` | 触发后台数据全自动增量/全量同步任务 |
| | `/tasks` | `GET` | 获取当前正在后台运行的同步任务列表 |
| | `/sync/status` | `GET` | 获取全局同步任务精准进度、百分比与处理 Symbol 字典 |
| | `/sync/stream` | `GET` | **【SSE】** Server-Sent Events 任务同步进度与状态实时主动推流通道 |
| | `/logs` | `GET` | 查询历史日志（支持 `memory`/`file` 来源、过滤与大文件尾部分页） |
| | `/logs/stream` | `GET` | **【SSE】** Server-Sent Events 全局系统与数据引擎日志实时推送流 |
| **通达信工具** | `/tdx/check` | `GET` | 检查本地通达信 `vipdoc` 目录有效性与包含的代码数量 |
| | `/tdx/download` | `POST` | 后台从通达信官方服务器下载 `hsjday.zip` 日线包并自动解压部署 |
| **文件系统探查** | `/filesystem/list` | `GET` | 通用本地文件/目录列表探查 API（为 Web 端文件浏览器 Modal 提供支持） |


> [!TIP]
> **数据字典与字段速查**：数据查询接口中 `columns` 过滤支持的具体字段清单、数据类型定义及各数据源（TDX / Baostock / EastMoney）特化列对照，请参阅专门的 [Schema 与数据结构](schema.md)。

---

## 3. 端点详细说明与 JSON 响应契约

### 3.1 系统健康检查 (`GET /api/v1/health`)

#### 响应 JSON 结构示例
```json
{
  "status": "ok",
  "version": "1.1.0",
  "data_dir": "D:\\Quant\\CarrotQuant.Data\\data",
  "log_dir": "D:\\Quant\\CarrotQuant.Data\\logs",
  "log_level": "INFO",
  "active_tasks": 0
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/health"
```

---

### 3.2 数据表总览探查 (`GET /api/v1/tables`)

#### 请求参数 (Query Parameters)
| 参数名 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `format` | String | 否 | `"auto"` | 物理存储格式选择 (`auto`, `parquet`, `csv`) |

#### 响应 JSON 结构示例
```json
{
  "tables": [
    { "table_id": "ashare.kline.1d.raw.baostock", "category": "timeseries" },
    { "table_id": "ashare.kline.5m.raw.tdx", "category": "timeseries" },
    { "table_id": "ashare.concept.eastmoney", "category": "fields" },
    { "table_id": "ashare.adj_factor.baostock", "category": "events" }
  ],
  "total": 4
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables?format=auto"
```

---

### 3.3 数据源清单探查 (`GET /api/v1/sources`)

获取系统当前已加载/注册的所有可用数据源驱动清单，包含各个数据源当前支持抓取与同步的完整数据表列表。

#### 响应 JSON 结构示例
```json
{
  "total": 4,
  "sources": [
    {
      "source": "baostock",
      "supported_tables": [
        "ashare.kline.1d.adj.baostock",
        "ashare.kline.1d.raw.baostock",
        "ashare.kline.5m.adj.baostock",
        "ashare.kline.5m.raw.baostock",
        "aindex.kline.1d.raw.baostock",
        "ashare.adj_factor.baostock"
      ],
      "table_count": 6
    },
    {
      "source": "eastmoney",
      "supported_tables": [
        "ashare.concept.eastmoney",
        "ashare.industry.eastmoney",
        "ashare.dragon_tiger.eastmoney",
        "ashare.inst_trade.eastmoney"
      ],
      "table_count": 4
    },
    {
      "source": "tdx",
      "supported_tables": [
        "ashare.kline.1d.raw.tdx",
        "ashare.kline.5m.raw.tdx",
        "ashare.kline.1m.raw.tdx",
        "aindex.kline.1d.raw.tdx",
        "aindex.kline.5m.raw.tdx",
        "aindex.kline.1m.raw.tdx"
      ],
      "table_count": 6
    },
    {
      "source": "stockdb",
      "supported_tables": [
        "ashare.kline.1m.raw.stockdb",
        "ashare.kline.1d.raw.stockdb",
        "ashare.adj_factor.stockdb",
        "ashare.concept.stockdb",
        "ashare.industry.stockdb",
        "aetf.kline.1m.raw.stockdb",
        "aetf.kline.1d.raw.stockdb",
        "aetf.adj_factor.stockdb"
      ],
      "table_count": 8
    }
  ]
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/sources"
```

---

### 3.4 查看全量表与多格式详情 (`GET /api/v1/tables/detailed`)

汇总所有已注册数据表及本地磁盘（含主库 `settings.data_dir` 与只读 `settings.mounts`）发现的自定义表，返回各表在 `parquet` 与 `csv` 两种格式下的独立水位线、行数与更新时间。

#### 响应 JSON 结构示例
```json
{
  "tables": [
    {
      "table_id": "ashare.kline.1d.raw.baostock",
      "name": "Baostock · A股日线不复权",
      "category": "timeseries",
      "source": "baostock",
      "description": "Baostock A股个股日线 (不复权)",
      "formats": {
        "parquet": {
          "exists": true,
          "updated_at": "2026-11-24T16:25:00.000+08:00",
          "start_datetime": "2020-01-02T15:00:00.000+08:00",
          "end_datetime": "2026-11-24T15:00:00.000+08:00",
          "total_rows": 5120000,
          "symbol_count": 5350
        },
        "csv": {
          "exists": false,
          "updated_at": null,
          "start_datetime": null,
          "end_datetime": null,
          "total_rows": 0,
          "symbol_count": 0
        }
      }
    }
  ],
  "total": 1
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8888/api/v1/tables/detailed"
```

---

### 3.5 查看表存储格式 (`GET /api/v1/tables/{table_id}/formats`)

#### 路径参数 (Path Parameters)
| 参数名 | 说明 |
| :--- | :--- |
| `table_id` | 目标表 ID，例如 `ashare.kline.1d.raw.baostock` |

#### 响应 JSON 结构示例
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "formats": ["parquet", "csv"]
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8888/api/v1/tables/ashare.kline.1d.raw.baostock/formats"
```

---

### 3.6 查看表代码列表 (`GET /api/v1/tables/{table_id}/symbols`)

#### 路径与查询参数
- `table_id` (Path): 数据表 ID
- `format` (Query): 存储格式 (`auto`, `parquet`, `csv`)

#### 响应 JSON 结构示例
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "symbol_count": 2,
  "symbols": ["sh.600000", "sz.000001"]
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables/ashare.kline.1d.raw.baostock/symbols"
```

---

### 3.7 查看表时间跨度 (`GET /api/v1/tables/{table_id}/time_range`)

#### 响应 JSON 结构示例
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "start_datetime": "2020-01-02T15:00:00.000+08:00",
  "end_datetime": "2024-06-30T15:00:00.000+08:00"
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables/ashare.kline.1d.raw.baostock/time_range"
```

---

### 3.8 查看表字段 Schema (`GET /api/v1/tables/{table_id}/schema`)

#### 响应 JSON 结构示例
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "schema": {
    "timestamp": "Int64",
    "datetime": "String",
    "symbol": "String",
    "open": "Float64",
    "high": "Float64",
    "low": "Float64",
    "close": "Float64",
    "volume": "Float64"
  }
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables/ashare.kline.1d.raw.baostock/schema"
```

---

### 3.9 查看物理记录总条数 (`GET /api/v1/tables/{table_id}/row_count`)

#### 响应 JSON 结构示例
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "row_count": 125000
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables/ashare.kline.1d.raw.baostock/row_count"
```

---

### 3.10 写入/导入自定义数据 (`POST /api/v1/write`)

接收结构化 JSON 数据并写入指定的本地 Parquet 或 CSV 数据表中，自动完成字段标准化与 `metadata.json` 原子化盖章（默认 `provider: null` 标记为只读/外部表）。


#### 请求 Body 参数 (JSON Payload)
| 字段名 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `table_id` | String | **是** | - | 目标数据表 ID (如 `custom.factors.momentum`) |
| `data` | List[Dict] | **是** | - | 要写入的行数据对象数组 |
| `category` | String | 否 | `"events"` | 数据集类别 (`timeseries`、`events` 或 `fields`)，默认为 `"events"` |
| `formats` | List[String] | 否 | `["parquet"]` | 目标存储格式列表 (`["parquet"]`, `["csv"]` 或 `["parquet", "csv"]`) |
| `mode` | String | 否 | `"append"` | 写入模式 (`append` 增量合并去重，`overwrite` 全量覆盖) |
| `sort_keys` | List[String] | 否 | `None` | 事件表自定义排序列 |
| `attrs` | Dict[String, Any] | 否 | `None` | 结构化数据集属性字典（如 `{"market": "crypto", "domain": "kline", "freq": "1d", "adj": "raw"}`），供 `/data/{market}/{category}` 零前缀依赖路由使用 |
| `tz` | String | 否 | `None` | 表级市场 IANA 时区（如 `"Asia/Shanghai"`、`"America/New_York"`、`"UTC"`）；**新建未注册的 `timeseries`/`events` 表必须显式传入（缺失返回 `400`）** |

#### 请求 JSON 示例
```json
{
  "table_id": "custom.factors.alpha_mom",
  "category": "timeseries",
  "formats": ["parquet", "csv"],
  "mode": "append",
  "tz": "Asia/Shanghai",
  "data": [
    {
      "symbol": "sh.600000",
      "timestamp": 1704067200000,
      "momentum": 1.25,
      "volatility": 0.18
    },
    {
      "symbol": "sz.000001",
      "timestamp": 1704067200000,
      "momentum": 0.95,
      "volatility": 0.22
    }
  ]
}
```

#### 响应 JSON 示例
```json
{
  "status": "success",
  "table_id": "custom.factors.alpha_mom",
  "result": {
    "table_id": "custom.factors.alpha_mom",
    "category": "timeseries",
    "formats": ["parquet", "csv"],
    "rows_written": 2,
    "status": "success"
  }
}
```

---

### 3.11 物理表直读切片 (`GET /api/v1/tables/{table_id}/data`)

按物理 `table_id` 直接浏览原始存储数据（适用于数据表管理预览或已知表名盲查），不做模态校验或复权计算。

#### 请求参数 (Query Parameters)
| 参数名 | 类型 | 是否必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `symbols` | String | 否 | `None` | 证券代码过滤，多个代码以逗号分隔 (如 `sh.600000,sz.000001`) |
| `start_date` | String | 否 | `None` | 起始日期过滤 (`YYYY-MM-DD` 或带偏移 ISO8601，纯日期按表 `metadata.json["timezone"]` 解析；缺失 `timezone` 或复权表时区不一致时返回 `400 Bad Request`) |
| `end_date` | String | 否 | `None` | 结束日期过滤 (`YYYY-MM-DD` 或带偏移 ISO8601，纯日期按表 `metadata.json["timezone"]` 解析) |
| `columns` | String | 否 | `None` | 选挑字段清单，逗号分隔 (如 `timestamp,symbol,close`) |
| `format` | String | 否 | `"auto"` | 物理存储格式 (`auto`, `parquet`, `csv`) |
| `page` | Integer | 否 | `1` | 当前页码 (从 1 开始) |
| `page_size` | Integer | 否 | `5000` | 每页物理切片条数 |
| `order` | String | 否 | `"asc"` | 时序排序规则：`asc` (升序，默认) 或 `desc` (降序，最新在前) |

#### 响应 JSON 结构示例 (2D Matrix 矩阵)
```json
{
  "table_id": "ashare.kline.1d.raw.baostock",
  "total": 12500,
  "page": 1,
  "page_size": 5000,
  "total_pages": 3,
  "count": 5000,
  "columns": ["timestamp", "datetime", "symbol", "open", "high", "low", "close", "volume"],
  "data": [
    [1704092400000, "2024-01-01T15:00:00.000+08:00", "sh.600000", 6.62, 6.68, 6.61, 6.65, 12500000.0]
  ]
}
```

#### cURL 调用示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tables/ashare.kline.1d.raw.baostock/data?symbols=sh.600000&start_date=2024-01-01&page=1&page_size=100"
```

---

### 3.12 三模态强契约数据查询 (`GET /api/v1/timeseries`、`events`、`fields`)

按底层物理数据模态提供强契约查询，三者均支持 **`table_id` 显式寻址** 或 **`(market, domain)` 语义寻址**；若目标表与端点模态不匹配，返回 `400 Bad Request`。

1. **`GET /api/v1/timeseries`**：时序数据强契约（连续 `time × symbol` 序列，如 K 线）。
   - 支持 `freq`（默认 `"1d"`）、`source`、`start_date`、`end_date`、`order`、`symbols`、`columns`、`format`、分页。
   - **动态后复权算子**：支持 `adj`（`raw` / `adj`）、可选 `factor_table_id`（显式指定 `events` 复权因子表）、`factor_source` 及 `adj_columns`（默认 `open,high,low,close,preclose`）。若静态复权表不存在则自动读取 `raw + adj_factor` 动态折算；对无复权因子的市场（如 `aindex`）显式传 `adj=adj` 返回 `400`。
2. **`GET /api/v1/events`**：离散事件流强契约（如 `adj_factor`、`dragon_tiger`、`inst_trade`）。
   - 支持 `table_id` 或 `(market, domain, source)`、`symbols`、`start_date`、`end_date`、`columns`、`order`、`format`、分页。
3. **`GET /api/v1/fields`**：无时间轴静态/截面映射强契约（如 `concept`、`industry` 板块成分）。
   - 支持 `table_id` 或 `(market, domain, source)`、`symbols`、`filter`、`columns`、`format`、分页（不接受时间轴参数）。

> **通用列过滤 `filter` 语法**（`/timeseries`、`/events`、`/fields`、`/tables/{table_id}/data` 统一支持）：
> - 单条件单值：`filter=board_code:BK0612`
> - 单条件多值 (IN)：`filter=board_code:BK0612,BK0475`
> - 多条件 (AND)：重复传参 `?filter=board_code:BK0612&filter=exchange:SH` 或分号分隔 `?filter=board_code:BK0612;exchange:SH`

#### 响应 JSON 结构示例
```json
{
  "category": "timeseries",
  "table_id": "ashare.kline.1d.adj.baostock",
  "total": 12500,
  "page": 1,
  "page_size": 5000,
  "total_pages": 3,
  "count": 5000,
  "columns": ["timestamp", "datetime", "symbol", "open", "high", "low", "close", "volume"],
  "data": [
    [1704092400000, "2024-01-01T15:00:00.000+08:00", "sh.600000", 6.62, 6.68, 6.61, 6.65, 12500000.0]
  ]
}
```

#### cURL 调用示例
```bash
# 1. 语义化获取 A 股日线后复权数据 (自动服务端折算复权)
curl -X GET "http://127.0.0.1:8000/api/v1/timeseries?market=ashare&domain=kline&symbols=sh.600000&freq=1d&adj=adj"

# 2. 获取复权因子事件流
curl -X GET "http://127.0.0.1:8000/api/v1/events?market=ashare&domain=adj_factor&symbols=sh.600000"

# 3. 定向获取概念或行业板块成分股
curl -X GET "http://127.0.0.1:8000/api/v1/fields?market=ashare&domain=concept&filter=board_code:BK0612"
```

---

### 3.13 触发后台数据同步 (`POST /api/v1/sync`)

#### 请求 Body 参数 (`SyncRequest`)
| 字段名 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `table_ids` | List[String] | **是** | - | 需要同步的数据表 ID 列表 |
| `formats` | List[String] | 否 | `["parquet"]` | 目标落地格式列表 (`parquet`, `csv`) |
| `start_date` | String | 否 | `None` | 起始日期 (`YYYY-MM-DD`) |
| `end_date` | String | 否 | `None` | 结束日期 (`YYYY-MM-DD`) |
| `force_refresh` | Boolean | 否 | `false` | 是否强制全量覆盖刷新水位线 |
| `batch_size` | Integer | 否 | `100` | 批处理聚合长度 |
| `symbol_limit` | Integer | 否 | `None` | 限制同步证券数量 (常用于冒烟测试) |
| `provider_kwargs` | Dict | 否 | `None` | 透传给底层数据源驱动的专属参数 |

#### 请求 Body (JSON)
```json
{
  "table_ids": ["ashare.kline.1d.raw.baostock"],
  "formats": ["parquet"],
  "start_date": "2024-01-01",
  "end_date": "2024-06-30",
  "force_refresh": false,
  "batch_size": 100
}
```

#### 响应 JSON 结构示例 (`HTTP 200 OK`)
```json
{
  "status": "accepted",
  "started_tasks": ["ashare.kline.1d.raw.baostock"],
  "ignored_tasks": [],
  "message": "Sync tasks started in background."
}
```

#### cURL 调用示例
```bash
curl -X POST "http://127.0.0.1:8000/api/v1/sync" \
     -H "Content-Type: application/json" \
     -d '{"table_ids": ["ashare.kline.1d.raw.baostock"], "formats": ["parquet"]}'
```

---

### 3.14 查询活跃同步任务 (`GET /api/v1/tasks`)

#### 响应 JSON 结构示例
```json
{
  "active_tasks": ["ashare.kline.1d.raw.baostock"]
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/tasks"
```

---

### 3.15 获取同步任务详细进度 (`GET /api/v1/sync/status`)

获取所有正在运行或已结束的同步任务精准进度、处理代码与状态。

#### 响应 JSON 结构示例
```json
{
  "active_tasks": ["ashare.kline.1d.raw.baostock"],
  "statuses": {
    "ashare.kline.1d.raw.baostock": {
      "table_id": "ashare.kline.1d.raw.baostock",
      "status": "running",
      "current": 45,
      "total": 100,
      "percentage": 45.0,
      "current_symbol": "sh.600000",
      "message": "正在抓取 sh.600000 (45/100)",
      "start_time": 1718000000.0,
      "end_time": null,
      "error_msg": null
    }
  }
}
```

#### cURL 示例
```bash
curl -X GET "http://127.0.0.1:8000/api/v1/sync/status"
```

---

### 3.16 实时任务进度主动推流 (`GET /api/v1/sync/stream`)

基于 **Server-Sent Events (SSE)** 协议的任务状态实时主动推流通道，彻底消除客户端定时器轮询：
- **握手快照 (`snapshot`)**：客户端建立连接后，服务端立即下发包含所有任务当前状态与活跃列表的全量快照；
- **增量推流 (`progress`)**：在每次任务开启 (`start`)、单证券进度更新 (`update`) 或结束 (`finish`) 时微秒级主动推流；
- **空闲心跳 (`: ping\n\n`)**：无任务状态变动时每秒发送轻量心跳保持长连接活跃；
- **防代理缓冲响应头**：注入 `Content-Encoding: identity`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`，绕过 GZip 与反向代理缓冲。

#### SSE 推送数据帧示例
```http
data: {"type": "snapshot", "statuses": {...}, "active_tasks": ["ashare.kline.1d.raw.baostock"]}

data: {"type": "progress", "item": {"table_id": "ashare.kline.1d.raw.baostock", "status": "running", "current": 46, "total": 100, "percentage": 46.0, "current_symbol": "sh.600004"}, "active_tasks": ["ashare.kline.1d.raw.baostock"]}

: ping
```

---

### 3.17 系统日志查询与实时推流 (`GET /api/v1/logs` & `GET /api/v1/logs/stream`)

统一日志系统提供两种获取通道，均支持按 `level`（最低级别）、`service`（`server` / `sync` / `living`）、`tag`（可选子标签，如 `ws`）、`keyword` 过滤，并对超长日志消息（默认 8192 字符，可通过 `logs.max_message_chars` 或 `max_chars` 配置）做安全截断保护：

1. **REST 历史查询 (`GET /api/v1/logs`)**：
   - `source`: `"memory"`（内存环形缓冲，默认）或 `"file"`（磁盘 `{service}.log` 尾部逆向分块读取，4 MB 扫描窗口保护大文件内存）；
   - `limit` (`1..500`, 默认 `100`)、`offset` (`file` 模式逆向分页)、`before_id` (`memory` 模式游标分页)、`max_chars` (`file` 模式单条最大字符数，`0` 表示不截断，默认沿用 `logs.max_message_chars`)。
2. **SSE 实时推流 (`GET /api/v1/logs/stream`)**：
   - 支持 `history` (`0..500`, 默认 `100`)、`level`、`service`、`tag`、`keyword`；
   - 注入 `Content-Encoding: identity`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`。

#### 日志数据帧示例
```json
{"id": 12, "timestamp": "2026-12-02 16:30:00.123", "level": "INFO", "logger": "cq.data.service.sync_manager:sync:61", "service": "server", "tag": null, "message": "Starting batch sync for ashare.kline.1d.raw.baostock"}
```

---

### 3.18 通达信离线日线工具 (`GET /api/v1/tdx/check` & `POST /api/v1/tdx/download`)

#### (1) 检查本地 `vipdoc` 目录 (`GET /api/v1/tdx/check`)
- **Query 参数**: `vipdoc_dir` (选填，默认 `"C:\\new_tdx\\vipdoc"`)
- **响应 JSON 示例**:
```json
{
  "path": "C:\\new_tdx\\vipdoc",
  "exists": true,
  "symbol_count": 5350,
  "valid": true
}
```

#### (2) 触发后台下载 `hsjday.zip` (`POST /api/v1/tdx/download`)
- **请求 Body (`TdxDownloadRequest`)**: `{"vipdoc_dir": "C:\\new_tdx\\vipdoc"}`
- **响应 JSON 示例** (`HTTP 200 OK`; 若任务已在运行则返回 `409 Conflict`):
```json
{
  "status": "accepted",
  "task_id": "tdx.download.hsjday",
  "vipdoc_dir": "C:\\new_tdx\\vipdoc",
  "message": "TDX hsjday.zip download started in background."
}
```

---

### 3.19 本地文件系统探查 (`GET /api/v1/filesystem/list`)

为 Web 端文件路径选择器提供本地目录浏览能力。

#### Query 查询参数
- `path` (选填): 指定浏览的本地目录或文件路径（缺省时指向 `settings.data_dir`）。

#### 响应 JSON 结构示例
```json
{
  "path": "D:\\Quant\\CarrotQuant.Data\\data\\offline",
  "exists": true,
  "is_dir": true,
  "total": 2,
  "items": [
    {
      "name": "ashare.kline.1d.raw.baostock.parquet",
      "path": "D:\\Quant\\CarrotQuant.Data\\data\\offline\\ashare.kline.1d.raw.baostock.parquet",
      "is_dir": true,
      "size": 0,
      "updated_at": "2026-11-24T16:25:00+08:00"
    },
    {
      "name": "cqdata.yaml",
      "path": "D:\\Quant\\CarrotQuant.Data\\config\\cqdata.yaml",
      "is_dir": false,
      "size": 156,
      "updated_at": "2026-11-24T10:00:00+08:00"
    }
  ]
}
```
