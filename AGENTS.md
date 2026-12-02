# AGENTS.md - CarrotQuant Data (`carrotquant-data`) 代码指南

本文档为 AI Agent 提供对 CarrotQuant Data (`carrotquant-data`) 项目的完整理解，包含架构、模块职责、数据流、物理存储布局与开发约束。

---

## 1. 项目概述

`CarrotQuant Data` (`carrotquant-data`) 是高性能、轻量级本地金融数据增量同步与持久化管理工具，支持 **EOD 盘后离线批量同步 (Batch Pipeline)** 与 **Living 日内实时多模态行情服务 (Living Daemon)** 双轮驱动架构。

**核心能力**：
- **离线批量同步**：支持从公开数据源（Baostock、东方财富、通达信、StockDB）获取 A 股、场内 ETF 与指数历史数据，经清洗后持久化为本地 CSV/Parquet 文件；支持基于时间戳水位线的增量同步与断点续接。
- **实时行情服务 (Living)**：支持 A 股股票/ETF、国内期货（含夜盘跨日归属）、美股（跨时区/夏令时）的高频快照采集、1分钟线增量差分合成、二级微批分块（`.staging`）与盘后原子归档，以及统一 Local WebSocket 主动广播。
- **多种接入方式**：
  - Python SDK：`cq.data.read()` 底层切片、`cq.data.ashare` / `cq.data.aetf` / `cq.data.aindex` 链式面向对象访问器、`cq.data.living` 实时行情；
  - Typer CLI：`cqdata` 统一命令行（`sync`, `server`, `wizard`, `tables`, `sources`, `info`, `import`, `tdx`, `living`）；
  - FastAPI REST API：具备多 Worker 线程池并发、SSE 任务进度/日志推流与静态资源托管；
  - React Web 终端：`web/` 独立金融终端界面（行情看板、数据矩阵、数据中心与日志终端）。

**技术栈**：
- **后端**：Python >= 3.12, Polars, Baostock, curl_cffi, tdxpy, FastAPI, Typer, Loguru, PyYAML, tenacity, pytest-xdist
- **前端**：Bun, React 19, Vite 8, TypeScript, Tailwind CSS v4, TradingView Lightweight Charts 4.2

---

## 2. 目录结构与模块职责

```
CarrotQuant.Data/
├── cq/
│   └── data/
│       ├── __init__.py               # 统一导出符号 (ashare, aetf, aindex, read, sync 等)，0 业务逻辑
│       ├── entrypoints/              # 接入层 (accessors/, python_api.py, cli.py, rest_api.py)
│       │   ├── accessors/            # 面向对象便捷访问层 (base.py, ashare.py, aetf.py, aindex.py)
│       │   ├── python_api.py         # Python SDK 核心切片、写入与探查 API
│       │   ├── cli.py                # Typer CLI 控制台主入口 (含 sync, server, tdx, living 等子命令)
│       │   └── rest_api.py           # FastAPI REST HTTP 服务 (动态业务路由、SSE 推流与静态托管)
│       ├── config/                   # 配置管理 (Settings 单例、环境变量与 YAML 闭环刷新)
│       ├── living/                   # Living 实时多模态数据服务模块 (日历/时段调度、内存快照、纯WS广播网关)
│       │   ├── cli.py                # cqdata living 子命令组 (run, probe, status)
│       │   ├── config/               # living 配置模型与时段/时区装配器 (ServerConfig, CalendarConfig, StreamConfig)
│       │   ├── calendar/             # 交易日历顺位回退同步与交易时段门控 (TradeCalendarService)
│       │   ├── symbols/              # 标的池发现与本地缓存同步 (SymbolPoolService, SymbolSourceRegistry)
│       │   ├── events/               # 盘后事件表采集源 (EventSourceRegistry, Baostock/EastMoney)
│       │   ├── fields/               # 非时变截面表采集源 (FieldSourceRegistry, EastMoney)
│       │   ├── timeseries/           # 盘后定时日线采集源 (TimeseriesSourceRegistry, EastMoney/Sina)
│       │   ├── model/                # 实时数据模型 (AShareSnapshotFrame, AIndexSnapshotFrame, TableFetchResult)
│       │   ├── provider/             # 实时高频采集驱动 (腾讯/新浪/华尔街见闻/雪球/东财)
│       │   ├── context.py            # LivingContext 共享运行时上下文、事件广播与 LimiterManager 容器
│       │   ├── failover.py           # FailoverChain 通用主备熔断切换状态机
│       │   ├── limiter.py            # AsyncRateLimiter / LimiterManager / RateLimiterRegistry 限流器
│       │   ├── scheduler.py          # DailyRunner / Scheduler 异步定时调度内核
│       │   ├── scheduled_runner.py   # ScheduledTableRunner 定时表执行器 (events / fields / timeseries)
│       │   ├── table_source.py       # BaseTableSource / EastMoneyScheduledBase 定时数据源契约
│       │   ├── cache.py              # SnapshotCache 多表内存最新截面缓存与 compact/object 序列化
│       │   ├── storage.py            # StreamStorage / ScheduledStorage 二级 Parquet 存储适配器
│       │   ├── runtime.py            # LivingRuntime / StreamRunner 异步调度与编排协调器
│       │   └── server.py             # LivingWSServer 纯 WebSocket 协议网关与 Token 握手鉴权
│       ├── provider/                 # 离线数据源驱动层 (Baostock, EastMoney, TDX, StockDB, DataCleaner, ProviderManager)
│       ├── service/                  # 离线业务逻辑层 (SyncManager, SyncTracker, DataReader, TaskPlanner, MetadataManager 等)
│       ├── storage/                  # 持久化存储层 (CSVStorage, ParquetStorage, StorageFactory, DataMerger, metadata.py)
│       └── utils/                    # 工具箱 (logger_utils, time_utils)
├── web/                              # React Web 金融终端 (Bun + Vite 8 + Tailwind v4 + TradingView)
│   ├── src/                          # 前端源码 (components, views, services, hooks)
│   ├── e2e/                          # 前端与 UI 端到端测试 (Playwright)
│   └── package.json
├── tests/                            # 自动化测试体系 (与源码 1:1 领域镜像子目录)
│   ├── conftest.py                   # 全局 Fixtures 与根目录绝对路径单点抽象
│   ├── fixtures/                     # 微型离线二进制测试桩 (如 tests/fixtures/tdx/vipdoc/)
│   ├── unit/                         # 单元测试 (config, entrypoints, examples, living, provider, service, storage, utils)
│   └── integration/                  # 集成测试 (entrypoints, living, provider, storage, sync)
└── pyproject.toml                    # 项目构建与依赖配置 (含 pytest-xdist -n auto 与 bumpversion 闭环)
```

---

## 3. 系统架构与数据流

### 3.1 离线与实时双轮架构图

```mermaid
graph TB
    subgraph Entrypoints["接入层 (cq/data/entrypoints & living/cli)"]
        WEB["web/ (React Web 终端)"]
        PYTHON_API["python_api.py / accessors / living (SDK)"]
        CLI["cli.py (cqdata sync/server/tdx/living)"]
        REST["rest_api.py (FastAPI REST & SSE)"]
    end

    subgraph Service["业务服务层"]
        SM["SyncManager 离线调度"]
        LIVING["LivingEngine 实时采集合成"]
        DR["DataReader 切片投影"]
        TP["TaskPlanner 任务规划"]
        MM["MetadataManager 元数据 IO"]
    end

    subgraph Provider["数据驱动层"]
        PM["ProviderManager 工厂"]
        DRV_OFFLINE["离线驱动 (Baostock / TDX / EastMoney / StockDB)"]
        DRV_LIVING["实时驱动 (东财ulist / 腾讯五档 / 新浪期货 / 雅虎美股)"]
        DC["DataCleaner 时间与Schema标准化"]
    end

    subgraph Storage["持久化与广播层"]
        PQ["ParquetStorage (月度/年度 Hive)"]
        CSV["CSVStorage"]
        STAGING[".staging/ 盘中微批暂存"]
        WS["Local WebSocket (ws://127.0.0.1:8765)"]
    end

    subgraph Disk["磁盘存储"]
        PQ_FILES[("offline/{table_id}.parquet/**/*.parquet")]
        CSV_FILES[("offline/{table_id}.csv/**/*.csv")]
        LIVE_FILES[("living/{table_id}/**/*.parquet")]
        META[("metadata.json")]
    end

    CLI --> SM & LIVING
    PYTHON_API --> SM & LIVING & DR
    REST --> SM & DR

    SM --> PM --> DRV_OFFLINE --> DC --> PQ & CSV
    LIVING --> DRV_LIVING --> LIVING
    LIVING --> WS
    LIVING --> STAGING -->|闭盘原子归档| PQ

    PQ --> PQ_FILES
    CSV --> CSV_FILES
    MM --> META
```

### 3.2 离线同步四阶段生命周期 (EOD Batch Pipeline)

```
用户请求 (CLI / SDK / API / Wizard)
    │
    ▼
SyncManager.sync()
    ├── 1. ProviderManager.get_provider(table_id) -> 获得 Provider 实例
    ├── 2. TaskPlanner.plan() -> 比对本地 metadata 水位线与目标时间，规划增量补全任务
    ├── 3. 批处理循环 (batch_size 切分 symbols):
    │      ├── Provider.fetch() -> 拉取原始数据 -> DataCleaner.standardize() 标准化
    │      └── Batch pl.concat() -> storage.write_*() 直写分片暂存 (零读盘、零写放大)
    ├── 4. 全量流式收敛落盘 (批处理完成后):
    │      └── storage.finalize() -> Polars Lazy 流式计算图独立执行分区去重、多列排序与原子替换
    │          (若遇异常中断则触发 storage.cleanup() 快速回滚未提交分片)
    └── 5. 物理巡检与元数据发布:
           Storage 检查物理状态 -> MetadataManager.save() 原子化更新 metadata.json (数据正式对外可见)
```

### 3.3 实时数据流与多时段调度 (Living Daemon)

```
启动守护进程 (cqdata living run)
    │
    ▼
LivingRuntime & StreamRunner (异步多流调度协调器)
    ├── 交易日历比对与时段感知 (非交易时段完全休眠，支持跨日夜盘时段)
    ├── 优先级链条采集 (单一活动源，连续失败顺位降级与探活自动恢复)
    ├── SnapshotCache (与目标表 Schema 1:1 对齐的内存最新截面缓存)
    ├── LivingWSServer (ws://127.0.0.1:8765/ws 纯 WebSocket 网关 + Token 握手鉴权)
    └── StreamStorage / ScheduledStorage (.staging/ 微批写入、盘后 ZSTD-L7 原子归档与 events 月度/fields 平铺覆盖)
```

---

## 4. 核心模块与类职责

### 4.1 接入层与配置 (Gateway & Config)
- **`config/settings.py` & `config/models.py` & `config/loader.py`**: 全局 `Settings` 与 `OfflineConfig` 配置管理，支持 `.env` 与 YAML `${VAR:-default}` 插值（定位环境变量 `CQDATA_OFFLINE_CONFIG`），支持 `providers` KV 参数、`plugins` 外部模块加载与 `mounts` 只读外部库挂载，配置变更时自动调用 `_refresh_logger()` 闭环刷新落盘日志句柄。
- **`accessors/`**: 面向对象便捷访问层（`ashare.kline`, `aetf.kline`, `aindex.kline` 等）。权责到表原则，默认直读原始行情；显式 `adj="adj"` 时优先直读静态复权表，缺失时平滑降级为 `raw + adj_factor` 动态后复权折算。
- **`python_api.py`**: 提供 SDK 高阶接口（`read`, `write`, `register_provider`, `list_sources`, `list_tables`, `sync`, `configure`, `get_schema`, `get_time_range` 等）。
- **`cli.py`**: Typer CLI 控制台主入口，支持命令：
  - `cqdata sync`: 数据增量同步（支持 `--partition` / `-p`、`--log-dir`、`--log-level`）；
  - `cqdata server`: 启动 REST API 与 Web 终端（`--open` 自动唤醒系统浏览器）；
  - `cqdata wizard`: 终端交互式同步向导；
  - `cqdata tables` / `sources` / `info`: 本地表与数据源探查；
  - `cqdata metadata generate`: 为外部或本地表目录显式生成 `metadata.json`；
  - `cqdata tdx`: 通达信专属命令（`cqdata tdx download` 下载离线日线包）；
  - `cqdata living`: 实时行情服务命令组（`run`, `probe`, `status`）。
- **`rest_api.py`**: FastAPI REST 服务：
  - 通用动态业务语义切片路由与底层物理查询；
  - 数据查询端点采用普通 `def` 声明，派发至底层 Worker 线程池并发处理，杜绝主事件循环阻塞；
  - SSE 实时推流（`/api/v1/sync/stream`, `/api/v1/logs/stream`），全量注入防代理缓冲响应头；
  - 静态托管 `cq/data/static/` 前端 SPA。

### 4.2 业务服务层 (Service)
- **`SyncManager`**: 离线同步总调度器。**增量更新零篡改原则**：增量同步严格继承既有分区结构（优先继承 `metadata.json`，次之探测物理布局 `year=*` 或 `year=*/month=*`），严禁强制篡改；仅在**全新表初次全量同步**且未显式指定时，按频度推导分区（1m 推荐月度分区，1d 推荐年度分区）。
- **`SyncProgressTracker` / `SyncBroadcaster`**: 任务状态机与异步广播单例，跨线程向 Web 客户端分发 `snapshot` 快照与 `progress` 增量推流，前端零 `setInterval` 轮询。
- **`DataWriter`**: 统一外部数据写入服务，负责外部 DataFrame 标准化、补齐 `timestamp` 与 ISO `datetime`、多格式持久化与原子化元数据生成。
- **`DataReader` / `MetadataReader`**: 切片读取与元数据探查（抽象契约定义于 `service/protocols.py`、`service/models.py`）。支持 `scan_*` 惰性扫描、`read_matrix`（`searchsorted` 预分配直填 `MatrixData`）与 `read_events_as_matrix` 事件对齐；`MetadataReader` 支持基于 `metadata.json["attrs"]` 的 `get_attrs` 与 `find_tables` 数据集识别。
- **`DataAdjuster` / `AdjustmentFactors`**: 统一后复权计算引擎，支持 Polars `DataFrame`（`adjust`）与日频因子载体 `AdjustmentFactors`（`load_factors` / `resolve_matrix`，跨 1d/5m/1m 复用、非法 `<=0` 清洗与 `1.0` 保底）。
- **`TaskPlanner`**: 根据各格式水位线（保守交集）规划前向补全与后向拓展区间。
- **`MetadataManager`**: 负责 `metadata.json` 原子化读写（`.tmp` -> `os.replace` -> `fsync`）与显式生成（`MetadataManager.generate`）；`metadata.json` 包含 `"provider"` 字段（`null` 表示静态/外部表，不参与 `sync` 更新；未注册或不匹配的 `provider` 在 `sync` 时记录警告并跳过）。
- **表目录扫描与挂载 (`storage/resolver.py`)**: 优先采信 `metadata.json` 中的 `table_id`、`format` 与 `provider`；`mounts` 只读挂载目录严格要求存在 `metadata.json`；同目录或跨 `mounts` 发现重复表时记录警告并优先使用首个/主库目录。

### 4.3 实时数据服务模块 (Living Daemon)
- **版本归属**：`cq.data.living` 强绑定宿主包版本，单点权威引用 `from cq.data import __version__`，严禁独立维护版本号。
- **`LivingContext` / `LimiterManager`** (`context.py`, `limiter.py`): 共享运行时上下文，集中管理 `SnapshotCache`、`LimiterManager` 实例级限流器（多源按 `limiter_key` 共享配额，构造时直接注入）、`stop_event` 及快照/状态监听器。
- **`LivingRuntime` / `StreamRunner` / `FailoverChain`** (`runtime.py`, `failover.py`): 异步多流调度协调器，基于 `TradeCalendarService` 进行交易时段门控（非盘中零请求休眠），支持自动标的池发现与主备源连续失败熔断切换、探活恢复及 `StatusEvent` 状态广播。
- **`Scheduler` / `DailyRunner` / `ScheduledTableRunner` / `BaseTableSource`** (`scheduler.py`, `scheduled_runner.py`, `table_source.py`): 通用每日定时调度器与 `events`/`fields`/`timeseries` 定时表执行内核（跨日失效、Pending 补偿落盘），数据源统一通过构造注入 `context` 与 `symbol_pool`。
- **`SnapshotCache`** (`cache.py`): 线程安全的内存最新截面缓存，按 `AShareSnapshotFrame` (33 列) 与 `AIndexSnapshotFrame` (13 列) 忠实序列化为 `compact` 矩阵或 `object` 数组。
- **`LivingWSServer`** (`server.py`): 基于原生 `websockets` 的纯 WebSocket 服务网关（默认 `ws://127.0.0.1:8765/ws`），支持握手阶段可选 Token 鉴权（`Authorization: Bearer <token>` 或 `?token=<token>`）、`subscribe`/`unsubscribe`/`snapshot`/`health`/`ping` 指令及慢消费者有界队列旧帧淘汰保护。
- **`StreamStorage` / `ScheduledStorage`** (`storage.py`): 复用 `ParquetStorage` 与 `MetadataManager` 实现二级持久化：`streams` 按 `year=YYYY/month=MM/day=DD/.staging` 微批暂存并于 `flush.archive`（或启动自愈）合并为 `data.parquet`；`events` 按 `year=YYYY/month=MM/data.parquet` 月度分区按 `trade_date` 幂等覆盖累积，`fields` 按平铺 `data.parquet` 全量覆盖最新截面。

### 4.4 数据驱动层 (Provider)
- **`BaseProvider` (ABC)**: 规范 `fetch`, `get_all_symbols`, `get_supported_tables`, `get_table_category`, `get_sort_keys` 接口。
- **`BaostockProvider`**: 处理个股/指数 K 线与复权因子，支持 RLock 线程锁保护与未登录自动重连（`_relogin`）。
- **`EastMoneyProvider`**: 处理板块成分股、龙虎榜与机构交易，采用 TLS 指纹防封与节流重试。
- **`TDXProvider`**: 支持 `online` (TCP 在线) 与 `local` (vipdoc 离线) 模式，完整覆盖主板、创业板、科创板与北交所。
- **`StockDBProvider`**: 本地 LevelDB 时序引擎驱动（:7899），支持 1m 高频与 1d 全截面多因子。**核心物理铁律**：
  - *1m 自然月切片 (Monthly Chunking)*：单次跨大区间查询会因 LevelDB 迭代器上限与 Socket 发送缓冲区溢出发生静默截断丢包；必须严格采用按自然月分段拉取；
  - *单连接串行流式 (并发红线)*：多线程/协程并发会导致 LevelDB 游标多路竞争，数据损毁率高达 87.5% 且无任何提速；必须严格单连接串行访问；
  - *Socket 缓冲区粘包防御*：长程连续拉取时结构断言过滤（校验 parts >= 3 与 8 位数字），过滤残渣字符；
  - *不可绕过服务直接读取 LevelDB 物理文件*：服务对 `data/LOCK` 施加排他互斥锁，外部直读直接抛错；
  - *0.01s 物理最早日期探针*：利用游标 `limit=1` 探查真实起始月份，智能剔除历史真空期；
  - *零空数据重试 (Zero retry_on_empty)*：查空即合法无数据，严禁无谓重试引发卡死假象。
- **`DataCleaner`**: 统一时序标准化，生成 `timestamp` (Int64 ms) 与 `datetime` (ISO8601) 标准列。
- **`ProviderManager`**: 统一注册表与单例工厂，按 `@register_provider(source, tables=[...])` 维护数据源与 `TableSpec`，根据 `table_id` 末段路由驱动。

### 4.5 持久化存储层 (Storage)
- **`StorageManager` (ABC)**: 规范 `read_series`, `read_event`, `write_series`, `write_event`, `finalize`, `cleanup` 接口。
- **`ParquetStorage`**: 采用“分片暂存 + 统一流式收敛”架构。原生支持年度分区（`partition="year"`）与月度 Hive 分区（`partition="month"`，路径 `year=YYYY/month=MM/data.parquet`）。批次写入直写 `.staging/` 独立分片（零读盘、零写放大）；全部批次完成后通过 `finalize()` 调度 Polars Lazy 计算图流式执行各分区去重、多列排序与原子替换；异常中断由 `cleanup()` 快速递归回滚清理未提交分片。
- **`CSVStorage` / `DataMerger`**: `timeseries` 数据按 `[symbol, year]` 分片 CSV；`events` 按 `[year]` 分区、`fields` 平铺存储，基于 `DataMerger`（`unique keep='last'`）执行增量合并。

---

## 5. Table ID 命名规范

格式: `{market}.{category}.[sub_category/freq/adj].{source}`

| 字段 | 说明 | 示例 |
|:---|:---|:---|
| market | 市场标识 | `ashare` (A股个股), `aetf` (A股场内基金与ETF), `aindex` (A股指数) |
| category | 数据类别 | `kline` (K线), `adj_factor` (复权因子), `dragon_tiger` (龙虎榜), `concept` (概念板块), `industry` (行业板块) |
| freq/adj | 频率/复权 (可选) | `1d` (日线), `5m` (5分钟), `1m` (1分钟), `adj` (后复权), `raw` (不复权) |
| source | 数据源 (末段，路由依据) | `baostock`, `eastmoney`, `tdx`, `stockdb` |

**主要注册表**:
- `ashare.kline.1d.adj.baostock` / `ashare.kline.1d.raw.baostock` (timeseries)
- `ashare.kline.5m.adj.baostock` / `ashare.kline.5m.raw.baostock` (timeseries)
- `aindex.kline.1d.raw.baostock` (timeseries)
- `ashare.adj_factor.baostock` (events)
- `ashare.concept.eastmoney` / `ashare.industry.eastmoney` (fields)
- `ashare.dragon_tiger.eastmoney` / `ashare.inst_trade.eastmoney` (events)
- `ashare.kline.1d.raw.tdx` / `ashare.kline.5m.raw.tdx` / `ashare.kline.1m.raw.tdx` (timeseries)
- `aindex.kline.1d.raw.tdx` / `aindex.kline.5m.raw.tdx` / `aindex.kline.1m.raw.tdx` (timeseries)
- `ashare.kline.1m.raw.stockdb` / `ashare.kline.1d.raw.stockdb` (timeseries)
- `ashare.adj_factor.stockdb` (events)
- `ashare.concept.stockdb` / `ashare.industry.stockdb` (fields)
- `aetf.kline.1m.raw.stockdb` / `aetf.kline.1d.raw.stockdb` (timeseries)
- `aetf.adj_factor.stockdb` (events)

---

## 6. 存储布局与元数据协议

### 6.1 Hive 分区物理拓扑

```
data/
├── offline/
│   ├── {table_id}.csv/
│   │   ├── year={yyyy}/{symbol}.csv            # timeseries 模式
│   │   ├── year={yyyy}/data.csv                # events (有 timestamp) 模式
│   │   ├── data.csv                            # fields (无 timestamp) 平铺模式
│   │   └── metadata.json
│   └── {table_id}.parquet/
│       ├── year={yyyy}/data.parquet            # timeseries (年度分区) & events (有 timestamp) 模式
│       ├── year={yyyy}/month={mm}/data.parquet  # timeseries (月度分区，如 1m 高频) 模式
│       ├── data.parquet                        # fields (无 timestamp) 平铺模式
│       └── metadata.json
└── living/
    ├── trade_calendar.json / symbols_*.json    # 日历 / 标的池与名称映射本地持久化文件
    └── {table_id}/                             # Living 单格式直铺表目录
        ├── year={yyyy}/month={mm}/day={dd}/
        │   ├── data.parquet
        │   └── .staging/*.parquet              # 盘中微批暂存
        ├── data.parquet                        # fields 平铺覆盖模式
        └── metadata.json
```

### 6.2 路径模板表

| 数据类型 | CSV 路径 (离线) | Parquet 路径 (离线 / Living) |
|:---|:---|:---|
| timeseries 年度分区 | `offline/{table_id}.csv/year={yyyy}/{symbol}.csv` | `offline/{table_id}.parquet/year={yyyy}/data.parquet` |
| timeseries 月度分区 | - | `offline/{table_id}.parquet/year={yyyy}/month={mm}/data.parquet` |
| Living 盘中微批暂存 | - | `living/{table_id}/year={yyyy}/month={mm}/day={dd}/.staging/*.parquet` |
| events (有 timestamp) | `offline/{table_id}.csv/year={yyyy}/data.csv` | `offline/{table_id}.parquet/year={yyyy}/data.parquet` |
| fields (无 timestamp) | `offline/{table_id}.csv/data.csv` | `offline/{table_id}.parquet/data.parquet` |
| 元数据 | `offline/{table_id}.csv/metadata.json` | `offline/{table_id}.parquet/metadata.json` / `living/{table_id}/metadata.json` |

### 6.3 元数据规范 (metadata.json)

每个表及格式维护独立的 `metadata.json`，包含顶层显式版本号 `"version": 1`、`table_id`、`category`（`"timeseries"` / `"events"` / `"fields"`）、`format`、`schema`、`statistics` 与可选的结构化数据集属性 `"attrs"`（`market`, `domain`, `freq`, `adj` 等）：
- **外层目录解耦与重复表校验**：读取与表发现优先以 `metadata.json` 中的 `table_id` 与 `format` 为准（外层目录名可带 `.{format}` 后缀、无后缀或使用自定义别名）；同一数据目录下若出现多个非隐藏（非 `.` 开头）子目录声明相同 `(table_id, format)`，系统立即抛出 `ValueError` 提示冲突；
- `statistics.updated_at` 为数据成功刷盘时的系统 ISO8601 时间戳（如 `"2026-11-24T16:25:00.000+08:00"`）；
- `events` 与 `fields` 表不包含 `symbol_count` 和 `time_steps` 字段，巡检时跳过大文件扫描；
- 复权因子仅保留后复权因子 `back_adj_factor`，剔除历史前复权因子，防止历史变更污染水位线。

---

## 7. 数据协议与双时间轴

### 7.1 核心字段契约
入库数据必须包含以下时间与主键字段：
- `timestamp`: Int64 (UTC 毫秒级时间戳) — 去重、分区、排序的主键
- `datetime`: String (ISO8601 带偏移，如 `"2024-01-01T15:00:00.000+08:00"`) — 强时区带偏移的可读列
- `symbol`: String (证券代码，如 `"sh.600000"`) — 复合主键之一

### 7.2 双时区机制
- **`source_tz`**: 用于解析原始挂钟时间对齐到 UTC 0（默认 `"Asia/Shanghai"`）。
- **`display_tz`**: 用于生成带偏移量的 ISO8601 `datetime` 显示列（默认 `"Asia/Shanghai"`）。
- **A 股日线对齐规则**: 日线数据默认统一对齐至 `15:00:00`（A股收盘时间），防止跨日边界物理分区错位。
- **时间戳下限归一化 (Epoch 0)**:
  - `ts_to_str(0)` 返回 `"1970-01-01"`，防止受底层系统 C 库负时间戳影响抛出 `OSError`；
  - 早于 1970 年的日期字符串（如 `"1900-01-01"`）或空字符串，`parse_date_to_ts` 自动修剪为 Unix 起始零点 `ts = 0`。
- 必须使用标准 `zoneinfo` 库处理时区，严禁手动计算小时偏移。

### 7.3 类型映射规约 (type_map)
读取数据时，必须依据 `metadata.json` 定义的 schema 显式执行 `pl.cast()`：
```python
type_map = {
    "Int64": pl.Int64, "Float64": pl.Float64, "String": pl.String,
    "Boolean": pl.Boolean, "Date": pl.Date, "Datetime": pl.Datetime
}
```

---

## 8. 核心设计与物理鲁棒性原则

### 8.1 架构哲学
1. **第一性原理与极简逻辑**：以最小必要逻辑构建系统，拒绝模式套用、过度设计与反模式。
2. **单一事实来源**：磁盘 `metadata.json` 是数据属性与起止范围的单点权威定义，严禁凭空猜测与散装维护。
3. **分层隔离与单向依赖**：接入层 ➔ 业务服务层 ➔ 驱动层/存储层，严格禁止跨层反向调用与抽象泄露。
4. **金融终端专业文案**：拒绝 AI 营销修饰感（严禁“极速引擎”、“底层透视”等浮夸词汇），保持 Bloomberg / TradingView 级干练专业风格。

### 8.2 物理落盘与鲁棒性
1. **原子落盘**：所有持久化操作均采用 `.tmp` 写入 -> `os.replace` -> `fsync` 刷盘，杜绝写入中断文件损坏。
2. **读取显式 Cast**：读取数据强制按 schema 显式转换，严禁依赖 Polars 自动类型猜测。
3. **空数据防御机制**：驱动层返回完整空表；存储层拦截空表不创建脏目录；元数据层 `total_rows=0` 且无元数据时不创建文件。
4. **Fail-Fast 异常与延迟盖章**：网络异常立即抛错阻断流水线；元数据盖章统一延迟在批次完全收敛落盘后执行，保障增量断点续接可靠。
5. **增量水位线保守交集**：多格式同步时水位线取保守交集 (`start` 取 max, `end` 取 min)。
6. **四阶段流式收敛保障**：分片暂存落盘 ➔ 全量流式收敛 (`finalize()`) ➔ 原子发布元数据 ➔ 外部查询可见。若异常中断，强制在终止区触发 `cleanup()` 回滚清理脏分片。
7. **数据源物理特性约束**：遵循 4.4 节各 Provider 物理规约（尤其 StockDB 串行流式与单月切片约束），严禁违规调用。

---

## 9. 开发与工程约束

- **零盲目假设与沟通契约**：
  - 对意图、架构变动或接口设计存在不确定性时，必须先汇报方案选择，确认后再改动代码，严禁擅自假定；
  - **严禁编写隐式兜底/降级逻辑**（如静默 try-except、伪默认值 fallback），必须第一时间向用户暴露根因；
  - 最小改动原则：代码修改严格遵循最小可行改动，严禁格式化无关代码。
- **外部数据源 SDK 原则**：
  - 纳入工程的第三方驱动文件（如 `cq/data/provider/stockdb/` 下的 `stock_sdk.py`, `stockdb.pyd` 等）严禁私自修改其内部源码，必须遵从其官方公开 API，适配层仅限参数标准化与类型规约。
- **技术栈硬性禁令**：
  - 全系统强制使用 Polars (`pl`)，**严禁使用 pandas**；
  - **严禁使用 `pip install`**，依赖管理与运行一律统一使用 `uv`（如 `uv run`, `uv sync`, `uv add`）。
- **复权约束**：仅支持 `raw` (不复权) 或 `adj` (后复权)，禁止使用前复权。
- **Import 规范**：所有 `import` 语句统一集中置于文件顶部，严禁在类或函数内部临时导入。
- **时区规范**：统一使用标准 `zoneinfo` 库，禁止手动加减时间偏移。
- **日志与输出**：
  - 系统日志使用 Loguru，输出挂载至 `stderr` 及 `logs/{prefix}_{YYYYMMDD_HHMMSS}.log`；
  - 驱动层调用产生标准输出的第三方库（如 Baostock）必须使用 `SuppressOutput` 上下文管理器包裹。
- **版本自动化闭环**：
  - 统一通过 `pyproject.toml` 中的 `[tool.bumpversion]` 管理，`cq.data.living` 强绑定宿主包版本；
  - 严禁手动修改版本号，统一使用 `uv run bump-my-version bump [patch|minor|major]` 自动完成版本升级、文件替换与 Git 打标。
- **文档与示例同步契约**：涉及架构、核心 API、接入面或数据结构的变动，必须同步更新：
  1. `AGENTS.md`
  2. `README.md`
  3. `docs/` 相关指南（如 `python_sdk_guide.md`, `rest_api_guide.md`, `living.md` 等）
  4. `examples/` 示例脚本

---

## 10. 测试体系与自动化运行

### 10.1 测试目录结构 (1:1 领域镜像)
```
tests/
├── conftest.py                   # 全局 Fixtures 与根目录绝对路径单点抽象 (project_root, fixtures_dir)
├── fixtures/                     # 微型离线二进制测试桩 (tdx/vipdoc 等，解绑本地绝对路径)
├── unit/                         # 单元测试 (mock IO / 极速离线)
│   ├── config/                   # 配置与环境变量测试
│   ├── entrypoints/              # Python API, CLI, REST API 单元测试
│   ├── examples/                 # 示例代码回归测试
│   ├── living/                   # Living 实时模型、时段调度与合成测试
│   ├── provider/                 # Provider 数据清洗与转换测试
│   ├── service/                  # SyncManager, TaskPlanner, MetadataManager 业务逻辑测试
│   ├── storage/                  # CSV, Parquet, Merger 存储与流式收敛测试
│   └── utils/                    # 日志与时间工具测试
└── integration/                  # 集成测试 (真实流程与全链路验证)
    ├── entrypoints/              # CLI / REST API 完整集成测试
    ├── provider/                 # 真实 Provider 驱动测试 (含网络标记)
    ├── storage/                  # 动态复权与存储集成测试
    └── sync/                     # 全流程同步、多格式一致性与容错防御测试
```

### 10.2 常用测试命令
```bash
# 后端 pytest 测试 (pyproject.toml 已固化 -n auto 与 -m 'not network')
uv run pytest                                             # 极速运行全部后端离线测试 (多核并发)
uv run pytest tests/unit/                                 # 仅运行单元测试
uv run pytest tests/integration/                          # 仅运行集成测试
uv run pytest -m network                                  # 运行需要真实外网连接的集成测试

# 前端与 E2E 测试
cd web && bun run test:unit                               # 运行前端单元测试 (Vitest)
cd web && bun x playwright test                           # 运行前端与 UI 端到端测试 (Playwright)
```

### 10.3 测试隔离、时间无关性与重构同步红线
- **离线测试零外网渗透与时间无关性**：
  - 默认 CI 套件（`-m "not network"`）启动 `LivingRuntime` / 服务编排器或涉及日历/标的池/数据源的服务时，**必须显式注入内存或本地桩工厂**（`calendar_factory`、`symbol_pool_factory`、`provider_factory` 等），严禁依赖预写 JSON 缓存覆盖“今天”来侥幸跳过外部 HTTP 请求；
  - 涉及缓存有效期（如日历覆盖 `[start_date, end_date]`、`max_stale_days`、`update_at`）的离线用例，**禁止写死静态日期/时间戳**，必须基于运行期动态日期构造或显式传参固定 `now=` 时钟，防止跨日、跨月或跨年后在 CI 爆发时间炸弹。
- **跨测试标记的全域同步验证**：
  - 凡重构职责边界、迁移符号或修改公开 API（如将某能力由 `provider/` 迁出至 `symbols/` 或 `storage/`），必须全库检索并同步更新所有测试文件，**包括默认被 `addopts` 跳过的 `@pytest.mark.network` 集成测试**；
  - 仅通过 `uv run pytest`（离线子集）不代表在线链路安全；涉及公网源、协议或入口契约改动时，应视范围补充核查 `uv run pytest -m network` 与前端 `bun run test:unit`。

---

## 11. 新增数据源指南

新增离线数据源驱动时遵循以下步骤：
1. 在 `cq/data/provider/` 下新建 `{source}_provider.py`，继承 `BaseProvider`。
2. 在类上使用 `@register_provider("{source}", name="...", description="...")` 并叠加 `@register_table(...)` 声明支持的所有逻辑表、`category`（`"timeseries"` / `"events"` / `"fields"`）、`sort_keys` 与描述。
3. 实现 `fetch` 与 `get_all_symbols` 方法（`get_supported_tables`、`get_table_category`、`get_sort_keys` 默认由 `BaseProvider` 从注册表读取）。
4. 在 `cq/data/provider/__init__.py` 中导出该驱动类以完成自动注册。
5. 驱动调第三方 API 时使用 `SuppressOutput` 包裹控制台输出。
6. `fetch()` 返回数据需经过 `DataCleaner.standardize()`，无数据时返回带完整 Schema 的空表。
7. 在 `tests/unit/provider/` 和 `tests/integration/provider/` 中补充对应的单元与集成测试。
