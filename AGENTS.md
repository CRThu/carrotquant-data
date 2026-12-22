# AGENTS.md - CarrotQuant Data (`carrotquant-data`) 代码指南

本文档为 AI Agent 提供 `carrotquant-data` 的代码结构、核心不变量、物理约束与开发测试命令。详细用户手册与全量字段字典见 `docs/`。

---

## 1. 项目定位与技术栈

- **定位**：本地金融数据增量同步与实时行情服务引擎，采用 **EOD 离线批量同步** + **Living 实时多模态守护进程** 双轮架构。
- **后端**：Python >= 3.12, Polars, Baostock, curl_cffi, tdxpy, FastAPI, Typer, PyYAML, tenacity, pydantic v2, pytest-xdist（日志为自研标准库子系统 `cq.data.logger`）
- **前端**：Bun, React 19, Vite 8, TypeScript, Tailwind CSS v4, TradingView Lightweight Charts 4.2

---

## 2. 目录结构与模块职责

```text
carrotquant-data/
├── config/cqdata.yaml                # 统一配置文件模板 (不打包进 wheel)
├── cq/data/
│   ├── __init__.py                   # 统一导出 (timeseries, events, fields, read, scan, write, sync 等)，0 业务逻辑
│   ├── config/                       # 统一配置 (app.py: AppConfig/load_config, models.py: OfflineConfig, living.py: LivingConfig, settings.py: Settings, loader.py)
│   ├── entrypoints/
│   │   ├── api/                      # 模块化 REST 路由 (tables, query, sync, logs, system)
│   │   ├── python_api.py             # SDK 核心 API (timeseries, events, fields, read, scan, write, sync 等)
│   │   ├── cli.py                    # Typer CLI 主入口 (sync, server, wizard, sources, info, tdx, metadata)
│   │   └── rest_api.py               # FastAPI REST API + SSE 推流 + 托管 static/ SPA
│   ├── living/                       # Living 实时数据服务模块
│   │   ├── cli.py                    # cqdata living 子命令 (run, probe, status)
│   │   ├── calendar/                 # TradeCalendarService 日历顺位同步与时段门控
│   │   ├── symbols/                  # SymbolPoolService 标的池发现与缓存
│   │   ├── events/ fields/ timeseries/ # 盘后定时表采集源 (Event/Field/Timeseries Registry)
│   │   ├── model/                    # 实时帧模型 (AShareSnapshotFrame, AIndexSnapshotFrame, TableFetchResult)
│   │   ├── provider/                 # 实时高频采集驱动 (QMT/腾讯/新浪/华尔街见闻/雪球/东财)
│   │   ├── context.py / failover.py / limiter.py / scheduler.py / scheduled_runner.py / table_source.py
│   │   ├── cache.py                  # SnapshotCache 内存最新截面缓存
│   │   ├── storage.py                # StreamStorage / ScheduledStorage (.staging 微批与归档)
│   │   ├── runtime.py                # LivingRuntime / StreamRunner 异步调度协调器
│   │   └── server.py                 # LivingWSServer 纯 WebSocket 网关 + Token 握手鉴权
│   ├── logger/                       # 统一日志子系统 (get_logger, LogManager, Queue-Drain, LogBroadcaster, archive/)
│   ├── provider/                     # 离线数据源驱动 (Baostock, EastMoney, TDX, StockDB, QMT, Yahoo, FRED, DataCleaner, ProviderManager)
│   ├── service/                      # 离线业务层 (SyncManager, SyncRunner, TableWriteLock, OfflineContext, query, DataReader, MetadataReader, DataWriter, DataAdjuster, TaskPlanner, MetadataManager)
│   ├── storage/                      # 持久化层 (ParquetStorage, CSVStorage, StorageFactory, DataMerger, resolver.py, metadata.py)
│   └── utils/                        # 工具 (time_utils.py, memory.py, deps.py)
├── web/                              # React Web 金融终端 (src/, e2e/, package.json)
├── tests/                            # 与源码 1:1 镜像 (conftest.py, fixtures/, unit/, integration/)
├── docs/                             # Wiki 文档 (config, cli, sdk, rest_api, schema, web, living)
└── pyproject.toml                    # 依赖、pytest (-n auto -m 'not network and not qmt') 与 bumpversion 配置
```

---

## 3. 核心架构与不可违背的约束

### 3.1 统一配置与日志契约
- **单配置文件 + 单环境变量**：`offline` 与 `living` 共用统一 YAML（如 `cqdata.yaml`），环境变量统一为 `CQDATA_CONFIG`（严禁重新引入分立环境变量或隐式查找 `config/*.yaml` 回退）。
- **单一配置聚合根 (`AppConfig`)**：`cq/data/config/app.py:AppConfig` 作为唯一强类型根模型，顶层 `root`/`logs`/`proxy`/`mounts`/`providers` 单点定义，由 `AppConfig.apply_root()` 统一下发至 `offline` 与 `living` 子段（零子段重复拷贝与多份同步；所有固定结构配置模型启用 `extra="forbid"`，旧子段或未知键立即 Fail-Fast）。
- **延迟日志文件创建**：`_LazyRotatingFileHandler` 延迟至首条日志写入时才建目录与文件；`Settings.__init__()` 与 `configure()` 不在 `import` 期急切创建日志文件，仅在 CLI/Server/Living 入口及 FastAPI `lifespan` 显式调用 `configure_logging()` 初始化。

### 3.2 离线四阶段同步流水线 & 存储不变量
1. `SyncManager.sync()` -> `ProviderManager.get_provider(table_id)` -> `TaskPlanner.plan()` 水位线规划。
2. 批处理循环：`Provider.fetch()` -> `DataCleaner.standardize()` -> `storage.write_*()` 直写 `.staging/` 分片（零读盘、零写放大）。
3. `storage.finalize()`：Polars Lazy 流式去重、排序与原子替换（异常由 `cleanup()` 回滚）。
4. `MetadataManager.save()` 原子更新 `metadata.json`（`.tmp` -> `os.replace` -> `fsync`）。
- **增量分区继承**：增量同步严格继承既有物理布局（`year=*` 或 `year=*/month=*`），严禁篡改既有分区。
- **物理分区统一 UTC 0 与 `timestamp` 唯一计算契约**：`timestamp`（`Int64`, UTC 0 毫秒）是解析、Hive 物理分区（`year=`/`month=`/`day=`）、去重、排序、过滤与矩阵索引的唯一事实来源（SSOT）；`datetime`（`String`）仅作人类可读展示与调试用途，核心业务逻辑严禁读取、解析或依赖 `datetime`（严禁额外落盘 `date`/`time`/`trade_date` 等冗余时间列）。通用时间工具默认 `"UTC"`，表级市场时区绑定在 `metadata.json["timezone"]`（缺失且未显式传 `tz` 时严格抛错，零隐式回退），用于查询日期解析、日界复权对齐（支持 DST）、调度门控与 `datetime` 展示列。
- **`metadata.json` 权威性**：`provider: null` 表示静态/外部表，不参与 `sync`；`mounts` 只读挂载目录严格要求存在 `metadata.json`；同数据目录下禁止重复 `(table_id, format)`；本地语义查询与复权仅认 `metadata.json['attrs']`，缺失 `attrs` 或 `category` 直接报错、严禁回退 `ProviderManager`。
- **可选依赖分层与 Fail-Fast 预检**：核心依赖仅保留本地读写/查询/配置（`numpy`/`polars`/`pydantic`/`pyyaml`/`python-dotenv`/`tzdata (win32)`）；可选组统一由 `pyproject.toml` 与 `cq/data/utils/deps.py:EXTRA_PACKAGES` 单点维护（`providers` / `server` / `living` / `all`，其中 `living` 复用 `carrotquant-data[providers]`）。`cq.data.provider.__init__` 仅导出轻量核心契约与 `ProviderManager`，`cq.data.living.__init__` 仅导出 `__version__`（均不设 PEP 562 懒导出字典）；`cli.py` / `rest_api.py` / `living/cli.py` / `ProviderManager` / `SyncManager.sync` 在入口处统一调用 `require_extra()`（`cli.py` 顶层仅校验共享依赖 `typer`）一次性校验缺失依赖并抛出带安装命令的 `ImportError`。

### 3.3 StockDB 物理铁律
- **按自然月切片**（1m 高频跨大区间会静默截断丢包）；
- **严格单连接串行**（并发访问会导致 LevelDB 游标竞争与数据损毁）；
- **不可绕过 `:7899` 服务直读 LevelDB 文件**（存在 `data/LOCK` 排他锁）；
- **零空数据重试**（查空即合法无数据）。

### 3.4 QMT (`qmt-gateway`) 物理铁律与联调约束
- **协议 SSOT 与严格小写契约**：Offline 与 Living 共享 `cq/data/provider/qmt_client.py`；标的代码严格遵循小写标准格式（`sh.600000` / `sz.000001` / `bj.830000`），`qmt-bridge` 网关入参强校验拒绝大写，禁止添加隐式大小写兜底。
- **单通道大包保护**：大 QMT 行情通道单线程串行执行，`full-tick` 请求（含 REST 轮询、WS 冷启动预热与重连后台补齐）统一按 `DEFAULT_QMT_TICK_BATCH_SIZE = 1000` 分批；历史 K 线/Tick 固定 `fill_data=False` 杜绝假填充；历史 Tick 强制按交易日单日切片（多日区间经 `get_trading_dates` 过滤非交易日）。
- **有效历史边界与盘前切日契约（实机验证）**：`1d` 全历史、`1m` 滚动近 1 年、`tick` 滚动近 1 个自然月；除权因子（`get_divid_factors`）无需重启 QMT，在 `08:30~08:45` 完成盘前切日（`get_trading_dates` 与 `PreClose` 同步切换），切日前 `download_history_data` 无效，切日后对单只哨兵股（默认 `DEFAULT_QMT_DIVID_SENTINEL_SYMBOL = "sh.600000"`）调用一次 `download_history_data(period="1d")`（~15ms）即可触发沪/深/北全市场除权缓存即时同步落盘（Offline 同截止日去重仅触发 1 次，Living 每次 `fetch()` 前触发 1 次，推荐 `update_at: "09:00"`）。
- **本地缓存膨胀与按批自动清理契约（实机验证）**：大 QMT 将历史行情缓存存放在 `<QMT安装目录>\datadir\{SH,SZ,BJ}\{0,60,300,86400}\`（`0`=Tick 按日分文件、`60`=1m / `86400`=1d 单标的整包 `.DAT`），全市场 5 个交易日 Tick 占 ~16.5 GB、1 年 `1m` 占 ~20 GB；无 `.DAT` 时增量下载 `1m`/`1d` 仅按小时间块拉取（~30 ms/股，不触发全历史重拉）。`SyncManager` 在每批处理结束后调用 `BaseProvider.on_batch_written(table_id, symbols)`，`QmtProvider` 默认在 `download_before_read=True` 时对 `1d`/`1m`/`tick` 全周期调用 `POST /v1/quote/clear-cache` 最佳努力按批清空本批标的缓存（自动保序去重与 10,000 标的分块；`/v1/quote/clear-cache` 遇 503 不重试并跳过后续批次，遇网络异常或 `locked_symbols` 仅告警不阻断同步）。
- **WS 共享、探活真实性与分级重试**：`ashare.snapshot.living` 与 `aindex.snapshot.living` 经 `QmtWsTickCacheHub` 共享单条 WS 长连接（后台无限指数退避重连）；`probe()` 强制绕过内存旧缓存实测网关最新一帧，杜绝运行期熔断恢复假阳性；`QmtRestClient` 与 `AsyncQmtRestClient` 共享同一套瞬时故障重试内核（仅重试 502/503/504/超时/传输断连，鉴权与 4xx 绝不重试，`/clear-cache` 强制 `retry_on_503=False`），离线同步与 Living 批量/逐股源（`events`/`fields`/`timeseries`/`symbols`）默认 `max_retries=3`，Living 实时流（`streams`）与 `probe()` 保持默认 `max_retries=1` 以确保 `Failover` 快速熔断。
- **实机联调前置**：运行 `uv run pytest -m qmt` 前需确保大 QMT 客户端运行中、在 `qmt-bridge` 启动 `qmt-gateway`（默认 `http://127.0.0.1:18800`）并配置 `QMT_GATEWAY_QUOTE_KEY`（若系统开启本地代理需设置 `NO_PROXY=127.0.0.1,localhost`）。

### 3.5 Living 实时服务不变量
- 版本号单点引用 `from cq.data import __version__`，严禁独立维护。
- 非交易时段由 `TradeCalendarService` 门控休眠，零网络请求；`sync()` 采用区间覆盖合并（保留历史区间交易日、覆盖刷新当前区间），避免跨年丢失上年末交易日。
- `streams` 盘中写入 `year=YYYY/month=MM/day=DD/.staging/*.parquet`，盘后归档为 `data.parquet`；`events`/`timeseries` 统一只落盘 `timestamp` + `datetime`（与离线 Schema 一致）。

---

## 4. 开发、测试与发版命令

```bash
# 1. 运行后端测试（pyproject.toml 已配置 -n auto -m 'not network and not qmt'）
uv run pytest

# 2. 运行含公网网络探针的集成测试
uv run pytest -m network

# 3. 运行本机真实 qmt-gateway 联调测试（自动单进程，需启动 qmt-gateway 与 QMT_GATEWAY_QUOTE_KEY）
uv run pytest -m qmt

# 4. 构建前端静态资源至 cq/data/static/
cd web && bun run build

# 5. 版本升级与自动打 Tag（由 [tool.bumpversion] 管理，严禁手动改版本号）
uv run bump-my-version bump patch   # 或 minor / major
```

### 测试与工程红线
- **依赖管理**：统一使用 `uv`，严禁 `pip install`。
- **测试隔离**：`tests/conftest.py` 已隔离 `CQDATA_CONFIG`、`.env` 与临时 `log_dir`，测试严禁依赖当前本地时间或污染仓库 `logs/`/`data/`。
- **文档与协议参考**：查询全量表名、Schema、REST 端点、WS 协议或 CLI 参数时，按需查阅 `docs/` 对应 Wiki 页面。
