# CarrotQuant Data (`carrotquant-data`)

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](LICENSE)

高性能、轻量级本地金融数据增量同步与实时行情服务引擎，采用 **EOD 离线批量同步** 与 **Living 盘中实时采集** 双轮驱动架构，基于 Polars 列式计算与 Hive 分区存储，提供 Python SDK、Typer CLI、FastAPI REST API、纯 WebSocket 广播与 React Web 终端。

---

## ✨ 核心特性

- **多源离线同步**：支持国金大 QMT (`qmt-gateway`)、Baostock、东方财富、通达信（在线/本地 `vipdoc`）、Yahoo Finance、FRED、StockDB，基于水位线增量同步与断点续接。
- **Living 实时多模态**：支持盘中高频快照采集、交易日历/时段门控、主备源顺位熔断切换、`.staging` 微批暂存与盘后原子归档，以及纯 WebSocket 广播（`ws://127.0.0.1:8765/ws`）。
- **高性能列式存储**：Parquet（月度/年度 Hive 分区）与 CSV 双格式持久化，Polars 惰性扫描与动态后复权折算。
- **统一配置体系**：单一 `cqdata.yaml`（`CQDATA_CONFIG`）统筹 `offline` 与 `living`，支持 `.env` 与 `${VAR:-default}` 插值。
- **多端接入**：Python SDK (`cq.data`) · CLI (`cqdata`) · FastAPI REST + SSE · React Web 终端。

---

## 🏗️ 系统架构

```mermaid
flowchart TB
    subgraph Entry["接入层"]
        SDK["Python SDK (cq.data)"]
        CLI["Typer CLI (cqdata)"]
        REST["FastAPI REST + Web SPA"]
        WS["Living WS (ws://.../ws)"]
    end

    subgraph Core["核心引擎层"]
        OFF["Offline 离线同步与切片引擎<br/>(SyncManager / DataReader / DataAdjuster)"]
        LIV["Living 实时守护进程<br/>(Calendar / Failover / SnapshotCache)"]
    end

    subgraph Driver["数据源驱动层"]
        PROV["离线源: QMT · Baostock · 东方财富 · 通达信 TDX · Yahoo · FRED · StockDB<br/>实时源: QMT (WS/REST) · 新浪 · 腾讯 · 华尔街见闻 · 雪球 · 东财"]
    end

    subgraph Store["持久化层"]
        PQ["Parquet (Hive 分区) / CSV / .staging 微批归档"]
    end

    SDK & CLI & REST --> OFF
    CLI & WS --> LIV
    OFF & LIV --> PROV
    OFF & LIV --> PQ
```

---

## 📊 支持的数据源

| 数据源 | 模式 | 覆盖品类 | 说明 |
| :--- | :--- | :--- | :--- |
| **国金大 QMT (`qmt-gateway`)** | 离线 + 实时 | A 股/指数 `1d` / `1m` / 历史 Tick、复权/除权、独立板块、标的基础信息与全市场 WS/REST 实时快照 | 需配合本机 `qmt-gateway` 与 `QMT_GATEWAY_QUOTE_KEY` |
| **Baostock** | 离线 | A 股日线/5 分钟线（不复权/后复权）、指数日线、复权因子、标的基础信息 | 日线稳定可靠，基础表含退市股 |
| **通达信 (TDX)** | 离线 | A 股/指数 `1d` / `5m` / `1m` K 线 | 支持在线与本地 `vipdoc` 物理文件 |
| **东方财富** | 离线 + 实时 | 概念/行业板块、龙虎榜、机构统计、盘中/盘后补全 | 内置源级限流保护 |
| **Yahoo Finance** | 离线 | 美股指数 (`usindex`) `1d` / `1h` / `5m` 行情 | 支持全局 `proxy` 开关与自动限流 |
| **FRED** | 离线 | 美债利率等宏观序列 (`macro.rates.1d.fred`) | 无需 API Key，支持全局 `proxy` 开关 |
| **新浪 / 腾讯 / 华尔街见闻 / 雪球** | 实时 (`living`) | A 股个股与指数盘中连续快照 (`ashare.snapshot.living` / `aindex.snapshot.living`) | 多源顺位容错与断路器恢复 |
| **StockDB (`free-stockdb`)** ⚠️ | 离线 | A 股/ETF 日线、1 分钟线、复权因子、概念/行业 | 仅作兼容保留 |

> [!WARNING]
> **StockDB 稳定性提示**：实测 StockDB (`free-stockdb`) 0.3.5 版本存在静默截断、TCP 通信丢包、半包粘包等底层数据异常及静默漏数据错误，**不推荐使用**。日线行情推荐首选 **Baostock** 或 **通达信 (TDX)**；高频 1m/5m 行情推荐首选 **通达信 (TDX)**（支持读取本地 `vipdoc` 物理文件，稳定可靠无网络损耗）。

完整 41 张内置表索引与字段字典请参阅 [Schema 与数据结构](docs/schema.md)。

---

## 📦 安装

环境要求：**Python >= 3.12**（支持 3.12 / 3.13 / 3.14+；若尚未安装 `uv`，Windows 可执行 `irm https://astral.sh/uv/install.ps1 | iex`，macOS/Linux 可执行 `curl -LsSf https://astral.sh/uv/install.sh | sh`）。

### 1. 通过 PyPI 安装（推荐）

```bash
# 仅核心本地只读/写入 SDK（零采集/Web 依赖，供 carrotquant-engine[data] 等轻量集成）
uv add carrotquant-data

# 按需安装可选功能组（providers / server / living / all）
uv add "carrotquant-data[providers]"     # 全部离线数据采集驱动
uv add "carrotquant-data[server]"        # FastAPI REST API + Web 控制台 + cqdata CLI
uv add "carrotquant-data[living]"        # Living 实时守护进程（复用 providers + typer）
uv add "carrotquant-data[all]"           # 全功能安装

# 作为独立命令行工具安装（全局使用 cqdata CLI）
uv tool install "carrotquant-data[all]"

# 或使用 pip 安装
pip install "carrotquant-data[all]"
```

### 2. 从 Git Tag 安装（生产版本锁定）

```bash
uv tool install "git+https://github.com/CRThu/carrotquant-data.git@v2.0.0"
```

### 3. 源码克隆与本地开发

```bash
git clone https://github.com/CRThu/carrotquant-data.git
cd carrotquant-data
uv sync
```

---

## 🚀 快速开始

### 1. 统一配置 (`cqdata.yaml`)

参考模板 [config/cqdata.yaml](config/cqdata.yaml)，通过 `-c / --config` 或环境变量 `CQDATA_CONFIG` 显式指定：

```yaml
root: "."

logs:
  dir: "logs"
  level: "INFO"

mounts:
  - "data/living"

offline:
  storage:
    dir: "data/offline"

living:
  server:
    ws: "ws://127.0.0.1:8765/ws"
  storage:
    enabled: true
    dir: "data/living"
```

### 2. Python SDK (`import cq.data`)

```python
import cq.data

# 可选：显式加载统一配置
cq.data.configure("./config/cqdata.yaml")

# 三模态语义读取（timeseries / events / fields，支持 raw 与 adj="adj" 自动后复权）
df_raw = cq.data.timeseries.read(market="ashare", domain="kline", symbols="sh.600000", start_date="2024-01-01")
df_adj = cq.data.timeseries.read(market="ashare", domain="kline", symbols="sh.600000", adj="adj", start_date="2024-01-01")
df_concept = cq.data.fields.read(market="ashare", domain="concept")

# 大规模矩阵流式分批读取（by="symbols" | "dates"，恒定内存）
for mat in cq.data.timeseries.iter_matrix(fields="close", market="ashare", domain="kline", freq="1d", by="symbols", batch_size=512):
    pass

# 物理表直读与触发同步
df = cq.data.read("ashare.kline.1d.raw.baostock", symbols=["sh.600000"], columns=["datetime", "close"])
cq.data.sync(["ashare.kline.1d.raw.baostock"], formats=["parquet"])
```

更多用法见 [examples/](examples/README.md) 与 [Python SDK 指南](docs/sdk.md)。

### 3. CLI (`cqdata`)

```bash
# 离线数据增量同步
cqdata sync -c config/cqdata.yaml -t ashare.kline.1d.raw.baostock -f parquet

# 启动 REST API 与 React Web 终端 (http://localhost:8888)
cqdata server -c config/cqdata.yaml --port 8888 --open

# 探活并启动 Living 实时行情与 WebSocket 广播服务
cqdata living probe -c config/cqdata.yaml
cqdata living run -c config/cqdata.yaml
```

---

## 📚 文档 (Wiki)

完整文档位于 [docs/](docs/README.md)：

| 章节 | 说明 |
| :--- | :--- |
| [Config 配置规范](docs/config.md) | 统一 `cqdata.yaml`、`CQDATA_CONFIG`、`${VAR:-default}` 插值、`mounts`/`plugins`/`providers` |
| [CLI 命令行指南](docs/cli.md) | `cqdata sync/server/wizard/tables/sources/info/tdx/metadata/living` 全量命令参考 |
| [Python SDK 指南](docs/sdk.md) | `cq.data.*` 链式访问、动态后复权、`read`/`write`/`sync`/`register_provider` |
| [REST API 指南](docs/rest_api.md) | FastAPI HTTP 端点、分页切片、SSE 进度与日志推流 |
| [Schema 与数据结构](docs/schema.md) | Table ID 规范、Hive 存储布局、`metadata.json` 协议、双时间轴与全量表字典 |
| [Web 终端指南](docs/web.md) | React Web 金融终端功能与全栈开发调试 |
| [Living 实时服务](docs/living.md) | 交易日历门控、主备熔断、二级微批落盘与纯 WebSocket 协议 |

---

## 📝 许可证

本项目采用 [Apache-2.0](LICENSE) 开源许可证。
