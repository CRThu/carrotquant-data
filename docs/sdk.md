# CarrotQuant.Data (cq.data) Python SDK 全量指南

> **导航**：[Wiki 首页](README.md) | [Config 配置规范](config.md) | [CLI 命令行指南](cli.md) | **Python SDK 指南** | [REST API 指南](rest_api.md) | [Schema 与数据结构](schema.md) | [Web 终端指南](web.md) | [Living 实时服务](living.md)

本文档提供 `cq.data` Python SDK 的全量 API 清单、方法签名、详细参数说明、返回值规范与常用代码示例。

---

## 1. SDK 设计原则与快速入门

`cq.data` SDK 为量化研究员与 Python 开发者提供极简、类型安全、高性能的数据接入能力。

### 核心特性
1. **三模态语义入口 (`cq.data.timeseries` / `events` / `fields`)**：按物理模态强契约提供 `.read()`（`DataFrame`）、`.scan()`（`LazyFrame`）与 `.matrix()`（`MatrixData`）三种输出形态；支持 `table_id` 或 `(market, domain, freq, source)` 语义寻址，所有内置与外部导入市场（`ashare`、`aetf`、`aindex`、`crypto` 等）一视同仁。
2. **动态后复权引擎 (`adj="adj"`)**：`timeseries.{read, scan, matrix}` 均原生支持静态 `adj` 表优先直读与 `raw + adj_factor` 服务端/本地向量化动态折算，对无复权因子市场显式抛错。
3. **物理表直读 (`cq.data.read` / `scan`)**：按物理 `table_id` 直接读写或惰性扫描，自动按表元数据模态路由。
4. **统一探查 (`cq.data.list_tables` 等)**：开箱即用的本地已持久化数据表、格式、代码列表、时间范围与 Schema 查询。
5. **原生 Polars 高级性能**：基础返回类型均为 `polars.DataFrame` / `polars.LazyFrame`，原生支持内存投影、快速过滤与链式表达式处理。

---

## 2. API 概览与总表

```python
import cq.data
```

| API 分类 | 访问路径 / 函数 | 简要说明 |
| :--- | :--- | :--- |
| **时序模态 (`timeseries`)** | `cq.data.timeseries.read()` | 读取时序 `DataFrame`（支持 `freq`、`adj="raw"\|"adj"`、`factor_table_id`、`factor_source`、`adj_columns`） |
| | `cq.data.timeseries.scan()` | 惰性扫描时序 `LazyFrame`（支持动态后复权） |
| | `cq.data.timeseries.matrix()` | 提取时间×标的对齐的 `MatrixData` 2D 矩阵（支持 `float32`/`float64`、`C`/`F` 连续与动态复权） |
| | `cq.data.timeseries.iter_matrix()` | 流式分批提取 `MatrixData` 生成器（支持 `by="symbols"\|"dates"`、`batch_size`、`step` 滑动窗口） |
| **事件模态 (`events`)** | `cq.data.events.read()` | 读取离散事件流 `DataFrame`（`adj_factor`、`dragon_tiger`、`inst_trade` 等，无 `adj` 参数） |
| | `cq.data.events.scan()` | 惰性扫描离散事件流 `LazyFrame` |
| | `cq.data.events.matrix()` | 将稀疏事件表对齐投影到目标 `(dates, symbols)` 网格，支持按日与 `ffill` |
| **截面模态 (`fields`)** | `cq.data.fields.read()` | 读取无时间轴静态/截面映射 `DataFrame`（`concept`、`industry` 等，无时间轴与 `adj` 参数） |
| | `cq.data.fields.scan()` | 惰性扫描无时间轴静态/截面映射 `LazyFrame` |
| **物理直读与底层引擎** | `cq.data.read()` | 按物理 `table_id` 统一切片读取金融数据（自动按三模态路由，支持自定义表） |
| | `cq.data.scan()` | 按物理 `table_id` 统一惰性扫描入口（返回未物化的 `pl.LazyFrame`） |
| | `cq.data.AdjustmentFactors` | 日频后复权因子载体（跨 1d/5m/1m 通用映射与 `inplace` 控制） |
| | `cq.data.DataAdjuster` | 动态后复权计算引擎（支持 DataFrame、日频因子加载与 `resolve_matrix`） |
| | `cq.data.write()` | 统一写入/导入数据至本地（支持时序/事件表，自动生成/更新元数据，支持 `attrs`） |
| | `cq.data.register_provider()` | 注册自定义数据源 Provider 驱动扩展 |
| | `cq.data.register_table()` | 声明自定义 Provider 支持的数据表元信息与维度属性（`market`/`domain`/`freq`/`adj`） |
| | `cq.data.list_sources()` | 列出系统当前已注册/支持的所有数据源驱动名称清单 |
| | `cq.data.list_tables()` | 列出本地所有已存在的数据表及其 `category` 分类 |
| | `cq.data.list_formats()` | 查询某数据表在本地已有的存储格式 (`parquet`, `csv`) |
| | `cq.data.list_symbols()` | 查询某数据表在本地已存储的代码列表 |
| | `cq.data.list_boards()` | 聚合查询板块概念/行业表的板块列表及成分股数量 |
| | `cq.data.get_time_range()` | 获取某数据表的全局时间跨度 `(start_dt, end_dt)` |
| | `cq.data.get_schema()` | 获取某数据表的 Schema 列名与类型字典 |
| | `cq.data.get_row_count()` | 获取某数据表在物理存储中的记录总行数 |
| **同步与全局配置** | `cq.data.sync()` | 触发全自动增量/全量同步引擎 |
| | `cq.data.configure()` | 显式从 YAML 配置文件装载全局配置 |
| | `cq.data.settings` | 全局 Settings 实例 (可直接访问与修改属性) |


> [!TIP]
> **数据字典与字段速查**：各数据表支持的具体字段清单、数据类型定义及各数据源（StockDB / TDX / Baostock / EastMoney）特化列对照，请参阅专门的 [Schema 与数据结构](schema.md)。

---

## 3. 全量 API 详尽参数与返回值说明

### 3.1 三模态数据查询入口 (`timeseries` / `events` / `fields`)

三模态入口均支持 **`table_id` 显式寻址** 或 **`(market, domain, ...)` 语义寻址**（内置市场与外部导入自定义表一视同仁）；若目标表与模态不匹配，直接抛出 `ValueError`。

#### 3.1.1 时序模态 (`cq.data.timeseries`)

提供 `.read()`（`pl.DataFrame`）、`.scan()`（`pl.LazyFrame`）与 `.matrix()`（`MatrixData`），原生支持 `adj="raw" | "adj"`。

```python
import cq.data

# 1. 语义寻址读取 DataFrame（支持静态 adj 表直读与 raw + adj_factor 动态折算）
df = cq.data.timeseries.read(
    market="ashare",
    domain="kline",
    freq="1d",
    adj="adj",                  # "raw" | "adj"
    factor_table_id=None,       # 可选：显式指定复权因子 events 表
    factor_source=None,         # 可选：显式指定复权因子源 (如 "baostock")
    adj_columns=None,           # 可选：自定义待复权列名，默认 open/high/low/close/preclose
    symbols=["sh.600000"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    columns=None,
    source=None,
    format="auto",
    sort=True,                  # 默认按 (symbol, timestamp) 排序；大规模全量聚合可设为 False 跳过全局排序
)

# 2. 惰性扫描 LazyFrame（支持链式过滤下推与真惰性动态复权）
lf = cq.data.timeseries.scan(
    market="ashare",
    domain="kline",
    freq="1m",
    adj="adj",
    source="tdx",
    symbols="sh.600000",
    sort=True,
)

# 3. 提取时间×标的对齐 2D 矩阵 (MatrixData)
mat = cq.data.timeseries.matrix(
    fields=["open", "high", "low", "close", "volume"],
    market="ashare",
    domain="kline",
    freq="1d",
    adj="adj",
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    dtype="float32",            # 可传 np.float32 减半内存（默认 np.float64）
    fill_value=float("nan"),    # 停牌/缺失位置填充值
    order="F",                  # "C" 行优先（截面连续） | "F" 列优先（单标的时序递推连续）
)

# 4. 流式分批提取 2D 矩阵生成器（适用于 1m 全市场等超大体量恒定内存计算）
for batch_mat in cq.data.timeseries.iter_matrix(
    fields=["open", "high", "low", "close", "volume"],
    market="ashare",
    domain="kline",
    freq="1m",
    by="symbols",               # "symbols"（默认 batch_size=512，对齐同一时间轴） | "dates"（默认 batch_size=4096）
    batch_size=512,
    step=None,                  # None=不重叠；by="dates" 时传 step < batch_size 可实现滑动重叠窗口
    dtype="float32",
    order="F",
):
    pass
```

> **约束**：
> - 对无复权因子的市场（如 `aindex`）显式传入 `adj="adj"` 时会直接抛出 `ValueError`，拒绝静默降级为 `raw`。
> - `matrix()` / `iter_matrix()` 显式传入 `symbols` 列表时按输入顺序**保序去重**，未传（`None`）时按字典序返回；下游仍建议按 `mat.symbols` 寻址避免列错位。
> - 若单表混装不同交易日历的序列（如 `usrate.1d.fred` 的 7 天自然日政策利率与工作日美债曲线），`matrix()` 取时间戳并集会产生大量 `NaN`（不做隐式 `ffill`），请按同日历分组提取。
>
> **大规模数据防 OOM 提示**：全市场全历史（尤其是高频长表）直接全量 `read()` 或 `matrix()` 可能超出物理内存导致 **OOM**。大规模计算建议：
> 1. 优先使用 `scan(..., sort=False, columns=[...])` 配合 Polars 流式聚合，跳过跨分区全局排序并仅读取必要列；
> 2. 需转矩阵时，优先使用 `iter_matrix(..., by="symbols"|"dates", dtype=np.float32)` 分批消费并在循环内及时释放，避免单次在内存中持有过大的全历史稠密矩阵。

##### 输出形态与性能选型指南（长表 `read`/`scan` vs 宽矩阵 `matrix`）

| 维度 | `read()` / `scan()`（长表 `DataFrame` / `LazyFrame`） | `matrix()`（宽矩阵 `MatrixData`） |
| :--- | :--- | :--- |
| **物理结构** | 长表：每行一条 `(symbol, timestamp, ...)` 记录，停牌不占行，支持混合列类型（字符串/日期/数值）。 | 按字段拆分的二维对齐网格：每个字段一张独立的 `(T_dates, N_symbols)` 纯数值 NumPy 数组（如 `mat["close"]`），停牌填 `fill_value`。 |
| **典型下游** | SQL 过滤、窗口聚合、降维特征表、**LightGBM / XGBoost 样本表**。 | **三维卡尔曼滤波**、协方差/PCA、NumPy/Numba 矩阵算子、向量化回测引擎。 |
| **`float32` 省内存** | 需在 `scan()` 链式尾端显式 `.with_columns(pl.col(pl.Float64).cast(pl.Float32))`（避免误转 `timestamp`）。 | 原生支持 `dtype=np.float32`，预分配与复权因子均直接按单精度分配。 |
| **内存布局 (`order`)** | 列式 Arrow/Polars 内存。 | `order="C"`（行优先，默认）：同时间截面连续，适合横截面排序；`order="F"`（列优先）：单只股票时间序列连续，适合卡尔曼滤波/EMA 递推。 |
| **动态后复权 (`adj="adj"`) 开销** | 需额外扫描因子表并执行 `join_asof` 时序对齐与重排，高频大图下开销明显。 | 日频因子按整数日期索引**原地乘法（`inplace=True`）**折算，无 `join_asof` 与长表重排开销。 |

---

#### 3.1.2 事件模态 (`cq.data.events`)

用于复权因子（`adj_factor`）、龙虎榜（`dragon_tiger`）、机构交易（`inst_trade`）等稀疏时间戳事件表（事件本身不提供 `adj` 参数）。

```python
# 1. 读取 / 惰性扫描事件 DataFrame / LazyFrame
df_factor = cq.data.events.read(market="ashare", domain="adj_factor", symbols="sh.600000")
lf_lhb = cq.data.events.scan(market="ashare", domain="dragon_tiger", start_date="2024-01-01")

# 2. 将稀疏事件表投影对齐到目标 (dates, symbols) 网格
# 注意：同一 (day, symbol) 存在多条记录时（如龙虎榜多原因上榜），直接赋值保留最后一条；如需按日求和/聚合，请先用 events.scan() 聚合
mat_factor = cq.data.events.matrix(
    fields="back_adj_factor",
    dates=mat.dates,
    symbols=mat.symbols,
    market="ashare",
    domain="adj_factor",
    align_by="day",
    ffill=True,
)
```

---

#### 3.1.3 截面模态 (`cq.data.fields`)

用于概念板块（`concept`）、行业板块（`industry`）等无时间轴静态/截面映射表；方法签名不包含 `start_date` / `end_date` / `adj`。

```python
import polars as pl

df_concept = cq.data.fields.read(market="ashare", domain="concept").filter(
    pl.col("board_code") == "BK0612"
)
lf_industry = cq.data.fields.scan(market="ashare", domain="industry")
```

---

### 3.2 统一切片读取与元数据探查 API

#### 3.2.1 `cq.data.read()`

经典底层统一切片读取入口，自动按 `table_id` 智能路由到时序表或事件表流水线。

```python
df = cq.data.read(
    table_id="ashare.kline.1d.raw.baostock",
    symbols=["sh.600000"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    columns=["timestamp", "close"],
    format="auto"
)
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 完整数据表 ID (如 `"ashare.kline.1d.raw.baostock"`)。
  - `symbols` (`str` 或 `List[str]`, 可选): 股票/指数代码清单。
  - `start_date` (`str`, 可选): 起始日期 `"YYYY-MM-DD"` 或带偏移 ISO8601 字符串（纯日期按表 `metadata.json["timezone"]` 挂钟 `00:00:00.000` 解析；如需显式覆盖 `tz=` 请使用底层 `DataReader`）。
  - `end_date` (`str`, 可选): 结束日期 `"YYYY-MM-DD"` 或带偏移 ISO8601 字符串（纯日期按表 `metadata.json["timezone"]` 挂钟 `23:59:59.999` 解析；如需显式覆盖 `tz=` 请使用底层 `DataReader`）。
  - `columns` (`List[str]`, 可选): 选挑字段列表。
  - `format` (`str`, 可选): 指定存储格式，默认 `"auto"` (自动优先选择 Parquet)。若本地未找到元数据则抛出 `FileNotFoundError`。
- **返回值 (Returns)**:
  - `pl.DataFrame`

---

#### 3.2.1b `cq.data.scan()` 与复权矩阵引擎 (`DataAdjuster` / `AdjustmentFactors`)

面向向量化计算、因子研究与回测引擎的高性能惰性扫描与对齐矩阵引擎（底层契约定义见 `cq.data.service.protocols` 与 `cq.data.service.models`）：

1. **`cq.data.scan(table_id, symbols=None, start_date=None, end_date=None, columns=None, format="auto", sort=True)`**
   - 按物理 `table_id` 返回未物化的 `pl.LazyFrame`，可继续拼接 `.filter()` / `.with_columns()` 后流式 `.collect()`，实现零冗余内存占用的谓词下推；若无需严格 `(symbol, timestamp)` 有序，传 `sort=False` 可跳过全局排序。
2. **`cq.data.DataAdjuster` 与 `cq.data.AdjustmentFactors`**
   - `DataAdjuster.adjust(df_kline, df_factor, price_columns=...)`：对 Polars DataFrame 执行后复权折算。
   - **校验口径差异**：`timeseries.read(adj="adj")` 与 `timeseries.scan(adj="adj")` 经 `adjust_lazy()` 惰性透传（不额外全表预扫描，异常 `null`/`NaN`/非正因子会直接体现为计算结果）；`timeseries.matrix(adj="adj")` 与 `DataAdjuster.load_factors()` / `adjust()` 则在折算前 Fail-Fast 抛出 `ValueError`。
   - `DataAdjuster.load_factors(dates, symbols, factor_table_id, field="back_adj_factor", dtype=np.float64, order="C", format="auto")`：加载并压缩为日频 `AdjustmentFactors`（遇到 `null`/`NaN`/`Inf`/`<=0` 异常因子、因子表缺失或为 0 行时显式抛出 `FileNotFoundError` / `ValueError`，严禁静默洗白为 `1.0`）。
   - `factors.apply(matrix, price_fields=("open", "high", "low", "close"), inplace=False)`：将日频因子高效广播应用于 `1d`/`5m`/`1m` `MatrixData`。

```python
import numpy as np
import cq.data

# 1. 物理表惰性扫描：返回未物化的 pl.LazyFrame
lf = cq.data.scan(
    "ashare.kline.1d.raw.baostock",
    symbols=["sh.600000"],
    columns=["symbol", "timestamp", "close"],
)

# 2. 提取时间×标的对齐的 2D 数值矩阵 (MatrixData) 并复用日频复权因子
m_raw = cq.data.timeseries.matrix(
    fields=["open", "high", "low", "close", "volume"],
    table_id="ashare.kline.1d.raw.baostock",
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    dtype=np.float64,
    order="C",
)
close_2d = m_raw["close"]          # shape: (T, N)
tensor_3d = m_raw.to_numpy()       # shape: (T, N, F)

factors = cq.data.DataAdjuster.load_factors(
    dates=m_raw.dates,
    symbols=m_raw.symbols,
    factor_table_id="ashare.adj_factor.baostock",
)
m_post = factors.apply(m_raw, inplace=False)  # 不破坏 m_raw，非价格列零拷贝共享
```

---

#### 3.2.2 `cq.data.write()`

统一数据写入与外部数据导入接口。将外部 Polars DataFrame 规范化写入本地物理存储（Parquet / CSV）并自动生成/原子化更新 `metadata.json`。

```python
result = cq.data.write(
    table_id="custom.factor.alpha101",
    df=df,
    category="timeseries",
    formats=["parquet", "csv"],
    mode="append",
    sort_keys=None,
    partition=None,
    data_dir=None,
    attrs=None,
    tz=None
)
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID (如 `"my_factor"` 或 `"crypto.kline.1d.binance"`)。
  - `df` (`pl.DataFrame`, 必填): 要写入的 Polars DataFrame。
  - `category` (`str`, 可选): 数据集类别 (`"timeseries"`、`"events"` 或 `"fields"`)，默认为 `"timeseries"`。写入时变离散事件表用 `"events"`，写入无时间列的非时变静态平铺表用 `"fields"`。
  - `formats` (`str` 或 `List[str]`, 可选): 存储格式，默认 `"parquet"` (可选 `"parquet"`, `"csv"`, 或 `["parquet", "csv"]`)。
  - `mode` (`str`, 可选): 写入模式，默认 `"append"` (增量合并去重)。支持 `"append"` 与 `"overwrite"` (覆盖)。
  - `sort_keys` (`List[str]`, 可选): 事件表平铺模式下的自定义排序列。
  - `partition` (`str`, 可选): Parquet 分区策略 (`"year"`, `"month"`, `"auto"`)。
  - `data_dir` (`str` 或 `Path`, 可选): 自定义存储根目录（默认使用 `settings.offline.storage.dir`）。
  - `attrs` (`Dict[str, Any]`, 可选): 结构化数据集属性字典（如 `{"market": "us", "domain": "kline", "freq": "1d", "adj": "raw"}`），将持久化写入 `metadata.json["attrs"]`。若未指定且 `table_id` 已在 `ProviderManager` 注册，则自动继承其 `TableSpec.attrs`。
  - `tz` (`str`, 可选): 表级市场 IANA 时区（如 `"Asia/Shanghai"`、`"America/New_York"`、`"UTC"`）。**新建未注册的 `timeseries` / `events` 表必须显式传入 `tz`（缺失时严格抛 `ValueError`，禁止隐式回退 `"UTC"`）**；已有表追加或已注册表自动继承已有时区，`fields` 静态表默认 `"UTC"`。

- **返回值 (Returns)**:
  - `Dict[str, Any]`: 包含 `table_id`, `category`, `formats`, `rows_written`, `status` 等信息的执行结果字典。

---

#### 3.2.3 `cq.data.register_provider()`

动态注册外部自定义数据源 Provider 驱动，将其无缝接入 `cq.data.sync()` 调度流水线。支持**类装饰器**与**普通函数调用**两种写法。

**写法 1：类装饰器模式（推荐，即插即用）**

```python
import cq.data
from cq.data.provider.base import BaseProvider

@cq.data.register_provider("my_source", name="我的数据源", description="自定义行情与板块数据源", timezone="Asia/Shanghai")
@cq.data.register_table("custom.kline.1d", category="timeseries", market="custom", domain="kline", freq="1d", adj="raw", name="自定义日线")
@cq.data.register_table("custom.board", category="fields", sort_keys=["board_code", "symbol"], market="custom", domain="board", name="自定义板块")
class MyCustomProvider(BaseProvider):
    # 实现 fetch 与 get_all_symbols（表元信息由注册器自动托管）
    ...

# 定义后即可直接调度同步
cq.data.sync("custom.kline.1d.my_source")
```

**写法 2：普通函数调用模式**

```python
import cq.data
from cq.data.provider.base import BaseProvider

class MyCustomProvider(BaseProvider):
    ...

# 注册类或已实例化的对象
cq.data.register_provider("my_source", MyCustomProvider)
# 或
cq.data.register_provider("my_source", MyCustomProvider(api_key="xxx"))
```

- **参数说明 (Args)**:
  - `register_provider`:
    - `source` (`str`, 必填): 数据源标识符（对应 `table_id` 的末段标识，如 `'my_source'`）。
    - `provider` (`BaseProvider` 或 `Type[BaseProvider]`, 可选): 继承自 `BaseProvider` 的驱动类或实例。若不传（为 `None`），则返回类装饰器闭包。
    - `name` / `description` (`str`, 可选): 数据源展示名称与描述。
    - `timezone` (`str`, 可选): 该数据源下所有表的默认市场 IANA 时区（如 `'Asia/Shanghai'`、`'America/New_York'`、`'UTC'`）。
  - `register_table`:
    - `table` (`str`, 必填): 表前缀或完整表名（若未以 `.{source}` 结尾将自动补全）。
    - `category` (`str`, 可选): `"timeseries"`、`"events"` 或 `"fields"`，默认 `"timeseries"`。
    - `sort_keys` (`Sequence[str]`, 可选): 排序主键列（默认 `("timestamp", "symbol")`）。
    - `timezone` (`str`, 可选): 单表市场 IANA 时区；**`timeseries` / `events` 表若未在表级或数据源级显式指定 `timezone`，注册时将严格抛 `ValueError`（禁止隐式回退 `"UTC"`）**。
    - `market` / `domain` / `freq` / `adj` (`str`, 可选): 结构化数据集维度属性，用于 `ProviderManager.find_tables()`、`resolve_table_id()` 与 OOP 访问器零硬编码路由。
    - `attrs` / `**extra_attrs`: 额外结构化属性（`None` 值自动剔除）。

---

#### 3.2.3b 结构化数据集检索 (`ProviderManager` & `MetadataReader`)

支持脱离 `table_id` 字符串拼接，直接按结构化维度检索注册表与本地已落盘表：

```python
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.metadata_reader import MetadataReader

# 1. 在注册表中按结构化维度检索或精确解析唯一 table_id
specs = ProviderManager.find_tables(market="ashare", domain="kline", freq="1m")
tid = ProviderManager.resolve_table_id(market="ashare", domain="kline", freq="1m", adj="raw", source="tdx")

# 2. 在本地物理存储 (metadata.json['attrs']) 中探查与检索
mr = MetadataReader()
attrs = mr.get_attrs("ashare.kline.1d.raw.baostock")
local_kline_tables = mr.find_tables(market="ashare", domain="kline")
```

---

#### 3.2.4 `cq.data.list_sources()`

获取系统当前已加载/注册的所有可用数据源驱动标识列表（包含内置数据源 `'baostock'`, `'eastmoney'`, `'tdx'`, `'stockdb'` 与外部动态注册的自定义数据源）。

```python
sources = cq.data.list_sources()
print(sources)  # ['baostock', 'eastmoney', 'tdx', 'stockdb']
```

- **返回值 (Returns)**:
  - `List[str]`: 数据源标识名称列表。

---

#### 3.2.5 `cq.data.list_tables()`

列出本地物理存储中已存在的全量数据表及其分类信息。

```python
tables = cq.data.list_tables(format="auto")
```


- **参数说明 (Args)**:
  - `format` (`str`, 可选): 探查特定格式 (`"auto"`, `"parquet"`, `"csv"`)。
- **返回值 (Returns)**:
  - `List[Dict[str, str]]`: 例如 `[{"table_id": "ashare.kline.1d.raw.baostock", "category": "timeseries"}, ...]`

---

#### 3.2.6 `cq.data.list_formats()`

查询某表在本地已有的物理存储格式列表。

```python
formats = cq.data.list_formats(table_id="ashare.kline.1d.raw.baostock")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID。
- **返回值 (Returns)**:
  - `List[str]`: 例如 `["parquet", "csv"]`

---

#### 3.2.7 `cq.data.list_symbols()`

查询某表在本地已存储的证券代码列表。

```python
symbols = cq.data.list_symbols(table_id="ashare.kline.1d.raw.baostock", format="auto")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID。
  - `format` (`str`, 可选): 格式。
- **返回值 (Returns)**:
  - `List[str]`: 例如 `["sh.600000", "sz.000001", ...]`

---

#### 3.2.8 `cq.data.list_boards()`

聚合查询概念/行业板块表的板块列表及各板块成分股数量。

```python
boards = cq.data.list_boards(table_id="ashare.concept.eastmoney", format="auto")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 板块数据表 ID。
  - `format` (`str`, 可选): 格式。
- **返回值 (Returns)**:
  - `List[Dict[str, Any]]`: 例如 `[{"board_code": "BK0612", "board_name": "低空经济", "stock_count": 65}, ...]`

---

#### 3.2.9 `cq.data.get_time_range()`

获取某表的全局起止 ISO 时间跨度元组。

```python
start_dt, end_dt = cq.data.get_time_range("ashare.kline.1d.raw.baostock")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID。
  - `format` (`str`, 可选): 格式。
- **返回值 (Returns)**:
  - `Tuple[str, str]`: 例如 `("2024-01-01T15:00:00.000+08:00", "2024-06-30T15:00:00.000+08:00")`

---

#### 3.2.10 `cq.data.get_schema()`

获取某表在元数据中记载的列名与数据类型映射字典。

```python
schema = cq.data.get_schema("ashare.kline.1d.raw.baostock")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID。
  - `format` (`str`, 可选): 格式。
- **返回值 (Returns)**:
  - `Dict[str, str]`: 例如 `{"timestamp": "Int64", "datetime": "String", "close": "Float64"}`

---

#### 3.2.11 `cq.data.get_row_count()`

获取某表在物理存储中的记录总行数。

```python
total_rows = cq.data.get_row_count("ashare.kline.1d.raw.baostock")
```

- **参数说明 (Args)**:
  - `table_id` (`str`, 必填): 数据表 ID。
  - `format` (`str`, 可选): 格式。
- **返回值 (Returns)**:
  - `int`: 物理存储总行数 (例如 `13570685`)。

---

### 3.3 数据同步与全局配置 API

#### 3.3.1 `cq.data.sync()`

触发全自动化增量/全量同步流水线。

```python
cq.data.sync(
    table_ids="ashare.kline.1d.raw.baostock",
    formats="parquet",
    start_date="2024-01-01",
    end_date="2024-06-30",
    force_refresh=False,
    batch_size=None,
    symbol_limit=None,
    partition=None,
    provider_kwargs=None
)
```

- **参数说明 (Args)**:
  - `table_ids` (`str` 或 `List[str]`, 必填): 单个表 ID 或表 ID 列表。
  - `formats` (`str` 或 `List[str]`, 可选): 落地格式 (`"parquet"`, `"csv"`, 或两者列表)。
  - `start_date` (`str`, 可选): 起始日期 `"YYYY-MM-DD"`（按目标表 `metadata.json["timezone"]` 或 Provider 声明的市场时区解析，未声明默认 `"UTC"`）。
  - `end_date` (`str`, 可选): 结束日期 `"YYYY-MM-DD"`（按目标表 `metadata.json["timezone"]` 或 Provider 声明的市场时区解析，未声明默认 `"UTC"`）。
  - `force_refresh` (`bool`, 可选): 是否强制全量覆盖刷新水位线，默认 `False`。
  - `batch_size` (`int`, 可选): 批处理聚合长度，默认 `None`（由引擎默认设为 `100`）。
  - `symbol_limit` (`int`, 可选): 限制抓取证券数量 (常用于冒烟测试)。
  - `partition` (`str`, 可选): Parquet 分区策略 (`"year"`, `"month"`, `"auto"`)；增量同步默认继承既有分区。
  - `provider_kwargs` (`dict`, 可选): 传递给底层 Provider 的专属选项。
- **返回值 (Returns)**:
  - 同步结果说明对象/状态。

---

#### 3.3.2 `cq.data.configure()`

显式从指定 YAML 配置文件和/或关键字参数更新全局 Settings。

```python
# 方式 1：加载统一 YAML 配置文件
cq.data.configure("./config/cqdata.yaml")

# 方式 2：无需 YAML，直接指定挂载目录与日志配置（纯只读研究脚本常用）
cq.data.configure(
    mounts=["./data/offline", "./data/living"],
    logs={"dir": "./logs", "level": "INFO", "console": True, "file": False},
)
```

- **配置文件格式参考 ([config/cqdata.yaml](../config/cqdata.yaml))**:
  ```yaml
  root: "."

  logs:
    dir: "logs"
    level: "INFO"

  mounts:
    - "data/offline"
    - "data/living"

  offline:
    storage:
      dir: "data/offline"
  ```

- **参数说明 (Args)**:
  - `config_path` (`str` 或 `Path`, 可选): YAML 配置文件路径。
  - `root` (`str` 或 `Path`, 可选): 相对路径基准根目录（自动归一化 `mounts`、`offline.storage.dir` 与 `logs.dir`）。
  - `mounts` (`Sequence[str | Path]`, 可选): 全局只读数据挂载根目录列表（传入时覆盖 YAML 中的 `mounts`）。
  - `logs` (`LogsConfig` 或 `dict`, 可选): 日志配置对象或增量覆写字典（兼容 `dir`、`level`、`console`、`file`、`max_size_mb`、`buffered` 等 `LogsConfig` 全部字段）；显式传入时会立即激活全局日志管线。
- **返回值 (Returns)**:
  - `Settings`: 更新后的全局 Settings 单例对象。

---

#### 3.3.3 `cq.data.settings`

全局 Settings 单例实例对象，提供程序化属性访问与修改。

```python
# 1. 动态查看属性
print(cq.data.settings.mounts)
print(cq.data.settings.offline.storage.dir)
print(cq.data.settings.log_level)

# 2. 动态修改属性（注：直接修改子模型属性会在后续调用 configure() 重建时被覆盖，持久化变更请优先通过 YAML 或 configure()）
cq.data.settings.offline.storage.dir = "/path/to/my_data"
cq.data.settings.log_level = "DEBUG"
```

- **常用属性 (Attributes)**:
  - `mounts` (`list[str]`): 全局只读数据挂载根目录列表（只读查询侧唯一扫描范围）。
  - `offline` (`OfflineConfig`): 离线配置段（如 `offline.storage.dir`，默认 `"data/offline"`）。
  - `living` (`LivingConfig`): Living 实时服务配置段（与 `offline` 平级，共用顶层 `root`/`logs`/`proxy`/`providers`）。
  - `log_dir` (`str`): 日志存放目录 (默认 `"logs"`)。
  - `log_level` (`str`): 控制台与文件日志输出级别 (默认 `"INFO"`)。
  - `plugins` (`list[str]`): 动态加载的外部 Provider 插件模块/文件路径列表。
  - `providers` (`dict[str, dict]`): 离线视图数据源驱动连接、限流与重试参数配置字典。

- **本地 `.env` 与环境变量支持**:
  系统初始化时仅读取 `CQDATA_CONFIG` 定位配置文件，并在当前目录存在 `.env` 时加载环境变量供 YAML `${VAR:-default}` 插值使用：
  ```bash
  # .env
  CQDATA_CONFIG=D:/QuantProd/config/cqdata.yaml
  ```

---


## 4. 常见场景使用示例

### 4.1 策略开发快捷读取数据 (使用三模态 SDK)

```python
import polars as pl
import cq.data

# 读取 A 股日线后复权数据
df_kline = cq.data.timeseries.read(
    market="ashare",
    domain="kline",
    freq="1d",
    adj="adj",
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    columns=["timestamp", "datetime", "symbol", "close", "volume"],
)
print(df_kline)

# 读取概念板块成分股并按板块代码过滤
df_concept = cq.data.fields.read(market="ashare", domain="concept").filter(
    pl.col("board_code") == "BK0612"
)
print(df_concept)
```

### 4.2 转换为 Pandas DataFrame

由于 SDK 返回的标准类型均为 Polars DataFrame，如需在传统 Pandas 策略中使用，可直接调用 `.to_pandas()`：

```python
import cq.data

df_pandas = cq.data.timeseries.read(
    market="ashare", domain="kline", symbols="sh.600000"
).to_pandas()
print(type(df_pandas))  # <class 'pandas.core.frame.DataFrame'>
```

---

## 5. 异常处理与报错规约

SDK 中的读取、探查与配置操作均遵循标准的 Python 异常体系：

- **`ValueError`**: 输入了非法的参数组合、模态不匹配（如用 `fields` 读取 `timeseries` 表）、对无复权因子市场（如 `aindex`）显式传入 `adj="adj"`、新建未注册时序/事件表或注册时序/事件表缺失 `tz`/`timezone`、目标表 `metadata.json` 缺失 `timezone` 字段且未显式传 `tz`，或 `adj="adj"` 动态复权时 K 线表与因子表 `timezone` 不一致。
- **`FileNotFoundError`**: 指定的数据表在本地物理存储中不存在，或调用的 `cq.data.configure("not_exist.yaml")` 路径无效。
- **数据源退市股票特性**: 通达信 `tdx` 驱动的 `online` (TCP 在线) 模式因云端 API 限制仅覆盖在交易股票；若需拉取或研究已退市股票历史数据，建议使用 Baostock 驱动（`source="baostock"`）或通达信 `local` 离线模式（`mode="local"`）。
