# CarrotQuant.Data (cq.data) Python SDK 全量指南

> **导航**：[Wiki 首页](README.md) | [CLI 与配置指南](cli_and_config_guide.md) | **Python SDK 指南** | [REST API 接口指南](rest_api_guide.md) | [Living 实时行情与 WS 协议](living.md) | [数据字典与 Schema 规范](schema_reference.md) | [Web 终端指南](web_terminal_guide.md)

本文档提供 `cq.data` Python SDK 的全量 API 清单、方法签名、详细参数说明、返回值规范与常用代码示例。

---

## 1. SDK 设计原则与快速入门

`cq.data` SDK 为量化研究员与 Python 开发者提供极简、类型安全、高性能的数据接入能力。

### 核心特性
1. **OOP 便捷访问 (`cq.data.ashare.kline.get()`)**：提供具象化表格类与极致 IDE 自动补全，默认支持 `freq="1d"`, `adj="raw"`。
2. **权责自洽与强类型校验**：数据源 (`source`) 严格收敛于具体数据表并具备强类型防呆拦截，存储格式 (`format`) 支持单表定制与市场级批量配置。
3. **统一切片读取 (`cq.data.read`)**：一个经典底层函数切片读取 K 线时序与板块事件数据，自动智能路由处理分支。
4. **统一探查 (`cq.data.list_tables` 等)**：开箱即用的本地已持久化数据表、格式、代码列表、时间范围与 Schema 查询。
5. **原生 Polars 高级性能**：基础返回类型均为 `polars.DataFrame`，原生支持内存投影、快速过滤与链式表达式处理。

---

## 2. API 概览与总表

```python
import cq.data
```

| API 分类 | 访问路径 / 函数 | 简要说明 |
| :--- | :--- | :--- |
| **OOP 便捷读取** | `cq.data.ashare.kline.get()` | 快捷读取 A 股个股 K 线 (默认 `freq="1d"`, `adj="raw"`) |
| | `cq.data.aetf.kline.get()` | 快捷读取场内基金与 ETF K 线 (支持 `freq="1m"`, 默认 `source="stockdb"`) |
| | `cq.data.aetf.adj_factor.get()` | 快捷读取场内基金与 ETF 独立复权因子 |
| | `cq.data.aindex.kline.get()` | 快捷读取 A 股指数 K 线 (默认 `freq="1d"`, 固定 `raw`) |
| | `cq.data.ashare.adj_factor.get()` | 快捷读取 A 股复权因子 |
| | `cq.data.ashare.concept.get()` | 快捷读取概念板块成分股 (支持 EastMoney / StockDB) |
| | `cq.data.ashare.industry.get()` | 快捷读取行业板块成分股 (支持 EastMoney / StockDB) |
| | `cq.data.ashare.dragon_tiger.get()` | 快捷读取龙虎榜统计数据 |
| | `cq.data.ashare.inst_trade.get()` | 快捷读取机构买卖每日统计数据 |
| **表级配置与自省** | `cq.data.ashare.kline.source` | 探查/设置具体表生效的数据源 (具备强校验，如 `= "tdx"`) |
| | `cq.data.ashare.kline.format` | 探查/设置具体表生效的存储格式 (如 `= "csv"`) |
| | `cq.data.ashare.kline.supported_sources` | 自省探查具体表支持的数据源列表 (如 `['baostock', 'stockdb', 'tdx']`) |
| | `cq.data.ashare.kline.supported_formats` | 自省探查支持的物理存储格式列表 (`['parquet', 'csv']`) |
| **数据切片与探查** | `cq.data.read()` | 统一切片读取金融数据（自动按 `table_id` 智能路由，支持自定义表） |
| | `cq.data.scan()` | 统一惰性扫描入口（返回未物化的 `pl.LazyFrame`，支持流式计算图拼接） |
| | `cq.data.read_matrix()` | 提取时间×标的对齐的 `MatrixData` 矩阵容器（支持 `float32`/`float64`、`C`/`F` 连续） |
| | `cq.data.read_events_as_matrix()` | 将稀疏事件表对齐投影到目标 `(dates, symbols)` 网格，支持按日与 `ffill` |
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
> **数据字典与字段速查**：各数据表支持的具体字段清单、数据类型定义及各数据源（StockDB / TDX / Baostock / EastMoney）特化列对照，请参阅专门的 [数据字典与 Schema 全量规范 (Schema Reference)](schema_reference.md)。

---

## 3. 全量 API 详尽参数与返回值说明

### 3.1 OOP 便捷访问层 API

#### 3.1.1 `cq.data.ashare.kline.get()`

读取 A 股个股 K 线数据。

```python
df = cq.data.ashare.kline.get(
    freq="1d",
    adj="raw",
    symbols=None,
    start_date=None,
    end_date=None,
    columns=None,
    source=None,
    format=None,
    factor_source=None
)
```

- **参数说明 (Args)**:
  - `freq` (`str`, 可选): K 线频率，默认 `"1d"`。支持 `"1d"` (日线), `"5m"` (5分钟线), `"1m"` (1分钟线)。
  - `adj` (`str`, 可选): 复权方式，默认 `"raw"` (不复权)。支持 `"raw"` (不复权) 与 `"adj"` (后复权)。
    - **默认 `"raw"` (零开销纯净直读)**：不产生任何因子表 IO 与内存 Join，以最快速度直读原始行情；
    - **显式 `"adj"` (双层优先级解析与严格防御)**：
      1. *第一优先级（静态表直读）*：优先尝试直读已同步的物理静态复权表（如 `ashare.kline.1d.adj.baostock`），若存在且非空则 0 因子 IO、0 内存 Join 极速返回；
      2. *第二优先级（动态向量化折算）*：若无静态表或本地未同步，自动降级为读取底层 raw K 线与复权因子表，按 `[symbol, date]` 向量化折算 `open`, `high`, `low`, `close` 价格列，具备完备的停牌保护、高频分钟线跨频对齐与历史短切片前向继承；
      3. *严格异常防御*：若本地未同步复权因子表或因子表为空，**立即抛出 `FileNotFoundError` / `ValueError` 强类型异常明确中断**，坚决杜绝隐式静默假复权（用不复权价格假冒复权价格）。
  - `symbols` (`str` 或 `List[str]`, 可选): 代码或代码列表 (例如 `"sh.600000"` 或 `["sh.600000", "sz.000001"]`)。为 `None` 时读取该表全量代码。
  - `start_date` (`str`, 可选): 起始日期，格式 `"YYYY-MM-DD"` (例如 `"2024-01-01"`)。
  - `end_date` (`str`, 可选): 结束日期，格式 `"YYYY-MM-DD"` (例如 `"2024-06-30"`)。
  - `columns` (`str` 或 `List[str]`, 可选): 选挑投影字段列表 (例如 `["timestamp", "close", "volume"]` 或 `"close"`)。
  - `source` (`str`, 可选): 显式指定 K 线数据源 (如 `"stockdb"`, `"baostock"`, `"tdx"`)。若未指定则使用当前表生效配置 (`cq.data.ashare.kline.source`)。
  - `format` (`str`, 可选): K 线存储格式 (如 `"parquet"`, `"csv"`, `"auto"`)。若未指定则使用当前表生效配置 (`cq.data.ashare.kline.format`)。
  - `factor_source` (`str`, 可选): 动态后复权时显式指定复权因子数据源（如 `"baostock"` 或 `"stockdb"`）。缺省为 `None`，按以下顺序自动解析：
    1. 优先匹配同源因子表（如 `source="baostock"` -> `ashare.adj_factor.baostock`）；
    2. 若 K 线源无因子表（如 `tdx`），优先选用本地已同步的同市场因子表；
    3. 否则回退至注册表中首个同市场因子表。
- **返回值 (Returns)**:
  - `pl.DataFrame`: 包含时间戳与 K 线指标的 Polars DataFrame。

---

#### 3.1.1b `cq.data.ashare.kline.get_matrix()` 与 `cq.data.aetf.kline.get_matrix()`

直接读取时间 × 标的对齐的 2D 数值矩阵容器（`MatrixData`），支持 `raw` 与 `adj` 动态后复权，免去手写透视表（pivot）与因子对齐逻辑。

```python
mat = cq.data.ashare.kline.get_matrix(
    fields=("open", "high", "low", "close", "volume"),
    freq="1d",
    adj="raw",
    symbols=None,
    start_date=None,
    end_date=None,
    dtype=np.float64,
    fill_value=float("nan"),
    order="C",
    source=None,
    format=None,
    factor_source=None,
)
```

- **参数说明 (Args)**:
  - `fields` (`str` 或 `Sequence[str]`, 可选): 提取的数值字段，默认 `("open", "high", "low", "close", "volume")`。
  - `freq` (`str`, 可选): K 线频率（`"1d"`, `"5m"`, `"1m"`），默认 `"1d"`。
  - `adj` (`str`, 可选): 复权模式（`"raw"` 或 `"adj"`），默认 `"raw"`。
  - `symbols` / `start_date` / `end_date` / `source` / `format` / `factor_source`: 与 `.get()` 完全一致。
  - `dtype` (`np.dtype`, 可选): 输出数组精度，默认 `np.float64`（支持 `np.float32` 节省 50% 内存）。
  - `fill_value` (`float`, 可选): 缺失值（如停牌/未上市日期）填充值，默认 `NaN`。
  - `order` (`"C"` | `"F"`, 可选): NumPy 内存布局（`"C"` 行主序或 `"F"` 列主序），默认 `"C"`。
- **返回值 (Returns)**:
  - `MatrixData`: 包含 `.dates` (`int64` ms 数组)、`.symbols` (`List[str]`)、`.fields` (`Dict[str, np.ndarray]`)，支持 `mat["close"]` 索引二维 `(T, N)` 数组及 `mat.to_numpy()` 导出三维 `(T, N, F)` 张量。

---

#### 3.1.2 `cq.data.aetf.kline.get()` 与 `cq.data.aetf.adj_factor.get()`

读取场内基金与 ETF K 线行情及独立复权因子（默认回退至 `"stockdb"` 数据源，完整覆盖 1/5 号段共 2,000+ 场内基金与 ETF）。

```python
# 读取场内 ETF 1分钟或日线行情
etf_df = cq.data.aetf.kline.get(
    freq="1m",
    adj="raw",
    symbols="sz.159919",
    start_date="2025-01-02",
    end_date="2025-01-02"
)

# 动态后复权读取
etf_adj_df = cq.data.aetf.kline.get(symbols="sz.159919", adj="adj")

# 独立复权因子直读
etf_factor_df = cq.data.aetf.adj_factor.get(symbols="sz.159919")
```

---

#### 3.1.3 `cq.data.aindex.kline.get()`

读取 A 股指数 K 线数据 (指数无复权，固定 `raw`)。

```python
df = cq.data.aindex.kline.get(
    freq="1d",
    symbols=None,
    start_date=None,
    end_date=None,
    columns=None,
    source=None,
    format=None
)
```

- **参数说明 (Args)**:
  - `freq` (`str`, 可选): K 线频率，默认 `"1d"`。
  - `symbols` (`str` 或 `List[str]`, 可选): 指数代码或代码列表 (例如 `"sh.000001"`)。
  - `start_date`, `end_date`, `columns`, `source`, `format`: 含义同上。
- **返回值 (Returns)**:
  - `pl.DataFrame`

---

#### 3.1.4 `cq.data.ashare.adj_factor.get()`

读取 A 股个股后复权因子数据。

```python
df = cq.data.ashare.adj_factor.get(
    symbols=None,
    start_date=None,
    end_date=None,
    columns=None,
    source=None,
    format=None
)
```

- **参数说明 (Args)**: 同上。
- **返回值 (Returns)**: `pl.DataFrame`

---

#### 3.1.5 `cq.data.ashare.concept.get()` / `industry.get()` / `dragon_tiger.get()` / `inst_trade.get()`

读取 A 股概念板块成分股、行业板块成分股、龙虎榜统计与机构交易数据。

```python
# 概念与行业板块支持按 board_code 定向过滤成分股 (如 BK0612 低空经济)
df_concept = cq.data.ashare.concept.get(board_code="BK0612")
df_industry = cq.data.ashare.industry.get(board_code="BK0420")

# 亦支持按个股反查其归属的全部板块
df_stock_concepts = cq.data.ashare.concept.get(symbols="sh.600000")

# 龙虎榜与机构交易明细
df_lhb = cq.data.ashare.dragon_tiger.get(symbols=None, start_date=None, end_date=None, columns=None)
df_inst = cq.data.ashare.inst_trade.get(symbols=None, start_date=None, end_date=None, columns=None)
```

- **参数说明 (Args)**:
  - `symbols`: 证券代码或代码列表 (如 `"sh.600000"`)
  - `board_code`: 板块代码 (如 `"BK0612"`)，用于精确定向过滤板块成分股 (仅概念与行业板块支持)
  - `start_date` / `end_date`: 起止日期 (`"YYYY-MM-DD"`)
  - `columns`: 字段投影清单
  - `source`: 指定数据源驱动 (如 `"eastmoney"`, `"stockdb"`)
  - `format`: 指定存储格式 (`"parquet"`, `"csv"`, `"auto"`)
- **返回值 (Returns)**: `pl.DataFrame`

---

#### 3.1.6 访问器属性与自省控制 (Table-Level Source & Format)

系统严格遵循**权责到表**的设计原则：
- **数据源 (`source`) 强绑定于具体表**：每张表独立自洽维护自身的数据源与支持列表，严禁通过市场级或全局级强塞通用 source，彻底杜绝跨表污染（例如 TDX 仅支持行情 K 线，绝不允许污染概念板块表）；
- **存储格式 (`format`) 严格收敛于具体表**：每张表独立自洽维护自身持久化存储格式（默认 `"parquet"`），支持独立切换，表与表之间绝对物理隔离；
- **防呆强类型校验**：赋值不支持的 `source` 或非法 `format` 时，立即抛出 `ValueError` 显式拦截，坚决杜绝运行期隐式错乱。

##### 1. 各访问器内置默认值对照表

| 访问器路径 | 说明 | 类别 | 默认数据源 (`source`) | 支持的数据源 (`supported_sources`) | 默认格式 (`format`) |
| :--- | :--- | :---: | :---: | :--- | :---: |
| `cq.data.ashare.kline` | A 股个股 K 线 | TS | `"baostock"` | `['baostock', 'stockdb', 'tdx']` | `"parquet"` |
| `cq.data.ashare.adj_factor` | A 股个股后复权因子 | Events | `"baostock"` | `['baostock', 'stockdb']` | `"parquet"` |
| `cq.data.ashare.concept` | 概念板块成分股 | Fields | `"eastmoney"` | `['eastmoney', 'stockdb']` | `"parquet"` |
| `cq.data.ashare.industry` | 行业板块成分股 | Fields | `"eastmoney"` | `['eastmoney', 'stockdb']` | `"parquet"` |
| `cq.data.ashare.dragon_tiger` | 龙虎榜每日统计 | Events | `"eastmoney"` | `['eastmoney']` | `"parquet"` |
| `cq.data.ashare.inst_trade` | 机构席位交易统计 | Events | `"eastmoney"` | `['eastmoney']` | `"parquet"` |
| `cq.data.aetf.kline` | 场内基金与 ETF K 线 | TS | `"stockdb"` | `['stockdb']` | `"parquet"` |
| `cq.data.aetf.adj_factor` | 场内基金独立复权因子 | Events | `"stockdb"` | `['stockdb']` | `"parquet"` |
| `cq.data.aindex.kline` | 大盘指数 K 线 | TS | `"baostock"` | `['baostock', 'tdx']` | `"parquet"` |

##### 2. 表级属性查询、修改与防呆校验示例

```python
# 1. 探查表级当前生效的数据源、存储格式与支持列表
print(cq.data.ashare.kline.source)            # 'baostock'
print(cq.data.ashare.kline.format)            # 'parquet'
print(cq.data.ashare.kline.supported_sources) # ['baostock', 'stockdb', 'tdx']
print(cq.data.ashare.kline.supported_formats) # ['parquet', 'csv']

# 2. 修改表级数据源与格式 (仅对当前表生效，绝对物理隔离)
cq.data.ashare.kline.source = "tdx"           # 切换 A 股 K 线为通达信
cq.data.ashare.kline.format = "csv"           # 切换存储格式为 csv
cq.data.ashare.concept.format                 # 概念板块仍保持独立的 'parquet'

# 3. 恢复默认设置
cq.data.ashare.kline.source = None            # 恢复内置默认源 ('baostock')
cq.data.ashare.kline.format = None            # 恢复内置默认格式 ('parquet')

# 4. 防呆强类型校验拦截 (如果给板块表赋不支持的 tdx，立即抛错)
cq.data.ashare.concept.source = "tdx"
# => 抛出 ValueError: Unsupported source 'tdx' for ashare.concept. Supported sources: ['eastmoney', 'stockdb']

# 5. REPL / Jupyter 友好自解释输出 (__repr__)
cq.data.ashare.kline
# => <TableAccessor table='ashare.kline', source='baostock', format='parquet', supported_sources=['baostock', 'stockdb', 'tdx']>

cq.data.ashare
# => <AShare tables=['kline', 'adj_factor', 'concept', 'industry', 'dragon_tiger', 'inst_trade']>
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
  - `start_date` (`str`, 可选): 起始日期 `"YYYY-MM-DD"`。
  - `end_date` (`str`, 可选): 结束日期 `"YYYY-MM-DD"`。
  - `columns` (`List[str]`, 可选): 选挑字段列表。
  - `format` (`str`, 可选): 指定存储格式，默认 `"auto"` (自动优先选择 Parquet)。若本地未找到元数据则抛出 `FileNotFoundError`。
- **返回值 (Returns)**:
  - `pl.DataFrame`

---

#### 3.2.1b `cq.data.scan()`、`cq.data.read_matrix()`、`cq.data.read_events_as_matrix()` 与复权矩阵引擎

面向向量化计算、因子研究与回测引擎的高性能惰性扫描与对齐矩阵接口（底层契约定义见 `cq.data.service.protocols` 与 `cq.data.service.models`）：

1. **`cq.data.scan(table_id, symbols=None, start_date=None, end_date=None, columns=None, format="auto")`**
   - 返回未物化的 `pl.LazyFrame`，可继续拼接 `.filter()` / `.with_columns()` 后流式 `.collect()`，实现零冗余内存占用的谓词下推。
2. **`cq.data.read_matrix(table_id, fields, symbols=None, start_date=None, end_date=None, dtype=np.float64, fill_value=np.nan, order="C", format="auto")`**
   - 基于 `np.searchsorted` 预分配直填返回 `MatrixData(dates, symbols, fields)`。
   - **参数**：`fields` (`str | Sequence[str]`) 必填；`dtype` (`np.float64` / `np.float32`)；`fill_value`（缺失槽位默认值）；`order` (`"C"` 行主序 / `"F"` 列主序)。
3. **`cq.data.read_events_as_matrix(table_id, fields, dates, symbols, align_by="exact", ffill=False, fill_value=np.nan, dtype=np.float64, order="C", format="auto")`**
   - 将稀疏事件表（如 `ashare.adj_factor.baostock`）投影对齐到目标 `(dates, symbols)` 网格。
   - **参数**：`dates` (`np.ndarray[int64]`, ms)；`symbols` (`Sequence[str]`)；`align_by`（`"exact"` 精确毫秒匹配，`"day"` 按 `+08:00` 自然日桶对齐，适用于日频因子映射到 1m/5m 行情）；`ffill`（是否沿时间轴前向填充）。
4. **`cq.data.DataAdjuster` 与 `cq.data.AdjustmentFactors`**
   - `DataAdjuster.adjust(df_kline, df_factor, price_cols=...)`：对 Polars DataFrame 执行后复权折算。
   - `DataAdjuster.load_factors(dates, symbols, factor_table_id, field="back_adj_factor", dtype=np.float64, order="C", format="auto")`：加载并压缩为日频 `AdjustmentFactors`（自动清洗 `<=0` 异常因子并保底 `1.0`；因子表缺失或为 0 行时显式抛出 `FileNotFoundError` / `ValueError`）。
   - `factors.apply(matrix, price_cols=("open", "high", "low", "close"), inplace=False)`：将日频因子高效广播应用于 `1d`/`5m`/`1m` `MatrixData`。
   - `DataAdjuster.resolve_matrix(market, kline_source=None, freq="1d", domain="kline", factor_table_id=None, fields=..., adj="raw", ...)`：全程基于结构化维度（`ProviderManager` 或本地 `MetadataReader`）定位表并执行静态优先/动态复权矩阵读取。

```python
import numpy as np
import cq.data

# 1. 惰性扫描：返回未物化的 pl.LazyFrame，可拼接表达式后流式收集
lf = cq.data.scan(
    "ashare.kline.1d.raw.baostock",
    symbols=["sh.600000"],
    columns=["symbol", "timestamp", "close"],
)

# 2. 提取时间×标的对齐的 2D 数值矩阵 (MatrixData)
m_raw = cq.data.read_matrix(
    "ashare.kline.1d.raw.baostock",
    fields=["open", "high", "low", "close", "volume"],
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    dtype=np.float64,
    order="C",
)
close_2d = m_raw["close"]          # shape: (T, N)
tensor_3d = m_raw.to_numpy()       # shape: (T, N, F)

# 3. 将稀疏事件表投影对齐到目标 (dates, symbols) 网格
m_ev = cq.data.read_events_as_matrix(
    "ashare.adj_factor.baostock",
    fields="back_adj_factor",
    dates=m_raw.dates,
    symbols=m_raw.symbols,
    align_by="day",
    ffill=True,
    fill_value=1.0,
)

# 4. OOP 矩阵快捷读取与日频复权因子复用 (1d/5m/1m 通用)
m_adj = cq.data.ashare.kline.get_matrix(freq="1m", adj="adj", symbols="sh.600000", source="tdx")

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
    attrs=None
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
  - `data_dir` (`str` 或 `Path`, 可选): 自定义存储根目录（默认使用 `settings.data_dir`）。
  - `attrs` (`Dict[str, Any]`, 可选): 结构化数据集属性字典（如 `{"market": "us", "domain": "kline", "freq": "1d", "adj": "raw"}`），将持久化写入 `metadata.json["attrs"]`。若未指定且 `table_id` 已在 `ProviderManager` 注册，则自动继承其 `TableSpec.attrs`。

- **返回值 (Returns)**:
  - `Dict[str, Any]`: 包含 `table_id`, `category`, `formats`, `rows_written`, `status` 等信息的执行结果字典。

---

#### 3.2.3 `cq.data.register_provider()`

动态注册外部自定义数据源 Provider 驱动，将其无缝接入 `cq.data.sync()` 调度流水线。支持**类装饰器**与**普通函数调用**两种写法。

**写法 1：类装饰器模式（推荐，即插即用）**

```python
import cq.data
from cq.data.provider.base import BaseProvider

@cq.data.register_provider("my_source", name="我的数据源", description="自定义行情与板块数据源")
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
  - `register_table`:
    - `table` (`str`, 必填): 表前缀或完整表名（若未以 `.{source}` 结尾将自动补全）。
    - `category` (`str`, 可选): `"timeseries"`、`"events"` 或 `"fields"`，默认 `"timeseries"`。
    - `sort_keys` (`Sequence[str]`, 可选): 排序主键列（默认 `("timestamp", "symbol")`）。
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
  - `start_date` (`str`, 可选): 起始日期 `"YYYY-MM-DD"`。
  - `end_date` (`str`, 可选): 结束日期 `"YYYY-MM-DD"`。
  - `force_refresh` (`bool`, 可选): 是否强制全量覆盖刷新水位线，默认 `False`。
  - `batch_size` (`int`, 可选): 批处理聚合长度，默认 `None`（由引擎默认设为 `100`）。
  - `symbol_limit` (`int`, 可选): 限制抓取证券数量 (常用于冒烟测试)。
  - `partition` (`str`, 可选): Parquet 分区策略 (`"year"`, `"month"`, `"auto"`)；增量同步默认继承既有分区。
  - `provider_kwargs` (`dict`, 可选): 传递给底层 Provider 的专属选项。
- **返回值 (Returns)**:
  - 同步结果说明对象/状态。

---

#### 3.3.2 `cq.data.configure()`

显式从指定 YAML 配置文件装载全局 Settings 参数。

```python
cq.data.configure("./config/offline.yaml")
```

- **配置文件格式参考 ([offline.yaml.sample](file:///d:/Quant/carrotquant-data/config/offline.yaml.sample))**:
  ```yaml
  offline:
    root: "."
    storage:
      dir: "data/offline"
    log:
      dir: "logs/offline"
      level: "INFO"
  ```

- **参数说明 (Args)**:
  - `config_path` (`str` 或 `Path`, 必填): YAML 配置文件路径。
- **返回值 (Returns)**:
  - `Settings`: 更新后的全局 Settings 单例对象。

---

#### 3.3.3 `cq.data.settings`

全局 Settings 单例实例对象，提供程序化属性访问与修改。

```python
# 1. 动态查看属性
print(cq.data.settings.data_dir)
print(cq.data.settings.log_level)

# 2. 动态修改属性
cq.data.settings.data_dir = "/path/to/my_data"
cq.data.settings.log_level = "DEBUG"
```

- **常用属性 (Attributes)**:
  - `data_dir` (`str`): 本地持久化数据存储根目录 (默认 `"data/offline"`)。
  - `log_dir` (`str`): 日志存放目录 (默认 `"logs/offline"`)。
  - `log_level` (`str`): 控制台与文件日志输出级别 (默认 `"INFO"`)。
  - `mounts` (`list[str]`): 只读挂载的外部标准化数据根目录列表。
  - `plugins` (`list[str]`): 动态加载的外部 Provider 插件模块/文件路径列表。
  - `providers` (`dict[str, dict]`): 各数据源驱动连接、限流与重试参数配置字典。

- **本地 `.env` 与环境变量支持**:
  系统初始化时仅读取 `CQDATA_OFFLINE_CONFIG` 定位配置文件，并在当前目录存在 `.env` 时加载环境变量供 YAML `${VAR:-default}` 插值使用：
  ```bash
  # .env
  CQDATA_OFFLINE_CONFIG=D:/Quant/config/offline.yaml
  ```

---


## 4. 常见场景使用示例

### 4.1 策略开发快捷读取数据 (使用 OOP 层)

```python
import cq.data

# 读取 A 股日线数据
df_kline = cq.data.ashare.kline.get(
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01",
    end_date="2024-06-30",
    columns=["timestamp", "datetime", "symbol", "close", "volume"]
)
print(df_kline)

# 读取概念板块成分股 (支持 board_code 定向过滤或全量读取)
df_concept = cq.data.ashare.concept.get(board_code="BK0612")
print(df_concept)
```

### 4.2 转换为 Pandas DataFrame

由于 SDK 返回的标准类型均为 Polars DataFrame，如需在传统 Pandas 策略中使用，可直接调用 `.to_pandas()`：

```python
import cq.data

df_pandas = cq.data.ashare.kline.get(symbols="sh.600000").to_pandas()
print(type(df_pandas))  # <class 'pandas.core.frame.DataFrame'>
```

---

## 5. 异常处理与报错规约

SDK 中的读取、探查与配置操作均遵循标准的 Python 异常体系：

- **`ValueError`**: 输入了非法的参数组合或拼装出了底层驱动不支持的表 ID（例如试图用通达信驱动读取后复权数据 `ashare.kline.1d.adj.tdx`）。
- **`FileNotFoundError`**: 指定的数据表在本地物理存储中不存在，或调用的 `cq.data.configure("not_exist.yaml")` 路径无效。
- **数据源退市股票特性**: 通达信 `tdx` 驱动的 `online` (TCP 在线) 模式因云端 API 限制仅覆盖在交易股票；若需拉取或研究已退市股票历史数据，建议使用 Baostock 驱动（`source="baostock"`）或通达信 `local` 离线模式（`mode="local"`）。
