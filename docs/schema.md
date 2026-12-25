# CarrotQuant.Data 全量数据表字典与 Schema 规范

> **导航**：[Wiki 首页](README.md) | [Config 配置规范](config.md) | [CLI 命令行指南](cli.md) | [Python SDK 指南](sdk.md) | [REST API 指南](rest_api.md) | **Schema 与数据结构** | [Web 终端指南](web.md) | [Living 实时服务](living.md)

本文档为 `CarrotQuant.Data` (`cqdata`) 的全局数据字典与字段权威定义。
供 Python SDK (`cq.data.timeseries`, `cq.data.events`, `cq.data.fields`, `cq.data.read`)、RESTful API (`/api/v1/{timeseries,events,fields}` 与 `/api/v1/tables/{table_id}/data`) 以及前端数据面板查阅字段定义、数据类型及各数据源（StockDB / TDX / Baostock / EastMoney / QMT / Yahoo / FRED）特化差异。

---

## 1. 全量 41 个内置数据表总览索引 (Master Index)

| 数据表 ID (`table_id`) | 数据表名称 | 类别 (`category`) | 数据源 | 频率与复权 | 物理分区策略 (Parquet / CSV) |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `ashare.kline.1d.raw.baostock` | Baostock A股个股日线 (不复权) | `timeseries` | Baostock | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.1d.adj.baostock` | Baostock A股个股日线 (后复权) | `timeseries` | Baostock | 1d, adj | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.5m.raw.baostock` | Baostock A股个股 5 分钟线 (不复权) | `timeseries` | Baostock | 5m, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.5m.adj.baostock` | Baostock A股个股 5 分钟线 (后复权) | `timeseries` | Baostock | 5m, adj | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `aindex.kline.1d.raw.baostock` | Baostock 大盘指数日线 (不复权) | `timeseries` | Baostock | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.adj_factor.baostock` | Baostock A股后复权因子表 | `events` | Baostock | 事件驱动 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.basic.baostock` | Baostock A股标的基础信息（含退市） | `fields` | Baostock | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `aindex.basic.baostock` | Baostock 指数标的基础信息 | `fields` | Baostock | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `ashare.kline.1d.raw.tdx` | 通达信 A股个股日线 (不复权) | `timeseries` | TDX | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.5m.raw.tdx` | 通达信 A股个股 5 分钟线 (不复权) | `timeseries` | TDX | 5m, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.1m.raw.tdx` | 通达信 A股个股 1 分钟线 (不复权) | `timeseries` | TDX | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `aindex.kline.1d.raw.tdx` | 通达信 大盘指数日线 (不复权) | `timeseries` | TDX | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `aindex.kline.5m.raw.tdx` | 通达信 大盘指数 5 分钟线 (不复权) | `timeseries` | TDX | 5m, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `aindex.kline.1m.raw.tdx` | 通达信 大盘指数 1 分钟线 (不复权) | `timeseries` | TDX | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `ashare.concept.eastmoney` | 东方财富 概念板块与成分股映射 | `fields` | EastMoney | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `ashare.industry.eastmoney` | 东方财富 行业板块与成分股映射 | `fields` | EastMoney | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `ashare.dragon_tiger.eastmoney` | 东方财富 龙虎榜每日明细统计 | `events` | EastMoney | 按日事件 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.inst_trade.eastmoney` | 东方财富 机构席位交易每日统计 | `events` | EastMoney | 按日事件 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.kline.1d.raw.stockdb` | StockDB A股个股日线全截面多因子 | `timeseries` | StockDB | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.1m.raw.stockdb` | StockDB A股个股 1 分钟线 (不复权) | `timeseries` | StockDB | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `ashare.adj_factor.stockdb` | StockDB A股个股除权除息复权因子 | `events` | StockDB | 事件驱动 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.concept.stockdb` | StockDB 同花顺概念板块成分股平铺表 | `fields` | StockDB | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `ashare.industry.stockdb` | StockDB 申万一/二/三级行业成分股平铺表 | `fields` | StockDB | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `aetf.kline.1d.raw.stockdb` | StockDB 场内 ETF/上市基金日线 | `timeseries` | StockDB | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `aetf.kline.1m.raw.stockdb` | StockDB 场内 ETF/上市基金 1 分钟线 | `timeseries` | StockDB | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `aetf.adj_factor.stockdb` | StockDB 场内 ETF 独立除权分红因子表 | `events` | StockDB | 事件驱动 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.kline.1d.raw.qmt` | QMT A股个股日线 (不复权) | `timeseries` | QMT | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `ashare.kline.1m.raw.qmt` | QMT A股个股 1 分钟线 (不复权) | `timeseries` | QMT | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `ashare.tick.raw.qmt` | QMT A股个股 L1 Tick 快照 (滚动近 1 月，含五档) | `timeseries` | QMT | tick, raw | `year=YYYY/month=MM/day=DD/data.parquet` (默认按日分区) |
| `aindex.kline.1d.raw.qmt` | QMT 指数日线 (不复权) | `timeseries` | QMT | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `aindex.kline.1m.raw.qmt` | QMT 指数 1 分钟线 (不复权) | `timeseries` | QMT | 1m, raw | `year=YYYY/month=MM/data.parquet` (1m 推荐月度) |
| `aindex.tick.raw.qmt` | QMT 指数 L1 Tick 快照 (滚动近 1 月，无五档) | `timeseries` | QMT | tick, raw | `year=YYYY/month=MM/day=DD/data.parquet` (默认按日分区) |
| `ashare.adj_factor.qmt` | QMT A股个股累计后复权因子 (`cumprod(dr)`) | `events` | QMT | 事件驱动 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.xdxr.qmt` | QMT A股个股原始除权除息明细 (10 列) | `events` | QMT | 事件驱动 | `year=YYYY/data.{parquet\|csv}` |
| `ashare.sector.qmt` | QMT 独立板块与成分股映射 | `fields` | QMT | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `ashare.basic.qmt` | QMT A股标的基础信息（名称/上市日/股本/参数） | `fields` | QMT | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `aindex.basic.qmt` | QMT 指数标的基础信息（名称/上市日/参数） | `fields` | QMT | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `usindex.kline.1d.raw.yahoo` | Yahoo 美股核心指数、VIX 与美元指数日线 | `timeseries` | Yahoo | 1d, raw | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `usindex.basic.yahoo` | Yahoo 美股核心指数清单与代码映射 | `fields` | Yahoo | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |
| `usrate.1d.fred` | FRED 美国全期限利率日线 (美债名义/TIPS/政策利率, %) | `timeseries` | FRED | 1d | `year=YYYY/data.parquet` / `year=YYYY/{symbol}.csv` |
| `usrate.basic.fred` | FRED 美国利率序列元数据清单 | `fields` | FRED | 非时变截面 | `data.{parquet\|csv}` 平铺单表 |

---

## 2. 核心设计规范与通用字段基准

### 2.1 命名与类型标准化原则
所有数据源在落盘和对外暴露前，已由数据清洗层（`DataCleaner`）强制完成归一化：
1. **代码标准化 (`symbol`)**：统一带市场小写前缀（如 `sh.600000`, `sz.000001`, `bj.830000`）。
2. **核心双时间轴 (`timestamp`, `datetime`)**：
   - `timestamp` (`pl.Int64`)：UTC 毫秒时间戳，物理时序主键与排序列（所有 Hive `year=/month=/day=` 分区目录亦统一按 UTC 0 划分）。
   - `datetime` (`pl.String`)：带本地时区偏移的 ISO 8601 标准时间字符串（如 `2024-01-03T15:00:00.000+08:00`），偏移由表级 `metadata.json["timezone"]` 决定并在 DST 切换日自动随日期调整（如 `-05:00` / `-04:00`）。
   - **全表入库时间锚点速查（SSOT）**：

     | 表类别 | 市场时区 (`timezone`) | 本地挂钟锚点 | 对应 UTC (`Z`) | 说明 |
     | :--- | :--- | :--- | :--- | :--- |
     | A 股日线 (`ashare`/`aindex`/`aetf` `.kline.1d.*`，含 `.living`) | `Asia/Shanghai` | `15:00:00.000+08:00` | `07:00:00Z` | 覆盖 Baostock / TDX / QMT / StockDB 收盘 |
     | A 股复权 / 除权事件 (`adj_factor` / `xdxr`，含 `.living`) | `Asia/Shanghai` | `15:00:00.000+08:00` | `07:00:00Z` | 复权引擎按本地自然日生效，QMT 离线与 Living 共享 `compute_qmt_divid_rows` |
     | 分钟线 / Tick (`1m` / `5m` / `tick` / `snapshot.living`) | `Asia/Shanghai` | 真实 Bar / 快照时刻 | 对应 UTC | 原样转 UTC，不做日线偏移 |
     | 龙虎榜 / 机构交易 (`dragon_tiger` / `inst_trade`，含 `.living`) | `Asia/Shanghai` | `18:00:00.000+08:00` | `10:00:00Z` | 盘后保守发布时刻；日线 `open` 配 `align_by="day"`，分钟线配 `align_by="asof"` |
     | 美股指数日线 (`usindex.kline.1d.raw.yahoo`) | `America/New_York` | `17:00:00.000` (EDT/EST) | EDT `21:00:00Z` / EST `22:00:00Z` | 统一保守覆盖股指 `16:00`、`VIX` `16:15`、`DXY` `17:00` ET，零人为 `NaN` |
     | 美国利率 (`usrate.1d.fred`) | `America/New_York` | `00:00:00.000` (EDT/EST) | EDT `04:00:00Z` / EST `05:00:00Z` | **观测归属日（非真实发布时间）**，须按序列自行推断滞后（见 10 节） |
     | 静态维表 (`*.basic.*` / `concept` / `industry` / `sector`) | 视表而定 | 无时间轴 | 无 | 截面/映射表，不含 `timestamp` |

3. **价格与量能物理量纲规范**：价格保留 2~4 位小数，金额统一以人民币“元”为单位，成交量统一以“股”为单位。

---

## 3. K 线时序数据表 (TimeSeries Tables)

### 3.1 跨数据源通用基准字段 (Baseline)
无论底层数据源使用 **StockDB**、**通达信 (TDX)**、**Baostock**、**QMT** 还是 **Yahoo**，以下 9 个基础字段保证 **同名、同类型、100% 存在**：

| 字段名 | Polars / Arrow 类型 | REST JSON 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- | :--- |
| **`symbol`** | `pl.String` | `string` | 证券代码（含市场小写前缀） | `"sh.600000"` |
| **`datetime`** | `pl.String` | `string` | ISO 8601 带时区标准时间 | `"2024-01-03T15:00:00.000+08:00"` |
| **`timestamp`** | `pl.Int64` | `number` | UTC 毫秒时间戳 | `1704265200000` |
| **`open`** | `pl.Float64` | `number` | 开盘价 (元) | `6.82` |
| **`high`** | `pl.Float64` | `number` | 最高价 (元) | `6.95` |
| **`low`** | `pl.Float64` | `number` | 最低价 (元) | `6.80` |
| **`close`** | `pl.Float64` | `number` | 收盘价 (元) | `6.90` |
| **`volume`** | `pl.Float64` | `number` | 成交量 (股) | `35284000.0` |
| **`amount`** | `pl.Float64` | `number` | 成交额 (元) | `242681500.0` |

---

### 3.2 数据源附加扩展字段 (Extended Fields by Source)

通用 K 线数据源默认均包含 3.1 节中的 9 个标准基础字段。若使用具备衍生数据能力的特定数据源，将在基准字段之上额外提供如下扩展列：

#### 3.2.1 Baostock 日线附加扩展字段 (`ashare.kline.1d.*.baostock`)
除通用基准字段外，Baostock 日线表额外包含以下 9 个基本面与行情衍生字段：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `preclose` | `pl.Float64` | 前收盘价 (元) | `6.85` |
| `change_pct` | `pl.Float64` | 当日涨跌幅（百分比，如 `1.5` 代表 `+1.5%`） | `0.73` |
| `turnover_rate` | `pl.Float64` | 换手率（百分比，如 `0.85` 代表 `0.85%`） | `0.42` |
| `trade_status` | `pl.String` | 交易状态（`"1"`: 正常交易, `"0"`: 停牌） | `"1"` |
| `is_st` | `pl.Boolean` | 是否 ST 风险警示标的（`true`: 是, `false`: 否） | `false` |
| `pe_ttm` | `pl.Float64` | 滚动市盈率 (TTM) | `12.45` |
| `pb_mrq` | `pl.Float64` | 市净率 (MRQ) | `1.15` |
| `ps_ttm` | `pl.Float64` | 市销率 (TTM) | `2.31` |
| `pcf_ncf_ttm` | `pl.Float64` | 市现率 (TTM) | `8.92` |

#### 3.2.2 StockDB 日线全截面多因子扩展字段 (`ashare.kline.1d.raw.stockdb`)
除通用基准字段外，StockDB 日线表额外提供丰富的截面基本面、市值与量价多因子（已剔除混淆前复权的 `pre_close` 脏列，规范列名与 Baostock 统一）：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `change_pct` | `pl.Float64` | 当日涨跌幅（百分比，`1.5` 代表 `+1.5%`） | `0.73` |
| `turnover_rate` | `pl.Float64` | 当日换手率（百分比，`0.85` 代表 `0.85%`） | `0.42` |
| `amplitude` | `pl.Float64` | 当日振幅（百分比，`2.1` 代表 `2.1%`） | `1.52` |
| `vol_ratio` | `pl.Float64` | 量比 | `1.16` |
| `pe_ttm` | `pl.Float64` | 滚动市盈率 (TTM) | `12.45` |
| `pb` | `pl.Float64` | 市净率 | `1.15` |
| `total_mv` | `pl.Float64` | 总市值 (元) | `293520000000.0` |
| `float_mv` | `pl.Float64` | 流通市值 (元) | `293520000000.0` |
| `total_share` | `pl.Float64` | 总股本 (股) | `29352000000.0` |
| `float_share` | `pl.Float64` | 流通股本 (股) | `29352000000.0` |
| `is_st` | `pl.Boolean` | 是否 ST 风险警示（`true`: 是, `false`: 否） | `false` |

#### 3.2.3 QMT 多周期 K 线附加扩展字段 (`*.kline.*.raw.qmt`)
除 3.1 节通用 9 列基准字段（`volume` 已由手换算为股，`1d` 已对齐至收盘 `15:00:00+08:00`）外，QMT K 线额外提供：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `preclose` | `pl.Float64` | 前收盘价 (元) | `10.32` |
| `suspend_flag` | `pl.Int64` | 停牌标记（`0`: 正常交易，`1`: 停牌） | `0` |

#### 3.2.4 QMT 历史 L1 Tick 快照 (`ashare.tick.raw.qmt` / `aindex.tick.raw.qmt`)
强制按交易日单日切片拉取、默认按日分区（`year=YYYY/month=MM/day=DD/data.parquet`），包含集合竞价与盘后帧原样落盘；`volume` 与五档盘口量均已由手换算为股。

- **`ashare.tick.raw.qmt`（34 列）**：对齐 `AShareSnapshotFrame` 基础量价与五档深度（`symbol`, `datetime`, `timestamp`, `price`, `open`, `high`, `low`, `close`, `preclose`, `volume`, `amount`, `bid1..5`, `bid_vol1..5`, `ask1..5`, `ask_vol1..5`），额外保留以下 3 个 QMT 专属扩展列；
- **`aindex.tick.raw.qmt`（13 列）**：对齐 `AIndexSnapshotFrame`（无五档）+ `transaction_num`、`stock_status`（指数实测 `openInt` 全为 `0`，不落盘 `trade_phase`）；
- **与 Living `ashare.snapshot.living` 的边界**：Living 实时快照为多源共享通用帧模型，不包含下方 QMT 专属列，以避免专有字段污染通用抽象。

| 字段名 | 类型 | 原始字段 | 适用表 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `transaction_num` | `pl.Int64` | `transactionNum` | 个股 / 指数 | 当日累计成交笔数（个股有真实值，指数实测通常为 `0`） |
| `stock_status` | `pl.Int64` | `stockStatus` | 个股 / 指数 | QMT 原始市场状态码（正常交易日历史回溯实测通常为 `0`，保留以兼容特殊停牌/熔断或新版填充） |
| `trade_phase` | `pl.Int64` | `openInt` | 仅个股 | **大 QMT A 股交易阶段状态码**（QMT 原始字段 `openInt` 原属期货持仓量，大 QMT 在 A 股历史 L1 Tick 中将其复用为交易阶段枚举，本系统统一映射为 `trade_phase`，实测含义见下表） |

**`trade_phase` 实测常见枚举值（国金大 QMT，沪深 A 股正常交易日实测）**：

| `trade_phase` 值 | 对应交易阶段 | 实测出现时段（`Asia/Shanghai`） | 备注 |
| :---: | :--- | :--- | :--- |
| `12` | 开盘集合竞价 | `09:15:00 ~ 09:24:57` | 沪深一致 |
| `13` | 连续竞价（正常交易） | `09:30:00 ~ 14:56:57` | 上交所于 `09:25:00` 集合竞价撮合完成即切换为 `13` |
| `14` | 休市 / 休盘间隔 | `09:25:00`、`11:30:00` | 深交所实测在 `09:25`（集合竞价结束至开盘前）与 `11:30`（午间休市）出现 |
| `18` | 收盘集合竞价 | `14:57:00 ~ 14:59:57` | 沪深一致 |
| `15` | 闭市 | `15:00:00`（及盘后闭市快照） | 正常交易收盘 |
| `22` | 盘后固定价格交易 / 盘后定价交易 | `15:05:00 ~ 15:29:15` | 科创板/创业板/主板盘后申报或定价帧 |
| `23` | 盘后交易闭市 | `15:30:00` | 盘后时段结束 |

> **QMT 复权与除权表 (`ashare.adj_factor.qmt` / `ashare.xdxr.qmt`)**：`ashare.adj_factor.qmt` 为标准 4 列（`symbol`, `datetime`, `timestamp`, `back_adj_factor`，按 `timestamp` 升序自动 `cumprod(dr)`，可直接驱动 `DataAdjuster`）；`ashare.xdxr.qmt` 保留 QMT 原始 10 列（`symbol`, `datetime`, `timestamp`, `interest`, `stock_bonus`, `stock_gift`, `allot_num`, `allot_price`, `gugai`, `dr`）。
>
> **QMT 独立板块表 (`ashare.sector.qmt`)**：`category="fields"`，包含 `sector_path` (`pl.String`)、`sector_name` (`pl.String`)、`symbol` (`pl.String`) 三列，与东财 `ashare.industry` / `ashare.concept` 物理隔离，自动过滤 `我的`/`持仓板块`/`扩展数据`/`过期合约`。

*(注：通达信 TDX 等纯行情数据源仅包含 3.1 节的标准基准字段。)*

---

### 3.3 分钟级高频 K 线 (`ashare.kline.1m.*`, `aetf.kline.1m.*`, `ashare.kline.5m.*`, `aindex.kline.1m.*`, `aindex.kline.5m.*`)
包含字段：`symbol`, `datetime`, `timestamp`, `open`, `high`, `low`, `close`, `volume`, `amount`。

---

## 4. 复权因子事件表 (`ashare.adj_factor.*` / `aetf.adj_factor.*`)

记录个股或 ETF 历史除权除息与分红送转事件的后复权因子序列（A 股个股与场内 ETF 物理隔离存储）：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| **`symbol`** | `pl.String` | 证券代码 | `"sh.600000"` / `"sz.159919"` |
| **`date`** | `pl.String` | 除权除息生效日期 (`YYYY-MM-DD`) | `"2024-07-18"` |
| **`back_adj_factor`** | `pl.Float64` | **后复权因子** (上市首日为 1.0，每次除权累乘) | `12.38` |
| **`datetime`** | `pl.String` | 标准时间字符串 | `"2024-07-18T15:00:00.000+08:00"` |
| **`timestamp`** | `pl.Int64` | 毫秒时间戳 | `1721286000000` |

### 4.1 各字段复权折算原则 (Adjustment Principles)
* **参与复权的 5 大价格列**：`open`, `high`, `low`, `close`, `preclose`
  - 后复权 (adj)：$Price_{adj} = Price_{raw} \times back\_adj\_factor$
  - （注：系统物理层面彻底禁止不可控且历史会漂移的前复权）
* **严禁复权的列**：`amount` (真实成交额), `volume` (真实成交量), `turnover_rate` (换手率), `change_pct` (涨跌幅), 估值指标及交易状态标记。

---

## 5. 东方财富特色事件数据表 (EastMoney Event Tables)

### 5.1 龙虎榜每日统计 (`ashare.dragon_tiger.eastmoney`)

| 字段名 | 类型 | 说明 |
| :--- | :--- | :--- |
| `symbol` | `pl.String` | 股票代码 |
| `stock_name` | `pl.String` | 股票简称 |
| `trade_date` / `date` | `pl.String` | 上榜交易日期 (`YYYY-MM-DD`) |
| `close_price` | `pl.Float64` | 当日收盘价 (元) |
| `change_rate` | `pl.Float64` | 当日涨跌幅 (%) |
| `net_amount` | `pl.Float64` | 龙虎榜买卖净差额 (元) |
| `buy_amount` | `pl.Float64` | 龙虎榜买入总额 (元) |
| `sell_amount` | `pl.Float64` | 龙虎榜卖出总额 (元) |
| `deal_amount` | `pl.Float64` | 龙虎榜席位成交总额 (元) |
| `market_amount` | `pl.Float64` | 当日该股市场总成交额 (元) |
| `deal_net_ratio` | `pl.Float64` | 龙虎榜净买额占总成交额比 (%) |
| `deal_amount_ratio` | `pl.Float64` | 龙虎榜总成交占总成交额比 (%) |
| `turnover_rate` | `pl.Float64` | 当日换手率 (%) |
| `float_market_cap` | `pl.Float64` | 当日实际流通市值 (元) |
| `explain` / `explanation` | `pl.String` | 上榜原因与席位解读（如“日涨幅偏离值达到7%的前五只证券”） |
| `day1_change_rate` | `pl.Float64` | 上榜后 1 日后验涨跌幅 (%) |
| `day2_change_rate` | `pl.Float64` | 上榜后 2 日后验涨跌幅 (%) |
| `day5_change_rate` | `pl.Float64` | 上榜后 5 日后验涨跌幅 (%) |
| `day10_change_rate` | `pl.Float64` | 上榜后 10 日后验涨跌幅 (%) |
| `datetime` / `timestamp` | - | 标准时间轴（盘后保守对齐至当日 `18:00:00.000+08:00`；日线 `open` 撮合请配 `align_by="day"`，分钟线请配 `align_by="asof"`） |

---

### 5.2 机构交易每日统计 (`ashare.inst_trade.eastmoney`)

| 字段名 | 类型 | 说明 |
| :--- | :--- | :--- |
| `symbol` | `pl.String` | 股票代码 |
| `stock_name` | `pl.String` | 股票简称 |
| `close_price` | `pl.Float64` | 当日收盘价 (元) |
| `change_rate` | `pl.Float64` | 当日涨跌幅 (%) |
| `buy_times` | `pl.Int64` | 买方机构席位数 |
| `sell_times` | `pl.Int64` | 卖方机构席位数 |
| `buy_amount` | `pl.Float64` | 机构席位买入总额 (元) |
| `sell_amount` | `pl.Float64` | 机构席位卖出总额 (元) |
| `net_buy_amount` | `pl.Float64` | 机构席位净买入额 (元) |
| `market_amount` | `pl.Float64` | 市场总成交额 (元) |
| `ratio` | `pl.Float64` | 机构买卖总额占市场总成交比 (%) |
| `turnover_rate` | `pl.Float64` | 当日换手率 (%) |
| `float_market_cap` | `pl.Float64` | 当日流通市值 (元) |
| `explanation` | `pl.String` | 上榜原因说明 |
| `datetime` / `timestamp` | - | 标准时间轴（盘后保守对齐至当日 `18:00:00.000+08:00`；日线 `open` 撮合请配 `align_by="day"`，分钟线请配 `align_by="asof"`） |

---

### 5.3 东方财富概念与行业板块成分股 (`ashare.concept.eastmoney` / `ashare.industry.eastmoney`)

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `board_code` | `pl.String` | 板块唯一代码 | `"BK0612"` |
| `board_name` | `pl.String` | 板块名称 | `"低空经济"` |
| `symbol` | `pl.String` | 成分股代码 | `"sh.600000"` |
| `stock_name` | `pl.String` | 成分股简称 | `"浦发银行"` |
| `datetime` / `timestamp` | - | 标准时间轴 | - |

---

## 6. StockDB 概念与行业板块平铺表 (`ashare.concept.stockdb` / `ashare.industry.stockdb`)

提供高效二维平铺映射，直接支持向量化快速 Filter 与 GroupBy：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `board_code` | `pl.String` | 板块代码（带 `.TI` / `.SL` 标识） | `"309265.TI"` / `"801170.SL"` |
| `board_name` | `pl.String` | 板块名称 | `"低空经济"` / `"交通运输"` |
| `category` | `pl.String` | 板块分类 | `"概念"` / `"申万一级"` / `"申万二级"` / `"申万三级"` |
| `symbol` | `pl.String` | 成分股代码 | `"sz.000061"` |

---

## 7. 指数时序数据表 (AIndex TimeSeries Tables)

涵盖大盘基准与核心指数（固定 `raw` 不复权）：
- `aindex.kline.1d.raw.baostock` (Baostock 指数日线)
- `aindex.kline.1d.raw.tdx`, `aindex.kline.5m.raw.tdx`, `aindex.kline.1m.raw.tdx` (通达信指数多周期)
- `aindex.kline.1d.raw.qmt`, `aindex.kline.1m.raw.qmt`, `aindex.tick.raw.qmt` (QMT 指数日线、1 分钟线与 L1 Tick 快照；K 线遵循 3.2.3 节扩展字段规范，Tick 不含五档盘口)
- Baostock 指数日线包含字段：`symbol`, `datetime`, `timestamp`, `open`, `high`, `low`, `close`, `volume`, `amount`, `turnover_rate`, `change_pct`（QMT / TDX 字段以 3.1 / 3.2.3 节为准）。

---

## 8. 场内基金与 ETF 数据表 (AETF Tables)

涵盖上市 ETF 与场内基金，与个股保持独立隔离与对称：
- `aetf.kline.1d.raw.stockdb` (场内 ETF 日线)
- `aetf.kline.1m.raw.stockdb` (场内 ETF 1分钟高频线)
- `aetf.adj_factor.stockdb` (场内 ETF 独立后复权因子)
- 覆盖沪深交易所 1/5 号段共 2,053+ 只场内基金与 ETF。

---

## 9. 标的基础信息表 (`ashare.basic.*` / `aindex.basic.*`)

标的基础信息表统一归属 `category="fields"`，平铺落盘为 `data.parquet`（排序键 `["symbol"]`），采用“跨源基准 6 列 + 源特化静态扩展列”契约（剔除每日变动的涨跌停价与昨收价，保持静态/缓变维度语义纯净）。

### 9.1 跨源通用基准字段（Baostock / QMT 共有）

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `symbol` | `pl.String` | 标准小写证券代码 | `"sh.600000"` / `"sh.000001"` |
| `name` | `pl.String` | 证券简称 | `"浦发银行"` / `"上证综合指数"` |
| `exchange` | `pl.String` | 交易所代码 | `"SH"` / `"SZ"` / `"BJ"` |
| `list_date` | `pl.String` | 上市日期（`YYYY-MM-DD`，缺失为 `null`） | `"1999-11-10"` |
| `delist_date` | `pl.String` | 退市/到期日期（`YYYY-MM-DD`，未退市为 `null`） | `null` / `"2002-06-14"` |
| `status` | `pl.String` | 上市状态（`"1"` 在市，`"0"` 退市/到期） | `"1"` |

### 9.2 Baostock 扩展字段 (`ashare.basic.baostock` / `aindex.basic.baostock`)
- `type` (`pl.String`)：Baostock 原始证券类型码（`"1"` 股票、`"2"` 指数；`ashare.basic.baostock` 包含历史已退市股票）。

### 9.3 QMT 扩展字段 (`ashare.basic.qmt` / `aindex.basic.qmt`)

经国金大 QMT 实机探测并核对迅投官方文档，以下 4 列为 A 股/指数上真实有值的静态/缓变属性（已剔除全空期货字段如 `LongMarginRatio`/`ProductID`/`IsTrading` 及日频行情字段 `PreClose`/`UpStopPrice`/`DownStopPrice`）。日期字段统一过滤 `0` 及 `< 19900101` / `>= 99990101` 的非真实日期并归一化为 `null`：
- `OpenDate`：过滤 `0` 及 QMT 官方发行占位枚举（`19700101` 新股、`19700102` 老股东增发、`19700103` 新债、`19700104` 可转债、`19700105` 配股、`19700106` 配号）；
- `ExpireDate`：过滤 `0`、`99999999`（无到期/未退市）及科创板实测哨兵值 `10011011`。

| 字段名 | 类型 | QMT 原始字段 | 说明 |
| :--- | :--- | :--- | :--- |
| `price_tick` | `pl.Float64` | `PriceTick` | 最小变动价位（个股通常 `0.01`，指数通常 `0.001`） |
| `total_share` | `pl.Float64` | `TotalVolume` | 总股本（股，指数为 `0.0`） |
| `float_share` | `pl.Float64` | `FloatVolume` | 流通股本（股，指数为 `0.0`） |
| `instrument_status` | `pl.Int64` | `InstrumentStatus` | 合约停牌状态码（`<=0` 正常，其中 `-1` 为复牌；`>=1` 为停牌天数；北交所与指数为 `null`） |

---

## 10. 美股核心指数与美国利率数据表 (`usindex.*` / `usrate.*`)

全部表统一绑定市场时区 `timezone="America/New_York"`（`DataCleaner` 自动处理 EST `-05:00` 与 EDT `-04:00` 夏令时切换），但两张时序表时间锚点语义不同：

- **`usindex.kline.1d.raw.yahoo`**：统一锚定美东当日 **`17:00:00`**（EST `22:00Z` / EDT `21:00Z`，北京次日 `06:00` / `05:00 CST`），保守覆盖股指（`16:00 ET`）、`VIX`（`16:15 ET`）与 `DXY`（`17:00 ET`）常规收口，并保持单表每日 1 行时间戳零人为 `NaN`；跨市场 `asof` 对齐 A 股时无需再传 `offset`。
- **`usrate.1d.fred`**：`timestamp` 为**观测归属日美东 `00:00:00`（非真实发布时间）**，消费端必须自行按序列推断滞后，且需按同日历分组提取避免 `matrix()` 混装产生大量 `NaN`：

| 序列组 | 日历 | 真实发布时刻（需调用方自行滞后） |
| :--- | :--- | :--- |
| `US*` / `TIPS*`（H.15） | 工作日 | 下一工作日 `16:15 ET`（单日历 `shift(1)` + `16.25h~17h`） |
| `SOFR` | 工作日 | 下一工作日 `08:00 ET` |
| `DFF`（EFFR） | 7 天自然日（含周末延续值） | 下一工作日 `08:00 ET`（**勿直接 `shift(1)`**） |
| `DFEDTARU` / `DFEDTARL` / `DFEDTAR` | 7 天自然日 | FOMC 决议日 `14:00 ET` |

### 10.1 美股核心指数日线 (`usindex.kline.1d.raw.yahoo`) 与清单 (`usindex.basic.yahoo`)

- **K 线字段**：严格对齐 3.1 节 9 列基准 Schema（`symbol`, `datetime`, `timestamp`, `open`, `high`, `low`, `close`, `volume`, `amount`），其中 VIX / DXY 现货无成交量时 `volume = 0.0`，`amount` 固定 `0.0`。
- **内置 8 个核心标的详表**：

| `symbol` | Yahoo 代码 | 中文名称 | 分类 (`asset_type`) | 业务含义与常用用途 |
| :--- | :--- | :--- | :--- | :--- |
| `DJI` | `^DJI` | 道琼斯工业平均指数 | `equity_index` | 美国 30 家大型蓝筹公司（价格加权），反映传统大盘与工业/金融权重表现 |
| `IXIC` | `^IXIC` | 纳斯达克综合指数 | `equity_index` | 纳斯达克全市场上市公司（市值加权），反映成长与科技板块整体温度 |
| `SPX` | `^GSPC` | 标普 500 指数 | `equity_index` | 美国 500 家核心大盘股（市值加权），全球美股核心基准（注：`SPX` 为指数，`SPY` 为 ETF） |
| `NDX` | `^NDX` | 纳斯达克 100 指数 | `equity_index` | 纳斯达克剔除金融后的前 100 家非金融科技龙头（如苹果/微软/英伟达） |
| `RUT` | `^RUT` | 罗素 2000 指数 | `equity_index` | 美国 2000 家中小盘股，对利率与本土经济景气更敏感，常用来看大小盘风格与风险偏好 |
| `SOX` | `^SOX` | 费城半导体指数 | `sector_index` | 全球半导体/芯片产业链核心风向标，与 AI 算力周期及科技股景气高度共振 |
| `VIX` | `^VIX` | CBOE 恐慌指数 (VIX) | `volatility` | 基于标普 500 期权计算的未来 30 天隐含波动率，衡量市场恐慌与尾部风险情绪 |
| `DXY` | `DX-Y.NYB` | 美元指数 (DXY) | `fx_index` | ICE 美元对一篮子六大主要货币（欧元权重最高）汇率指数，衡量全球美元强弱与流动性松紧 |

- `usindex.basic.yahoo` 字段：`symbol`, `yahoo_symbol`, `name`, `cn_name`, `asset_type`, `timezone`（全部 `pl.String`）。

### 10.2 美国全期限利率日线 (`usrate.1d.fred`) 与清单 (`usrate.basic.fred`)

- **时序字段（4 列纯净 Schema，单位均为百分点 `%`，严格剔除 FRED 节假日 `.` 占位行）**：

| 字段名 | 类型 | 说明 | 示例值 |
| :--- | :--- | :--- | :--- |
| `symbol` | `pl.String` | 标准大写利率代码 | `"US10Y"` / `"TIPS10Y"` / `"DFEDTARU"` |
| `datetime` | `pl.String` | ISO 8601 美东观测日期时间 | `"2026-12-15T00:00:00.000-05:00"` |
| `timestamp` | `pl.Int64` | UTC 毫秒时间戳 | `1797310800000` |
| `value` | `pl.Float64` | 利率数值（百分点 `%`） | `4.86` / `2.77` / `4.25` |

- **内置 21 个利率序列全量详表**（按 `group` 分为 3 组，均合并存于 `usrate.1d.fred`，一次查询即可直接计算利差与通胀预期）：

#### (1) 美债名义收益率曲线 (`group = "yield_curve"`，11 期限)

| `symbol` | FRED ID | 期限 | 中文名称 | 业务含义与常用用途 |
| :--- | :--- | :---: | :--- | :--- |
| `US1M` | `DGS1MO` | 1M | 1 个月美债名义收益率 | 超短端国库券利率，紧贴美联储当期政策利率与短端现金收益 |
| `US3M` | `DGS3MO` | 3M | 3 个月美债名义收益率 | 经典短端无风险基准，`US10Y - US3M` 是美联储最看重的衰退倒挂指标 |
| `US6M` | `DGS6MO` | 6M | 6 个月美债名义收益率 | 反映市场对未来半年 FOMC 议息路径的定价 |
| `US1Y` | `DGS1` | 1Y | 1 年期美债名义收益率 | 反映未来 1 年货币政策利率预期 |
| `US2Y` | `DGS2` | 2Y | 2 年期美债名义收益率 | 对美联储加减息预期最敏感的锚，`US10Y - US2Y` 是市场最常用的期限利差/倒挂指标 |
| `US3Y` | `DGS3` | 3Y | 3 年期美债名义收益率 | 中短端曲线过渡点 |
| `US5Y` | `DGS5` | 5Y | 5 年期美债名义收益率 | 中期利率基准，常用于成长股与信用债中段定价 |
| `US7Y` | `DGS7` | 7Y | 7 年期美债名义收益率 | 中长端曲线过渡点 |
| `US10Y` | `DGS10` | 10Y | 10 年期美债名义收益率 | **全球资产定价之锚**（无风险长端利率，直接影响美股/A股估值折现率与房贷利率） |
| `US20Y` | `DGS20` | 20Y | 20 年期美债名义收益率 | 长端曲线过渡点，观察长债供需与期限溢价 |
| `US30Y` | `DGS30` | 30Y | 30 年期美债名义收益率 | 超长端基准，反映长期通胀、财政赤字与超长期增长预期 |

#### (2) 美债 TIPS 实际收益率曲线 (`group = "real_yield"`，5 期限)

| `symbol` | FRED ID | 期限 | 中文名称 | 业务含义与常用用途 |
| :--- | :--- | :---: | :--- | :--- |
| `TIPS5Y` | `DFII5` | 5Y | 5 年期美债 TIPS 实际收益率 | 剔除通胀后的 5 年真实利率，`US5Y - TIPS5Y` 即 5 年市场隐含通胀预期 |
| `TIPS7Y` | `DFII7` | 7Y | 7 年期美债 TIPS 实际收益率 | 7 年期通胀保值国债实际收益率 |
| `TIPS10Y` | `DFII10` | 10Y | 10 年期美债 TIPS 实际收益率 | **黄金与高估值科技股核心负相关因子**；`US10Y - TIPS10Y` 即 10 年盈亏平衡通胀预期 (Breakeven) |
| `TIPS20Y` | `DFII20` | 20Y | 20 年期美债 TIPS 实际收益率 | 长端真实资金成本 |
| `TIPS30Y` | `DFII30` | 30Y | 30 年期美债 TIPS 实际收益率 | 超长端真实利率基准 |

#### (3) 美联储政策利率与隔夜基准利率 (`group = "policy"`，5 序列)

| `symbol` | FRED ID | 期限 | 中文名称 | 业务含义与常用用途 |
| :--- | :--- | :---: | :--- | :--- |
| `DFEDTARU` | `DFEDTARU` | overnight | 美联储目标利率上限 (2008+) | 2008-12 起 FOMC 公布的 25bp 目标区间**上限**（如“4.00%–4.25%”中的 4.25%），直观呈现每次加减息阶梯 |
| `DFEDTARL` | `DFEDTARL` | overnight | 美联储目标利率下限 (2008+) | 2008-12 起 FOMC 公布的 25bp 目标区间**下限**（如“4.00%–4.25%”中的 4.00%），与 `DFEDTARU` 同步升降 |
| `DFEDTAR` | `DFEDTAR` | overnight | 美联储历史单值目标利率 (1982–2008) | 2008-12 改用区间制之前的单一政策目标利率，与 `DFEDTARU`/`DFEDTARL` 拼接可得 1982 至今完整政策史 |
| `DFF` | `DFF` | overnight | 有效联邦基金利率 (EFFR, 1954+) | 银行间每日真实成交加权平均隔夜利率，被走廊工具稳稳夹在 `[DFEDTARL, DFEDTARU]` 之间，1954 至今连续不断档 |
| `SOFR` | `SOFR` | overnight | 担保隔夜融资利率 (SOFR, 2018+) | 以美债为抵押品的隔夜回购基准利率（已全面取代 LIBOR），用于监测美元短端资金面是否紧张 |

- `usrate.basic.fred` 字段：`symbol`, `series_id`, `group`, `maturity`, `name`, `cn_name`, `unit`, `timezone`（全部 `pl.String`）。

---

## 11. `metadata.json` 元数据契约与数据集属性 (`attrs`)

每个物理表目录下维护独立的 `metadata.json`，包含版本控制、存储拓扑、Schema、统计水位线与结构化数据集属性：

```json
{
  "version": 1,
  "table_id": "ashare.kline.1m.raw.tdx",
  "provider": "tdx",
  "category": "timeseries",
  "format": "parquet",
  "partition": "month",
  "layout": "hive",
  "timezone": "Asia/Shanghai",
  "attrs": {
    "market": "ashare",
    "domain": "kline",
    "freq": "1m",
    "adj": "raw"
  },
  "schema": { ... },
  "statistics": { ... }
}
```

- `timezone` 为表级市场挂钟时区（IANA 格式，如 `"Asia/Shanghai"`、`"America/New_York"`、`"UTC"`）。读取、日期范围裁剪（`start_date`/`end_date`）与日频复权对齐均以该字段为准（动态复权要求 K 线表与因子表 `timezone` 严格一致；新建未注册的 `timeseries` / `events` 表必须显式指定 `timezone`/`tz`，仅 `fields` 静态表默认 `"UTC"`）；若 `metadata.json` 缺失 `timezone` 且调用方未显式传入 `tz`，读取与刷新将显式报错（零隐式回退）。
- `attrs` 由 `@register_table(..., market=..., domain=..., freq=..., adj=...)` 或 `DataWriter.write(..., attrs=...)` 透传落盘，用于脱离 `table_id` 字符串硬编码进行数据集识别，可通过 `MetadataReader.get_attrs()` 与 `MetadataReader.find_tables(**attrs)` 检索。
