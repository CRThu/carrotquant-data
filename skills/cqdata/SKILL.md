---
name: cqdata
description: >-
  Read-only querying, inspection, alignment, and mounting of local financial market data using
  CarrotQuant Data (cq.data Python SDK and cqdata CLI). Use when conducting quant strategy
  research, factor modeling, or backtesting that reads local K-lines, adjustment factors,
  boards/industries, events, external mounted tables, or 2D aligned NumPy matrices (MatrixData)
  via cq.data.timeseries, cq.data.events, cq.data.fields, cq.data.read/scan, or inspects/mounts
  datasets with cqdata info/sources/metadata generate.
---

# CarrotQuant Data (`cq.data`) Strategy Research Guide

Use `cq.data` to discover local datasets, configure read-only mounts, and load normalized financial data into Polars (`pl.DataFrame` / `pl.LazyFrame`) or aligned 2D NumPy matrices (`MatrixData`).

---

## 1. Core Invariants & Pitfalls (Read First)

- **Strictly Read-Only Research Boundary**: Treat local market datasets (`offline.storage.dir` and `mounts`) as **read-only**. Do NOT mutate, overwrite, or sync internal market tables during strategy research. Save derived outputs to your strategy workspace; to expose an external Parquet/CSV directory to `cq.data`, generate its `metadata.json` via CLI (`cqdata metadata generate`) and attach it via `mounts`.
- **Lightweight Core & `metadata.json` SSOT**: Default `carrotquant-data` installs only the local read/write/query SDK (no `baostock`/`curl_cffi`/`tdxpy`/`fastapi`/`uvicorn`/`websockets`/`typer`; install extras `[providers]` / `[server]` / `[living]` / `[all]` only when syncing or running services). Local semantic lookup and adjustment trust `metadata.json` (`category` & `attrs`) exclusively with no `ProviderManager` fallback — missing `category` raises `ValueError`, and missing `attrs` causes semantic lookup to raise `FileNotFoundError` listing affected tables (physical `table_id` reads work without `attrs`).
- **Prefer Polars (`pl`) & NumPy over Pandas (`pd`)**: `cq.data` natively returns `pl.DataFrame` / `pl.LazyFrame` (Arrow zero-copy, multi-threaded, lazy pushdown) or `MatrixData` (contiguous NumPy arrays). Write factor/research pipelines directly in Polars or NumPy — **avoid `.to_pandas()`** on large tables (doubles memory and loses vectorization/pushdown); convert only on small final outputs if a third-party library strictly requires Pandas.
- **Config Resolution**: `cq.data` locates YAML config ONLY via `CQDATA_CONFIG` env var (supports `.env`) or explicit `cq.data.configure(...)`. Never assume implicit `config/*.yaml` fallback.
- **UTC & Timezone Contract**:
  - `timestamp` (`pl.Int64`) and `MatrixData.dates` (`np.int64`) are **always UTC 0 epoch milliseconds** (sole authoritative key for filtering, joining, sorting, and aligning; physical Hive partitions are also UTC 0).
  - `datetime` (`pl.String`, ISO 8601 with market offset) is for human display/debugging ONLY. **Never parse or compute on `datetime`.**
  - `start_date` / `end_date`: plain `"YYYY-MM-DD"` strings are parsed in the table's `metadata.json["timezone"]` (IANA, DST-aware) as inclusive local wall-clock `[00:00:00.000, 23:59:59.999]`; ISO 8601 strings with explicit offset are also accepted.
- **Baseline Columns & Symbol Format**:
  - A-share/ETF/Index `symbol` uses lowercase exchange prefix (`sh.600000`, `sz.000001`, `bj.830000`, `sz.159919`).
  - Every K-line table guarantees 9 baseline columns: `symbol`, `timestamp`, `datetime`, `open`, `high`, `low`, `close`, `volume`, `amount`. Always inspect extra columns via `cqdata info <table_id>` or `cq.data.get_schema(table_id)`.
- **Ordering (`sort`) Safety**:
  - `timeseries.read()`, `timeseries.scan()`, `cq.data.read()` (timeseries), and `cq.data.scan()` default to ascending `(symbol, timestamp)` order (`sort=True`). `events.read()` / `events.scan()` also auto-sort by `timestamp`.
  - **NEVER pass `sort=False`** before order-dependent ops (`.shift()`, `.diff()`, `.rolling_*()`, `.ewm_*()`, `.over("symbol")`) unless you explicitly `.sort("symbol", "timestamp")` afterward. Use `sort=False` only for order-independent aggregations/filtering.
- **Physical Units**: prices in CNY; `volume` in **shares (股)**; `amount` / market caps in **CNY (元)**; `change_pct` / `turnover_rate` / `amplitude` in **percentage points** (`1.5` = `+1.5%`, NOT `0.015`).
- **Adjustment Rules (`adj`)**:
  - Only **backward adjustment (`adj="adj"`)** is supported (`Price_adj = Price_raw * back_adj_factor`). Forward adjustment is prohibited.
  - Never adjust `volume`, `amount`, `turnover_rate`, `change_pct`, or valuation ratios.
  - Dynamic `adj="adj"` requires K-line and factor tables to share the same `timezone`. Passing `adj="adj"` on markets without factors (e.g., `aindex`) raises `ValueError`.
- **Anti-OOM**: Do NOT call full-universe `read()` or `matrix()` on multi-year `1m` tables. Use `scan(..., columns=[...])` or `iter_matrix(..., dtype="float32")`.

---

## 2. Configuration (`mounts` & `logs`) and Local Inspection

Always inspect what tables and sources exist locally before writing query code.

### 2.1 CLI Inspection Commands

```bash
# List local config and all read-only mounted tables (from settings.mounts)
cqdata info [-c <path/to/cqdata.yaml>]

# Inspect a specific table: row count, symbol count, time range, schema, and sample symbols (first 5)
cqdata info <table_id> [-f auto|parquet|csv] [-c <path/to/cqdata.yaml>]

# List all registered offline & living sources and their supported tables
cqdata sources [-c <path/to/cqdata.yaml>]
```

### 2.2 Python Configuration (`configure`, `mounts`, `logs`)

```python
import cq.data

# Option A: Load unified YAML (skip if CQDATA_CONFIG env var is already set)
cq.data.configure("path/to/cqdata.yaml")

# Option B: Standalone read-only research script without YAML
cq.data.configure(
    root="D:/Quant",                                         # optional base path for relative dirs
    mounts=["data/offline", "data/living", "data/external"], # read-only mounted dataset roots
    logs={"level": "WARNING", "console": True, "file": False},  # optional: omit to stay silent
)
```

- **`mounts`**: Read-only queries (`cq.data.*`, `list_tables()`, `cqdata info`) scan **ONLY `settings.mounts`** (strictly decoupled from offline sync storage `offline.storage.dir`). Passing an explicit `data_dir=...` to a query disables `settings.mounts` for that call. Every mounted table directory **must** contain a valid `metadata.json`; avoid duplicate `(table_id, format)` within the same root (duplicates log a warning and the first sorted directory shadows later ones).
- **`logs`**: Pure SDK usage defaults to silent (`NullHandler`, no `logs/` directory created). Passing `logs={...}` to `configure()` immediately activates logging with those settings (`file=False` outputs to console only; `file=True` creates log files lazily on first write). Accepts `dir`, `level`, `console`, `file`, `max_size_mb`, `rotate_daily`, `compress`, `retention_days`, `buffered`.
- **`cq.data.settings`**: Global singleton exposing `mounts`, `config.storage.dir` (offline sync dir), `log_dir`, `log_level`, `plugins`, `providers`.

---

## 3. Complete Read-Only Python SDK Signatures

All APIs below are exported from `import cq.data` (note `*` marks keyword-only arguments):

```python
# --- 1. TimeSeries Modality (cq.data.timeseries) ---
cq.data.timeseries.read(
    table_id: str | None = None, *,
    market: str | None = None, domain: str | None = None, freq: str | None = "1d",
    adj: str = "raw", factor_table_id: str | None = None, factor_source: str | None = None,
    adj_columns: Sequence[str] | None = None,
    symbols: str | list[str] | None = None,
    start_date: str | None = None, end_date: str | None = None,
    columns: str | Sequence[str] | None = None,
    source: str | None = None, format: str = "auto",
    data_dir: str | Path | None = None, sort: bool = True,
) -> pl.DataFrame

cq.data.timeseries.scan(
    # Exact same parameters as timeseries.read(...)
) -> pl.LazyFrame

cq.data.timeseries.matrix(
    fields: str | Sequence[str] = ("open", "high", "low", "close", "volume"), *,
    table_id: str | None = None,
    market: str | None = None, domain: str | None = None, freq: str | None = "1d",
    adj: str = "raw", factor_table_id: str | None = None, factor_source: str | None = None,
    adj_columns: Sequence[str] | None = None,
    symbols: str | list[str] | None = None,
    start_date: str | None = None, end_date: str | None = None,
    dtype: Any = np.float64, fill_value: float = float("nan"), order: Literal["C", "F"] = "C",
    source: str | None = None, format: str = "auto", data_dir: str | Path | None = None,
) -> MatrixData

cq.data.timeseries.iter_matrix(
    fields: str | Sequence[str] = ("open", "high", "low", "close", "volume"), *,
    by: Literal["symbols", "dates"] = "symbols",
    batch_size: int | None = None,   # default: 512 (by="symbols") | 4096 (by="dates")
    step: int | None = None,         # default: batch_size; pass step < batch_size for sliding window
    # ...plus all keyword args of timeseries.matrix(...)
) -> Iterator[MatrixData]

# --- 2. Events Modality (cq.data.events, no adj / no sort param; auto-sorted by timestamp) ---
cq.data.events.read(
    table_id: str | None = None, *,
    market: str | None = None, domain: str | None = None,
    symbols: str | list[str] | None = None,
    start_date: str | None = None, end_date: str | None = None,
    columns: str | Sequence[str] | None = None,
    source: str | None = None, format: str = "auto", data_dir: str | Path | None = None,
) -> pl.DataFrame

cq.data.events.scan(...) -> pl.LazyFrame  # Exact same parameters as events.read(...)

cq.data.events.matrix(
    fields: str | list[str], dates: np.ndarray, symbols: list[str], *,
    table_id: str | None = None, market: str | None = None, domain: str | None = None,
    align_by: Literal["exact", "day"] = "day", ffill: bool = True,
    fill_value: float = float("nan"), dtype: Any = np.float64, order: Literal["C", "F"] = "C",
    source: str | None = None, format: str = "auto", data_dir: str | Path | None = None,
) -> MatrixData

# --- 3. Fields Modality (cq.data.fields, static / no date range / no adj) ---
cq.data.fields.read(
    table_id: str | None = None, *,
    market: str | None = None, domain: str | None = None,
    symbols: str | list[str] | None = None, columns: str | Sequence[str] | None = None,
    source: str | None = None, format: str = "auto", data_dir: str | Path | None = None,
) -> pl.DataFrame

cq.data.fields.scan(...) -> pl.LazyFrame  # Exact same parameters as fields.read(...)

# --- 4. Direct Physical Table Access ---
cq.data.read(
    table_id: str, symbols: str | list[str] | None = None,
    start_date: str | None = None, end_date: str | None = None,
    columns: str | list[str] | None = None, format: str = "auto",
) -> pl.DataFrame

cq.data.scan(
    table_id: str, symbols: str | list[str] | None = None,
    start_date: str | None = None, end_date: str | None = None,
    columns: str | list[str] | None = None, format: str = "auto", sort: bool = True,
) -> pl.LazyFrame

# --- 5. Adjustment Helper (cq.data.DataAdjuster / AdjustmentFactors) ---
cq.data.DataAdjuster.load_factors(
    dates: np.ndarray, symbols: list[str], factor_table_id: str, *,
    field: str = "back_adj_factor", dtype: Any = np.float64,
    order: Literal["C", "F"] = "C", format: str = "auto", tz: str | None = None,
) -> AdjustmentFactors
# factors.apply(matrix: MatrixData, price_fields: Sequence[str] | None = None, *, inplace: bool = False) -> MatrixData
# (default price_fields: ("open", "high", "low", "close", "preclose"))

# --- 6. Metadata Inspection & Config ---
cq.data.list_tables(format: str = "auto") -> list[dict[str, str]]       # [{"table_id", "category"}, ...]
cq.data.list_formats(table_id: str) -> list[str]                        # ["parquet", "csv"]
cq.data.list_symbols(table_id: str, format: str = "auto") -> list[str]
cq.data.list_boards(table_id: str, format: str = "auto") -> list[dict[str, Any]]  # [{"board_code", "board_name", "stock_count"}, ...]
cq.data.list_sources() -> list[str]
cq.data.get_time_range(table_id: str, format: str = "auto") -> tuple[str, str]    # (start_iso, end_iso)
cq.data.get_schema(table_id: str, format: str = "auto") -> dict[str, str]         # {col_name: dtype_str}
cq.data.get_row_count(table_id: str, format: str = "auto") -> int
cq.data.configure(
    config_path: str | Path | None = None, *,
    root: str | Path | None = None, mounts: Sequence[str | Path] | None = None,
    logs: Any = None,
) -> Settings  # raises ValueError if called with no arguments
```

### `MatrixData` Return Contract (`cq.data.MatrixData`)

| Attribute / Method | Type / Shape | Description |
| :--- | :--- | :--- |
| `mat.dates` | `np.ndarray` (`int64`, len `T`) | Sorted unique UTC 0 millisecond timestamps |
| `mat.symbols` | `list[str]` (len `N`) | Aligned symbol list along axis 1 (explicit `symbols` list preserves input order deduplicated; `None` returns sorted) |
| `mat.arrays` | `dict[str, np.ndarray]` | Field name -> 2D `(T, N)` array (missing/suspended filled with `fill_value`) |
| `mat.shape` / `mat.fields` | `(T, N)` / `list[str]` | Grid dimensions and available field names |
| `mat[field]` / `field in mat` | `np.ndarray` `(T, N)` / `bool` | Direct 2D field access and membership check |
| `mat.valid_mask(field=None)` | `np.ndarray` (`bool`, `(T, N)`) | `~np.isnan(...)` mask for suspended/missing cells (requires default `fill_value=np.nan`) |
| `mat.to_numpy(fields=None)` | `np.ndarray` | Single field -> 2D `(T, N)`; multiple fields -> 3D `(T, N, F)` stacked on last axis |

### Output Shape Selection

| Need | API | Why |
| :--- | :--- | :--- |
| Small/medium analysis, ML sample tables (LightGBM/XGBoost) | `.read()` -> `pl.DataFrame` | Long format `(symbol, timestamp, ...)`, mixed dtypes, no suspension padding |
| Full-universe filtering, `1m` aggregation, column pruning | `.scan()` -> `pl.LazyFrame` | Predicate/projection pushdown, avoids full materialization |
| Vectorized factors, covariance/PCA, NumPy/Numba backtest | `.matrix()` -> `MatrixData` | Pre-aligned `(T, N)` arrays, native `float32`, fast in-place daily `adj` |
| Full-universe `1m` matrix or rolling window computation | `.iter_matrix()` -> generator | Constant-memory batching by `symbols` or `dates` (with optional sliding `step`) |

---

## 4. Common Python SDK Patterns

### 4.1 TimeSeries: Polars Read & Lazy Scan

```python
import polars as pl
import cq.data

# Semantic addressing with dynamic backward adjustment (defaults to sort=True)
df = cq.data.timeseries.read(
    market="ashare", domain="kline", freq="1d", adj="adj",
    source="baostock",              # optional: disambiguate when multiple sources exist locally
    symbols=["sh.600000", "sz.000001"],
    start_date="2024-01-01", end_date="2024-12-31",
    columns=["timestamp", "symbol", "open", "high", "low", "close", "volume"],
)

# Order-independent aggregation: safe to skip global sort with sort=False
vol_sum = (
    cq.data.timeseries.scan(
        market="ashare", domain="kline", freq="5m", adj="raw", source="baostock",
        start_date="2024-06-01", end_date="2024-06-30",
        columns=["symbol", "volume", "amount"], sort=False,
    )
    .group_by("symbol").agg(pl.col("volume").sum(), pl.col("amount").sum())
    .collect()
)

# Time-series shift/rolling in Polars: MUST keep sort=True (default)
df_mom = (
    cq.data.timeseries.scan(
        market="ashare", domain="kline", freq="1d", adj="adj", source="baostock",
        start_date="2024-01-01", end_date="2024-12-31",
        columns=["symbol", "timestamp", "close"], sort=True,
    )
    .with_columns((pl.col("close") / pl.col("close").shift(20).over("symbol") - 1).alias("ret_20d"))
    .collect()
)
```

### 4.2 TimeSeries: 2D Aligned Matrix & Streaming Batches

```python
import numpy as np
import cq.data

mat = cq.data.timeseries.matrix(
    fields=["open", "high", "low", "close", "volume"],
    market="ashare", domain="kline", freq="1d", adj="adj", source="baostock",
    start_date="2023-01-01", end_date="2024-12-31",
    dtype="float32",                # halves RAM vs default float64
    fill_value=np.nan,
    order="C",                      # "C": cross-section contiguous | "F": per-symbol time-series contiguous
)
close_2d = mat["close"]             # (T, N)
mask = mat.valid_mask("close")      # bool (T, N)
tensor_3d = mat.to_numpy()          # (T, N, F)

# Reuse adjustment factors across multiple raw matrices without reloading
m_raw = cq.data.timeseries.matrix(
    fields=["open", "close", "volume"],
    table_id="ashare.kline.1d.raw.baostock",
    start_date="2024-01-01", end_date="2024-06-30",
)
factors = cq.data.DataAdjuster.load_factors(
    dates=m_raw.dates, symbols=m_raw.symbols, factor_table_id="ashare.adj_factor.baostock",
)
m_adj = factors.apply(m_raw, inplace=False)  # non-price fields zero-copy shared

# Streaming batch matrix for large high-frequency workloads
for batch in cq.data.timeseries.iter_matrix(
    fields=["close", "volume"],
    market="ashare", domain="kline", freq="1m", adj="adj",
    source="tdx", factor_source="baostock",  # cross-source factor when K-line source has none
    by="symbols", batch_size=512,            # or by="dates", batch_size=4096, step=<overlap>
    dtype="float32", order="F",
):
    ...
```

### 4.3 Events & Fields (Polars Default / 1:1 Event Projection)

```python
import polars as pl
import cq.data

# Default for Events (especially 1:N / multi-KV tables like dragon_tiger): use Polars read()/scan()
lhb_daily = (
    cq.data.events.scan(
        market="ashare", domain="dragon_tiger",
        start_date="2024-01-01", end_date="2024-12-31",
    )
    .group_by(["timestamp", "symbol"])
    .agg(pl.col("net_amount").sum().alias("net_amount_sum"), pl.len().alias("hit_count"))
    .collect()
)

# events.matrix() is intended ONLY for 1:1 scalar numeric events (e.g. adj_factor, single-value signals).
# Not recommended for multi-KV/multi-row events: multiple rows on the same (day, symbol) overwrite with the last row.
mat_factor = cq.data.events.matrix(
    fields="back_adj_factor", dates=mat.dates, symbols=mat.symbols,
    market="ashare", domain="adj_factor", source="baostock",
    align_by="day", ffill=True, fill_value=1.0,
)

# Read static concept/industry mapping (1:N) and filter constituents in Polars
boards = cq.data.list_boards("ashare.concept.eastmoney")
df_concept = cq.data.fields.read(market="ashare", domain="concept", source="eastmoney")
members = df_concept.filter(pl.col("board_code") == "BK0612")["symbol"].to_list()
```

---

## 5. External Datasets via Read-Only Mounting

External Parquet/CSV datasets (US equities, crypto, third-party tables) work identically with `timeseries` / `events` / `fields` semantic addressing without copying or modifying internal data:

1. **Generate `metadata.json` via CLI** (`provider=null` marks it as a static/external read-only table; folder name is decoupled from `--table-id`, and `--table-id` is required if no valid `metadata.json` exists yet):
   ```bash
   cqdata metadata generate D:/Quant/external/my_btc_1d \
     -c timeseries --table-id crypto.kline.1d.raw.binance \
     --market crypto --domain kline --freq 1d --adj raw --tz UTC --attr exchange=binance
   ```
   *(New `timeseries` / `events` tables require `--tz` in IANA format; `fields` tables default to `UTC`.)*

2. **Mount parent directory as read-only** in `cqdata.yaml` (`mounts: ["D:/Quant/external"]`) or `cq.data.configure(mounts=["D:/Quant/external"])`.

3. **Discover and read**:
   ```python
   # Use cq.data.list_tables() for general listing; MetadataReader (internal service) filters by attrs
   from cq.data.service.metadata_reader import MetadataReader
   import cq.data

   MetadataReader().find_tables(market="crypto")
   df_btc = cq.data.timeseries.read(market="crypto", domain="kline", freq="1d", adj="raw")
   ```

---

## 6. Research Notes & Common Errors

- **Multi-Source & Adjustment Factor Selection**: When multiple local sources match a semantic query without `source=...`, the first alphabetically sorted `table_id` is selected. For `adj="adj"` without `factor_source` / `factor_table_id`, `timeseries.read()`, `timeseries.scan()`, `timeseries.matrix()`, and `timeseries.iter_matrix()` all route through `query.resolve_factor_table_id()` (`require_unique=True`) and raise `ValueError` whenever multiple `adj_factor` tables exist for that market — always pass `factor_source=...` / `factor_table_id=...` explicitly when multiple factor providers are present. (Only the standalone `DataAdjuster.resolve_matrix()` helper prefers a unique factor table matching `kline_source`.)
- **Cross-Market Timestamps & Mixed-Calendar `matrix()`**: `usindex.kline.1d.raw.yahoo` stores timestamps at **America/New_York `17:00:00`** (`21:00Z`/`22:00Z`, Beijing next day `05:00`/`06:00 CST`, conservatively covering equity indices `16:00 ET`, `VIX` `16:15 ET`, and `DXY` `17:00 ET` with no extra `offset` needed against A-share bars). `ashare.dragon_tiger.eastmoney` and `ashare.inst_trade.eastmoney` store post-close **`18:00:00+08:00`** (use `align_by="day"` for daily `open` execution, `"asof"` for intraday). **`usrate.1d.fred` stores the observation date at `00:00:00 America/New_York` (NOT release time)** — callers must infer publication lag manually per series (H.15 `US*`/`TIPS*`: next business day `16:15 ET`; `SOFR`: next business day `08:00 ET`; `DFF`: 7-day calendar with weekend carryover, next business day `08:00 ET`, do NOT apply `shift(1)` directly; `DFEDTAR*`: FOMC day `14:00 ET`) and query same-calendar groups separately to avoid mixed-calendar union `NaN` gaps.
- **Survivorship Bias**: TDX `online` mode excludes delisted stocks; for survivorship-bias-free backtests, prefer local sources that retain delisted history (e.g., `baostock` or TDX `local`).
- **`FileNotFoundError`**: Table not synced/mounted locally, or `CQDATA_CONFIG` / `mounts` not pointing at the data root.
- **`ValueError`**: Modality mismatch (e.g., `fields.read` on a `timeseries` table), `adj="adj"` on a factor-less market (e.g., `aindex`), missing `timezone` in `metadata.json`, timezone mismatch between K-line and factor tables, or calling `configure()` with no arguments.
- **`MemoryError`**: Triggered by built-in memory preflight on oversized `read()` / `matrix()` queries; narrow `symbols`/`start_date`/`end_date`/`columns`, or switch to `scan()` / `iter_matrix(..., dtype="float32")`.
