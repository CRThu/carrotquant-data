"""
cq/data/service/reader.py

高级数据读取服务模块。
为量化研究员提供显式、高性能的 Python 数据查询接口。
包含 read_series (时序切片) 与 read_events (事件切片)，支持按列投影 columns、多代码 symbols 过滤、时间切片与 Polars/Pandas 自动转换。
"""

from pathlib import Path
import threading
from typing import Any, Dict, List, Literal, Optional, Sequence, Tuple, Union
import numpy as np
import polars as pl

from cq.data.config import settings
from cq.data.service.models import MatrixData
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.metadata_reader import resolve_table_category
from cq.data.storage.metadata import (
    detect_mounted_table_format,
    has_data_files,
    load_metadata,
    parse_polars_schema,
    resolve_parquet_scan_source,
    resolve_table_dir,
    resolve_table_root,
    resolve_table_timezone,
)
from cq.data.storage.storage_factory import StorageFactory
from cq.data.utils.memory import ensure_memory_available, preflight_lazy_memory
from cq.data.utils.time_utils import (
    DEFAULT_TIMEZONE,
    align_to_day_end,
    date_bounds_to_utc_ymds,
    parse_date_to_ts,
    ts_to_iso,
)


def validate_matrix_fill_value(dtype: Any, fill_value: float) -> None:
    """整数矩阵禁止使用非有限 fill_value（NaN/Inf）。"""
    if np.issubdtype(np.dtype(dtype), np.integer) and not np.isfinite(float(fill_value)):
        raise ValueError(
            f"Integer dtype {dtype!r} requires a finite fill_value, got {fill_value!r}."
        )


def _normalize_matrix_symbols(symbols: Optional[Union[str, Sequence[str]]]) -> List[str]:
    """将显式 symbols 归一化为保序去重列表（None 返回空列表）。"""
    if isinstance(symbols, str):
        return [symbols]
    if isinstance(symbols, (list, tuple)):
        return list(dict.fromkeys(symbols))
    return []


def ts_to_local_date_expr(
    col: str = "timestamp",
    tz: str = DEFAULT_TIMEZONE,
    *,
    dtype: pl.DataType = pl.Int64,
) -> pl.Expr:
    """构造将 UTC 0 毫秒戳列映射为指定市场时区（支持 DST）自然日整数键的 Polars 表达式。"""
    return (
        pl.from_epoch(pl.col(col), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .dt.convert_time_zone(tz)
        .dt.date()
        .cast(dtype)
    )


def ts_array_to_day_keys(ts_arr: np.ndarray, tz: str = DEFAULT_TIMEZONE) -> np.ndarray:
    """将 UTC 0 毫秒戳数组映射为指定时区（支持 DST）下的本地自然日整数键 (Int64)。"""
    arr = np.asarray(ts_arr, dtype=np.int64)
    if len(arr) == 0:
        return np.empty(0, dtype=np.int64)
    return pl.Series("ts", arr, dtype=pl.Int64).to_frame("timestamp").select(
        ts_to_local_date_expr("timestamp", tz, dtype=pl.Int64)
    )["timestamp"].to_numpy()


def _validate_strictly_increasing_dates(dates: np.ndarray, param_name: str = "dates") -> np.ndarray:
    """校验传入时间戳数组为严格单调递增且无重复的一维 Int64 数组。"""
    arr = np.asarray(dates, dtype=np.int64)
    if arr.ndim != 1:
        raise ValueError(f"{param_name} must be a 1D array, got {arr.ndim}D.")
    if len(arr) > 1 and not np.all(arr[1:] > arr[:-1]):
        raise ValueError(f"{param_name} must be strictly increasing without duplicates.")
    return arr


def _ffill_matrix_inplace(mat: np.ndarray) -> None:
    """沿时间轴 (axis=0) 对每列执行向量化前向填充 (NaN -> 前值)。"""
    t_len, n_len = mat.shape
    if t_len <= 1 or n_len == 0:
        return
    for t in range(1, t_len):
        mask = np.isnan(mat[t])
        if np.any(mask):
            mat[t, mask] = mat[t - 1, mask]


class DataReader:
    """
    数据读取核心服务类
    处理跨年份切片、按列投影、条件下推与动态类型对齐
    """

    def __init__(
        self,
        data_dir: Optional[Union[str, Path]] = None,
        mount_dirs: Optional[Sequence[Union[str, Path]]] = None,
    ):
        """
        初始化 DataReader

        Args:
            data_dir: 自定义数据存储根目录，未指定时默认只扫描全局 settings.mounts
            mount_dirs: 显式只读挂载目录列表；传 None 且指定 data_dir 时为空列表
        """
        self.data_dir: Optional[Path] = Path(data_dir) if data_dir else None
        if mount_dirs is not None:
            self._mount_dirs = [Path(m) for m in mount_dirs]
        else:
            self._mount_dirs = [Path(m) for m in settings.mounts] if data_dir is None else []
        mgr_dir = self.data_dir or (self._mount_dirs[0] if self._mount_dirs else Path("."))
        self.meta_mgr = MetadataManager(str(mgr_dir))

    def _resolve_root(self, table_id: str, fmt: str) -> Path:
        return resolve_table_root(self.data_dir, self._mount_dirs, table_id, fmt)

    def _determine_format(self, table_id: str, requested_format: str) -> str:
        """确定实际使用的存储格式。如果 requested_format 为 'auto'，优先选 parquet，其次选 csv。"""
        return detect_mounted_table_format(self.data_dir, self._mount_dirs, table_id, requested_format)

    def _get_table_category(self, table_id: str, fmt: str) -> str:
        """从本地 metadata.json 读取数据集类别 ('timeseries'、'events' 或 'fields')"""
        return resolve_table_category(self._resolve_root(table_id, fmt), table_id, fmt)

    def _apply_column_selection(self, df: pl.DataFrame, columns: Optional[Union[str, List[str]]]) -> pl.DataFrame:
        """按需进行列投影选择 (只选择指定的列返回)"""
        if df.is_empty() or not columns:
            return df

        col_list = [columns] if isinstance(columns, str) else columns
        # 仅保留 DataFrame 中真正存在的列，避免 KeyError
        valid_cols = [c for c in col_list if c in df.columns]
        if not valid_cols:
            return df

        return df.select(valid_cols)

    def _resolve_table_timezone(
        self,
        table_id: str,
        fmt: str,
        explicit_tz: Optional[str] = None,
    ) -> str:
        """解析表级时区：优先显式传参，其次读取 metadata['timezone']，缺失直接抛错。"""
        root_dir = self._resolve_root(table_id, fmt)
        meta = load_metadata(root_dir, table_id, fmt)
        return resolve_table_timezone(meta, explicit_tz=explicit_tz, table_id=table_id)

    def scan_series(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
        tz: Optional[str] = None,
    ) -> pl.LazyFrame:
        """
        惰性扫描【时间序列 (TimeSeries)】数据，返回未物化的 Polars LazyFrame。
        适用于 1m/1d 大规模计算链路的流式下推与 sink_parquet；聚合或坐标映射场景可设 sort=False 跳过全局排序。
        """
        return self._scan_data(
            table_id=table_id,
            target_category="timeseries",
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
            sort=sort,
            tz=tz,
        )

    def read_series(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
        tz: Optional[str] = None,
    ) -> pl.DataFrame:
        """
        读取【时间序列 (TimeSeries)】数据
        
        Args:
            table_id: 数据表 ID (如 'ashare.kline.1d.raw.baostock')
            symbols: 证券代码或代码列表 ('sh.600000' 或 ['sh.600000', 'sz.000001'])
            start_date: 起始日期字符串 (格式 'YYYY-MM-DD' 或 ISO)
            end_date: 结束日期字符串 (格式 'YYYY-MM-DD' 或 ISO)
            columns: 列挑选清单 (如 ['timestamp', 'close', 'volume'])，降低开销
            format: 存储格式 ('auto', 'parquet', 'csv')
            sort: 是否按 (symbol, timestamp) 全局排序
            tz: 可选显式时区覆盖（默认从表 metadata.json 读取）
            
        Returns:
            pl.DataFrame: 查询切片后的数据
        """
        lf = self.scan_series(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
            sort=sort,
            tz=tz,
        )
        preflight_lazy_memory(lf, operation=f"read_series({table_id})", sort=sort)
        return lf.collect()

    def read_matrix(
        self,
        table_id: str,
        fields: Union[str, List[str]],
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dtype: Any = np.float64,
        fill_value: float = float("nan"),
        order: Literal["C", "F"] = "C",
        format: str = "auto",
        dates: Optional[np.ndarray] = None,
        tz: Optional[str] = None,
    ) -> MatrixData:
        """
        提取时间×标的对齐的数值矩阵容器（每字段独立 2D ndarray）。
        不使用 pivot，直接通过 searchsorted 坐标映射预分配直填，消除中间宽表内存膨胀。

        Args:
            table_id: 数据表 ID。
            fields: 要提取的数值字段名或列表。
            symbols: 标的代码或代码列表。
            start_date: 起始日期（'YYYY-MM-DD'）。
            end_date: 结束日期（'YYYY-MM-DD'）。
            dtype: 目标数组元素类型（默认 np.float64；大规模场景可传 np.float32 减半内存）。
            fill_value: 缺失或停牌位置填充值（默认 NaN）。
            order: NumPy 内存布局；'C' 行优先（时间截面连续），'F' 列优先（单标的时间序列连续，适合时序递推）。
            format: 存储格式（'auto' / 'parquet' / 'csv'）。

        Returns:
            MatrixData: 含对齐 dates、symbols 与 arrays[field] 的二维矩阵字典容器。
        """
        if order not in ("C", "F"):
            raise ValueError(f"Unsupported memory order '{order}'. Only 'C' and 'F' are supported.")

        field_list = [fields] if isinstance(fields, str) else list(dict.fromkeys(fields))
        if not field_list:
            raise ValueError("fields must not be empty.")
        if "symbol" in field_list:
            raise ValueError("MatrixData only supports numeric fields; 'symbol' is a string index axis.")

        validate_matrix_fill_value(dtype, fill_value)
        if symbols is not None and not isinstance(symbols, (str, list, tuple)):
            raise TypeError(
                f"symbols must be str, list, tuple, or None, got {type(symbols).__name__}."
            )

        explicit_syms = _normalize_matrix_symbols(symbols)
        preserve_sym_order = isinstance(symbols, (list, tuple))
        req_cols = list(dict.fromkeys(["symbol", "timestamp", *field_list]))
        target_dates = _validate_strictly_increasing_dates(dates) if dates is not None else None
        if preserve_sym_order and len(explicit_syms) == 0:
            empty_dates = target_dates if target_dates is not None else np.empty(0, dtype=np.int64)
            empty_arrays = {
                f: np.empty((len(empty_dates), 0), dtype=dtype, order=order) for f in field_list
            }
            return MatrixData(dates=empty_dates, symbols=[], arrays=empty_arrays)
        # 矩阵填充通过 searchsorted 按 (timestamp, symbol) 坐标直填，无需昂贵的跨分区全局排序
        lf = self.scan_series(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=req_cols,
            format=format,
            sort=False,
            tz=tz,
        )
        if target_dates is not None:
            if len(target_dates) == 0:
                empty_arrays = {f: np.empty((0, len(explicit_syms)), dtype=dtype, order=order) for f in field_list}
                return MatrixData(dates=np.empty(0, dtype=np.int64), symbols=explicit_syms, arrays=empty_arrays)
            lf = lf.filter(
                (pl.col("timestamp") >= int(target_dates[0]))
                & (pl.col("timestamp") <= int(target_dates[-1]))
            )
        preflight_lazy_memory(lf, operation=f"read_matrix({table_id})", sort=False)
        df = lf.collect()

        if df.is_empty():
            empty_dates = target_dates if target_dates is not None else np.empty(0, dtype=np.int64)
            empty_arrays = {
                f: (
                    np.full((len(empty_dates), len(explicit_syms)), fill_value, dtype=dtype, order=order)
                    if len(empty_dates) > 0 and len(explicit_syms) > 0
                    else np.empty((len(empty_dates), len(explicit_syms)), dtype=dtype, order=order)
                )
                for f in field_list
            }
            return MatrixData(dates=empty_dates, symbols=explicit_syms, arrays=empty_arrays)

        missing_fields = [f for f in field_list if f not in df.columns]
        if missing_fields:
            raise KeyError(f"Fields {missing_fields} not found in table '{table_id}'.")

        ts_raw = df.drop_in_place("timestamp").to_numpy()
        sym_raw = df.drop_in_place("symbol").to_numpy()

        resolved_dates = target_dates if target_dates is not None else np.unique(ts_raw).astype(np.int64, copy=False)
        symbols_out = explicit_syms if symbols is not None else np.unique(sym_raw).tolist()

        row_idx = np.searchsorted(resolved_dates, ts_raw)
        sym_arr = np.asarray(symbols_out)
        if preserve_sym_order and len(symbols_out) > 1:
            # 显式 symbols 列表保序去重：先经 argsort 映射二分查表，再还原至调用方原始列序
            sym_order = np.argsort(sym_arr)
            sym_sorted = sym_arr[sym_order]
            pos = np.searchsorted(sym_sorted, sym_raw)
            clamped = np.minimum(pos, len(sym_sorted) - 1)
            in_col = (pos < len(sym_sorted)) & (sym_sorted[clamped] == sym_raw)
            col_idx = sym_order[clamped]
        else:
            col_idx = np.searchsorted(sym_arr, sym_raw)
            in_col = (col_idx < len(symbols_out)) & (
                sym_arr[np.minimum(col_idx, max(len(symbols_out) - 1, 0))] == sym_raw
            )

        # 仅保留同时落在目标 dates 与 symbols_out 内的行
        in_row = (row_idx < len(resolved_dates)) & (
            resolved_dates[np.minimum(row_idx, max(len(resolved_dates) - 1, 0))] == ts_raw
        )
        in_bounds = in_row & in_col
        if not np.all(in_bounds):
            row_idx = row_idx[in_bounds]
            col_idx = col_idx[in_bounds]

        t_len, n_len = len(resolved_dates), len(symbols_out)
        # 预检需覆盖“长表 df 尚未释放 + 目标矩阵分配”的共存内存峰值
        ensure_memory_available(
            df.estimated_size() + len(field_list) * t_len * n_len * np.dtype(dtype).itemsize,
            operation=f"read_matrix({table_id}, {len(field_list)}x{t_len}x{n_len})",
        )
        arrays: Dict[str, np.ndarray] = {}
        all_in_bounds = bool(np.all(in_bounds))
        for f in field_list:
            mat = np.full((t_len, n_len), fill_value, dtype=dtype, order=order)
            raw_col = ts_raw if f == "timestamp" else df.drop_in_place(f).to_numpy()
            vals = raw_col.astype(dtype, copy=False)
            if not all_in_bounds:
                vals = vals[in_bounds]
            mat[row_idx, col_idx] = vals
            arrays[f] = mat

        return MatrixData(dates=resolved_dates, symbols=symbols_out, arrays=arrays)

    def scan_events(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
        tz: Optional[str] = None,
    ) -> pl.LazyFrame:
        """
        惰性扫描【事件/静态 (Event/Field)】数据，返回未物化的 Polars LazyFrame。
        """
        return self._scan_data(
            table_id=table_id,
            target_category="events",
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
            sort=sort,
            tz=tz,
        )

    def read_events(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        tz: Optional[str] = None,
    ) -> pl.DataFrame:
        """
        读取【事件/静态 (Event)】数据
        
        Args:
            table_id: 数据表 ID (如 'ashare.dragon_tiger.eastmoney')
            symbols: 证券代码或代码列表
            start_date: 起始日期字符串
            end_date: 结束日期字符串
            columns: 列挑选清单
            format: 存储格式 ('auto', 'parquet', 'csv')
            tz: 可选显式时区覆盖（默认从表 metadata.json 读取）
            
        Returns:
            pl.DataFrame: 查询切片后的数据
        """
        return self.scan_events(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
            tz=tz,
        ).collect()

    def read_events_as_matrix(
        self,
        table_id: str,
        fields: Union[str, List[str]],
        dates: np.ndarray,
        symbols: List[str],
        *,
        align_by: Literal["exact", "day"] = "day",
        ffill: bool = True,
        fill_value: float = float("nan"),
        dtype: Any = np.float64,
        order: Literal["C", "F"] = "C",
        format: str = "auto",
        tz: Optional[str] = None,
    ) -> MatrixData:
        """
        将稀疏时态事件表对齐到目标 (dates, symbols) 网格，返回 MatrixData。
        支持按日对齐 (align_by='day')、非交易日事件顺延至下一交易日、以及前向填充 (ffill)。
        """
        if order not in ("C", "F"):
            raise ValueError(f"Unsupported memory order '{order}'. Only 'C' and 'F' are supported.")
        if align_by not in ("exact", "day"):
            raise ValueError(f"Unsupported align_by '{align_by}'. Only 'exact' and 'day' are supported.")

        field_list = [fields] if isinstance(fields, str) else list(dict.fromkeys(fields))
        if not field_list:
            raise ValueError("fields must not be empty.")

        target_dates = _validate_strictly_increasing_dates(dates)
        raw_syms = [symbols] if isinstance(symbols, str) else list(symbols)
        target_symbols = list(dict.fromkeys(raw_syms))
        t_len, n_len = len(target_dates), len(target_symbols)

        if t_len == 0 or n_len == 0:
            empty_arrays = {
                f: np.full((t_len, n_len), fill_value, dtype=dtype, order=order) for f in field_list
            }
            return MatrixData(dates=target_dates, symbols=target_symbols, arrays=empty_arrays)

        fmt = self._determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        table_dir = resolve_table_dir(root_dir, table_id, fmt)
        if not table_dir.exists():
            empty_arrays = {
                f: np.full((t_len, n_len), fill_value, dtype=dtype, order=order) for f in field_list
            }
            return MatrixData(dates=target_dates, symbols=target_symbols, arrays=empty_arrays)

        table_tz = self._resolve_table_timezone(table_id, fmt, explicit_tz=tz)
        start_bound = None if ffill else ts_to_iso(int(target_dates[0]), display_tz=table_tz)[:10]
        end_bound = ts_to_iso(int(target_dates[-1]), display_tz=table_tz)[:10]
        req_cols = list(dict.fromkeys(["symbol", "timestamp", *field_list]))

        df = self.scan_events(
            table_id=table_id,
            symbols=target_symbols,
            start_date=start_bound,
            end_date=end_bound,
            columns=req_cols,
            format=fmt,
            tz=table_tz,
        ).collect()

        if df.is_empty():
            arrays = {
                f: np.full((t_len, n_len), fill_value, dtype=dtype, order=order) for f in field_list
            }
            return MatrixData(dates=target_dates, symbols=target_symbols, arrays=arrays)

        missing_fields = [f for f in field_list if f not in df.columns]
        if missing_fields:
            raise KeyError(f"Fields {missing_fields} not found in table '{table_id}'.")

        sym_index = {s: idx for idx, s in enumerate(target_symbols)}
        ev_syms = df["symbol"].to_list()
        col_idx = np.fromiter((sym_index.get(s, -1) for s in ev_syms), dtype=np.int64, count=len(ev_syms))
        ev_ts = df["timestamp"].to_numpy().astype(np.int64, copy=False)

        if align_by == "exact":
            row_idx = np.searchsorted(target_dates, ev_ts)
            valid = (
                (col_idx >= 0)
                & (row_idx < t_len)
                & (target_dates[np.minimum(row_idx, t_len - 1)] == ev_ts)
            )
            valid_rows = row_idx[valid]
            valid_cols = col_idx[valid]
            arrays: Dict[str, np.ndarray] = {}
            for f in field_list:
                mat = np.full((t_len, n_len), np.nan if ffill else fill_value, dtype=dtype, order=order)
                vals = df[f].to_numpy().astype(dtype, copy=False)[valid]
                mat[valid_rows, valid_cols] = vals
                if ffill:
                    _ffill_matrix_inplace(mat)
                    if not np.isnan(fill_value):
                        nan_mask = np.isnan(mat)
                        if np.any(nan_mask):
                            mat[nan_mask] = fill_value
                arrays[f] = mat
            return MatrixData(dates=target_dates, symbols=target_symbols, arrays=arrays)

        # align_by == "day": 先压缩为日频网格再通过 step_to_day 映射回目标时步（支持 DST 与任意时区）
        target_days = ts_array_to_day_keys(target_dates, table_tz)
        daily_days, step_to_day = np.unique(target_days, return_inverse=True)
        d_len = len(daily_days)
        ev_days = ts_array_to_day_keys(ev_ts, table_tz)

        if ffill:
            day_idx = np.searchsorted(daily_days, ev_days, side="left")
            valid = (col_idx >= 0) & (day_idx < d_len)
        else:
            day_idx = np.searchsorted(daily_days, ev_days, side="left")
            valid = (
                (col_idx >= 0)
                & (day_idx < d_len)
                & (daily_days[np.minimum(day_idx, d_len - 1)] == ev_days)
            )

        valid_days = day_idx[valid]
        valid_cols = col_idx[valid]
        arrays = {}
        for f in field_list:
            daily_mat = np.full((d_len, n_len), np.nan if ffill else fill_value, dtype=dtype, order=order)
            vals = df[f].to_numpy().astype(dtype, copy=False)[valid]
            daily_mat[valid_days, valid_cols] = vals
            if ffill:
                _ffill_matrix_inplace(daily_mat)
                if not np.isnan(fill_value):
                    nan_mask = np.isnan(daily_mat)
                    if np.any(nan_mask):
                        daily_mat[nan_mask] = fill_value

            if d_len == t_len:
                arrays[f] = daily_mat
            else:
                out = np.empty((t_len, n_len), dtype=dtype, order=order)
                np.take(daily_mat, step_to_day, axis=0, out=out)
                arrays[f] = out

        return MatrixData(dates=target_dates, symbols=target_symbols, arrays=arrays)

    def scan_fields(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.LazyFrame:
        """
        惰性扫描【静态维表 (Field)】数据（无时间轴），返回未物化的 Polars LazyFrame。
        """
        return self._scan_data(
            table_id=table_id,
            target_category="fields",
            symbols=symbols,
            start_date=None,
            end_date=None,
            columns=columns,
            format=format,
        )

    def read_fields(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.DataFrame:
        """
        读取【静态维表 (Field)】数据（如行业分类、概念板块、股票基础信息）。
        """
        return self.scan_fields(
            table_id=table_id,
            symbols=symbols,
            columns=columns,
            format=format,
        ).collect()
    def _resolve_parquet_source(
        self,
        table_id: str,
        metadata: Optional[dict] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        tz: str = DEFAULT_TIMEZONE,
    ) -> Optional[Union[str, List[str]]]:
        """确定 Parquet 扫描的数据源路径、通配符 Pattern 或按日期剪枝后的分区文件列表。"""
        root_dir = self._resolve_root(table_id, "parquet")
        table_dir = resolve_table_dir(root_dir, table_id, "parquet")
        if metadata is None:
            metadata = load_metadata(root_dir, table_id, "parquet")
        return resolve_parquet_scan_source(
            table_dir,
            metadata=metadata,
            start_date=start_date,
            end_date=end_date,
            tz=tz,
        )

    def _build_parquet_lazy(
        self,
        table_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        tz: str = DEFAULT_TIMEZONE,
    ) -> Optional[pl.LazyFrame]:
        """构建 Parquet 物理扫描 LazyFrame（支持 year/month/day Hive 目录级剪枝与 Schema 对齐）。"""
        root_dir = self._resolve_root(table_id, "parquet")
        table_dir = resolve_table_dir(root_dir, table_id, "parquet")
        if not table_dir.exists():
            return None

        metadata = load_metadata(root_dir, table_id, "parquet")
        source = self._resolve_parquet_source(
            table_id,
            metadata=metadata,
            start_date=start_date,
            end_date=end_date,
            tz=tz,
        )
        if source is None:
            return None

        polars_schema = None
        if metadata and (schema_dict := metadata.get("schema")):
            polars_schema = parse_polars_schema(schema_dict)

        if isinstance(source, list) and not source:
            return pl.LazyFrame(schema=polars_schema) if polars_schema else pl.LazyFrame()
        if isinstance(source, str) and "*" in source and not has_data_files(table_dir, "parquet"):
            return pl.LazyFrame(schema=polars_schema) if polars_schema else pl.LazyFrame()

        try:
            return pl.scan_parquet(source, schema=polars_schema)
        except FileNotFoundError:
            return None

    def _build_csv_lazy(
        self,
        table_id: str,
        fmt: str,
        category: str,
        symbol_list: Optional[List[str]],
        start_date: Optional[str],
        end_date: Optional[str],
        columns: Optional[Union[str, List[str]]],
        tz: str = DEFAULT_TIMEZONE,
    ) -> Optional[pl.LazyFrame]:
        """构建 CSV 物理读取并收敛为统一 LazyFrame，消除重复扫盘与无谓全列拼接。"""
        csv_root = self._resolve_root(table_id, fmt)
        storage = StorageFactory.get_storage(
            storage_format=fmt,
            data_dir=str(csv_root),
            category=category,
            format_suffix=None,
        )

        years = None
        if start_date or end_date:
            s_ymd, e_ymd = date_bounds_to_utc_ymds(start_date, end_date, source_tz=tz)
            if s_ymd is not None or e_ymd is not None:
                base_dir = resolve_table_dir(csv_root, table_id, fmt)
                if base_dir.exists():
                    found_years = []
                    for yd in base_dir.glob("year=*"):
                        if yd.is_dir():
                            try:
                                y = int(yd.name.split("=")[1])
                                if s_ymd is not None and y < s_ymd[0]:
                                    continue
                                if e_ymd is not None and y > e_ymd[0]:
                                    continue
                                found_years.append(y)
                            except (IndexError, ValueError):
                                pass
                    years = sorted(found_years)
                else:
                    years = []

        if years is None:
            base_dir = resolve_table_dir(csv_root, table_id, fmt)
            if base_dir.exists():
                year_dirs = [d.name for d in base_dir.glob("year=*") if d.is_dir()]
                found_years = []
                for yd in year_dirs:
                    try:
                        found_years.append(int(yd.split("=")[1]))
                    except (IndexError, ValueError):
                        pass
                years = sorted(found_years)
            else:
                years = []

        # 为后续统一过滤/排序保留 symbol 与 timestamp 列，最终由后置投影裁剪到精确 columns
        early_cols: Optional[List[str]] = None
        if columns:
            req_cols = [columns] if isinstance(columns, str) else list(columns)
            early_cols = list(dict.fromkeys([*req_cols, "symbol", "timestamp"]))

        dfs: List[pl.DataFrame] = []
        if category == "timeseries":
            target_symbols = symbol_list if symbol_list is not None else storage.get_all_symbols(table_id)
            for y in years:
                for sym in target_symbols:
                    df_part = storage.read_series(table_id, sym, y)
                    if not df_part.is_empty():
                        if early_cols:
                            df_part = self._apply_column_selection(df_part, early_cols)
                        dfs.append(df_part)
        else:
            if storage._is_flat_event(table_id):
                df_part = storage.read_event(table_id)
                if not df_part.is_empty():
                    if early_cols:
                        df_part = self._apply_column_selection(df_part, early_cols)
                    dfs.append(df_part)
            else:
                for y in years:
                    df_part = storage.read_event(table_id, y)
                    if not df_part.is_empty():
                        if early_cols:
                            df_part = self._apply_column_selection(df_part, early_cols)
                        dfs.append(df_part)

        if not dfs:
            return None
        return pl.concat(dfs, how="vertical_relaxed").lazy()

    def _scan_data(
        self,
        table_id: str,
        target_category: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
        tz: Optional[str] = None,
    ) -> pl.LazyFrame:
        """底层统一惰性扫描与切片核心实现：Parquet 与 CSV 共用同一后置过滤、排序与投影契约。"""
        if symbols is None:
            symbol_list = None
        elif isinstance(symbols, str):
            symbol_list = [symbols]
        elif isinstance(symbols, (list, tuple)):
            symbol_list = list(symbols)
        else:
            raise TypeError(
                f"symbols must be str, list, tuple, or None, got {type(symbols).__name__}."
            )

        fmt = self._determine_format(table_id, format)
        root_dir = self._resolve_root(table_id, fmt)
        table_dir = resolve_table_dir(root_dir, table_id, fmt)
        if not table_dir.exists():
            return pl.LazyFrame()

        table_tz = self._resolve_table_timezone(table_id, fmt, explicit_tz=tz)
        # 存在 metadata.json 时严格读取其 category（缺失即报错）；无 metadata.json 的物理探测沿用调用方显式 target_category
        category = (
            self._get_table_category(table_id, fmt)
            if (table_dir / "metadata.json").is_file()
            else target_category
        )
        start_ts = parse_date_to_ts(start_date, source_tz=table_tz) if start_date else None
        end_ts = align_to_day_end(parse_date_to_ts(end_date, source_tz=table_tz), display_tz=table_tz) if end_date else None

        if fmt == "parquet":
            q = self._build_parquet_lazy(table_id, start_date=start_date, end_date=end_date, tz=table_tz)
        else:
            q = self._build_csv_lazy(
                table_id=table_id,
                fmt=fmt,
                category=category,
                symbol_list=symbol_list,
                start_date=start_date,
                end_date=end_date,
                columns=columns,
                tz=table_tz,
            )

        if q is None:
            return pl.LazyFrame()

        try:
            schema_names = set(q.collect_schema().names())
        except FileNotFoundError:
            return pl.LazyFrame()

        if not schema_names:
            return pl.LazyFrame()

        # 1. symbol 过滤（显式空列表 [] 时返回 0 行而非跳过过滤）
        if symbol_list is not None and "symbol" in schema_names:
            q = q.filter(pl.col("symbol").is_in(symbol_list))

        # 2. timestamp 时间范围过滤
        if "timestamp" in schema_names:
            if start_ts is not None:
                q = q.filter(pl.col("timestamp") >= start_ts)
            if end_ts is not None:
                q = q.filter(pl.col("timestamp") <= end_ts)

        # 3. 统一排序契约（Parquet 与 CSV 完全一致）；聚合或坐标映射场景可设 sort=False 跳过
        if sort:
            if category == "timeseries" and "timestamp" in schema_names and "symbol" in schema_names:
                q = q.sort(["symbol", "timestamp"])
            elif "timestamp" in schema_names:
                q = q.sort("timestamp")

        # 4. 统一列投影裁剪
        if columns:
            col_list = [columns] if isinstance(columns, str) else columns
            valid_cols = [c for c in col_list if c in schema_names]
            q = q.select(valid_cols) if valid_cols else q.select([])

        return q

    def _read_data(
        self,
        table_id: str,
        target_category: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto"
    ) -> pl.DataFrame:
        """兼容内部调用：物化 _scan_data 结果。"""
        return self._scan_data(
            table_id=table_id,
            target_category=target_category,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
        ).collect()


_READER_CACHE_LOCK = threading.Lock()
_READER_CACHE: Dict[Tuple[str, Tuple[str, ...]], DataReader] = {}


def get_data_reader(data_dir: Optional[Union[str, Path]] = None) -> DataReader:
    """按 (data_dir, mounts) 获取或复用缓存的 DataReader 实例。"""
    resolved_dir = str(Path(data_dir)) if data_dir else ""
    resolved_mounts = tuple(str(Path(m)) for m in settings.mounts) if data_dir is None else ()
    cache_key = (resolved_dir, resolved_mounts)

    with _READER_CACHE_LOCK:
        reader = _READER_CACHE.get(cache_key)
        if reader is None:
            reader = DataReader(data_dir=data_dir)
            _READER_CACHE[cache_key] = reader
        return reader


# 快捷工具 API 函数
def scan_series(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    sort: bool = True,
    tz: Optional[str] = None,
) -> pl.LazyFrame:
    """惰性扫描时间序列数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).scan_series(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
        sort=sort,
        tz=tz,
    )


def read_series(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    tz: Optional[str] = None,
) -> pl.DataFrame:
    """读取时间序列数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).read_series(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
        tz=tz,
    )


def read_matrix(
    table_id: str,
    fields: Union[str, List[str]],
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    dtype: Any = np.float64,
    fill_value: float = float("nan"),
    order: Literal["C", "F"] = "C",
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    dates: Optional[np.ndarray] = None,
    tz: Optional[str] = None,
) -> MatrixData:
    """提取时间×标的对齐的数值矩阵容器的快捷函数"""
    return get_data_reader(data_dir=data_dir).read_matrix(
        table_id=table_id,
        fields=fields,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        dtype=dtype,
        fill_value=fill_value,
        order=order,
        format=format,
        dates=dates,
        tz=tz,
    )


def scan_events(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    sort: bool = True,
    tz: Optional[str] = None,
) -> pl.LazyFrame:
    """惰性扫描事件/静态数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).scan_events(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
        sort=sort,
        tz=tz,
    )


def read_events(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    tz: Optional[str] = None,
) -> pl.DataFrame:
    """读取事件/静态数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).read_events(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
        tz=tz,
    )


def read_events_as_matrix(
    table_id: str,
    fields: Union[str, List[str]],
    dates: np.ndarray,
    symbols: List[str],
    *,
    align_by: Literal["exact", "day"] = "day",
    ffill: bool = True,
    fill_value: float = float("nan"),
    dtype: Any = np.float64,
    order: Literal["C", "F"] = "C",
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
    tz: Optional[str] = None,
) -> MatrixData:
    """将稀疏事件表对齐为 MatrixData 的快捷函数"""
    return get_data_reader(data_dir=data_dir).read_events_as_matrix(
        table_id=table_id,
        fields=fields,
        dates=dates,
        symbols=symbols,
        align_by=align_by,
        ffill=ffill,
        fill_value=fill_value,
        dtype=dtype,
        order=order,
        format=format,
        tz=tz,
    )


def scan_fields(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> pl.LazyFrame:
    """惰性扫描静态维表数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).scan_fields(
        table_id=table_id,
        symbols=symbols,
        columns=columns,
        format=format,
    )


def read_fields(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
    data_dir: Optional[Union[str, Path]] = None,
) -> pl.DataFrame:
    """读取静态维表数据的快捷函数"""
    return get_data_reader(data_dir=data_dir).read_fields(
        table_id=table_id,
        symbols=symbols,
        columns=columns,
        format=format,
    )
