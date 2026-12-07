"""
cq/data/service/adjuster.py

数据复权计算服务模块。
提供基于 Polars 向量化计算的动态后复权算法 (DataFrame 路径) 与
基于日频因子载体 AdjustmentFactors 的矩阵复权引擎 (Matrix 路径，支持 1d/5m/1m 跨频复用)。
"""

from dataclasses import dataclass
from typing import Any, Callable, List, Literal, Optional, Sequence, Union
import warnings
import numpy as np
import polars as pl

from cq.data.service.models import MatrixData
from cq.data.service.protocols import DataReaderProtocol, MetadataReaderProtocol
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.reader import DataReader, get_data_reader, ts_array_to_day_keys, ts_to_local_date_expr
from cq.data.service.metadata_reader import MetadataReader
from cq.data.utils.time_utils import DEFAULT_TIMEZONE


@dataclass(slots=True)
class AdjustmentFactors:
    """
    日频后复权因子矩阵载体 (D, N)。
    按交易日维度驻留内存，支持 1d/5m/1m 任意多周期共享映射与反复复用。
    """

    daily_days: np.ndarray
    symbols: List[str]
    daily_factors: np.ndarray
    tz: str = DEFAULT_TIMEZONE

    @property
    def shape(self) -> tuple[int, int]:
        """返回日频因子矩阵维度 (D, N)。"""
        return (len(self.daily_days), len(self.symbols))

    def step_indices(self, dates: np.ndarray) -> np.ndarray:
        """
        将任意毫秒级时间戳数组 (1d/5m/1m) 映射到日频因子矩阵的行索引。
        若目标日期超出已加载日频网格，显式抛出 ValueError。
        """
        target_dates = np.asarray(dates, dtype=np.int64)
        if len(target_dates) == 0:
            return np.empty(0, dtype=np.int64)
        if len(self.daily_days) == 0:
            raise ValueError("AdjustmentFactors has no daily_days to map target dates.")

        target_days = ts_array_to_day_keys(target_dates, self.tz)
        idx = np.searchsorted(self.daily_days, target_days, side="left")
        clamped = np.minimum(idx, len(self.daily_days) - 1)
        if not np.all((idx < len(self.daily_days)) & (self.daily_days[clamped] == target_days)):
            raise ValueError("Target dates contain trading days not covered by AdjustmentFactors.")
        return idx

    def for_dates(self, dates: np.ndarray) -> np.ndarray:
        """
        按目标时间戳数组提取对齐后的 (T, N) 因子矩阵。
        当目标时间轴本身就是连续日频时零拷贝返回 daily_factors。
        """
        target_dates = np.asarray(dates, dtype=np.int64)
        if len(target_dates) == 0:
            return np.empty((0, len(self.symbols)), dtype=self.daily_factors.dtype)

        idx = self.step_indices(target_dates)
        if len(idx) == len(self.daily_days) and np.array_equal(idx, np.arange(len(self.daily_days))):
            return self.daily_factors
        return self.daily_factors[idx]

    def slice(
        self,
        *,
        dates: Optional[np.ndarray] = None,
        symbols: Optional[Sequence[str]] = None,
    ) -> "AdjustmentFactors":
        """按目标时间轴与标的列表切出子集因子载体，供分批迭代 O(1) 复用。"""
        sub_days = self.daily_days
        sub_factors = self.daily_factors
        if dates is not None:
            target_dates = np.asarray(dates, dtype=np.int64)
            if len(target_dates) == 0:
                sub_days = np.empty(0, dtype=np.int64)
                sub_factors = sub_factors[:0]
            else:
                target_days = np.unique(ts_array_to_day_keys(target_dates, self.tz))
                day_idx = np.searchsorted(self.daily_days, target_days, side="left")
                clamped = np.minimum(day_idx, max(len(self.daily_days) - 1, 0))
                if len(self.daily_days) == 0 or not np.all(
                    (day_idx < len(self.daily_days)) & (self.daily_days[clamped] == target_days)
                ):
                    raise ValueError("Target dates contain trading days not covered by AdjustmentFactors.")
                sub_days = target_days
                sub_factors = sub_factors[day_idx]

        sub_syms = self.symbols
        if symbols is not None:
            sym_list = list(symbols)
            if sym_list != self.symbols:
                sym_map = {s: idx for idx, s in enumerate(self.symbols)}
                col_idx = [sym_map[s] for s in sym_list]
                sub_syms = sym_list
                sub_factors = sub_factors[:, col_idx]

        return AdjustmentFactors(
            daily_days=sub_days,
            symbols=sub_syms,
            daily_factors=sub_factors,
            tz=self.tz,
        )

    def _multiply_by_day_idx(self, arr: np.ndarray, idx: np.ndarray, out: np.ndarray) -> None:
        """按连续交易日切片广播乘入因子，避免分配完整 (T, N) 临时因子矩阵。"""
        t_len = len(idx)
        if t_len == 0:
            return
        boundaries = np.flatnonzero(idx[1:] != idx[:-1]) + 1
        # 正常时间轴按日连续，分段数约为交易日数；零拷贝 1D 切片广播乘即可
        if len(boundaries) <= max(len(self.daily_days) * 2, 64):
            starts = np.empty(len(boundaries) + 1, dtype=np.int64)
            ends = np.empty(len(boundaries) + 1, dtype=np.int64)
            starts[0] = 0
            starts[1:] = boundaries
            ends[:-1] = boundaries
            ends[-1] = t_len
            for s, e in zip(starts.tolist(), ends.tolist()):
                np.multiply(arr[s:e], self.daily_factors[int(idx[s])], out=out[s:e])
            return

        # 非单调乱序 dates 兜底：固定小块切片，防止峰值内存膨胀
        chunk_size = 2048
        for s in range(0, t_len, chunk_size):
            e = min(s + chunk_size, t_len)
            np.multiply(arr[s:e], self.daily_factors[idx[s:e]], out=out[s:e])

    def apply_array(
        self,
        arr: np.ndarray,
        dates: np.ndarray,
        *,
        inplace: bool = False,
        out: Optional[np.ndarray] = None,
    ) -> np.ndarray:
        """将复权因子应用到单个 (T, N) 二维价格数组。"""
        expected_shape = (len(dates), len(self.symbols))
        if arr.shape != expected_shape:
            raise ValueError(
                f"Array shape {arr.shape} does not match expected {expected_shape}."
            )
        if len(dates) == 0 or len(self.symbols) == 0:
            return out if out is not None else (arr if inplace else arr.copy())

        idx = self.step_indices(dates)
        if out is not None:
            self._multiply_by_day_idx(arr, idx, out)
            return out
        if inplace:
            self._multiply_by_day_idx(arr, idx, arr)
            return arr
        dst = np.empty_like(arr)
        self._multiply_by_day_idx(arr, idx, dst)
        return dst

    def apply(
        self,
        matrix: MatrixData,
        price_fields: Optional[Sequence[str]] = None,
        *,
        inplace: bool = False,
    ) -> MatrixData:
        """
        将复权因子应用到 MatrixData 的价格列。
        inplace=False 时仅复制受影响的价格列，非价格列（如 volume/amount）零拷贝共享引用。
        """
        if matrix.symbols != self.symbols:
            raise ValueError(
                f"Matrix symbols {matrix.symbols} do not match AdjustmentFactors symbols {self.symbols}."
            )

        target_fields = price_fields if price_fields is not None else DataAdjuster.PRICE_COLUMNS
        price_cols = [c for c in target_fields if c in matrix]

        if matrix.shape[0] == 0 or not price_cols:
            if inplace:
                return matrix
            return MatrixData(
                dates=matrix.dates,
                symbols=list(matrix.symbols),
                arrays=dict(matrix.arrays),
            )

        idx = self.step_indices(matrix.dates)
        if inplace:
            for col in price_cols:
                arr = matrix.arrays[col]
                self._multiply_by_day_idx(arr, idx, arr)
            return matrix

        new_arrays = {}
        for col, arr in matrix.arrays.items():
            if col in price_cols:
                dst = np.empty_like(arr)
                self._multiply_by_day_idx(arr, idx, dst)
                new_arrays[col] = dst
            else:
                new_arrays[col] = arr
        return MatrixData(
            dates=matrix.dates,
            symbols=list(matrix.symbols),
            arrays=new_arrays,
        )


class DataAdjuster:
    """
    数据复权计算核心服务类。
    利用 Polars 内存向量化，将 K 线数据与复权因子数据按 [symbol, date] 关联并完成价格列的后复权折算。
    """

    PRICE_COLUMNS: Sequence[str] = ("open", "high", "low", "close", "preclose")

    @classmethod
    def adjust_lazy(
        cls,
        lf_kline: pl.LazyFrame,
        lf_factor: Optional[pl.LazyFrame] = None,
        *,
        price_columns: Optional[Sequence[str]] = None,
        preserve_order: bool = False,
        sort: bool = True,
        tz: str = DEFAULT_TIMEZONE,
    ) -> pl.LazyFrame:
        """
        基于 Polars LazyFrame 的惰性后复权折算引擎。
        优先使用 Int64 交易日键做 join_asof，避免额外字符串分配与重复全表排序。
        """
        kline_names = set(lf_kline.collect_schema().names())
        if not kline_names:
            return lf_kline

        target_cols = price_columns if price_columns is not None else cls.PRICE_COLUMNS
        price_cols = [c for c in target_cols if c in kline_names]
        if not price_cols or lf_factor is None:
            return lf_kline

        factor_names = set(lf_factor.collect_schema().names())
        if "back_adj_factor" not in factor_names or "symbol" not in factor_names:
            return lf_kline

        if "timestamp" in kline_names and "timestamp" in factor_names:
            date_expr = ts_to_local_date_expr("timestamp", tz, dtype=pl.Int32)
            kline_date_expr = date_expr
            factor_date_expr = date_expr
        else:
            def _fallback_date_expr(col_names: Sequence[str]) -> Optional[pl.Expr]:
                for str_col in ("datetime", "date"):
                    if str_col in col_names:
                        return pl.col(str_col).str.slice(0, 10).str.to_date("%Y-%m-%d").cast(pl.Int32)
                if "timestamp" in col_names:
                    return ts_to_local_date_expr("timestamp", tz, dtype=pl.Int32)
                return None

            kline_date_expr = _fallback_date_expr(kline_names)
            factor_date_expr = _fallback_date_expr(factor_names)
            if kline_date_expr is None or factor_date_expr is None:
                return lf_kline

        lf_k = lf_kline.with_columns(kline_date_expr.alias("_date_key"))
        if preserve_order:
            lf_k = lf_k.with_row_index("_orig_idx")
        lf_k = lf_k.sort("_date_key")

        lf_f = (
            lf_factor.with_columns(factor_date_expr.alias("_date_key"))
            .select(["symbol", "_date_key", "back_adj_factor"])
            .filter(pl.col("back_adj_factor").is_not_null())
            .unique(subset=["symbol", "_date_key"], keep="last")
            .sort("_date_key")
        )

        lf_joined = lf_k.join_asof(
            lf_f,
            on="_date_key",
            by="symbol",
            strategy="backward",
            check_sortedness=False,
        ).drop("_date_key")

        lf_joined = lf_joined.with_columns(pl.col("back_adj_factor").fill_null(1.0))

        adjust_exprs = [
            (pl.col(c) * pl.col("back_adj_factor")).alias(c)
            for c in price_cols
        ]
        if "adjust_flag" in kline_names:
            adjust_exprs.append(pl.lit("adj").alias("adjust_flag"))

        lf_result = lf_joined.with_columns(adjust_exprs).drop("back_adj_factor")

        if preserve_order:
            lf_result = lf_result.sort("_orig_idx").drop("_orig_idx")
        elif sort:
            if "symbol" in kline_names and "timestamp" in kline_names:
                lf_result = lf_result.sort(["symbol", "timestamp"])
            elif "timestamp" in kline_names:
                lf_result = lf_result.sort("timestamp")

        return lf_result

    @classmethod
    def adjust(
        cls,
        df_kline: pl.DataFrame,
        df_factor: Optional[pl.DataFrame] = None,
        *,
        price_columns: Optional[Sequence[str]] = None,
        tz: str = DEFAULT_TIMEZONE,
    ) -> pl.DataFrame:
        """
        利用 Polars 向量化，将 df_kline 与 df_factor 关联并完成价格列的后复权折算。
        具备自动 backward asof join、forward_fill、fill_null(1.0)、停牌与多标的分组安全隔离。
        """
        if df_kline.is_empty():
            return df_kline

        if df_factor is None or df_factor.is_empty() or "back_adj_factor" not in df_factor.columns:
            return df_kline

        return cls.adjust_lazy(
            df_kline.lazy(),
            df_factor.lazy(),
            price_columns=price_columns,
            preserve_order=True,
            sort=False,
            tz=tz,
        ).collect()

    @classmethod
    def load_factors(
        cls,
        dates: np.ndarray,
        symbols: List[str],
        factor_table_id: str,
        *,
        field: str = "back_adj_factor",
        dtype: Any = np.float64,
        order: Literal["C", "F"] = "C",
        format: str = "auto",
        reader: Optional[DataReaderProtocol] = None,
        metadata_reader: Optional[MetadataReaderProtocol] = None,
        tz: Optional[str] = None,
    ) -> AdjustmentFactors:
        """
        加载并构建日频后复权因子载体 (AdjustmentFactors)。
        无论目标时间轴为 1d、5m 还是 1m，均仅按唯一交易日压缩对齐，避免分钟级矩阵膨胀。
        """
        target_dates = np.asarray(dates, dtype=np.int64)
        target_symbols = list(symbols)
        if len(target_dates) == 0 or len(target_symbols) == 0:
            return AdjustmentFactors(
                daily_days=np.empty(0, dtype=np.int64),
                symbols=target_symbols,
                daily_factors=np.empty((0, len(target_symbols)), dtype=dtype, order=order),
                tz=tz or DEFAULT_TIMEZONE,
            )

        active_reader = reader if reader is not None else get_data_reader()
        active_meta = metadata_reader
        if active_meta is None and isinstance(active_reader, DataReader):
            active_meta = (
                MetadataReader()
                if reader is None
                else MetadataReader(data_dir=active_reader.data_dir)
            )

        # 严格防御：因子表本身在本地不存在或记录为 0 行时显式抛错，严禁静默全 1.0 假复权
        if active_meta is not None:
            formats = active_meta.list_formats(factor_table_id)
            if not formats or (format != "auto" and format.lower() not in formats):
                raise FileNotFoundError(
                    f"Adjustment factor table '{factor_table_id}' (format={format!r}) not found on disk."
                )
            if active_meta.get_row_count(factor_table_id, format=format) == 0:
                raise ValueError(
                    f"Adjustment factor table '{factor_table_id}' (format={format!r}) contains 0 rows."
                )

        if tz is not None:
            factor_tz = tz
        elif active_meta is not None and hasattr(active_meta, "get_timezone"):
            factor_tz = active_meta.get_timezone(factor_table_id, format=format)
        else:
            raise ValueError(
                f"Cannot resolve timezone for adjustment factor table '{factor_table_id}': "
                "pass explicit 'tz' or provide 'metadata_reader'."
            )

        target_days = ts_array_to_day_keys(target_dates, factor_tz)
        daily_days, first_idx = np.unique(target_days, return_index=True)
        daily_ts = target_dates[first_idx]

        factor_mat = active_reader.read_events_as_matrix(
            table_id=factor_table_id,
            fields=field,
            dates=daily_ts,
            symbols=target_symbols,
            align_by="day",
            ffill=True,
            fill_value=1.0,
            dtype=dtype,
            order=order,
            format=format,
            tz=factor_tz,
        )
        mat = factor_mat[field]

        # 复权因子物理合法性防御：禁止 NaN 或 <= 0 的因子污染价格矩阵
        invalid = np.isnan(mat) | (mat <= 0.0)
        if np.any(invalid):
            mat = mat.copy()
            mat[invalid] = 1.0

        return AdjustmentFactors(
            daily_days=daily_days,
            symbols=target_symbols,
            daily_factors=mat,
            tz=factor_tz,
        )

    @classmethod
    def _resolve_kline_table_id(
        cls,
        *,
        market: str,
        freq: str,
        adj_mode: str,
        kline_source: Optional[str] = None,
        domain: str = "kline",
        format: str = "auto",
        metadata_reader: Optional[MetadataReaderProtocol] = None,
    ) -> Optional[str]:
        """按结构化维度 (market/domain/freq/adj/source) 解析 table_id：优先注册表，次之本地 metadata attrs。"""
        matches = ProviderManager.find_tables(
            source=kline_source,
            market=market,
            domain=domain,
            freq=freq,
            adj=adj_mode,
        )
        if len(matches) == 1:
            return matches[0].table_id
        if len(matches) > 1:
            raise ValueError(
                f"Ambiguous kline tables for market={market!r}, freq={freq!r}, "
                f"adj={adj_mode!r}, source={kline_source!r}: {[m.table_id for m in matches]}"
            )

        if metadata_reader is not None:
            local_matches = metadata_reader.find_tables(
                format=format,
                market=market,
                domain=domain,
                freq=freq,
                adj=adj_mode,
            )
            if kline_source is not None:
                filtered_local: List[str] = []
                for tid in local_matches:
                    spec = ProviderManager.get_table_spec(tid)
                    if spec is not None:
                        if spec.source == kline_source:
                            filtered_local.append(tid)
                        continue
                    if metadata_reader.get_attrs(tid, format=format).get("source") == kline_source:
                        filtered_local.append(tid)
                local_matches = filtered_local
            if len(local_matches) == 1:
                return local_matches[0]
            if len(local_matches) > 1:
                raise ValueError(
                    f"Ambiguous local kline tables for market={market!r}, freq={freq!r}, "
                    f"adj={adj_mode!r}, source={kline_source!r}: {local_matches}"
                )
        return None

    @classmethod
    def resolve_matrix(
        cls,
        *,
        market: str,
        kline_source: Optional[str] = None,
        freq: str = "1d",
        domain: str = "kline",
        factor_table_id: Optional[str] = None,
        fields: Union[str, List[str], Sequence[str]] = ("open", "high", "low", "close", "volume"),
        adj: str = "raw",
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dtype: Any = np.float64,
        fill_value: float = float("nan"),
        order: Literal["C", "F"] = "C",
        format: str = "auto",
        reader: Optional[DataReaderProtocol] = None,
        metadata_reader: Optional[MetadataReaderProtocol] = None,
        validate_table_id: Optional[Callable[[str], None]] = None,
    ) -> MatrixData:
        """
        统一矩阵读取与后复权解析入口：
        - 全程基于结构化维度 (market/domain/freq/adj/source) 从 ProviderManager 或本地 metadata attrs 定位表
        - adj='raw': 直接读取原始行情矩阵
        - adj='adj': 优先直读静态 adj 表，缺失时读取 raw 矩阵并应用日频后复权因子原地折算
        """
        if adj not in ("raw", "adj"):
            raise ValueError(
                f"Unsupported adjustment mode '{adj}'. Only 'raw' and 'adj' are supported."
            )

        field_list = [fields] if isinstance(fields, str) else list(fields)
        active_reader = reader if reader is not None else get_data_reader()
        active_meta = metadata_reader
        if active_meta is None:
            active_meta = (
                MetadataReader(data_dir=active_reader.data_dir)
                if isinstance(active_reader, DataReader)
                else MetadataReader()
            )

        if adj == "raw":
            raw_table_id = cls._resolve_kline_table_id(
                market=market,
                kline_source=kline_source,
                freq=freq,
                adj_mode="raw",
                domain=domain,
                format=format,
                metadata_reader=active_meta,
            )
            if not raw_table_id:
                raise ValueError(
                    f"No raw kline table found for market={market!r}, freq={freq!r}, source={kline_source!r}."
                )
            if validate_table_id is not None:
                validate_table_id(raw_table_id)
            return active_reader.read_matrix(
                table_id=raw_table_id,
                fields=field_list,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                dtype=dtype,
                fill_value=fill_value,
                order=order,
                format=format,
            )

        # 1. 第一优先级：仅当静态 adj 表在本地物理存在时直读，避免吞异常掩盖真实磁盘损坏
        adj_table_id = cls._resolve_kline_table_id(
            market=market,
            kline_source=kline_source,
            freq=freq,
            adj_mode="adj",
            domain=domain,
            format=format,
            metadata_reader=active_meta,
        )
        if adj_table_id and active_meta.list_formats(adj_table_id):
            if validate_table_id is not None:
                validate_table_id(adj_table_id)
            m_static = active_reader.read_matrix(
                table_id=adj_table_id,
                fields=field_list,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                dtype=dtype,
                fill_value=fill_value,
                order=order,
                format=format,
            )
            if m_static.shape[0] > 0:
                return m_static

        # 2. 第二优先级：raw 矩阵 + 日频因子载体动态折算
        raw_table_id = cls._resolve_kline_table_id(
            market=market,
            kline_source=kline_source,
            freq=freq,
            adj_mode="raw",
            domain=domain,
            format=format,
            metadata_reader=active_meta,
        )
        if not raw_table_id:
            raise ValueError(
                f"No raw kline table found for market={market!r}, freq={freq!r}, source={kline_source!r}."
            )
        if validate_table_id is not None:
            validate_table_id(raw_table_id)
        m_raw = active_reader.read_matrix(
            table_id=raw_table_id,
            fields=field_list,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            format=format,
        )
        if m_raw.shape[0] == 0 or not any(c in m_raw for c in cls.PRICE_COLUMNS):
            return m_raw

        resolved_factor_id = factor_table_id
        if not resolved_factor_id and market:
            same_source = ProviderManager.find_tables(
                source=kline_source, market=market, domain="adj_factor"
            )
            if len(same_source) == 1:
                resolved_factor_id = same_source[0].table_id
            else:
                all_factors = ProviderManager.find_tables(market=market, domain="adj_factor")
                if len(all_factors) == 1:
                    resolved_factor_id = all_factors[0].table_id
                elif len(all_factors) > 1:
                    raise ValueError(
                        f"Multiple adj_factor tables exist for market={market!r}: "
                        f"{[f.table_id for f in all_factors]}. Please specify factor_table_id explicitly."
                    )

        if not resolved_factor_id:
            raise ValueError("factor_table_id is required for dynamic matrix adjustment.")
        if validate_table_id is not None:
            validate_table_id(resolved_factor_id)

        resolved_tz: Optional[str] = None
        if hasattr(active_meta, "get_timezone"):
            raw_tz = active_meta.get_timezone(raw_table_id, format=format)
            factor_tz = active_meta.get_timezone(resolved_factor_id, format=format)
            if raw_tz != factor_tz:
                raise ValueError(
                    f"Timezone mismatch between kline table '{raw_table_id}' ({raw_tz!r}) "
                    f"and factor table '{resolved_factor_id}' ({factor_tz!r})."
                )
            resolved_tz = raw_tz

        factors = cls.load_factors(
            dates=m_raw.dates,
            symbols=m_raw.symbols,
            factor_table_id=resolved_factor_id,
            dtype=dtype,
            order=order,
            format=format,
            reader=active_reader,
            metadata_reader=active_meta,
            tz=resolved_tz,
        )
        return factors.apply(m_raw, inplace=True)
