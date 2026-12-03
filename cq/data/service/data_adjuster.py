"""
cq/data/service/data_adjuster.py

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
from cq.data.service.data_reader import DataReader, get_data_reader
from cq.data.service.metadata_reader import MetadataReader

_TZ_OFFSET_MS = 8 * 3600 * 1000
_DAY_MS = 86400 * 1000
_CLOSE_OFFSET_MS = 15 * 3600 * 1000


@dataclass(slots=True)
class AdjustmentFactors:
    """
    日频后复权因子矩阵载体 (D, N)。
    按交易日维度驻留内存，支持 1d/5m/1m 任意多周期共享映射与反复复用。
    """

    daily_days: np.ndarray
    symbols: List[str]
    daily_factors: np.ndarray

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

        target_days = (target_dates + _TZ_OFFSET_MS) // _DAY_MS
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

        factors = self.for_dates(dates)
        if out is not None:
            np.multiply(arr, factors, out=out)
            return out
        if inplace:
            np.multiply(arr, factors, out=arr)
            return arr
        return np.multiply(arr, factors)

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

        factors = self.for_dates(matrix.dates)
        if inplace:
            for col in price_cols:
                np.multiply(matrix.arrays[col], factors, out=matrix.arrays[col])
            return matrix

        new_arrays = {}
        for col, arr in matrix.arrays.items():
            if col in price_cols:
                new_arrays[col] = np.multiply(arr, factors)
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
    def adjust(
        cls,
        df_kline: pl.DataFrame,
        df_factor: Optional[pl.DataFrame] = None,
        *,
        price_columns: Optional[Sequence[str]] = None,
    ) -> pl.DataFrame:
        """
        利用 Polars 向量化，将 df_kline 与 df_factor 关联并完成价格列的后复权折算。
        具备自动 backward asof join、forward_fill、fill_null(1.0)、停牌与多标的分组安全隔离。

        Args:
            df_kline: 原始 K 线 DataFrame (需包含 symbol、datetime/timestamp 及 open/high/low/close 等)
            df_factor: 复权因子 DataFrame (包含 symbol、datetime/timestamp、back_adj_factor)
            price_columns: 可选的待复权列名序列；未指定时使用 cls.PRICE_COLUMNS

        Returns:
            pl.DataFrame: 后复权折算后的 K 线 DataFrame
        """
        if df_kline.is_empty():
            return df_kline

        # 检查是否有需要复权的价格列
        target_cols = price_columns if price_columns is not None else cls.PRICE_COLUMNS
        price_cols = [c for c in target_cols if c in df_kline.columns]
        if not price_cols:
            return df_kline

        # 如果因子表为空或不存在，默认全量因子为 1.0 (价格保持不变)
        if df_factor is None or df_factor.is_empty() or "back_adj_factor" not in df_factor.columns:
            return df_kline

        # 提取 K 线的日期匹配键 (_date_key)
        if "datetime" in df_kline.columns:
            kline_date_expr = pl.col("datetime").str.slice(0, 10)
        elif "date" in df_kline.columns:
            kline_date_expr = pl.col("date").str.slice(0, 10)
        elif "timestamp" in df_kline.columns:
            kline_date_expr = pl.from_epoch(pl.col("timestamp"), time_unit="ms").dt.strftime("%Y-%m-%d")
        else:
            return df_kline

        # 提取 因子表的日期匹配键 (_date_key)
        if "datetime" in df_factor.columns:
            factor_date_expr = pl.col("datetime").str.slice(0, 10)
        elif "date" in df_factor.columns:
            factor_date_expr = pl.col("date").str.slice(0, 10)
        elif "timestamp" in df_factor.columns:
            factor_date_expr = pl.from_epoch(pl.col("timestamp"), time_unit="ms").dt.strftime("%Y-%m-%d")
        else:
            return df_kline

        # 准备带日期键与原始索引的 K 线
        df_k = df_kline.with_columns(
            kline_date_expr.alias("_date_key")
        ).with_row_index("_orig_idx").sort("_date_key")

        # 准备因子表，按 symbol 和 _date_key 去重并排序 (保留当日最新因子)
        df_f = (
            df_factor.with_columns(factor_date_expr.alias("_date_key"))
            .select(["symbol", "_date_key", "back_adj_factor"])
            .filter(pl.col("back_adj_factor").is_not_null())
            .unique(subset=["symbol", "_date_key"], keep="last")
            .sort("_date_key")
        )

        # 执行 Asof Join (向后追溯最近的历史已知有效因子)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            df_joined = (
                df_k.join_asof(
                    df_f,
                    on="_date_key",
                    by="symbol",
                    strategy="backward"
                )
                .sort("_orig_idx")
                .drop(["_orig_idx", "_date_key"])
            )

        # 补全缺失因子为 1.0 (次新股或无因子记录标的保底)
        df_joined = df_joined.with_columns(
            pl.col("back_adj_factor").fill_null(1.0)
        )

        # 对价格列执行向量化乘法折算
        adjust_exprs = [
            (pl.col(c) * pl.col("back_adj_factor")).alias(c)
            for c in price_cols
        ]

        # 如果存在 adjust_flag 列，更新其标识为 'adj'
        if "adjust_flag" in df_joined.columns:
            adjust_exprs.append(pl.lit("adj").alias("adjust_flag"))

        df_result = df_joined.with_columns(adjust_exprs).drop("back_adj_factor")

        return df_result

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
            )

        target_days = (target_dates + _TZ_OFFSET_MS) // _DAY_MS
        daily_days = np.unique(target_days)
        daily_ts = daily_days * _DAY_MS - _TZ_OFFSET_MS + _CLOSE_OFFSET_MS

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

        # 1. 第一优先级：尝试直读已存在的静态 adj 表
        adj_table_id = cls._resolve_kline_table_id(
            market=market,
            kline_source=kline_source,
            freq=freq,
            adj_mode="adj",
            domain=domain,
            format=format,
            metadata_reader=active_meta,
        )
        if adj_table_id:
            try:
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
            except (ValueError, FileNotFoundError):
                pass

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

        factors = cls.load_factors(
            dates=m_raw.dates,
            symbols=m_raw.symbols,
            factor_table_id=resolved_factor_id,
            dtype=dtype,
            order=order,
            format=format,
            reader=active_reader,
        )
        return factors.apply(m_raw, inplace=True)
