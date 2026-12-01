"""
cqdata/entrypoints/accessors/base.py

OOP 访问层基础配置与公共基类。
"""

from abc import ABC
from typing import Any, Dict, List, Literal, Optional, Sequence, Union
import numpy as np
import polars as pl

from cq.data.entrypoints.python_api import read
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.data_adjuster import DataAdjuster
from cq.data.service.metadata_reader import MetadataReader
from cq.data.service.models import MatrixData


class _BaseTable(ABC):
    """
    表具体访问类基类
    基于结构化维度 (_MARKET, _DOMAIN) 提供表发现、属性控制与驱动校验，零表名硬编码。
    """
    _MARKET: str = ""
    _DOMAIN: str = ""
    _DEFAULT_FORMAT: str = "parquet"

    def __init__(self):
        self._source: Optional[str] = None
        self._format: Optional[str] = None

    @property
    def source(self) -> str:
        """返回当前表生效的数据源标识符（未显式设置时默认取第一个已注册数据源）。"""
        if self._source is not None:
            return self._source
        supported = self.supported_sources
        if not supported:
            raise ValueError(
                f"No registered sources found for market={self._MARKET!r}, domain={self._DOMAIN!r}."
            )
        return supported[0]

    @source.setter
    def source(self, value: Optional[str]) -> None:
        """设置当前表生效的数据源 (具备严格的合法性校验)"""
        if value is None:
            self._source = None
            return
        val = str(value).lower().strip()
        supported = self.supported_sources
        if val not in supported:
            raise ValueError(
                f"Unsupported source '{value}' for {self._MARKET}.{self._DOMAIN}. "
                f"Supported sources: {supported}"
            )
        self._source = val

    @property
    def format(self) -> str:
        """返回当前表生效的存储格式"""
        return self._format if self._format is not None else self._DEFAULT_FORMAT

    @format.setter
    def format(self, value: Optional[str]) -> None:
        """设置当前表生效的存储格式"""
        if value is None:
            self._format = None
            return
        val = str(value).lower().strip()
        if val not in ("parquet", "csv"):
            raise ValueError(
                f"Unsupported format '{value}' for {self._MARKET}.{self._DOMAIN}. "
                f"Supported formats: ['parquet', 'csv']"
            )
        self._format = val

    @property
    def supported_sources(self) -> List[str]:
        """基于注册表结构化维度探查所有支持的数据源标识符列表"""
        specs = ProviderManager.find_tables(market=self._MARKET, domain=self._DOMAIN)
        return sorted({spec.source for spec in specs})

    @property
    def supported_formats(self) -> List[str]:
        """返回当前表所支持的所有存储格式列表"""
        return ["parquet", "csv"]

    def __repr__(self) -> str:
        return (
            f"<TableAccessor table='{self._MARKET}.{self._DOMAIN}', "
            f"source={self.source!r}, "
            f"format={self.format!r}, "
            f"supported_sources={self.supported_sources!r}>"
        )

    def _resolve_source_format(
        self,
        source: Optional[str] = None,
        format: Optional[str] = None
    ) -> tuple[str, str]:
        resolved_source = source if source is not None else self.source
        resolved_format = format if format is not None else self.format
        return resolved_source, resolved_format

    @staticmethod
    def _apply_columns(df: pl.DataFrame, columns: Optional[Union[str, List[str]]]) -> pl.DataFrame:
        """按需进行列投影选择 (只选择指定的列返回)"""
        if df.is_empty() or not columns:
            return df
        col_list = [columns] if isinstance(columns, str) else columns
        valid_cols = [c for c in col_list if c in df.columns]
        if not valid_cols:
            return df
        return df.select(valid_cols)

    def _validate_table_id(self, table_id: str) -> None:
        """检查拼装出的 table_id 是否受底层数据源支持，不存在则抛出清晰的 ValueError"""
        try:
            provider = ProviderManager().get_provider(table_id)
            if table_id not in provider.get_supported_tables():
                raise ValueError(
                    f"Unsupported table_id '{table_id}'. "
                    f"Provider '{provider.__class__.__name__}' does not support this table ID or parameter combination."
                )
        except ValueError:
            raise
        except Exception as e:
            raise ValueError(f"Invalid table_id '{table_id}': {e}") from e

    def _resolve_table_by_attrs(
        self,
        *,
        source: str,
        market: str = "",
        domain: str = "",
        freq: Optional[str] = None,
        adj: Optional[str] = None,
    ) -> str:
        """按结构化维度从 ProviderManager 定位唯一 table_id；无匹配或存在多匹配时显式抛错。"""
        target_market = market or self._MARKET
        target_domain = domain or self._DOMAIN
        return ProviderManager.resolve_table_id(
            source=source,
            market=target_market,
            domain=target_domain,
            freq=freq,
            adj=adj,
        )

    def _read_table(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto"
    ) -> pl.DataFrame:
        self._validate_table_id(table_id)
        return read(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format
        )


class _AdjustableKlineTable(_BaseTable):
    """
    支持 raw/adj 双模式的通用 K 线访问基类。
    统一收口 AShareKline 与 AETFKline 的 get() 与 get_matrix() 实现，零表名硬编码。
    """

    def _resolve_kline_table(self, freq: str, adj_mode: str, source: str) -> str:
        """委托 DataAdjuster 单一权威解析方法按维度定位 K 线 table_id。"""
        table_id = DataAdjuster._resolve_kline_table_id(
            kline_source=source,
            freq=freq,
            adj_mode=adj_mode,
            market=self._MARKET,
            domain=self._DOMAIN,
        )
        if not table_id:
            raise ValueError(
                f"Unsupported table_id: no kline table found for market={self._MARKET!r}, "
                f"freq={freq!r}, adj={adj_mode!r}, source={source!r}."
            )
        return table_id

    def _resolve_factor_table(
        self,
        kline_source: str,
        factor_source: Optional[str] = None,
    ) -> str:
        """
        解析复权因子表：
        1. 用户显式指定 factor_source 时直接按维度精确解析；
        2. 优先匹配同源因子表；
        3. 若同源无因子表，优先选择本地已同步的同市场因子表，否则取注册表首个同市场因子表。
        """
        if factor_source is not None:
            return ProviderManager.resolve_table_id(
                source=factor_source,
                market=self._MARKET,
                domain="adj_factor",
            )

        same_source = ProviderManager.find_tables(
            source=kline_source,
            market=self._MARKET,
            domain="adj_factor",
        )
        if len(same_source) == 1:
            return same_source[0].table_id
        if len(same_source) > 1:
            raise ValueError(
                f"Ambiguous adj_factor tables for market={self._MARKET!r}, source={kline_source!r}: "
                f"{[m.table_id for m in same_source]}"
            )

        local_factors = MetadataReader().find_tables(market=self._MARKET, domain="adj_factor")
        if local_factors:
            return local_factors[0]

        registered = sorted(
            ProviderManager.find_tables(market=self._MARKET, domain="adj_factor"),
            key=lambda s: s.source,
        )
        if not registered:
            raise ValueError(f"No adj_factor table registered for market={self._MARKET!r}.")
        return registered[0].table_id

    def get(
        self,
        freq: str = "1d",
        adj: str = "raw",
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        source: Optional[str] = None,
        format: Optional[str] = None,
        factor_source: Optional[str] = None,
    ) -> pl.DataFrame:
        """读取 K 线 DataFrame，支持 raw 与动态后复权 (adj)。"""
        if adj not in ("raw", "adj"):
            raise ValueError(
                f"Unsupported adjustment mode '{adj}'. Only 'raw' and 'adj' are supported."
            )

        resolved_kline_source, resolved_kline_format = self._resolve_source_format(source, format)

        if adj == "raw":
            table_id = self._resolve_kline_table(freq, "raw", resolved_kline_source)
            return self._read_table(
                table_id=table_id,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                columns=columns,
                format=resolved_kline_format,
            )

        # 1. 第一优先级：尝试直读已存在的静态 adj 表
        try:
            adj_table_id = self._resolve_kline_table(freq, "adj", resolved_kline_source)
            df_static = self._read_table(
                table_id=adj_table_id,
                symbols=symbols,
                start_date=start_date,
                end_date=end_date,
                columns=columns,
                format=resolved_kline_format,
            )
            if not df_static.is_empty():
                return df_static
        except (ValueError, FileNotFoundError):
            pass

        # 2. 第二优先级：raw + 复权因子表动态折算
        raw_table_id = self._resolve_kline_table(freq, "raw", resolved_kline_source)
        df_kline = self._read_table(
            table_id=raw_table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=None,
            format=resolved_kline_format,
        )
        if df_kline.is_empty():
            return self._apply_columns(df_kline, columns)

        factor_table_id = self._resolve_factor_table(resolved_kline_source, factor_source=factor_source)
        df_factor = self._read_table(
            table_id=factor_table_id,
            symbols=symbols,
            start_date=None,
            end_date=end_date,
            columns=None,
            format=resolved_kline_format,
        )
        df_adjusted = DataAdjuster.adjust(df_kline=df_kline, df_factor=df_factor)
        return self._apply_columns(df_adjusted, columns)

    def get_matrix(
        self,
        fields: Union[str, List[str], Sequence[str]] = ("open", "high", "low", "close", "volume"),
        freq: str = "1d",
        adj: str = "raw",
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dtype: Any = np.float64,
        fill_value: float = float("nan"),
        order: Literal["C", "F"] = "C",
        source: Optional[str] = None,
        format: Optional[str] = None,
        factor_source: Optional[str] = None,
    ) -> MatrixData:
        """读取 K 线对齐矩阵 (MatrixData)，支持 raw 与动态后复权折算 (adj)。"""
        resolved_kline_source, resolved_kline_format = self._resolve_source_format(source, format)
        factor_table_id = (
            self._resolve_factor_table(resolved_kline_source, factor_source=factor_source)
            if adj == "adj"
            else None
        )
        return DataAdjuster.resolve_matrix(
            market=self._MARKET,
            domain=self._DOMAIN,
            freq=freq,
            kline_source=resolved_kline_source,
            factor_table_id=factor_table_id,
            fields=fields,
            adj=adj,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            dtype=dtype,
            fill_value=fill_value,
            order=order,
            format=resolved_kline_format,
            validate_table_id=self._validate_table_id,
        )
