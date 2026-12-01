"""
cqdata/entrypoints/accessors/aetf.py

场内基金与 ETF 数据 OOP 访问类与命名空间实现。
遵循 a + 资产类别顶层市场规范，与 ashare 保持高度对称与物理隔离。
"""

from typing import List, Optional, Union
import polars as pl

from cq.data.entrypoints.accessors.base import _AdjustableKlineTable, _BaseTable


class AETFKline(_AdjustableKlineTable):
    """场内基金与 ETF K 线快捷访问类"""

    _MARKET = "aetf"
    _DOMAIN = "kline"


class AETFAdjFactor(_BaseTable):
    """场内基金与 ETF 独立复权因子快捷访问类"""
    _MARKET = "aetf"
    _DOMAIN = "adj_factor"

    def get(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        source: Optional[str] = None,
        format: Optional[str] = None
    ) -> pl.DataFrame:
        resolved_source, resolved_format = self._resolve_source_format(source, format)
        table_id = self._resolve_table_by_attrs(
            source=resolved_source, market=self._MARKET, domain=self._DOMAIN
        )
        return self._read_table(table_id, symbols, start_date, end_date, columns, resolved_format)


class AETF:
    """场内基金与 ETF 数据命名空间类"""

    def __init__(self):
        self.kline = AETFKline()
        self.adj_factor = AETFAdjFactor()

    def __repr__(self) -> str:
        return "<AETF tables=['kline', 'adj_factor']>"
