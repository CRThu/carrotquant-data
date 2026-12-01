"""
cqdata/entrypoints/accessors/ashare.py

A 股个股数据 OOP 访问类与命名空间实现。
"""

from typing import List, Optional, Union
import polars as pl

from cq.data.entrypoints.accessors.base import _AdjustableKlineTable, _BaseTable


class AShareKline(_AdjustableKlineTable):
    """A 股个股 K 线快捷访问类"""

    _MARKET = "ashare"
    _DOMAIN = "kline"


class AShareAdjFactor(_BaseTable):
    """A 股复权因子快捷访问类"""
    _MARKET = "ashare"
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


class AShareConcept(_BaseTable):
    """A 股概念板块成分股快捷访问类"""
    _MARKET = "ashare"
    _DOMAIN = "concept"

    def get(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        board_code: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        source: Optional[str] = None,
        format: Optional[str] = None
    ) -> pl.DataFrame:
        """
        读取 A 股概念板块成分股数据。

        Args:
            symbols: 股票代码或代码列表 (例如 'sh.600000')
            board_code: 板块代码 (例如 'BK0612')，用于精确定向过滤该板块成分股
            start_date: 起始日期 ('YYYY-MM-DD')
            end_date: 结束日期 ('YYYY-MM-DD')
            columns: 选挑字段列表
            source: 指定数据源 ('eastmoney', 'stockdb' 等)
            format: 存储格式 ('parquet', 'csv', 'auto')

        Returns:
            pl.DataFrame
        """
        resolved_source, resolved_format = self._resolve_source_format(source, format)
        table_id = self._resolve_table_by_attrs(
            source=resolved_source, market=self._MARKET, domain=self._DOMAIN
        )
        df = self._read_table(table_id, symbols, start_date, end_date, columns, resolved_format)
        if board_code and "board_code" in df.columns:
            df = df.filter(pl.col("board_code") == board_code.strip())
        return df


class AShareIndustry(_BaseTable):
    """A 股行业板块成分股快捷访问类"""
    _MARKET = "ashare"
    _DOMAIN = "industry"

    def get(
        self,
        symbols: Optional[Union[str, List[str]]] = None,
        board_code: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        source: Optional[str] = None,
        format: Optional[str] = None
    ) -> pl.DataFrame:
        """
        读取 A 股行业板块成分股数据。

        Args:
            symbols: 股票代码或代码列表 (例如 'sh.600000')
            board_code: 板块代码 (例如 'BK0475')，用于精确定向过滤该板块成分股
            start_date: 起始日期 ('YYYY-MM-DD')
            end_date: 结束日期 ('YYYY-MM-DD')
            columns: 选挑字段列表
            source: 指定数据源 ('eastmoney', 'stockdb' 等)
            format: 存储格式 ('parquet', 'csv', 'auto')

        Returns:
            pl.DataFrame
        """
        resolved_source, resolved_format = self._resolve_source_format(source, format)
        table_id = self._resolve_table_by_attrs(
            source=resolved_source, market=self._MARKET, domain=self._DOMAIN
        )
        df = self._read_table(table_id, symbols, start_date, end_date, columns, resolved_format)
        if board_code and "board_code" in df.columns:
            df = df.filter(pl.col("board_code") == board_code.strip())
        return df


class AShareDragonTiger(_BaseTable):
    """A 股龙虎榜快捷访问类"""
    _MARKET = "ashare"
    _DOMAIN = "dragon_tiger"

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


class AShareInstTrade(_BaseTable):
    """A 股机构交易每日统计快捷访问类"""
    _MARKET = "ashare"
    _DOMAIN = "inst_trade"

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


class AShare:
    """A 股数据命名空间类"""

    def __init__(self):
        self.kline = AShareKline()
        self.adj_factor = AShareAdjFactor()
        self.concept = AShareConcept()
        self.industry = AShareIndustry()
        self.dragon_tiger = AShareDragonTiger()
        self.inst_trade = AShareInstTrade()

    def __repr__(self) -> str:
        return (
            "<AShare tables=['kline', 'adj_factor', 'concept', 'industry', 'dragon_tiger', 'inst_trade']>"
        )


