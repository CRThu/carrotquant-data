import abc
from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple

import polars as pl

VALID_CATEGORIES = frozenset({"timeseries", "events", "fields"})


@dataclass(frozen=True)
class SourceSpec:
    """离线数据源注册规格。"""

    source: str
    name: str = ""
    description: str = ""


@dataclass(frozen=True)
class TableSpec:
    """离线数据表注册规格。"""

    table_id: str
    category: str
    source: str
    sort_keys: Tuple[str, ...] = ("timestamp", "symbol")
    name: str = ""
    description: str = ""
    attrs: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.category not in VALID_CATEGORIES:
            raise ValueError(
                f"Invalid category '{self.category}' for table '{self.table_id}'. "
                f"Must be one of {sorted(VALID_CATEGORIES)}."
            )


class BaseProvider(abc.ABC):
    """
    数据源驱动基类，定义统一的下载接口与注册元信息默认实现。
    """

    _REGISTERED_SOURCE: str = ""
    _REGISTERED_TABLES: Dict[str, TableSpec] = {}
    _PENDING_TABLES: List[Dict[str, Any]] = []

    @abc.abstractmethod
    def fetch(self, table_id: str, symbol: str, start_date: str, end_date: str, **kwargs) -> pl.DataFrame:
        """
        原子化下载接口，一次仅处理单支证券

        Args:
            table_id: 表标识符 (例如 ashare.kline.1d.adj.baostock)
            symbol: 证券代码 (例如 sh.600000)
            start_date: 开始日期 (YYYY-MM-DD)
            end_date: 结束日期 (YYYY-MM-DD)
            **kwargs: 其他源特有的参数

        Returns:
            pl.DataFrame: 标准化后的数据，核心包含 timestamp, datetime 列
        """

    @abc.abstractmethod
    def get_all_symbols(self, table_id: str) -> list[str]:
        """
        全量证券列表发现接口，返回该表所属市场下所有有效的代码。

        Args:
            table_id: 表标识符 (例如 ashare.kline.1d.adj.baostock)

        Returns:
            list[str]: 该市场下所有有效的 symbol 列表。
        """

    def get_supported_tables(self) -> List[str]:
        """返回驱动支持的所有 table_id 列表（默认读取类注册规格）。"""
        return list(self._REGISTERED_TABLES.keys())

    def get_table_category(self, table_id: str) -> str:
        """返回指定 table_id 的数据类别 ('timeseries' | 'events' | 'fields')。"""
        spec = self._REGISTERED_TABLES.get(table_id)
        if spec is None:
            raise ValueError(f"Table '{table_id}' is not supported by {type(self).__name__}.")
        return spec.category

    def get_sort_keys(self, table_id: str) -> List[str]:
        """返回指定 table_id 的排序列列表。"""
        spec = self._REGISTERED_TABLES.get(table_id)
        if spec is None:
            raise ValueError(f"Table '{table_id}' is not supported by {type(self).__name__}.")
        return list(spec.sort_keys)
