import abc
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Self, Sequence, Tuple
from zoneinfo import ZoneInfo

import polars as pl

from cq.data.utils.time_utils import DEFAULT_TIMEZONE, ts_to_str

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
    timezone: Optional[str] = None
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

    def get_table_timezone(self, table_id: str) -> str:
        """返回指定 table_id 的市场挂钟时区。"""
        spec = self._REGISTERED_TABLES.get(table_id)
        if spec is not None and spec.timezone:
            return spec.timezone
        return DEFAULT_TIMEZONE

    def _normalize_fetch_dates(
        self,
        table_id: str,
        start_date: Any,
        end_date: Any,
        *,
        default_start: str = "1970-01-01",
    ) -> Tuple[str, str]:
        """按表级市场时区将 fetch 起止时间参数标准化为 YYYY-MM-DD 字符串。"""
        table_tz = self.get_table_timezone(table_id)
        if isinstance(start_date, int):
            start_str = ts_to_str(start_date, display_tz=table_tz)
        else:
            start_str = str(start_date) if start_date else default_start

        if isinstance(end_date, int):
            end_str = ts_to_str(end_date, display_tz=table_tz)
        elif end_date:
            end_str = str(end_date)
        else:
            end_str = datetime.now(ZoneInfo(table_tz)).strftime("%Y-%m-%d")

        return start_str, end_str

    def on_batch_written(self, table_id: str, symbols: Sequence[str]) -> None:
        """每批处理结束后（无论是否产生非空行）触发的可选回调，供驱动按批最佳努力释放上游本地缓存。"""

    def close(self) -> None:
        """释放驱动持有的底层连接或会话资源（无状态驱动默认空实现）。"""
        return None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
