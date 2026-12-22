"""
cq/data/service/protocols.py

数据读取与元数据探查的只读抽象契约 (Protocol)。
将上层因子/指标计算与底层物理存储实现 (Parquet / CSV / 内存缓存) 解耦。
"""

from typing import Any, Dict, List, Literal, Optional, Protocol, Sequence, Tuple, Union, runtime_checkable
import numpy as np
import polars as pl

from cq.data.service.models import MatrixData


@runtime_checkable
class MetadataReaderProtocol(Protocol):
    """元数据只读查询契约。"""

    def list_formats(self, table_id: str) -> List[str]:
        """获取指定数据表在本地物理存储中存在的所有格式。"""
        ...

    def list_series_tables(self, format: str = "auto") -> List[str]:
        """列出本地存在的所有时间序列数据表。"""
        ...

    def list_event_tables(self, format: str = "auto") -> List[str]:
        """列出本地存在的所有事件/静态数据表。"""
        ...

    def list_symbols(self, table_id: str, format: str = "auto") -> List[str]:
        """获取指定数据表在本地已存储的所有标的代码列表。"""
        ...

    def get_time_range(self, table_id: str, format: str = "auto") -> Tuple[str, str]:
        """获取指定表的全局起始与结束 ISO 时间字符串。"""
        ...

    def get_schema(self, table_id: str, format: str = "auto") -> Dict[str, str]:
        """获取指定表的字段 Schema 映射字典。"""
        ...

    def get_row_count(self, table_id: str, format: str = "auto") -> int:
        """获取指定表的物理记录总行数。"""
        ...

    def get_attrs(self, table_id: str, format: str = "auto") -> Dict[str, Any]:
        """获取指定表的结构化数据集属性字典 (attrs)。"""
        ...

    def find_tables(self, format: str = "auto", **attrs: Any) -> List[str]:
        """按结构化 attrs 子集检索本地已存储的数据表 ID 列表。"""
        ...

    def filter_tables_by_source(
        self,
        table_ids: Sequence[str],
        source: str,
        format: str = "auto",
    ) -> List[str]:
        """按本地 metadata.json['attrs']['source'] 或 metadata['provider'] 过滤候选表。"""
        ...

    def determine_format(self, table_id: str, requested_format: str = "auto") -> str:
        """根据本地磁盘文件存在情况确定实际存储格式。"""
        ...

    def get_table_category(self, table_id: str, fmt: str) -> str:
        """从本地 metadata.json 读取数据集类别 ('timeseries' | 'events' | 'fields')。"""
        ...


@runtime_checkable
class DataReaderProtocol(Protocol):
    """数据切片、惰性扫描与矩阵提取只读契约。"""

    def scan_series(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
    ) -> pl.LazyFrame:
        """惰性扫描时间序列数据，返回未物化的 Polars LazyFrame。"""
        ...

    def read_series(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.DataFrame:
        """读取时间序列数据并返回物化的 Polars DataFrame。"""
        ...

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
    ) -> MatrixData:
        """提取时间×标的对齐的数值矩阵容器，每字段独立 (T, N) ndarray。"""
        ...

    def scan_events(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
        sort: bool = True,
    ) -> pl.LazyFrame:
        """惰性扫描时态事件数据，返回未物化的 Polars LazyFrame。"""
        ...

    def read_events(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.DataFrame:
        """读取时态事件数据并返回物化的 Polars DataFrame。"""
        ...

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
    ) -> MatrixData:
        """将稀疏时态事件表对齐到目标 (dates, symbols) 网格，返回 MatrixData。"""
        ...

    def scan_fields(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.LazyFrame:
        """惰性扫描无时间戳的静态维表数据，返回未物化的 Polars LazyFrame。"""
        ...

    def read_fields(
        self,
        table_id: str,
        symbols: Optional[Union[str, List[str]]] = None,
        columns: Optional[Union[str, List[str]]] = None,
        format: str = "auto",
    ) -> pl.DataFrame:
        """读取无时间戳的静态维表数据并返回物化的 Polars DataFrame。"""
        ...
