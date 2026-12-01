"""
cqdata/entrypoints/python_api.py

Python SDK API 接入面模块。
为 Python 量化脚本与交互环境提供干净、专一、直观的高阶函数调用。
"""

from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union
from pathlib import Path
import numpy as np
import polars as pl

from cq.data.service import data_reader as dr
from cq.data.service.models import MatrixData
from cq.data.service.data_adjuster import AdjustmentFactors, DataAdjuster
from cq.data.service import metadata_reader as mr
from cq.data.service import sync_manager as sm
from cq.data.config import settings
from cq.data.service.metadata_manager import MetadataManager
from cq.data.service.data_writer import DataWriter
from cq.data.provider.provider_manager import ProviderManager



def read(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto"
) -> pl.DataFrame:
    """
    统一数据切片读取入口 (自动按 table_id 智能路由，支持内置及自定义数据表)

    Args:
        table_id: 数据集 ID (例如 'ashare.kline.1d.raw.baostock' 或 'custom_table')
        symbols: 证券代码或代码列表
        start_date: 起始日期 ('YYYY-MM-DD')
        end_date: 结束日期 ('YYYY-MM-DD')
        columns: 选挑字段清单 (例如 ['timestamp', 'close', 'volume'])
        format: 存储格式 ('auto', 'parquet', 'csv')

    Returns:
        pl.DataFrame
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    reader = dr.get_data_reader()
    actual_fmt = reader._determine_format(table_id, format)
    category = reader._get_table_category(table_id, actual_fmt)

    if category in ("events", "fields"):
        return dr.read_events(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format
        )
    else:
        return dr.read_series(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format
        )


def scan(
    table_id: str,
    symbols: Optional[Union[str, List[str]]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    columns: Optional[Union[str, List[str]]] = None,
    format: str = "auto",
) -> pl.LazyFrame:
    """
    统一惰性扫描入口 (自动按 table_id 智能路由，返回未物化的 pl.LazyFrame)。
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    reader = dr.get_data_reader()
    actual_fmt = reader._determine_format(table_id, format)
    category = reader._get_table_category(table_id, actual_fmt)

    if category == "fields":
        return dr.scan_fields(
            table_id=table_id,
            symbols=symbols,
            columns=columns,
            format=format,
        )
    if category == "events":
        return dr.scan_events(
            table_id=table_id,
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            format=format,
        )
    return dr.scan_series(
        table_id=table_id,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        columns=columns,
        format=format,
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
) -> MatrixData:
    """
    统一矩阵提取入口，返回时间×标的对齐的 MatrixData 容器（每字段独立 2D ndarray）。
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    return dr.read_matrix(
        table_id=table_id,
        fields=fields,
        symbols=symbols,
        start_date=start_date,
        end_date=end_date,
        dtype=dtype,
        fill_value=fill_value,
        order=order,
        format=format,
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
) -> MatrixData:
    """
    统一稀疏事件矩阵对齐入口，将事件表对齐到目标 (dates, symbols) 网格。
    """
    if not table_id or not isinstance(table_id, str):
        raise ValueError("table_id must be a non-empty string.")

    return dr.read_events_as_matrix(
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
    )


def write(
    table_id: str,
    df: pl.DataFrame,
    category: str = "timeseries",
    formats: Union[List[str], str] = "parquet",
    mode: str = "append",
    sort_keys: Optional[List[str]] = None,
    partition: Optional[str] = None,
    data_dir: Optional[Union[str, Path]] = None,
    attrs: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    统一数据写入与导入入口。
    将外部 DataFrame 写入本地物理存储 (Parquet / CSV) 并自动生成/更新 metadata.json。

    Args:
        table_id: 数据表 ID (如 'my_factor' 或 'crypto.kline.1d.binance')
        df: 要写入的 Polars DataFrame
        category: 数据集类别 ('timeseries'、'events' 或 'fields')，默认为 'timeseries'
        formats: 存储格式 ('parquet', 'csv' 或 ['parquet', 'csv'])
        mode: 写入模式 ('append' 或 'overwrite')
        sort_keys: 事件表排序字段列表
        partition: 分区策略 ('year', 'month', 'auto')
        data_dir: 自定义存储根目录 (可选)

    Returns:
        Dict[str, Any]: 包含 table_id, category, formats, rows_written 等信息的字典
    """
    writer = DataWriter(data_dir=data_dir)
    return writer.write(
        table_id=table_id,
        df=df,
        category=category,
        formats=formats,
        mode=mode,
        sort_keys=sort_keys,
        partition=partition,
        attrs=attrs,
    )


def register_provider(
    source: str,
    provider: Optional[Any] = None,
    *,
    name: str = "",
    description: str = "",
    desc: str = "",
    tables: Optional[Any] = None,
) -> Union[Any, Callable]:
    """
    注册自定义数据源 Provider 驱动 (支持普通函数调用与类装饰器两种模式，支持声明数据源描述与 tables 清单)。
    """
    return ProviderManager.register_provider(
        source=source,
        provider=provider,
        name=name,
        description=description,
        desc=desc,
        tables=tables,
    )


def register_table(
    table: str,
    *,
    category: str = "timeseries",
    sort_keys: Optional[List[str]] = None,
    name: str = "",
    description: str = "",
    desc: str = "",
    market: Optional[str] = None,
    domain: Optional[str] = None,
    freq: Optional[str] = None,
    adj: Optional[str] = None,
    attrs: Optional[Dict[str, Any]] = None,
    **extra_attrs: Any,
) -> Callable:
    """
    类装饰器：为离线 Provider 声明单张支持的数据表（配合 @register_provider 使用）。
    """
    from cq.data.provider.provider_manager import register_table as _register_table

    return _register_table(
        table=table,
        category=category,
        sort_keys=sort_keys,
        name=name,
        description=description,
        desc=desc,
        market=market,
        domain=domain,
        freq=freq,
        adj=adj,
        attrs=attrs,
        **extra_attrs,
    )




def list_sources() -> List[str]:
    """
    列出当前系统中所有已注册/可用数据源驱动标识符清单。
    包含内置数据源 ('baostock', 'eastmoney', 'tdx', 'stockdb') 与通过 register_provider 动态注册的自定义源。

    Returns:
        List[str]: 数据源标识符列表，例如 ['baostock', 'eastmoney', 'tdx', 'stockdb']
    """
    return ProviderManager.get_all_sources()


def list_tables(format: str = "auto") -> List[Dict[str, str]]:
    """
    列出本地已存在的所有数据表清单及分类信息 (平铺对象列表)

    Returns:
        List[Dict[str, str]]: [{'table_id': '...', 'category': 'timeseries'|'events'|'fields'}, ...]
    """
    series_tables = mr.list_series_tables(format=format)
    event_tables = mr.list_event_tables(format=format)
    field_tables = mr.list_field_tables(format=format)

    tables = [{"table_id": tid, "category": "timeseries"} for tid in series_tables]
    tables.extend([{"table_id": tid, "category": "events"} for tid in event_tables])
    tables.extend([{"table_id": tid, "category": "fields"} for tid in field_tables])
    return tables


def list_formats(table_id: str) -> List[str]:
    """获取指定表在本地存在的所有存储格式"""
    return mr.list_formats(table_id=table_id)


def list_symbols(table_id: str, format: str = "auto") -> List[str]:
    """获取指定表在本地已存储的所有 symbol 股票/指数代码列表"""
    return mr.list_symbols(table_id=table_id, format=format)


def get_time_range(table_id: str, format: str = "auto") -> Tuple[str, str]:
    """获取指定表的全局起止 ISO 时间字符串 tuple (start_datetime, end_datetime)"""
    return mr.get_time_range(table_id=table_id, format=format)


def get_schema(table_id: str, format: str = "auto") -> Dict[str, str]:
    """获取指定表在元数据中的字段 Schema 映射字典 (列名 -> 类型名)"""
    return mr.get_schema(table_id=table_id, format=format)


def get_row_count(table_id: str, format: str = "auto") -> int:
    """获取指定表在物理存储中的总记录行数/条目数"""
    return mr.get_row_count(table_id=table_id, format=format)


def list_boards(table_id: str, format: str = "auto") -> List[Dict[str, Any]]:
    """获取板块概念/行业列表及各板块成分股计数"""
    df = read(table_id=table_id, format=format)
    if df.is_empty() or "board_code" not in df.columns:
        return []
    boards_df = df.group_by(["board_code", "board_name"]).agg(pl.len().alias("stock_count")).sort("board_code")
    return [{"board_code": row[0], "board_name": row[1], "stock_count": row[2]} for row in boards_df.iter_rows()]


def sync(
    table_ids: Union[List[str], str],
    formats: Union[List[str], str] = "parquet",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    force_refresh: bool = False,
    batch_size: Optional[int] = None,
    symbol_limit: Optional[int] = None,
    partition: Optional[str] = None,
    provider_kwargs: Optional[dict] = None
):
    """
    触发全自动化同步闭环的快捷函数
    
    Args:
        table_ids: 表 ID 或表 ID 列表
        formats: 落地格式 ('parquet', 'csv', 或 ['parquet', 'csv'])
        start_date: 起始日期 ('YYYY-MM-DD')
        end_date: 结束日期 ('YYYY-MM-DD')
        force_refresh: 是否强制全量覆盖刷新
        batch_size: 批处理数量 (默认 100)
        symbol_limit: 限制处理的证券数
        partition: 分区策略 ('year', 'month', 'auto')
        provider_kwargs: 传递给 Provider 的选项字典
    """
    return sm.sync(
        table_ids=table_ids,
        formats=formats,
        start_date=start_date,
        end_date=end_date,
        force_refresh=force_refresh,
        batch_size=batch_size,
        symbol_limit=symbol_limit,
        partition=partition,
        provider_kwargs=provider_kwargs
    )


def configure(config_path: Union[str, Path]):
    """
    全局加载 YAML 配置文件。
    可以在 import cq.data 后在代码入口处显式调用。

    示例:
        import cq.data
        cq.data.configure("./config.yaml")
    """
    return settings.configure(config_path=config_path)

