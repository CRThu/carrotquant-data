"""
CarrotQuant.Data (cqdata)

轻量级、模块化的本地金融数据同步与管理工具。

对外暴露的统一 Python SDK API:
- timeseries / events / fields: 三模态数据查询入口 (.read / .scan / .matrix)
- read / scan: 按物理 table_id 直读 / 惰性扫描入口
- write / sync: 数据写入与全自动同步
- configure / settings: 全局配置函数与实例
- list_tables / list_formats / list_symbols / get_time_range / get_schema / get_row_count / list_boards / list_sources: 元数据探查
"""

from cq.data.config import settings
from cq.data.entrypoints import (
    AdjustmentFactors,
    DataAdjuster,
    MatrixData,
    configure,
    events,
    fields,
    get_row_count,
    get_schema,
    get_time_range,
    list_boards,
    list_formats,
    list_sources,
    list_symbols,
    list_tables,
    read,
    register_provider,
    register_table,
    scan,
    sync,
    timeseries,
    write,
)

__version__ = "1.8.0"

__all__ = [
    "AdjustmentFactors",
    "DataAdjuster",
    "MatrixData",
    "configure",
    "events",
    "fields",
    "get_row_count",
    "get_schema",
    "get_time_range",
    "list_boards",
    "list_formats",
    "list_sources",
    "list_symbols",
    "list_tables",
    "read",
    "register_provider",
    "register_table",
    "scan",
    "settings",
    "sync",
    "timeseries",
    "write",
    "__version__",
]
