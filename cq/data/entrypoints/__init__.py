"""
cqdata/entrypoints/__init__.py

网关层统一导出
"""

from cq.data.entrypoints.python_api import (
    AdjustmentFactors,
    DataAdjuster,
    MatrixData,
    read,
    read_events_as_matrix,
    read_matrix,
    scan,
    write,
    register_provider,
    register_table,
    list_tables,
    list_formats,
    list_symbols,
    get_time_range,
    get_schema,
    get_row_count,
    list_boards,
    sync,
    configure,
    list_sources
)
from cq.data.entrypoints.accessors import (
    ashare,
    aetf,
    aindex
)

__all__ = [
    "AdjustmentFactors",
    "DataAdjuster",
    "MatrixData",
    "read",
    "read_events_as_matrix",
    "read_matrix",
    "scan",
    "write",
    "register_provider",
    "register_table",
    "list_sources",
    "list_tables",
    "list_formats",
    "list_symbols",
    "get_time_range",
    "get_schema",
    "get_row_count",
    "list_boards",
    "sync",
    "configure",
    "ashare",
    "aetf",
    "aindex"
]

