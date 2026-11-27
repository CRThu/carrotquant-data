"""
cq/data/living/model/__init__.py

Living 模块核心内存数据模型定义。
"""

from .frame import (
    AShareSnapshotFrame,
    AIndexSnapshotFrame,
)
from .table import TableFetchResult

__all__ = [
    "AShareSnapshotFrame",
    "AIndexSnapshotFrame",
    "TableFetchResult",
]
