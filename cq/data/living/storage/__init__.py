"""
cq/data/living/storage/__init__.py

Living 持久化适配层包入口：
- StreamStorage: 实时行情流（streams）二级 Parquet 存储控制器；
- ScheduledStorage: 定时表（events / fields / timeseries）Parquet 存储适配器；
- SCHEDULED_CATEGORIES: 受管定时表类别常量集合。
"""

from cq.data.living.storage.scheduled import (
    SCHEDULED_CATEGORIES,
    ScheduledStorage,
)
from cq.data.living.storage.stream import StreamStorage

__all__ = [
    "SCHEDULED_CATEGORIES",
    "ScheduledStorage",
    "StreamStorage",
]
