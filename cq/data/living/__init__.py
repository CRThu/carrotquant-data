"""
cq/data/living/__init__.py

CarrotQuant Living 实时多模态行情数据服务模块。
提供多市场异步调度运行时 (LivingRuntime / StreamRunner)、内存最新快照缓存 (SnapshotCache)、
二级 Parquet 存储适配器 (StreamStorage / ScheduledStorage) 与纯 WebSocket 实时广播网关 (LivingWSServer)。
"""

from cq.data import __version__
from cq.data.living.cache import SnapshotCache
from cq.data.living.limiter import AsyncRateLimiter, RateLimiterRegistry
from cq.data.living.runtime import LivingRuntime, StatusEvent, StreamRunner
from cq.data.living.server import LivingWSServer
from cq.data.living.storage import ScheduledStorage, StreamStorage

__all__ = [
    "__version__",
    "AsyncRateLimiter",
    "LivingRuntime",
    "LivingWSServer",
    "RateLimiterRegistry",
    "ScheduledStorage",
    "SnapshotCache",
    "StatusEvent",
    "StreamRunner",
    "StreamStorage",
]
