"""
cq/data/living/__init__.py

CarrotQuant Living 实时多模态行情数据服务模块。
提供多市场异步调度运行时 (LivingRuntime / Scheduler / StreamRunner / DailyRunner)、
共享上下文 (LivingContext)、通用故障切换 (FailoverChain)、内存最新快照缓存 (SnapshotCache)、
二级 Parquet 存储适配器 (StreamStorage / ScheduledStorage) 与纯 WebSocket 实时广播网关 (LivingWSServer)。
"""

from cq.data import __version__
from cq.data.living.cache import SnapshotCache
from cq.data.living.context import LivingContext, StatusEvent
from cq.data.living.failover import FailoverChain
from cq.data.living.limiter import AsyncRateLimiter, LimiterManager, RateLimiterRegistry
from cq.data.living.runtime import LivingRuntime
from cq.data.living.scheduler import DailyRunner, Scheduler
from cq.data.living.server import LivingWSServer
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.stream_runner import StreamRunner

__all__ = [
    "__version__",
    "AsyncRateLimiter",
    "DailyRunner",
    "FailoverChain",
    "LimiterManager",
    "LivingContext",
    "LivingRuntime",
    "LivingWSServer",
    "RateLimiterRegistry",
    "ScheduledStorage",
    "Scheduler",
    "SnapshotCache",
    "StatusEvent",
    "StreamRunner",
    "StreamStorage",
]
