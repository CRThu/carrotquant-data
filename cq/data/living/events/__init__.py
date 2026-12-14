"""Living 强时效事件表 (events) 模块。"""

from cq.data.living.events.baostock import BaostockAdjFactorSource
from cq.data.living.events.eastmoney import (
    EastMoneyDragonTigerSource,
    EastMoneyInstTradeSource,
    EastMoneyXdxrSource,
)
from cq.data.living.events.qmt import QmtAdjFactorEventSource, QmtXdxrEventSource
from cq.data.living.events.registry import EventSourceKey, EventSourceRegistry, register_event_source

__all__ = [
    "BaostockAdjFactorSource",
    "EastMoneyDragonTigerSource",
    "EastMoneyInstTradeSource",
    "EastMoneyXdxrSource",
    "EventSourceKey",
    "EventSourceRegistry",
    "QmtAdjFactorEventSource",
    "QmtXdxrEventSource",
    "register_event_source",
]
