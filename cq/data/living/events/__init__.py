"""Living 强时效事件表 (events) 模块。"""

from cq.data.living.events.eastmoney import EastMoneyDragonTigerSource, EastMoneyInstTradeSource
from cq.data.living.events.registry import EventSourceKey, EventSourceRegistry, register_event_source

__all__ = [
    "EastMoneyDragonTigerSource",
    "EastMoneyInstTradeSource",
    "EventSourceKey",
    "EventSourceRegistry",
    "register_event_source",
]
