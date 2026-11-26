"""
cq/data/living/calendar/__init__.py

Living 交易日历模块：多源交叉比对、本地 JSON 缓存与运行时 O(1) 时段判定。
"""

from .base import BaseCalendarSource
from .service import TradeCalendarService
from .sources import (
    BaostockCalendarSource,
    CalendarSourceRegistry,
    SzseCalendarSource,
    register_calendar_source,
)

__all__ = [
    "BaostockCalendarSource",
    "BaseCalendarSource",
    "CalendarSourceRegistry",
    "SzseCalendarSource",
    "TradeCalendarService",
    "register_calendar_source",
]
