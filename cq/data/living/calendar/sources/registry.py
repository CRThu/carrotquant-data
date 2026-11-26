"""
cq/data/living/calendar/sources/registry.py

交易日历数据源注册表。
"""

from __future__ import annotations

from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.config.models import SourceItemConfig
from cq.data.living.registry import SingleKeyRegistry


class CalendarSourceRegistry(SingleKeyRegistry[BaseCalendarSource]):
    """按 source 映射交易日历数据源类的全局注册表。"""

    _kind_label = "calendar source"

    @classmethod
    def create(cls, config: SourceItemConfig, **kwargs) -> BaseCalendarSource:
        """根据 SourceItemConfig 实例化日历源。"""
        return cls.get_class(config.name)(config=config, **kwargs)


register_calendar_source = CalendarSourceRegistry.decorator
