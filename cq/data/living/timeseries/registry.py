"""Living 盘后定时时序表 (timeseries) 数据源注册表。"""

from __future__ import annotations

from typing import Any, List, Optional, Type

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.registry import ScopedClassRegistry, ScopedKey
from cq.data.living.table_source import BaseTableSource

TimeseriesSourceKey = ScopedKey


class TimeseriesSourceRegistry(ScopedClassRegistry[BaseTableSource]):
    """按 ``(source, table)`` 映射定时时序表采集驱动的全局注册表。"""

    _kind_label = "timeseries source"
    _scope_label = "table"

    @classmethod
    def get_source_class(cls, source: str, table: str) -> Type[BaseTableSource]:
        return cls.get_class(source, table)

    @classmethod
    def create(cls, config: SourceItemConfig, table: str, **kwargs: Any) -> BaseTableSource:
        return cls.get_class(config.name, table)(config=config, **kwargs)

    @classmethod
    def list_supported(cls, table: Optional[str] = None) -> List[TimeseriesSourceKey]:
        return super().list_supported(scope=table)


register_timeseries_source = TimeseriesSourceRegistry.decorator
