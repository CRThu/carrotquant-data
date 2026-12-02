"""Living 维度映射表 (fields) 数据源注册表。"""

from __future__ import annotations

from typing import Any, List, Optional, Type

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.registry import ScopedClassRegistry, ScopedKey
from cq.data.living.table_source import BaseTableSource

FieldSourceKey = ScopedKey


class FieldSourceRegistry(ScopedClassRegistry[BaseTableSource]):
    """按 ``(source, table)`` 映射维度表采集驱动的全局注册表。"""

    _kind_label = "field source"
    _scope_label = "table"

    @classmethod
    def get_source_class(cls, source: str, table: str) -> Type[BaseTableSource]:
        return cls.get_class(source, table)

    @classmethod
    def create(cls, config: SourceItemConfig, table: str, **kwargs: Any) -> BaseTableSource:
        return cls.get_class(config.name, table)(config=config, **kwargs)

    @classmethod
    def list_supported(cls, table: Optional[str] = None) -> List[FieldSourceKey]:
        return super().list_supported(scope=table)


register_field_source = FieldSourceRegistry.decorator
