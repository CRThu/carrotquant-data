"""
cq/data/living/provider/registry.py

Living 驱动工厂与 (source, table) 路由注册表。
"""

from __future__ import annotations

from typing import List, Optional, Type

from cq.data.living.config.models import ProviderConfig
from cq.data.living.provider.base import BaseQuoteProvider
from cq.data.living.registry import ScopedClassRegistry, ScopedKey

ProviderKey = ScopedKey


class LivingProviderRegistry(ScopedClassRegistry[BaseQuoteProvider]):
    """按 (source, table) 映射具体特化驱动类的全局注册表。"""

    _kind_label = "living provider"
    _scope_label = "table"

    @classmethod
    def get_provider_class(cls, source: str, table: str) -> Type[BaseQuoteProvider]:
        """查找 (source, table) 对应的驱动类，未注册时显式抛出 KeyError。"""
        return cls.get_class(source, table)

    @classmethod
    def create(cls, config: ProviderConfig, table: str, **kwargs) -> BaseQuoteProvider:
        """根据 ProviderConfig 与目标表名实例化特化驱动。"""
        return cls.get_class(config.name, table)(config=config, **kwargs)

    @classmethod
    def list_supported(cls, table: Optional[str] = None) -> List[ProviderKey]:
        """列出已注册的 (source, table) 组合，可选按 table 过滤。"""
        return super().list_supported(scope=table)


register_living_provider = LivingProviderRegistry.decorator
