"""
cq/data/living/symbols/sources/registry.py

标的代码池数据源注册表。
"""

from __future__ import annotations

from typing import List, Optional

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.registry import ScopedClassRegistry, ScopedKey
from cq.data.living.symbols.base import BaseSymbolSource

SymbolSourceKey = ScopedKey


class SymbolSourceRegistry(ScopedClassRegistry[BaseSymbolSource]):
    """按 (source, kind) 映射标的池发现数据源类的全局注册表。"""

    _kind_label = "symbol source"
    _scope_label = "kind"

    @classmethod
    def create(cls, config: SourceItemConfig, kind: str, **kwargs) -> BaseSymbolSource:
        """根据 SourceItemConfig 与标的类别 kind 实例化标的发现源。"""
        return cls.get_class(config.name, kind)(config=config, **kwargs)

    @classmethod
    def list_supported(cls, kind: Optional[str] = None) -> List[SymbolSourceKey]:
        """列出已注册的 (source, kind) 组合，可选按 kind 过滤。"""
        return super().list_supported(scope=kind)


register_symbol_source = SymbolSourceRegistry.decorator
