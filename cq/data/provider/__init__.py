"""
cq.data.provider

顶层仅导出零重依赖的核心契约与注册管理器；
具体内置 Provider 请经 ``ProviderManager`` 加载或从对应子模块直接导入。
"""

from cq.data.provider.base import BaseProvider, SourceSpec, TableSpec, VALID_CATEGORIES
from cq.data.provider.data_cleaner import DataCleaner
from cq.data.provider.provider_manager import (
    ProviderManager,
    register_provider,
    register_table,
)

__all__ = [
    "BaseProvider",
    "SourceSpec",
    "TableSpec",
    "VALID_CATEGORIES",
    "ProviderManager",
    "register_provider",
    "register_table",
    "DataCleaner",
]
