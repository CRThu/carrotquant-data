"""
cq/data/living/symbols/sources/__init__.py

Living 标的代码池数据源池与注册工厂统一导出。
"""

from .eastmoney import EastMoneyAShareSymbolSource, EastMoneyIndexSymbolSource
from .registry import SymbolSourceRegistry, register_symbol_source
from .sina import SinaAShareSymbolSource, SinaIndexSymbolSource

__all__ = [
    "EastMoneyAShareSymbolSource",
    "EastMoneyIndexSymbolSource",
    "SinaAShareSymbolSource",
    "SinaIndexSymbolSource",
    "SymbolSourceRegistry",
    "register_symbol_source",
]
