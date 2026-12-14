"""
cq/data/living/provider/__init__.py

Living 模块行情驱动池与注册工厂统一导出。
"""

from .base import BaseAsyncHttpProvider, BaseQuoteProvider, ProbeResult
from .eastmoney import (
    EastMoneyAShareProvider,
    EastMoneyIndexProvider,
)
from .qmt import QmtAIndexProvider, QmtAShareProvider
from .registry import LivingProviderRegistry, register_living_provider
from .sina import SinaAShareProvider, SinaIndexProvider
from .tencent import TencentAShareProvider, TencentIndexProvider
from .wallstreetcn import WallstreetcnAShareProvider, WallstreetcnIndexProvider
from .xueqiu import XueqiuAShareProvider, XueqiuIndexProvider

__all__ = [
    "BaseAsyncHttpProvider",
    "BaseQuoteProvider",
    "EastMoneyAShareProvider",
    "EastMoneyIndexProvider",
    "LivingProviderRegistry",
    "ProbeResult",
    "QmtAIndexProvider",
    "QmtAShareProvider",
    "SinaAShareProvider",
    "SinaIndexProvider",
    "TencentAShareProvider",
    "TencentIndexProvider",
    "WallstreetcnAShareProvider",
    "WallstreetcnIndexProvider",
    "XueqiuAShareProvider",
    "XueqiuIndexProvider",
    "register_living_provider",
]
