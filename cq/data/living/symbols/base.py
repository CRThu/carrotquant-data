"""
cq/data/living/symbols/base.py

标的代码池发现数据源抽象基类。
"""

from __future__ import annotations

import abc
from typing import Any, Dict, List, Optional, Self

from cq.data.config.models import ProxyConfig
from cq.data.living.config.models import SourceItemConfig, parse_duration


class BaseSymbolSource(abc.ABC):
    """标的池发现源抽象基类，统一输出标准化标的代码列表 (如 ['sh.600000', 'sz.000001'])。"""

    source_name: str = ""
    supported_kind: str = ""
    default_timeout_seconds: float = 5.0

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        timeout_seconds: Optional[float] = None,
        limiters: Optional[Any] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ):
        self.config = config
        self._limiters = limiters
        self._proxy_config = proxy_config
        self.name = config.name if config is not None else self.source_name
        cfg_timeout = config.get("timeout") if config is not None else None
        if timeout_seconds is not None:
            self.timeout_seconds = float(timeout_seconds)
        elif cfg_timeout is not None:
            self.timeout_seconds = parse_duration(cfg_timeout)
        else:
            self.timeout_seconds = self.default_timeout_seconds

    async def open(self) -> None:
        """初始化底层会话资源。"""
        return None

    async def close(self) -> None:
        """释放底层会话资源。"""
        return None

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    @abc.abstractmethod
    async def fetch_symbols(self) -> Dict[str, str]:
        """拉取今日在市全量 ``{symbol: stock_name}`` 映射字典。"""
