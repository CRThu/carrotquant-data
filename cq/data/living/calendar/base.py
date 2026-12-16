"""
cq/data/living/calendar/base.py

交易日历数据源抽象基类。
"""

from __future__ import annotations

import abc
from typing import Dict, Optional, Self

from cq.data.config.models import ProxyConfig
from cq.data.living.config.models import SourceItemConfig


class BaseCalendarSource(abc.ABC):
    """交易日历源抽象基类，统一输出 'YYYY-MM-DD' -> bool (是否交易日) 映射。"""

    source_name: str = ""
    default_timeout_seconds: float = 5.0

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        timeout_seconds: Optional[float] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ):
        self.config = config
        self._proxy_config = proxy_config
        self.name = config.name if config is not None else self.source_name
        cfg_timeout = config.get("timeout") if config is not None else None
        if timeout_seconds is not None:
            self.timeout_seconds = float(timeout_seconds)
        elif cfg_timeout is not None:
            from cq.data.living.config.models import parse_duration

            self.timeout_seconds = parse_duration(cfg_timeout)
        else:
            self.timeout_seconds = self.default_timeout_seconds

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    @abc.abstractmethod
    async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
        """
        拉取 [start_date, end_date] 闭区间内的每日开市状态。

        Args:
            start_date: 'YYYY-MM-DD'
            end_date: 'YYYY-MM-DD'

        Returns:
            Dict[str, bool]: {'2026-11-25': True, '2026-11-22': False, ...}
        """
