"""Living 定时表数据源抽象契约与东财公共基类。"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol, Tuple

from cq.data.living.cache import SnapshotCache
from cq.data.living.config.models import SourceItemConfig
from cq.data.living.limiter import RateLimiterRegistry
from cq.data.living.model import TableFetchResult

if TYPE_CHECKING:
    from cq.data.living.context import LivingContext


class TableSourceFactory(Protocol):
    """定时数据源构造工厂契约（支持构造时注入 context 与 symbol_pool）。"""

    def __call__(
        self,
        config: SourceItemConfig,
        table: str,
        *,
        context: Optional["LivingContext"] = None,
        symbol_pool: Optional[Any] = None,
    ) -> "BaseTableSource": ...


class BaseTableSource(ABC):
    """定时表（events / fields / timeseries）采集数据源基类。"""

    name: str = ""

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        context: Optional["LivingContext"] = None,
        symbol_pool: Optional[Any] = None,
    ) -> None:
        self.config = config
        self._context: Optional["LivingContext"] = context
        self._symbol_pool: Optional[Any] = symbol_pool

    @property
    def cache(self) -> Optional[SnapshotCache]:
        return self._context.cache if self._context is not None else None

    def should_stop(self) -> bool:
        return self._context is not None and self._context.should_stop()

    @abstractmethod
    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        """拉取指定表在 ``trade_date``（YYYY-MM-DD）的数据。"""

    async def close(self) -> None:
        """释放数据源持有的底层网络/连接资源（子类按需覆写）。"""
        return None


class EastMoneyScheduledBase(BaseTableSource):
    """东财定时表异步采集公共基类（统一限流 + 线程池调度）。"""

    name = "eastmoney"
    _table_schema: Optional[Dict[str, str]] = None
    _empty_is_valid: bool = False

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        raise NotImplementedError

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        limiter_key = (self.config.get("limiter") if self.config is not None else None) or self.name
        limiter = (
            self._context.limiters.get(limiter_key)
            if self._context is not None
            else RateLimiterRegistry.get(limiter_key)
        )
        async with limiter.slot():
            cols, rows = await asyncio.to_thread(self._fetch_sync, trade_date)
        return TableFetchResult(
            columns=cols,
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=dict(self._table_schema) if self._table_schema else None,
            empty_is_valid=self._empty_is_valid,
        )
