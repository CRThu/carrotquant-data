"""Living 定时表数据源抽象契约与东财公共基类。"""

from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol, Tuple

from cq.data.logger import get_logger

logger = get_logger(__name__)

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
    default_timezone: Optional[str] = None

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
        self._timezone: Optional[str] = None
        self._progress: Optional[Dict[str, Any]] = None
        self._last_progress_log_mono: float = 0.0

    @property
    def timezone(self) -> str:
        """返回关联市场日历或数据源声明的 IANA 时区；缺失时显式抛错，禁止隐式回退 UTC。"""
        tz = self._timezone or self.default_timezone
        if not tz:
            raise ValueError(
                f"{type(self).__name__} 缺失 timezone：请通过 set_timezone() 注入日历时区或声明 default_timezone"
            )
        return tz

    def set_timezone(self, tz_name: str) -> None:
        """由调度器注入所属市场日历的 IANA 时区。"""
        if tz_name:
            self._timezone = tz_name

    @property
    def cache(self) -> Optional[SnapshotCache]:
        return self._context.cache if self._context is not None else None

    def should_stop(self) -> bool:
        return self._context is not None and self._context.should_stop()

    def report_progress(
        self,
        done: int,
        total: int,
        detail: str = "",
        *,
        log_label: Optional[str] = None,
    ) -> None:
        """更新当前源的细粒度采集进度，并按 10s 节流输出阶段日志。"""
        percent = round(done / total * 100.0, 1) if total > 0 else 0.0
        self._progress = {
            "done": done,
            "total": total,
            "percent": percent,
            "detail": detail,
        }
        now_mono = time.monotonic()
        if done >= total or (now_mono - self._last_progress_log_mono) >= 10.0:
            self._last_progress_log_mono = now_mono
            label = log_label or self.name or type(self).__name__
            suffix = f" ({detail})" if detail else ""
            logger.info(f"[Living:progress] {label}: {done}/{total} ({percent}%){suffix}")

    def get_progress(self) -> Optional[Dict[str, Any]]:
        """返回当前采集进度快照，未在拉取或无进度上报时返回 None。"""
        return dict(self._progress) if self._progress is not None else None

    def clear_progress(self) -> None:
        """清空本轮采集进度状态。"""
        self._progress = None
        self._last_progress_log_mono = 0.0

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
