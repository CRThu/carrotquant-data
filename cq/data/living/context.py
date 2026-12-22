"""
cq/data/living/context.py

Living 运行时共享上下文 (LivingContext)：
统一承载配置、内存快照缓存、实例级限流器、交易日历、标的池、停机信号与事件分发总线，
消除运行期后门注入与全局单例污染。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence

from cq.data.living.cache import SnapshotCache, now_ms
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.config.living import LivingConfig
from cq.data.config.models import ProxyConfig
from cq.data.living.limiter import LimiterManager
from cq.data.living.symbols.service import SymbolPoolService

SnapshotListener = Callable[[str, int, Optional[Sequence[str]]], Awaitable[None]]
StatusListener = Callable[["StatusEvent"], Awaitable[None]]


@dataclass(slots=True)
class StatusEvent:
    """主备源故障切换、恢复、归档异常、全量断连或定时表落盘更新时发出的运行状态事件。"""

    table: str
    connected: bool
    active_provider: Optional[str]
    reason: str
    ts: int = field(default_factory=now_ms)
    source: str = "cqdata"
    trade_date: Optional[str] = None
    row_count: Optional[int] = None

    def to_ws_dict(self) -> Dict[str, Any]:
        """转换为 CarrotQuant Realtime Protocol v1 下行 ``status`` 帧。"""
        payload: Dict[str, Any] = {
            "type": "status",
            "source": self.source,
            "table": self.table,
            "connected": self.connected,
            "active_provider": self.active_provider,
            "reason": self.reason,
            "ts": self.ts,
        }
        if self.trade_date is not None:
            payload["trade_date"] = self.trade_date
        if self.row_count is not None:
            payload["row_count"] = self.row_count
        return payload


class LivingContext:
    """
    Living 运行时共享上下文容器。
    由 LivingRuntime 在启动装配阶段创建并注入给调度器、Runner 与数据源。
    """

    def __init__(
        self,
        config: LivingConfig,
        *,
        cache: Optional[SnapshotCache] = None,
        limiters: Optional[LimiterManager] = None,
        storage_dir: str = "data/living",
        storage_enabled: bool = True,
        proxy: Optional[ProxyConfig] = None,
    ) -> None:
        self.config = config
        self.proxy = proxy
        self.cache = cache or SnapshotCache()
        self.limiters = limiters or LimiterManager()
        self.storage_dir = storage_dir
        self.storage_enabled = storage_enabled

        for limiter_name, limiter_cfg in config.limiters.items():
            self.limiters.configure(
                limiter_name,
                concurrency=limiter_cfg.concurrency,
                min_interval=limiter_cfg.min_interval,
                jitter_range=limiter_cfg.jitter,
                rpm=limiter_cfg.rpm,
            )

        self.calendars: Dict[str, TradeCalendarService] = {}
        self.symbol_pools: Dict[str, SymbolPoolService] = {}
        self._stop_event: Optional[asyncio.Event] = None
        self._snapshot_listeners: List[SnapshotListener] = []
        self._status_listeners: List[StatusListener] = []

    @property
    def stop_event(self) -> asyncio.Event:
        """惰性绑定到当前运行事件循环的停机信号。"""
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
        return self._stop_event

    def reset_stop_event(self) -> asyncio.Event:
        """在启动新一轮调度前重置并绑定到当前事件循环。"""
        self._stop_event = asyncio.Event()
        return self._stop_event

    def request_stop(self) -> None:
        """触发停机信号。"""
        if self._stop_event is not None:
            self._stop_event.set()

    def should_stop(self) -> bool:
        """判断运行时是否已收到停机信号。"""
        return self._stop_event is not None and self._stop_event.is_set()

    def add_snapshot_listener(self, listener: SnapshotListener) -> None:
        self._snapshot_listeners.append(listener)

    def add_status_listener(self, listener: StatusListener) -> None:
        self._status_listeners.append(listener)

    async def emit_snapshot(
        self,
        table: str,
        ts: int,
        symbols: Optional[Sequence[str]] = None,
    ) -> None:
        for listener in list(self._snapshot_listeners):
            await listener(table, ts, symbols)

    async def emit_status(self, event: StatusEvent) -> None:
        for listener in list(self._status_listeners):
            await listener(event)
