"""
cq/data/living/scheduler.py

Living 统一异步调度内核：
- DailyRunner: 通用每日定时任务执行器，统一驱动日历刷新、标的池刷新、定时表采集与盘后归档；
- Scheduler: 集中托管所有异步 Runnable 任务（StreamRunner / DailyRunner）的启停与超时取消。
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta
from typing import Awaitable, Callable, List, Optional, Protocol
from zoneinfo import ZoneInfo

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.utils import should_refresh_daily_cache


class RunnableTask(Protocol):
    """可由 Scheduler 统一托管运行的异步任务契约。"""

    name: str

    async def run(self, stop_event: asyncio.Event) -> None: ...


class DailyRunner:
    """
    通用每日定时任务调度器。
    统一驱动两类业务：
    1. 系统基础任务（日历刷新、标的池刷新、盘后 .staging 归档）；
    2. 定时数据表任务（events / fields / timeseries）。

    特性：
    - 精确计算距离下一次 update_at 或 retry_interval 的休眠秒数（以 max_sleep_seconds 封顶）；
    - 支持 trading_days_only（日历任务为 False，事件/归档为 True）；
    - 支持跨日回调 on_new_day（用于 events / timeseries 跨日清缓存）。
    """

    def __init__(
        self,
        name: str,
        *,
        calendar: TradeCalendarService,
        update_at: Optional[str],
        retry_interval_seconds: float = 900.0,
        fn: Callable[[], Awaitable[bool]],
        get_updated_at: Optional[Callable[[], Optional[str]]] = None,
        needs_refresh_fn: Optional[Callable[[datetime], bool]] = None,
        trading_days_only: bool = True,
        require_cutoff_when_empty: bool = False,
        on_new_day: Optional[Callable[[str], None]] = None,
        startup_fn: Optional[Callable[[], Awaitable[Any]]] = None,
        max_sleep_seconds: float = 60.0,
        tz_name: Optional[str] = None,
    ) -> None:
        self.name = name
        self.calendar = calendar
        self.update_at = update_at
        self.retry_interval_seconds = max(0.05, float(retry_interval_seconds))
        self._fn = fn
        self._last_success_iso: Optional[str] = None
        self._get_updated_at = get_updated_at or (lambda: self._last_success_iso)
        self._needs_refresh_fn = needs_refresh_fn
        self.trading_days_only = trading_days_only
        self.require_cutoff_when_empty = require_cutoff_when_empty
        self._on_new_day = on_new_day
        self._startup_fn = startup_fn
        self._max_sleep_seconds = max(0.05, float(max_sleep_seconds))

        resolved_tz = tz_name if tz_name is not None else calendar.config.timezone
        if not resolved_tz:
            raise ValueError("DailyRunner 的交易日历缺失 timezone 配置")
        self._tz_name = resolved_tz
        self._tz = ZoneInfo(self._tz_name)
        self._last_attempt_mono: Optional[float] = None
        self._last_seen_day: Optional[str] = None
        self._last_error: Optional[str] = None

    @property
    def last_error(self) -> Optional[str]:
        return self._last_error

    def _local_now(self, now: Optional[datetime] = None) -> datetime:
        dt = now or datetime.now(self._tz)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=self._tz)
        return dt.astimezone(self._tz)

    def _should_trigger(self, now_dt: datetime) -> bool:
        if self._needs_refresh_fn is not None and self._needs_refresh_fn(now_dt):
            return True
        return should_refresh_daily_cache(
            self._get_updated_at(),
            self.update_at,
            self._tz_name,
            now=now_dt,
            require_cutoff_when_empty=self.require_cutoff_when_empty,
        )

    def _compute_sleep_seconds(self, now_dt: datetime, now_mono: float) -> float:
        """计算距离下一次可触发时刻的精确等待秒数，受 max_sleep_seconds 封顶。"""
        cap = self._max_sleep_seconds
        if self.update_at is None:
            return cap

        # 仅在今日仍待完成（失败冷却中）时按 retry_interval_seconds 唤醒，今日已完成则直接睡到明天
        if self._last_attempt_mono is not None and self._should_trigger(now_dt):
            since_attempt = now_mono - self._last_attempt_mono
            if since_attempt < self.retry_interval_seconds:
                return min(cap, max(0.05, self.retry_interval_seconds - since_attempt))

        hh, mm = (int(x) for x in self.update_at.split(":"))
        today_cutoff = now_dt.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if now_dt < today_cutoff:
            delta = (today_cutoff - now_dt).total_seconds()
            return min(cap, max(0.05, delta))

        next_cutoff = today_cutoff + timedelta(days=1)
        delta = (next_cutoff - now_dt).total_seconds()
        return min(cap, max(0.05, delta))

    async def tick_once(self, *, now: Optional[datetime] = None) -> bool:
        """
        执行单次定时检查与按需触发；异常被隔离记录到 last_error，不向上抛出。
        返回本次是否执行并成功完成了目标动作。
        """
        now_dt = self._local_now(now)
        today_str = now_dt.strftime("%Y-%m-%d")

        try:
            if self._last_seen_day != today_str:
                self._last_seen_day = today_str
                self._last_attempt_mono = None
                if self._on_new_day is not None:
                    self._on_new_day(today_str)

            if self.trading_days_only and not self.calendar.is_trading_day(now_dt):
                return False

            if not self._should_trigger(now_dt):
                return False

            now_mono = time.monotonic()
            if (
                self._last_attempt_mono is not None
                and (now_mono - self._last_attempt_mono) < self.retry_interval_seconds
            ):
                return False

            self._last_attempt_mono = now_mono
            ok = await self._fn()
            self._last_error = None
            if ok:
                self._last_success_iso = now_dt.isoformat()
            return bool(ok)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = str(exc)
            logger.error(f"[Living:Scheduler:{self.name}] 定时任务执行异常 (已隔离): {exc}")
            return False

    async def run(self, stop_event: asyncio.Event) -> None:
        """持续按精确休眠周期运行直至收到停机信号。"""
        if self._startup_fn is not None and not stop_event.is_set():
            try:
                await self._startup_fn()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(f"[Living:Scheduler:{self.name}] 启动预热任务异常 (已隔离): {exc}")

        while not stop_event.is_set():
            await self.tick_once()
            if stop_event.is_set():
                break

            now_dt = self._local_now()
            wait_s = self._compute_sleep_seconds(now_dt, time.monotonic())
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=wait_s)
                break
            except asyncio.TimeoutError:
                continue


class Scheduler:
    """Living 统一异步任务调度器，管理所有任务协程的启动与优雅停机。"""

    def __init__(self) -> None:
        self._jobs: List[RunnableTask] = []
        self._tasks: List[asyncio.Task[None]] = []

    def add_job(self, job: RunnableTask) -> None:
        self._jobs.append(job)

    @property
    def jobs(self) -> List[RunnableTask]:
        return list(self._jobs)

    @property
    def is_running(self) -> bool:
        return bool(self._tasks)

    def start(self, stop_event: asyncio.Event) -> None:
        """为所有已注册任务创建异步调度协程。"""
        if self._tasks:
            return
        for job in self._jobs:
            task = asyncio.create_task(
                job.run(stop_event),
                name=f"living-{job.name}",
            )
            self._tasks.append(task)

    async def stop(self, *, timeout: float = 5.0) -> None:
        """等待所有调度任务收尾；超时后强制取消并等待清理完成。"""
        if not self._tasks:
            return
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._tasks, return_exceptions=True),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            for task in self._tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
        finally:
            self._tasks.clear()
