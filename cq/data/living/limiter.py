"""
cq/data/living/limiter.py

Living 模块异步共享限流器与注册表。
提供并发信号量、最小请求间距、随机抖动与分钟滑动窗口上限控制。
"""

from __future__ import annotations

import asyncio
import random
import time
import weakref
from contextlib import asynccontextmanager
from collections import deque
from typing import AsyncIterator, Deque, Dict, List, Optional, Tuple


class AsyncRateLimiter:
    """
    异步共享限流器。
    通过 WeakKeyDictionary 按事件循环惰性绑定锁与信号量，支持跨协程与多测试事件循环安全复用。
    """

    def __init__(
        self,
        concurrency: Optional[int] = None,
        min_interval: float = 0.0,
        jitter_range: Tuple[float, float] = (0.0, 0.0),
        rpm: Optional[int] = None,
    ) -> None:
        self.concurrency = max(1, int(concurrency)) if concurrency is not None else None
        self.min_interval = max(0.0, float(min_interval))
        self.jitter_range = (
            max(0.0, float(jitter_range[0])),
            max(0.0, float(jitter_range[1])),
        )
        self.rpm = max(1, int(rpm)) if rpm is not None else None
        self._last_call: float = 0.0
        self._window: Deque[float] = deque()
        self._locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = (
            weakref.WeakKeyDictionary()
        )
        self._semaphores: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore]" = (
            weakref.WeakKeyDictionary()
        )

    def _get_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop] = lock
        return lock

    def _get_semaphore(self) -> Optional[asyncio.Semaphore]:
        if self.concurrency is None:
            return None
        loop = asyncio.get_running_loop()
        sem = self._semaphores.get(loop)
        if sem is None:
            sem = asyncio.Semaphore(self.concurrency)
            self._semaphores[loop] = sem
        return sem

    async def acquire(self, min_interval_override: Optional[float] = None) -> None:
        """获取单次请求时间窗口许可，必要时异步等待至满足间距与分钟配额。"""
        lock = self._get_lock()
        target_interval = (
            max(self.min_interval, float(min_interval_override))
            if min_interval_override is not None
            else self.min_interval
        )

        async with lock:
            now = time.monotonic()

            if self.rpm is not None:
                while self._window and (now - self._window[0]) >= 60.0:
                    self._window.popleft()
                if len(self._window) >= self.rpm:
                    window_wait = 60.0 - (now - self._window[0]) + 0.05
                    if window_wait > 0:
                        await asyncio.sleep(window_wait)
                        now = time.monotonic()
                        while self._window and (now - self._window[0]) >= 60.0:
                            self._window.popleft()

            elapsed = now - self._last_call
            if self._last_call > 0 and elapsed < target_interval:
                jitter = (
                    random.uniform(*self.jitter_range)
                    if self.jitter_range[1] > 0
                    else 0.0
                )
                await asyncio.sleep((target_interval - elapsed) + jitter)

            ts = time.monotonic()
            self._last_call = ts
            if self.rpm is not None:
                self._window.append(ts)

    @asynccontextmanager
    async def slot(self, min_interval_override: Optional[float] = None) -> AsyncIterator[None]:
        """同时受并发度与时间窗口约束的异步上下文管理器。"""
        sem = self._get_semaphore()
        if sem is None:
            await self.acquire(min_interval_override=min_interval_override)
            yield
            return

        async with sem:
            await self.acquire(min_interval_override=min_interval_override)
            yield

    async def __aenter__(self) -> "AsyncRateLimiter":
        sem = self._get_semaphore()
        if sem is not None:
            await sem.acquire()
        try:
            await self.acquire()
        except BaseException:
            if sem is not None:
                sem.release()
            raise
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        sem = self._get_semaphore()
        if sem is not None:
            sem.release()


class LimiterManager:
    """可实例化的限流器容器，按策略名维护独立的 AsyncRateLimiter 实例。"""

    def __init__(self) -> None:
        self._limiters: Dict[str, AsyncRateLimiter] = {}

    def configure(
        self,
        name: str,
        *,
        concurrency: Optional[int] = None,
        min_interval: float = 0.0,
        jitter_range: Tuple[float, float] = (0.0, 0.0),
        rpm: Optional[int] = None,
    ) -> AsyncRateLimiter:
        """注册或覆盖指定名称的限流器实例。"""
        key = name.strip().lower()
        if not key:
            raise ValueError("limiter name must be non-empty")
        limiter = AsyncRateLimiter(
            concurrency=concurrency,
            min_interval=min_interval,
            jitter_range=jitter_range,
            rpm=rpm,
        )
        self._limiters[key] = limiter
        return limiter

    def get(
        self,
        name: str,
        *,
        default_concurrency: Optional[int] = None,
        default_min_interval: float = 0.0,
        default_jitter_range: Tuple[float, float] = (0.0, 0.0),
        default_rpm: Optional[int] = None,
    ) -> AsyncRateLimiter:
        """获取指定名称的限流器；未注册时按默认参数惰性创建。"""
        key = name.strip().lower()
        if key not in self._limiters:
            self._limiters[key] = AsyncRateLimiter(
                concurrency=default_concurrency,
                min_interval=default_min_interval,
                jitter_range=default_jitter_range,
                rpm=default_rpm,
            )
        return self._limiters[key]

    def list_registered(self) -> List[str]:
        """列出所有已注册的限流策略名称。"""
        return sorted(self._limiters.keys())

    def clear(self) -> None:
        """清空容器内限流器。"""
        self._limiters.clear()


_DEFAULT_LIMITER_MANAGER = LimiterManager()


class RateLimiterRegistry:
    """进程内默认共享限流器注册表门面（独立场景使用；LivingRuntime 使用实例级 LimiterManager）。"""

    _limiters = _DEFAULT_LIMITER_MANAGER._limiters

    @classmethod
    def configure(
        cls,
        name: str,
        *,
        concurrency: Optional[int] = None,
        min_interval: float = 0.0,
        jitter_range: Tuple[float, float] = (0.0, 0.0),
        rpm: Optional[int] = None,
    ) -> AsyncRateLimiter:
        """注册或覆盖指定名称的共享限流器实例。"""
        return _DEFAULT_LIMITER_MANAGER.configure(
            name,
            concurrency=concurrency,
            min_interval=min_interval,
            jitter_range=jitter_range,
            rpm=rpm,
        )

    @classmethod
    def get(
        cls,
        name: str,
        *,
        default_concurrency: Optional[int] = None,
        default_min_interval: float = 0.0,
        default_jitter_range: Tuple[float, float] = (0.0, 0.0),
        default_rpm: Optional[int] = None,
    ) -> AsyncRateLimiter:
        """获取指定名称的共享限流器；未注册时按默认参数惰性创建。"""
        return _DEFAULT_LIMITER_MANAGER.get(
            name,
            default_concurrency=default_concurrency,
            default_min_interval=default_min_interval,
            default_jitter_range=default_jitter_range,
            default_rpm=default_rpm,
        )

    @classmethod
    def list_registered(cls) -> List[str]:
        """列出所有已注册的限流策略名称。"""
        return _DEFAULT_LIMITER_MANAGER.list_registered()

    @classmethod
    def clear(cls) -> None:
        """清空注册表（用于测试隔离）。"""
        _DEFAULT_LIMITER_MANAGER.clear()
