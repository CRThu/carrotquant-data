"""
tests/unit/living/test_living_scheduler.py

Living 统一异步调度内核 (Scheduler / DailyRunner) 单元测试。
覆盖交易日门控、跨日重置、跨年 needs_refresh、精确休眠封顶、异常隔离与超时强杀。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

import pytest

from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import CalendarConfig
from cq.data.living.scheduler import DailyRunner, Scheduler

TZ_SH = ZoneInfo("Asia/Shanghai")


@pytest.mark.asyncio
async def test_daily_runner_trading_day_gate_cross_day_reset_and_exception_isolation(tmp_path: Path):
    cal = TradeCalendarService(CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json")))
    cal._set_trading_days(["2026-11-27", "2026-11-30"], start_date="2026-11-01", end_date="2026-12-31")

    calls = 0
    updated_at: Optional[str] = None

    async def _ok_fn() -> bool:
        nonlocal calls, updated_at
        calls += 1
        updated_at = "2026-11-27T15:05:00+08:00" if calls == 1 else "2026-11-30T15:05:00+08:00"
        return True

    # 1) trading_days_only=True 在非交易日跳过，且跨日后立即重置冷却计数
    runner = DailyRunner(
        name="archive-test",
        calendar=cal,
        update_at="15:05",
        retry_interval_seconds=60.0,
        fn=_ok_fn,
        get_updated_at=lambda: updated_at,
        trading_days_only=True,
        require_cutoff_when_empty=True,
        max_sleep_seconds=30.0,
    )
    assert await runner.tick_once(now=datetime(2026, 11, 27, 15, 5, tzinfo=TZ_SH)) is True
    assert calls == 1
    assert await runner.tick_once(now=datetime(2026, 11, 28, 15, 5, tzinfo=TZ_SH)) is False
    assert calls == 1
    assert await runner.tick_once(now=datetime(2026, 11, 30, 15, 5, tzinfo=TZ_SH)) is True
    assert calls == 2

    # 2) trading_days_only=False 允许在非交易日执行（如日历自身刷新）
    cal_calls = 0

    async def _inc_cal() -> bool:
        nonlocal cal_calls
        cal_calls += 1
        return True

    cal_runner = DailyRunner(
        name="cal-test",
        calendar=cal,
        update_at="08:30",
        retry_interval_seconds=60.0,
        fn=_inc_cal,
        get_updated_at=lambda: None,
        trading_days_only=False,
        require_cutoff_when_empty=False,
    )
    assert await cal_runner.tick_once(now=datetime(2026, 11, 28, 9, 0, tzinfo=TZ_SH)) is True
    assert cal_calls == 1

    # 3) 异常隔离记录 last_error，不崩溃
    async def _boom() -> bool:
        raise RuntimeError("disk full")

    err_runner = DailyRunner(
        name="err-test",
        calendar=cal,
        update_at="08:30",
        retry_interval_seconds=0.05,
        fn=_boom,
        get_updated_at=lambda: None,
        trading_days_only=False,
        require_cutoff_when_empty=False,
    )
    assert await err_runner.tick_once(now=datetime(2026, 11, 27, 9, 0, tzinfo=TZ_SH)) is False
    assert err_runner.last_error == "disk full"


@pytest.mark.asyncio
async def test_scheduler_graceful_stop_and_timeout_cancel():
    scheduler = Scheduler()
    cancelled = False

    class _StubbornJob:
        name = "stubborn"

        async def run(self, stop_event: asyncio.Event) -> None:
            nonlocal cancelled
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                cancelled = True
                raise

    scheduler.add_job(_StubbornJob())
    stop_ev = asyncio.Event()
    scheduler.start(stop_ev)
    assert scheduler.is_running is True
    await asyncio.sleep(0.02)
    stop_ev.set()
    await scheduler.stop(timeout=0.05)
    assert scheduler.is_running is False
    assert cancelled is True


@pytest.mark.asyncio
async def test_daily_runner_cross_year_sleep_cap_and_async_loop(tmp_path: Path):
    # 1) 跨年日历在 00:05（早于 update_at=08:30）因 needs_refresh_fn 触发刷新，完成后睡向明天
    cal_2026 = TradeCalendarService(CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal_2026.json"), update_at="08:30"))
    cal_2026._set_trading_days(["2026-12-31"], start_date="2026-01-01", end_date="2026-12-31")
    cal_2026._updated_at = "2026-12-31T08:30:00+08:00"
    refreshed = 0

    async def _sync_cal() -> bool:
        nonlocal refreshed
        refreshed += 1
        cal_2026._set_trading_days(["2027-01-04"], start_date="2027-01-01", end_date="2027-12-31")
        cal_2026._updated_at = "2027-01-04T00:05:00+08:00"
        return True

    cal_daily = DailyRunner(
        name="cal-cross-year",
        calendar=cal_2026,
        update_at="08:30",
        retry_interval_seconds=10.0,
        fn=_sync_cal,
        get_updated_at=lambda: cal_2026._updated_at,
        needs_refresh_fn=lambda dt: cal_2026.needs_refresh(now=dt),
        trading_days_only=False,
        require_cutoff_when_empty=False,
        max_sleep_seconds=3600.0,
    )
    t_new_year = datetime(2027, 1, 4, 0, 5, 0, tzinfo=TZ_SH)
    assert await cal_daily.tick_once(now=t_new_year) is True
    assert refreshed == 1
    assert cal_daily._compute_sleep_seconds(t_new_year, 100.0) == 3600.0

    # 2) DailyRunner.run() 异步循环可自动触发跨年 needs_refresh_fn
    cal_loop = TradeCalendarService(CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal_loop.json"), update_at="08:30"))
    cal_loop._set_trading_days(["2025-12-31"], start_date="2025-01-01", end_date="2025-12-31")
    cal_loop._updated_at = "2025-12-31T08:30:00+08:00"
    triggered = asyncio.Event()

    async def _sync_loop() -> bool:
        cal_loop._set_trading_days(["2026-12-02"], start_date="2026-01-01", end_date="2026-12-31")
        cal_loop._updated_at = "2026-12-02T00:01:00+08:00"
        triggered.set()
        return True

    loop_runner = DailyRunner(
        name="cal-loop-test",
        calendar=cal_loop,
        update_at="08:30",
        retry_interval_seconds=0.05,
        fn=_sync_loop,
        get_updated_at=lambda: cal_loop._updated_at,
        needs_refresh_fn=lambda dt: cal_loop.needs_refresh(now=dt),
        trading_days_only=False,
        require_cutoff_when_empty=False,
        max_sleep_seconds=0.05,
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(loop_runner.run(stop_event))
    try:
        await asyncio.wait_for(triggered.wait(), timeout=2.0)
    finally:
        stop_event.set()
        await task


@pytest.mark.asyncio
async def test_daily_runner_none_update_at_and_calendar_exception_isolation(tmp_path: Path):
    """验证 update_at=None 休眠封顶与 is_trading_day 异常隔离不崩溃。"""
    cal = TradeCalendarService(CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json")))

    class _BadCal:
        config = CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json"))

        def is_trading_day(self, _dt=None) -> bool:
            raise RuntimeError("cal broken")

    runner = DailyRunner(
        name="bad-cal-test",
        calendar=_BadCal(),  # type: ignore[arg-type]
        update_at=None,
        fn=lambda: asyncio.sleep(0, result=True),
        max_sleep_seconds=15.0,
    )
    assert runner._compute_sleep_seconds(datetime(2026, 12, 2, 10, 0, tzinfo=TZ_SH), 0.0) == 15.0
    assert await runner.tick_once(now=datetime(2026, 12, 2, 10, 0, tzinfo=TZ_SH)) is False
    assert runner.last_error == "cal broken"
