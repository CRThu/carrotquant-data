"""
tests/unit/living/test_living_calendar.py

Living 交易日历模块单元测试：
覆盖深交所 JSON 源、BaoStock 源、优先级顺位回退策略 (主力成功即止/故障顺位回退)、本地 JSON 原子缓存与 O(1) 时段/夜盘判定。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List
from zoneinfo import ZoneInfo

import pytest

from cq.data.living.calendar import (
    BaostockCalendarSource,
    BaseCalendarSource,
    SzseCalendarSource,
    TradeCalendarService,
)
from cq.data.living.config.models import CalendarConfig, SourceItemConfig


@dataclass
class FakeResponse:
    status_code: int = 200
    json_data: Any = None

    def json(self) -> Any:
        return self.json_data


class FakeAsyncSession:
    def __init__(self, handler: Callable[[str, Dict[str, Any]], FakeResponse]):
        self.handler = handler
        self.calls: List[Dict[str, Any]] = []

    async def get(self, url: str, **kwargs) -> FakeResponse:
        self.calls.append({"url": url, **kwargs})
        return self.handler(url, kwargs)

    async def close(self) -> None:
        return None


class FakeCalendarSource(BaseCalendarSource):
    def __init__(self, name: str, data: Dict[str, bool], should_fail: bool = False):
        super().__init__(timeout_seconds=1.0)
        self.name = name
        self._data = data
        self._should_fail = should_fail
        self.calls = 0

    async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
        self.calls += 1
        if self._should_fail:
            raise RuntimeError(f"{self.name} down")
        return {k: v for k, v in self._data.items() if start_date <= k <= end_date}


@pytest.mark.asyncio
async def test_szse_calendar_source_multi_month():
    """验证深交所月度 JSON 拉取与起止区间精准裁剪"""
    def handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        month = kwargs["params"]["month"]
        if month == "2026-10":
            return FakeResponse(
                status_code=200,
                json_data={
                    "data": [
                        {"jyrq": "2026-10-30", "jybz": "1"},
                        {"jyrq": "2026-10-31", "jybz": "0"},
                    ]
                },
            )
        return FakeResponse(
            status_code=200,
            json_data={
                "data": [
                    {"jyrq": "2026-11-01", "jybz": "0"},
                    {"jyrq": "2026-11-02", "jybz": "1"},
                    {"jyrq": "2026-11-03", "jybz": "1"},
                ]
            },
        )

    src = SzseCalendarSource(session=FakeAsyncSession(handler))
    res = await src.fetch_range("2026-10-31", "2026-11-02")
    assert res == {
        "2026-10-31": False,
        "2026-11-01": False,
        "2026-11-02": True,
    }


@pytest.mark.asyncio
async def test_baostock_calendar_source():
    """验证 BaoStock query_trade_dates 解析与自动登出"""
    class FakeResult:
        error_code = "0"
        error_msg = "success"

        def __init__(self, rows: List[List[str]]):
            self._rows = rows
            self._idx = -1

        def next(self) -> bool:
            self._idx += 1
            return self._idx < len(self._rows)

        def get_row_data(self) -> List[str]:
            return self._rows[self._idx]

    class FakeLogin:
        error_code = "0"
        error_msg = "success"

    class FakeBS:
        def __init__(self):
            self.logged_out = False

        def login(self):
            return FakeLogin()

        def logout(self):
            self.logged_out = True

        def query_trade_dates(self, start_date: str, end_date: str):
            return FakeResult([
                ["2026-11-24", "1"],
                ["2026-11-25", "1"],
                ["2026-11-28", "0"],
            ])

    fake_bs = FakeBS()
    src = BaostockCalendarSource(bs_module=fake_bs)
    res = await src.fetch_range("2026-11-24", "2026-11-28")
    assert res == {"2026-11-24": True, "2026-11-25": True, "2026-11-28": False}
    assert fake_bs.logged_out is True

    # 翻页中途断流时必须重登重试，绝不返回残缺日历
    class _FlakyCalendarBS(FakeBS):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def query_trade_dates(self, start_date: str, end_date: str):
            self.calls += 1
            if self.calls == 1:
                rs = FakeResult([["2026-11-24", "1"], ["2026-11-25", "1"]])
                orig_next = rs.next

                def _broken_next():
                    if rs._idx >= 0:
                        rs.error_code = "10002007"
                        rs.error_msg = "网络接收错误"
                        return False
                    return orig_next()

                rs.next = _broken_next  # type: ignore[method-assign]
                return rs
            return FakeResult([["2026-11-24", "1"], ["2026-11-25", "1"]])

    flaky_bs = _FlakyCalendarBS()
    src_flaky = BaostockCalendarSource(bs_module=flaky_bs)
    res_flaky = await src_flaky.fetch_range("2026-11-24", "2026-11-25")
    assert flaky_bs.calls == 2
    assert res_flaky == {"2026-11-24": True, "2026-11-25": True}


@pytest.mark.asyncio
async def test_calendar_service_priority_stops_on_primary_success(tmp_path: Path):
    """验证单一活动源原则：主力源成功时直接采信并停止，绝不冗余请求低优先级备源"""
    cache_file = tmp_path / "trade_calendar.json"
    cfg = CalendarConfig(
        update_at=None,
        sources=[],
        file=str(cache_file),
        sessions=["09:30-11:30", "13:00-15:00"],
        timezone="Asia/Shanghai",
    )

    szse_src = FakeCalendarSource(
        "szse",
        {
            "2026-11-24": True,
            "2026-11-25": True,
            "2026-11-26": False,
            "2026-11-27": True,
        },
    )
    bs_src = FakeCalendarSource(
        "baostock",
        {"2026-11-24": True, "2026-11-25": True},
    )

    svc = TradeCalendarService(config=cfg, sources=[szse_src, bs_src])
    payload = await svc.sync("2026-11-24", "2026-11-27", save=True)

    assert szse_src.calls == 1
    assert bs_src.calls == 0
    assert payload["source"] == "szse"
    assert svc.active_source == "szse"
    assert cache_file.is_file()
    assert payload["trading_days"] == ["2026-11-24", "2026-11-25", "2026-11-27"]

    # 测试离线从 JSON 重新加载
    svc_reloaded = TradeCalendarService(config=cfg)
    assert svc_reloaded.load() is True
    assert svc_reloaded.active_source == "szse"
    assert svc_reloaded.is_trading_day("2026-11-25") is True
    assert svc_reloaded.is_trading_day("2026-11-26") is False
    assert svc_reloaded.get_prev_trading_day("2026-11-27") == "2026-11-25"
    assert svc_reloaded.get_next_trading_day("2026-11-25") == "2026-11-27"
    assert svc_reloaded.get_trading_days("2026-11-25", "2026-11-27") == ["2026-11-25", "2026-11-27"]

    # 时段判断：盘中 True，午休 False，非交易日 False
    tz = ZoneInfo("Asia/Shanghai")
    assert svc_reloaded.is_in_session(datetime(2026, 11, 25, 10, 0, 0, tzinfo=tz)) is True
    assert svc_reloaded.is_in_session(datetime(2026, 11, 25, 12, 0, 0, tzinfo=tz)) is False
    assert svc_reloaded.is_in_session(datetime(2026, 11, 26, 10, 0, 0, tzinfo=tz)) is False

    # 跨日夜盘时段测试 (21:00-02:30)
    night_cfg = CalendarConfig(
        update_at=None,
        sources=[],
        file=str(cache_file),
        sessions=["09:00-11:30", "21:00-02:30"],
        timezone="Asia/Shanghai",
    )
    night_svc = TradeCalendarService(config=night_cfg)
    assert night_svc.load() is True
    assert night_svc.is_in_session(datetime(2026, 11, 25, 23, 30, 0, tzinfo=tz)) is True
    assert night_svc.is_in_session(datetime(2026, 11, 26, 1, 30, 0, tzinfo=tz)) is True
    assert night_svc.is_in_session(datetime(2026, 11, 27, 1, 30, 0, tzinfo=tz)) is False


@pytest.mark.asyncio
async def test_calendar_service_priority_fallback_and_total_failure(tmp_path: Path):
    """验证主力源失败或返回空时自动顺位回退至备源，全部失效时抛出 RuntimeError"""
    cfg = CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json"))
    bad_primary = FakeCalendarSource("szse", {}, should_fail=True)
    empty_secondary = FakeCalendarSource("empty_src", {})
    ok_backup = FakeCalendarSource("baostock", {"2026-11-25": True})

    svc = TradeCalendarService(config=cfg, sources=[bad_primary, empty_secondary, ok_backup])
    payload = await svc.sync("2026-11-25", "2026-11-25", save=False)
    assert bad_primary.calls == 1
    assert empty_secondary.calls == 1
    assert ok_backup.calls == 1
    assert payload["source"] == "baostock"
    assert svc.is_trading_day("2026-11-25") is True

    svc_fail = TradeCalendarService(config=cfg, sources=[bad_primary, empty_secondary])
    with pytest.raises(RuntimeError, match="All calendar sources failed"):
        await svc_fail.sync("2026-11-25", "2026-11-25", save=False)


@pytest.mark.asyncio
async def test_calendar_config_explicit_priority_ordering(monkeypatch, tmp_path: Path):
    """验证显式配置 priority=1 时优先于排在前面的 priority=2 源"""
    cfg = CalendarConfig(
        update_at=None,
        sessions=["09:30-11:30", "13:00-15:00"],
        timezone="Asia/Shanghai",
        file=str(tmp_path / "cal.json"),
        sources=[
            {"name": "szse", "priority": 2},
            {"name": "baostock", "priority": 1},
        ],
    )
    bs_src = FakeCalendarSource("baostock", {"2026-11-25": True})
    szse_src = FakeCalendarSource("szse", {"2026-11-25": True})

    def fake_create(src_cfg):
        return bs_src if src_cfg.name == "baostock" else szse_src

    monkeypatch.setattr(
        "cq.data.living.calendar.service.CalendarSourceRegistry.create",
        fake_create,
    )
    svc = TradeCalendarService(config=cfg)
    payload = await svc.sync("2026-11-25", "2026-11-25", save=False)

    assert payload["source"] == "baostock"
    assert bs_src.calls == 1
    assert szse_src.calls == 0


@pytest.mark.asyncio
async def test_calendar_ensure_ready_cache_fallback_and_cooldown(tmp_path):
    """验证无缓存冷启动失败直接抛错；有有效缓存时例行刷新失败保留旧缓存并按冷却间隔重试。"""
    cache_file = tmp_path / "cal.json"
    cfg = CalendarConfig(
        sessions=["09:30-11:30", "13:00-15:00"],
        timezone="Asia/Shanghai",
        file=str(cache_file),
        update_at="00:00",
        sources=[SourceItemConfig(name="szse")],
    )

    # 1. 无缓存冷启动失败：直接抛 RuntimeError
    bad_src = FakeCalendarSource("szse", {}, should_fail=True)
    cold_svc = TradeCalendarService(config=cfg, sources=[bad_src], refresh_retry_seconds=0.05)
    with pytest.raises(RuntimeError, match="All calendar sources failed"):
        await cold_svc.ensure_ready(save=True)

    # 2. 先写入昨日有效缓存，模拟跨天到达 update_at 后全源失败
    ok_src = FakeCalendarSource("szse", {"2026-11-25": True, "2026-11-26": True})
    seed_svc = TradeCalendarService(config=cfg, sources=[ok_src])
    await seed_svc.sync("2026-11-25", "2026-11-26", save=True)
    # 篡改缓存 updated_at 为前一天，触发 needs_refresh() == True
    data = json.loads(cache_file.read_text(encoding="utf-8"))
    data["updated_at"] = "2026-11-24T09:00:00+08:00"
    cache_file.write_text(json.dumps(data), encoding="utf-8")

    flaky_src = FakeCalendarSource("szse", {}, should_fail=True)
    warm_svc = TradeCalendarService(config=cfg, sources=[flaky_src], refresh_retry_seconds=0.08)

    # 首次尝试失败：不抛异常，保留旧缓存；紧接着冷却期内再次调用不重复打外部源
    fixed_now = datetime(2026, 11, 26, 10, 0)
    assert await warm_svc.ensure_ready(save=True, now=fixed_now) is False
    assert warm_svc.is_trading_day("2026-11-26") is True
    assert flaky_src.calls == 1

    assert await warm_svc.ensure_ready(save=True, now=fixed_now) is False
    assert flaky_src.calls == 1

    # 冷却期过后再次尝试并恢复成功
    await asyncio.sleep(0.1)
    flaky_src._should_fail = False
    flaky_src._data = {"2026-11-25": True, "2026-11-26": True, "2026-11-27": True}
    assert await warm_svc.ensure_ready(save=True, now=fixed_now) is True
    assert flaky_src.calls == 2
    assert warm_svc.is_trading_day("2026-11-27") is True

    # 3. 跨出覆盖区间 (2027年) 时视为缓存失效，刷新失败直接 Fail-Fast
    flaky_src._should_fail = True
    out_of_range_now = datetime(2027, 1, 4, 9, 0)
    assert warm_svc.is_cache_valid(now=out_of_range_now) is False
    assert warm_svc.needs_refresh(now=out_of_range_now) is True
    with pytest.raises(RuntimeError, match="All calendar sources failed"):
        await warm_svc.ensure_ready(save=True, now=out_of_range_now)


def test_calendar_seconds_until_next_session_and_night_session(tmp_path):
    """验证 seconds_until_next_session 在日间、午休、盘后、跨午夜夜盘与空日历下的行为。"""
    from zoneinfo import ZoneInfo

    tz_sh = ZoneInfo("Asia/Shanghai")
    cal = TradeCalendarService(
        CalendarConfig(
            update_at=None,
            sources=[],
            timezone="Asia/Shanghai",
            file=str(tmp_path / "cal.json"),
            sessions=["09:30-11:30", "13:00-15:00"],
        )
    )
    assert cal.seconds_until_next_session(max_sleep=30.0) == 30.0

    cal._set_trading_days(["2026-11-27", "2026-11-30"], start_date="2026-11-01", end_date="2026-12-31")
    assert cal.seconds_until_next_session(datetime(2026, 11, 27, 10, 0, 0, tzinfo=tz_sh)) == 0.0
    assert cal.seconds_until_next_session(datetime(2026, 11, 27, 12, 59, 50, tzinfo=tz_sh), max_sleep=60.0) == pytest.approx(10.0)
    assert cal.seconds_until_next_session(datetime(2026, 11, 27, 15, 1, 0, tzinfo=tz_sh), max_sleep=60.0) == 60.0

    night_cal = TradeCalendarService(
        CalendarConfig(
            update_at=None,
            sources=[],
            timezone="Asia/Shanghai",
            file=str(tmp_path / "night_cal.json"),
            sessions=["09:00-11:30", "21:00-02:30"],
        )
    )
    night_cal._set_trading_days(["2026-11-27"], start_date="2026-01-01", end_date="2026-12-31")
    assert night_cal.is_in_session(datetime(2026, 11, 28, 1, 0, 0, tzinfo=tz_sh)) is True
    assert night_cal.seconds_until_next_session(datetime(2026, 11, 28, 1, 0, 0, tzinfo=tz_sh)) == 0.0
    assert night_cal.seconds_until_next_session(
        datetime(2026, 11, 27, 20, 59, 45, tzinfo=tz_sh),
        max_sleep=60.0,
    ) == pytest.approx(15.0)


@pytest.mark.asyncio
async def test_calendar_single_cooldown_with_respect_cooldown_false(tmp_path):
    """验证 ensure_ready(respect_cooldown=False) 允许由外部调度器单层控制重试冷却。"""
    from zoneinfo import ZoneInfo
    from cq.data.living.scheduler import DailyRunner

    tz_sh = ZoneInfo("Asia/Shanghai")
    calls = 0

    class _FlakyCalSource(BaseCalendarSource):
        name = "flaky"

        async def fetch_range(self, start_date: str, end_date: str):
            nonlocal calls
            calls += 1
            raise RuntimeError("transient network error")

    cal = TradeCalendarService(
        CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json"), update_at="08:30", retry_interval="50ms"),
        sources=[_FlakyCalSource()],
        refresh_retry_seconds=60.0,
    )
    cal._set_trading_days(["2026-12-02"], start_date="2026-01-01", end_date="2026-12-31")
    cal._updated_at = "2026-12-01T08:30:00+08:00"

    now_t = datetime(2026, 12, 2, 9, 0, tzinfo=tz_sh)
    daily = DailyRunner(
        name="cal-single-cooldown",
        calendar=cal,
        update_at="08:30",
        retry_interval_seconds=0.05,
        fn=lambda: cal.ensure_ready(save=False, now=now_t, respect_cooldown=False),
        get_updated_at=lambda: cal._updated_at,
        needs_refresh_fn=lambda dt: cal.needs_refresh(now=dt),
        trading_days_only=False,
        require_cutoff_when_empty=False,
    )
    await daily.tick_once(now=now_t)
    assert calls == 1
    await asyncio.sleep(0.06)
    await daily.tick_once(now=now_t)
    assert calls == 2


@pytest.mark.asyncio
async def test_calendar_service_sync_preserves_history_and_overwrites_range(tmp_path: Path):
    """验证日历 sync() 保留历史区间交易日、仅覆盖刷新本次同步区间，消除跨年边界丢失问题。"""

    class _YearStubSource(BaseCalendarSource):
        name = "year_stub"

        def __init__(self, mapping):
            self._mapping = mapping

        async def fetch_range(self, start_date: str, end_date: str):
            return {k: v for k, v in self._mapping.items() if start_date <= k <= end_date}

    cache_file = tmp_path / "trade_calendar.json"
    cfg = CalendarConfig(sources=[], timezone="Asia/Shanghai", file=str(cache_file), update_at=None, sessions=[])

    # 1. 先同步 2025 年
    svc_2025 = TradeCalendarService(
        cfg,
        sources=[_YearStubSource({"2025-12-30": True, "2025-12-31": True})],
    )
    await svc_2025.sync("2025-01-01", "2025-12-31", save=True)
    assert svc_2025.trading_days == ["2025-12-30", "2025-12-31"]

    # 2. 新实例同步 2026 年，应从磁盘载入并保留 2025 年交易日，仅覆盖 2026 区间
    svc_2026 = TradeCalendarService(
        cfg,
        sources=[_YearStubSource({"2026-01-04": True, "2026-01-05": True})],
    )
    payload = await svc_2026.sync("2026-01-01", "2026-12-31", save=True)
    assert payload["start_date"] == "2025-01-01"
    assert payload["end_date"] == "2026-12-31"
    assert svc_2026.trading_days == ["2025-12-30", "2025-12-31", "2026-01-04", "2026-01-05"]
    assert svc_2026.get_prev_trading_day("2026-01-04") == "2025-12-31"

    # 3. 重拉 2026 区间（假设 2026-01-05 改为休市），应覆盖 2026 区间但继续保留 2025
    svc_2026_fix = TradeCalendarService(
        cfg,
        sources=[_YearStubSource({"2026-01-04": True, "2026-01-05": False})],
    )
    await svc_2026_fix.sync("2026-01-01", "2026-12-31", save=True)
    assert svc_2026_fix.trading_days == ["2025-12-30", "2025-12-31", "2026-01-04"]
