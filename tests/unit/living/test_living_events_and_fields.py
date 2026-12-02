"""
tests/unit/living/test_living_events_and_fields.py

Living 强时效事件表 (events) 与缓变维度映射表 (fields) 单元测试（全离线 Mock）。
覆盖：
1. SnapshotCache 多行替换、symbol 倒排过滤与跨日清空；
2. EventConfig / FieldConfig / LivingConfig 校验；
3. EventSourceRegistry & FieldSourceRegistry 装饰器注册与 em_primitives 异步复用；
4. ScheduledTableRunner 跨日失效 (events)、缓变保留 (fields)、非交易日跳过、异常不 Fast-Fail 与冷却重试；
5. LivingRuntime + LivingWSServer 变更驱动订阅/广播兼容性。
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
import websockets

from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import (
    CalendarConfig,
    EventConfig,
    FieldConfig,
    LivingConfig,
    ServerConfig,
    SourceItemConfig,
    StorageConfig,
)
from cq.data.living.context import LivingContext
from cq.data.living.scheduler import DailyRunner
from cq.data.living.storage import ScheduledStorage
from cq.data.living.events import (
    EastMoneyDragonTigerSource,
    EastMoneyInstTradeSource,
    EventSourceRegistry,
)
from cq.data.living.fields import (
    EastMoneyConceptSource,
    EastMoneyIndustrySource,
    FieldSourceRegistry,
)
from cq.data.living.runtime import LivingRuntime
from cq.data.living.model import TableFetchResult
from cq.data.living.scheduled_runner import ScheduledTableRunner
from cq.data.living.table_source import BaseTableSource
from cq.data.living.server import LivingWSServer
from cq.data.living.cache import SnapshotCache

TZ_SH = ZoneInfo("Asia/Shanghai")


class _StubCalendarSource(BaseCalendarSource):
    source_name = "stub"

    def __init__(self, days: List[str]) -> None:
        super().__init__()
        self._days = days

    async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
        return {d: True for d in self._days if start_date <= d <= end_date}


class _StubTableSource(BaseTableSource):
    name = "stub_em"

    def __init__(self, responses: List[Any]) -> None:
        super().__init__()
        self._responses = list(responses)
        self.calls: List[tuple[str, str]] = []

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        self.calls.append((table, trade_date))
        item = self._responses.pop(0) if self._responses else TableFetchResult(columns=[], rows=[], source=self.name)
        if isinstance(item, Exception):
            raise item
        return item


def _make_calendar(tmp_path: Path, days: List[str]) -> TradeCalendarService:
    cfg = CalendarConfig(
        file=str(tmp_path / "cal.json"),
        update_at=None,
        sources=[SourceItemConfig(name="stub", priority=1)],
    )
    svc = TradeCalendarService(config=cfg, sources=[_StubCalendarSource(days)])
    svc._set_trading_days(days, start_date=days[0], end_date=days[-1])
    return svc


# ---------------------------------------------------------------------------
# 1. SnapshotCache 多行与变更驱动模式
# ---------------------------------------------------------------------------


def test_snapshot_store_multi_row_and_clear():
    store = SnapshotCache()
    store.register_table("ashare.dragon_tiger", mode="events")
    assert store.is_on_change("ashare.dragon_tiger") is True

    cols = ["symbol", "stock_name", "trade_date", "explanation"]
    rows = [
        {"symbol": "sz.000001", "stock_name": "平安银行", "trade_date": "2026-11-26", "explanation": "原因A"},
        {"symbol": "sz.000001", "stock_name": "平安银行", "trade_date": "2026-11-26", "explanation": "原因B"},
        {"symbol": "sh.600000", "stock_name": "浦发银行", "trade_date": "2026-11-26", "explanation": "原因C"},
    ]
    count = store.replace_rows("ashare.dragon_tiger", cols, rows, source="eastmoney", ts=1000, mode="events")
    assert count == 3

    payload = store.format_snapshot_payload("ashare.dragon_tiger", symbols=["sz.000001", "sz.000001"])
    assert payload["count"] == 2
    assert payload["columns"] == cols
    assert len(payload["data"]) == 2

    store.clear_table("ashare.dragon_tiger")
    empty_payload = store.format_snapshot_payload("ashare.dragon_tiger")
    assert empty_payload["count"] == 0
    assert empty_payload["data"] == []
    assert empty_payload["ts"] == 0
    assert empty_payload["columns"] == cols


# ---------------------------------------------------------------------------
# 2. EventSourceRegistry & FieldSourceRegistry 装饰器注册与原语复用
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_and_field_registries_reuse_primitives():
    assert ("eastmoney", "ashare.dragon_tiger") in EventSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.inst_trade") in EventSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.concept") in FieldSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.industry") in FieldSourceRegistry.list_supported()

    lhb_src = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.dragon_tiger")
    assert isinstance(lhb_src, EastMoneyDragonTigerSource)
    mock_dc_resp = {
        "count": 1,
        "data": [
            {
                "SECURITY_CODE": "000001",
                "SECURITY_NAME_ABBR": "平安银行",
                "TRADE_DATE": "2026-11-26 00:00:00",
                "EXPLAIN": "买一主买",
                "CLOSE_PRICE": 11.2,
                "CHANGE_RATE": 10.0,
            }
        ],
    }
    with patch("cq.data.provider.em_primitives.em_datacenter", return_value=mock_dc_resp):
        res = await lhb_src.fetch("ashare.dragon_tiger", "2026-11-26")
    assert res.source == "eastmoney"
    assert len(res.rows) == 1
    assert res.rows[0]["symbol"] == "sz.000001"
    assert res.rows[0]["close_price"] == 11.2

    concept_src = FieldSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.concept")
    assert isinstance(concept_src, EastMoneyConceptSource)
    board_list_resp = MagicMock()
    board_list_resp.json.return_value = {"data": {"total": 1, "diff": [{"f12": "BK001", "f14": "人工智能"}]}}
    board_cons_resp = MagicMock()
    board_cons_resp.json.return_value = {"data": {"total": 1, "diff": [{"f12": "600000", "f14": "浦发银行"}]}}
    with patch("cq.data.provider.em_primitives.em_push2", side_effect=[board_list_resp, board_cons_resp]):
        field_res = await concept_src.fetch("ashare.concept", "2026-11-26")
    assert field_res.columns == ["board_code", "board_name", "symbol", "stock_name"]
    assert field_res.rows == [
        {"board_code": "BK001", "board_name": "人工智能", "symbol": "sh.600000", "stock_name": "浦发银行"}
    ]


# ---------------------------------------------------------------------------
# 3. ScheduledTableRunner: 跨日失效 / 缓变保留 / 不 Fast-Fail / 重试
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_scheduled_runner_event_invalidates_across_day_and_no_fast_fail(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-25", "2026-11-26"])
    store = SnapshotCache()
    cache_file = tmp_path / "lhb.json"
    cache_file.write_text(
        json.dumps(
            {
                "table": "ashare.dragon_tiger",
                "trade_date": "2026-11-25",
                "updated_at": "2026-11-25T18:00:00+08:00",
                "ts": 100,
                "columns": ["symbol", "trade_date"],
                "rows": [{"symbol": "sz.000001", "trade_date": "2026-11-25"}],
            }
        ),
        encoding="utf-8",
    )

    stub_src = _StubTableSource(
        [
            RuntimeError("network timeout"),
            TableFetchResult(columns=["symbol", "trade_date"], rows=[], source="stub_em", trade_date="2026-11-26"),
            TableFetchResult(
                columns=["symbol", "trade_date"],
                rows=[{"symbol": "sh.600519", "trade_date": "2026-11-26"}],
                source="stub_em",
                trade_date="2026-11-26",
            ),
        ]
    )
    statuses: List[tuple] = []
    snapshots: List[tuple] = []

    async def on_status(table: str, connected: bool, source: Optional[str], reason: str):
        statuses.append((table, connected, source, reason))

    async def on_snap(table: str, ts: int):
        snapshots.append((table, ts))

    cfg = EventConfig(
        table="ashare.dragon_tiger",
        update_at="17:30",
        retry_interval="0s",
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: stub_src,
        on_snapshot=on_snap,
        on_status=on_status,
    )

    now_26_evening = datetime(2026, 11, 26, 17, 35, tzinfo=TZ_SH)
    assert runner.restore(now=now_26_evening) is False
    assert store.get_table_meta("ashare.dragon_tiger")[0] == 0

    assert await runner.poll_once(now=now_26_evening) is False
    assert runner.get_status()["last_error"] is not None
    assert statuses[-1][1] is False

    assert await runner.poll_once(now=now_26_evening) is False
    assert len(snapshots) == 0

    assert await runner.poll_once(now=now_26_evening) is True
    assert store.get_table_meta("ashare.dragon_tiger")[0] == 1
    assert len(snapshots) == 1
    assert runner.get_status()["last_error"] is None

    cal._set_trading_days(["2026-11-25", "2026-11-26", "2026-11-27"], start_date="2026-11-25", end_date="2026-11-27")
    now_27_morning = datetime(2026, 11, 27, 9, 30, tzinfo=TZ_SH)
    assert await runner.poll_once(now=now_27_morning) is False
    assert store.get_table_meta("ashare.dragon_tiger")[0] == 0
    assert store.get_table_meta("ashare.dragon_tiger")[2] == 0


@pytest.mark.asyncio
async def test_scheduled_runner_field_carries_previous_day_cache(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-25", "2026-11-26"])
    store = SnapshotCache()
    storage = ScheduledStorage(tmp_path)
    await storage.save_result(
        "ashare.concept",
        TableFetchResult(
            columns=["board_code", "symbol", "trade_date"],
            rows=[{"board_code": "BK001", "symbol": "sz.000001", "trade_date": "2026-11-25"}],
            source="eastmoney",
            trade_date="2026-11-25",
        ),
        kind="fields",
    )

    cfg = FieldConfig(
        table="ashare.concept",
        update_at="15:30",
        max_stale_days=7,
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="fields",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: _StubTableSource([]),
        storage=storage,
    )

    now_26_morning = datetime(2026, 11, 26, 10, 0, tzinfo=TZ_SH)
    assert runner.restore(now=now_26_morning) is True
    assert store.get_table_meta("ashare.concept")[0] == 1
    assert await runner.poll_once(now=now_26_morning) is False
    assert store.get_table_meta("ashare.concept")[0] == 1


# ---------------------------------------------------------------------------
# 4. LivingRuntime + LivingWSServer 订阅与推送兼容
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ws_server_on_change_subscribe_and_broadcast(tmp_path: Path):
    now_sh = datetime.now(TZ_SH)
    today_str = now_sh.strftime("%Y-%m-%d")
    now_iso = now_sh.isoformat(timespec="seconds")

    cal_file = tmp_path / "cal.json"
    cal_file.write_text(
        json.dumps(
            {
                "source": "stub",
                "start_date": today_str,
                "end_date": today_str,
                "updated_at": now_iso,
                "trading_days": [today_str],
            }
        ),
        encoding="utf-8",
    )
    storage = ScheduledStorage(tmp_path)
    await storage.save_result(
        "ashare.concept",
        TableFetchResult(
            columns=["board_code", "symbol", "trade_date"],
            rows=[{"board_code": "BK001", "symbol": "sz.000001", "trade_date": today_str}],
            source="eastmoney",
            trade_date=today_str,
        ),
        kind="fields",
    )

    cfg = LivingConfig(
        server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={
            "cn_stock": CalendarConfig(
                file=str(cal_file),
                update_at=None,
                sources=[SourceItemConfig(name="szse", priority=1)],
            )
        },
        events=[
            EventConfig(
                table="ashare.dragon_tiger",
                update_at="23:59",
                sources=[SourceItemConfig(name="stub_em", priority=1)],
            )
        ],
        fields=[
            FieldConfig(
                table="ashare.concept",
                update_at="23:59",
                sources=[SourceItemConfig(name="stub_em", priority=1)],
            )
        ],
    )

    stub_src = _StubTableSource([])
    stub_cal = _make_calendar(tmp_path, [today_str])
    runtime = LivingRuntime(
        cfg,
        calendar_factory=lambda _, __: stub_cal,
        event_source_factory=lambda _, __, **kw: stub_src,
        field_source_factory=lambda _, __, **kw: stub_src,
        max_idle_sleep_seconds=0.1,
    )
    server = LivingWSServer(runtime, cfg.server)

    async with server:
        async with websockets.connect(server.ws_url) as ws:
            await ws.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-1",
                        "tables": ["ashare.dragon_tiger", "ashare.concept"],
                    }
                )
            )
            ack = json.loads(await ws.recv())
            assert ack["type"] == "ack" and ack["ok"] is True

            first_snap = json.loads(await ws.recv())
            assert first_snap["type"] == "snapshot"
            assert first_snap["table"] == "ashare.concept"
            assert first_snap["count"] == 1

            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(ws.recv(), timeout=0.15)

            runtime.cache.replace_rows(
                "ashare.dragon_tiger",
                ["symbol", "trade_date"],
                [{"symbol": "sz.000001", "trade_date": "2026-11-26"}],
                source="stub_em",
                ts=3000,
                mode="events",
            )
            await runtime.context.emit_snapshot("ashare.dragon_tiger", 3000)
            pushed = json.loads(await ws.recv())
            assert pushed["type"] == "snapshot"
            assert pushed["table"] == "ashare.dragon_tiger"
            assert pushed["count"] == 1

            runtime.cache.clear_table("ashare.dragon_tiger")
            await ws.send(json.dumps({"op": "snapshot", "req_id": "snap-1", "table": "ashare.dragon_tiger"}))
            empty_snap = json.loads(await ws.recv())
            assert empty_snap["req_id"] == "snap-1"
            assert empty_snap["count"] == 0
            assert empty_snap["data"] == []

            await ws.send(json.dumps({"op": "health", "req_id": "h-1"}))
            health = json.loads(await ws.recv())
            assert "ashare.dragon_tiger" in health["events"]
            assert "ashare.concept" in health["fields"]


# ---------------------------------------------------------------------------
# 5. 隐藏隐患回归验证：表名唯一性、跨日清错、空块防御、停机中断
# ---------------------------------------------------------------------------


def test_living_config_rejects_duplicate_table_across_sections():
    with pytest.raises(ValueError, match="重复的数据表定义"):
        LivingConfig(
            events=[EventConfig(table="ashare.dragon_tiger", sources=[SourceItemConfig(name="eastmoney")])],
            fields=[FieldConfig(table="ashare.dragon_tiger", sources=[SourceItemConfig(name="eastmoney")])],
        )


@pytest.mark.asyncio
async def test_event_invalidates_clears_last_error_and_stop_signal_aborts(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-26", "2026-11-27"])
    store = SnapshotCache()
    stub_src = _StubTableSource(
        [
            TableFetchResult(
                columns=["symbol", "trade_date"],
                rows=[{"symbol": "sh.600519", "trade_date": "2026-11-26"}],
                source="stub_em",
                trade_date="2026-11-26",
            )
        ]
    )
    cfg = EventConfig(
        table="ashare.dragon_tiger",
        update_at="17:30",
        retry_interval="0s",
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: stub_src,
    )
    assert await runner.poll_once(now=datetime(2026, 11, 26, 17, 35, tzinfo=TZ_SH)) is True
    runner._last_error = "transient error"

    # 切日时 last_error 应同步清空
    assert await runner.poll_once(now=datetime(2026, 11, 27, 9, 30, tzinfo=TZ_SH)) is False
    assert runner.get_status()["last_error"] is None

    # 停机信号触发 InterruptedError 时应优雅返回 False，不写 last_error
    from cq.data.provider.em_primitives import fetch_all_board_cons_rows, fetch_board_list

    null_resp = MagicMock()
    null_resp.json.return_value = {"data": None}
    assert fetch_board_list("concept", push2_fn=lambda **_: null_resp) == {}

    board_list_resp = MagicMock()
    board_list_resp.json.return_value = {"data": {"total": 1, "diff": [{"f12": "BK001", "f14": "人工智能"}]}}
    with pytest.raises(InterruptedError):
        fetch_all_board_cons_rows("concept", push2_fn=lambda **_: board_list_resp, should_stop=lambda: True)


# ---------------------------------------------------------------------------
# 6. 审计补充覆盖：InstTrade/Industry、多源回退、冷却窗口、非交易日、原语分页与Runtime过滤
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_eastmoney_inst_trade_and_industry_sources():
    inst_src = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.inst_trade")
    assert isinstance(inst_src, EastMoneyInstTradeSource)
    mock_inst = {
        "count": 1,
        "data": [
            {
                "SECURITY_CODE": "600519",
                "SECURITY_NAME_ABBR": "贵州茅台",
                "TRADE_DATE": "2026-11-26 00:00:00",
                "CLOSE_PRICE": 1500.0,
                "BUY_TIMES": 2,
                "SELL_TIMES": 1,
                "NET_BUY_AMT": 50000000,
            }
        ],
    }
    with patch("cq.data.provider.em_primitives.em_datacenter", return_value=mock_inst):
        res = await inst_src.fetch("ashare.inst_trade", "2026-11-26")
    assert res.rows[0]["symbol"] == "sh.600519"
    assert res.rows[0]["buy_times"] == 2.0

    ind_src = FieldSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.industry")
    assert isinstance(ind_src, EastMoneyIndustrySource)
    b_list = MagicMock()
    b_list.json.return_value = {"data": {"total": 1, "diff": [{"f12": "BK0428", "f14": "白酒"}]}}
    b_cons = MagicMock()
    b_cons.json.return_value = {"data": {"total": 1, "diff": [{"f12": "600519", "f14": "贵州茅台"}]}}
    with patch("cq.data.provider.em_primitives.em_push2", side_effect=[b_list, b_cons]):
        ind_res = await ind_src.fetch("ashare.industry", "2026-11-26")
    assert ind_res.rows == [
        {"board_code": "BK0428", "board_name": "白酒", "symbol": "sh.600519", "stock_name": "贵州茅台"}
    ]


@pytest.mark.asyncio
async def test_scheduled_runner_fallback_cooldown_nontrading_and_interrupted(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-26"])
    store = SnapshotCache()

    # 1) 非交易日直接跳过
    cfg = EventConfig(
        table="ashare.dragon_tiger",
        update_at="17:30",
        retry_interval="60s",
        sources=[
            SourceItemConfig(name="src_a", priority=2),
            SourceItemConfig(name="src_b", priority=1),
        ],
    )
    src_b = _StubTableSource([TableFetchResult(columns=["symbol"], rows=[], source="src_b", trade_date="2026-11-26")])
    src_a = _StubTableSource(
        [TableFetchResult(columns=["symbol"], rows=[{"symbol": "sz.000001"}], source="src_a", trade_date="2026-11-26")]
    )
    sources_map = {"src_a": src_a, "src_b": src_b}

    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        cache=store,
        source_factory=lambda scfg, _, **kw: sources_map[scfg.name],
    )
    daily = DailyRunner(
        name="events-test",
        calendar=cal,
        update_at=cfg.update_at,
        retry_interval_seconds=cfg.retry_interval_seconds,
        fn=lambda: runner.poll_once(now=datetime(2026, 11, 28, 18, 0, tzinfo=TZ_SH)),
        get_updated_at=lambda: runner.updated_at,
        trading_days_only=True,
        require_cutoff_when_empty=True,
        on_new_day=runner.invalidate_if_new_day,
    )
    assert await daily.tick_once(now=datetime(2026, 11, 28, 18, 0, tzinfo=TZ_SH)) is False
    assert len(src_b.calls) == 0 and len(src_a.calls) == 0

    # 2) 多源按 priority 排序：priority=1 的 src_b 返回空时，应继续回退到 src_a 并成功
    now_ok = datetime(2026, 11, 26, 17, 35, tzinfo=TZ_SH)
    assert await runner.poll_once(now=now_ok) is True
    assert len(src_b.calls) == 1 and len(src_a.calls) == 1
    assert runner.get_status()["active_source"] == "src_a"

    # 3) retry_interval="60s" 冷却窗口：首次抛错后，窗口内再次 tick_once 不重复请求
    src_fail = _StubTableSource([RuntimeError("err1"), RuntimeError("err2")])
    runner2 = ScheduledTableRunner(
        EventConfig(table="ashare.inst_trade", update_at="17:30", retry_interval="60s", sources=[SourceItemConfig(name="s")]),
        kind="events",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: src_fail,
    )
    daily2 = DailyRunner(
        name="events-retry-test",
        calendar=cal,
        update_at="17:30",
        retry_interval_seconds=60.0,
        fn=lambda: runner2.poll_once(now=now_ok),
        get_updated_at=lambda: runner2.updated_at,
        trading_days_only=True,
        require_cutoff_when_empty=True,
    )
    assert await daily2.tick_once(now=now_ok) is False
    assert await daily2.tick_once(now=now_ok) is False
    assert len(src_fail.calls) == 1  # 冷却期内未重复发起

    # 4) InterruptedError 通过 poll_once 时优雅返回 False 且不记录 last_error
    src_int = _StubTableSource([InterruptedError("stop")])
    runner3 = ScheduledTableRunner(
        FieldConfig(table="ashare.concept", update_at="15:30", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="fields",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: src_int,
    )
    assert await runner3.poll_once(now=now_ok) is False
    assert runner3.get_status()["last_error"] is None

    # 5) 空 sources 在 open() 时显式抛错
    with pytest.raises(ValueError, match="未配置任何数据源"):
        ScheduledTableRunner(
            EventConfig(table="ashare.empty_test", sources=[]),
            kind="events",
            calendar=cal,
            cache=store,
            source_factory=lambda _, __, **kw: src_int,
        ).open()


@pytest.mark.asyncio
async def test_event_waits_for_update_at_when_empty_while_field_fetches_immediately(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-27"])
    store = SnapshotCache()

    event_src = _StubTableSource(
        [TableFetchResult(columns=["symbol"], rows=[{"symbol": "sh.600519"}], source="s", trade_date="2026-11-27")]
    )
    event_runner = ScheduledTableRunner(
        EventConfig(table="ashare.dragon_tiger", update_at="17:30", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="events",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: event_src,
    )
    t_before = datetime(2026, 11, 27, 13, 55, tzinfo=TZ_SH)
    t_after = datetime(2026, 11, 27, 17, 30, tzinfo=TZ_SH)
    current_t = t_before
    event_daily = DailyRunner(
        name="events-cutoff-test",
        calendar=cal,
        update_at="17:30",
        retry_interval_seconds=0.05,
        fn=lambda: event_runner.poll_once(now=current_t),
        get_updated_at=lambda: event_runner.updated_at,
        trading_days_only=True,
        require_cutoff_when_empty=True,
    )

    # 盘中 13:55 尚未到 17:30，event 无缓存也不应提前发起请求
    assert await event_daily.tick_once(now=t_before) is False
    assert len(event_src.calls) == 0

    # 到达 17:30 后正常拉取
    current_t = t_after
    assert await event_daily.tick_once(now=t_after) is True
    assert len(event_src.calls) == 1

    # field 无缓存时即使未到 update_at 也应立即补齐
    field_src = _StubTableSource(
        [TableFetchResult(columns=["symbol"], rows=[{"symbol": "sh.600519"}], source="s", trade_date="2026-11-27")]
    )
    field_runner = ScheduledTableRunner(
        FieldConfig(table="ashare.concept", update_at="17:30", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="fields",
        calendar=cal,
        cache=store,
        source_factory=lambda _, __, **kw: field_src,
    )
    field_daily = DailyRunner(
        name="fields-cutoff-test",
        calendar=cal,
        update_at="17:30",
        retry_interval_seconds=0.05,
        fn=lambda: field_runner.poll_once(now=t_before),
        get_updated_at=lambda: field_runner.updated_at,
        trading_days_only=True,
        require_cutoff_when_empty=False,
    )
    assert await field_daily.tick_once(now=t_before) is True
    assert len(field_src.calls) == 1


def test_em_primitives_pagination_cross_year_and_validation():
    from cq.data.provider.em_primitives import (
        board_fs,
        fetch_board_list,
        fetch_datacenter_paginated,
        fetch_lhb_rows,
    )

    with pytest.raises(ValueError, match="Unknown board type"):
        board_fs("unknown")

    # 多页板块列表分页
    p1 = MagicMock()
    p1.json.return_value = {"data": {"total": 2, "diff": [{"f12": "BK1", "f14": "板块1"}]}}
    p2 = MagicMock()
    p2.json.return_value = {"data": {"total": 2, "diff": [{"f12": "BK2", "f14": "板块2"}]}}
    boards = fetch_board_list("concept", push2_fn=MagicMock(side_effect=[p1, p2]))
    assert boards == {"BK1": "板块1", "BK2": "板块2"}

    # datacenter 跨年切片 (12月 -> 次年1月) + 多页翻页 + code 过滤
    seen_filters: List[str] = []

    def fake_dc(**kwargs):
        seen_filters.append(kwargs["filter_str"])
        if kwargs["page_number"] == 1 and "2026-12" in kwargs["filter_str"]:
            return {"count": 2, "data": [{"SECURITY_CODE": "000001", "TRADE_DATE": "2026-12-31", "CLOSE_PRICE": "-"}]}
        if kwargs["page_number"] == 2:
            return {"count": 2, "data": [{"SECURITY_CODE": "000001", "TRADE_DATE": "2026-12-31", "CLOSE_PRICE": "12.5"}]}
        return {"count": 0, "data": []}

    cols, rows = fetch_lhb_rows("2026-12-20", "2027-01-05", code="sz.000001", datacenter_fn=fake_dc)
    assert any("2026-12-20" in f and 'SECURITY_CODE="000001"' in f for f in seen_filters)
    assert any("2027-01-01" in f for f in seen_filters)
    assert len(rows) == 2
    assert rows[0]["close_price"] is None  # "-" 安全转为 None
    assert rows[1]["close_price"] == 12.5
    assert "symbol" in cols


def test_runtime_stream_filter_and_missing_calendar_validation(tmp_path: Path):
    cal_file = tmp_path / "cal.json"
    cal_file.write_text('{"trading_days": ["2026-11-26"]}', encoding="utf-8")
    cfg = LivingConfig(
        calendars={"cn_stock": CalendarConfig(file=str(cal_file), update_at=None, sources=[SourceItemConfig(name="szse")])},
        events=[EventConfig(table="ashare.dragon_tiger", sources=[SourceItemConfig(name="eastmoney")])],
        fields=[FieldConfig(table="ashare.concept", sources=[SourceItemConfig(name="eastmoney")])],
    )
    rt = LivingRuntime(cfg, stream_filter="ashare.dragon_tiger")
    assert list(rt.scheduled_runners.keys()) == ["ashare.dragon_tiger"]

    with pytest.raises(ValueError, match="未定义的 calendar"):
        LivingConfig(
            calendars={"cn_stock": CalendarConfig(file=str(cal_file), update_at=None, sources=[SourceItemConfig(name="szse")])},
            events=[EventConfig(table="ashare.dragon_tiger", calendar="missing_cal", sources=[SourceItemConfig(name="eastmoney")])],
        )


@pytest.mark.asyncio
async def test_xdxr_event_source_registered_and_adj_factor_empty_cache_skips_login(tmp_path: Path):
    from cq.data.living.events import BaostockAdjFactorSource, EastMoneyXdxrSource

    assert EventSourceRegistry.get_source_class("eastmoney", "ashare.xdxr") is EastMoneyXdxrSource
    assert EventSourceRegistry.get_source_class("baostock", "ashare.adj_factor") is BaostockAdjFactorSource

    xdxr_src = EastMoneyXdxrSource(config=SourceItemConfig(name="eastmoney"))
    with patch("cq.data.living.events.eastmoney.fetch_xdxr_rows", return_value=(["symbol"], [])):
        xdxr_res = await xdxr_src.fetch("ashare.xdxr", "2026-05-15")
    assert xdxr_res.empty_is_valid is True

    cal = TradeCalendarService(config=CalendarConfig(file=str(tmp_path / "cal.json")))
    cal._source_instances = [_StubCalendarSource(["2026-05-15"])]
    await cal.ensure_ready(save=False)

    cache = SnapshotCache()
    ctx = LivingContext(LivingConfig(), cache=cache)
    xdxr_runner = ScheduledTableRunner(
        config=EventConfig(
            table="ashare.xdxr",
            update_at="08:30",
            sources=[SourceItemConfig(name="eastmoney")],
        ),
        kind="events",
        calendar=cal,
        cache=cache,
        context=ctx,
        source_factory=lambda cfg, tbl, **kw: xdxr_src,
    )
    with patch("cq.data.living.events.eastmoney.fetch_xdxr_rows", return_value=(["symbol"], [])):
        await xdxr_runner.poll_once(now=datetime(2026, 5, 15, 8, 35, tzinfo=TZ_SH))

    src = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock", xdxr="ashare.xdxr"), context=ctx)
    runner = ScheduledTableRunner(
        config=EventConfig(
            table="ashare.adj_factor",
            update_at="20:00",
            sources=[SourceItemConfig(name="baostock", xdxr="ashare.xdxr")],
        ),
        kind="events",
        calendar=cal,
        cache=cache,
        context=ctx,
        source_factory=lambda cfg, tbl, **kw: src,
    )
    with patch("cq.data.living.events.baostock.bs.login") as mock_login:
        refreshed = await runner.poll_once(now=datetime(2026, 5, 15, 20, 5, tzinfo=TZ_SH))
        mock_login.assert_not_called()

    assert refreshed is True
    assert runner._ready is True
    assert runner._updated_at is not None


@pytest.mark.asyncio
async def test_baostock_adj_factor_queries_only_xdxr_symbols():
    from cq.data.living.events import BaostockAdjFactorSource

    cache = SnapshotCache()
    ts_ms = int(datetime(2026, 12, 1, 8, 35, tzinfo=TZ_SH).timestamp() * 1000)
    cache.replace_rows(
        "ashare.xdxr",
        columns=["symbol"],
        rows=[{"symbol": "sh.600519"}, {"symbol": "sz.000001"}],
        source="eastmoney",
        ts=ts_ms,
        mode="events",
    )
    ctx = LivingContext(LivingConfig(), cache=cache)
    src = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock", xdxr="ashare.xdxr"), context=ctx)

    class _FakeRS:
        def __init__(self, rows: List[List[str]]) -> None:
            self.error_code = "0"
            self.error_msg = "success"
            self._rows = list(rows)
            self._idx = -1

        def next(self) -> bool:
            self._idx += 1
            return self._idx < len(self._rows)

        def get_row_data(self) -> List[str]:
            return self._rows[self._idx]

    login_ok = MagicMock(error_code="0", error_msg="success")
    queried_codes: List[str] = []

    def fake_query(code: str, start_date: str, end_date: str) -> _FakeRS:
        queried_codes.append(code)
        if code == "sh.600519":
            return _FakeRS([["sh.600519", "2026-12-01", "1.0", "8.512345", "1.02"]])
        return _FakeRS([])

    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch("cq.data.living.events.baostock.bs.query_adjust_factor", side_effect=fake_query),
    ):
        result = await src.fetch("ashare.adj_factor", "2026-12-01")

    assert queried_codes == ["sh.600519", "sz.000001"]
    assert result.empty_is_valid is False
    assert len(result.rows) == 1
    assert result.rows[0] == {
        "symbol": "sh.600519",
        "trade_date": "2026-12-01",
        "back_adj_factor": pytest.approx(8.512345),
    }

    # 当显式设置 xdxr=None 时，即使 cache 中已有 ashare.xdxr，也应走 Baostock 全市场扫描
    src_full = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock", xdxr=None), context=ctx)
    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_all_stock",
            return_value=_FakeRS([["sz.000002"], ["sh.600000"]]),
        ) as mock_all,
        patch("cq.data.living.events.baostock.bs.query_adjust_factor", side_effect=fake_query) as mock_adj,
    ):
        await src_full.fetch("ashare.adj_factor", "2026-12-01")
        mock_all.assert_called_once_with(day="2026-12-01")
        assert [c.kwargs["code"] for c in mock_adj.call_args_list] == ["sz.000002", "sh.600000"]


@pytest.mark.asyncio
async def test_baostock_adj_factor_stale_cache_errors_and_validation():
    import asyncio
    from cq.data.living.events import BaostockAdjFactorSource

    class _FakeRS:
        def __init__(self, rows: List[List[str]], *, error_code: str = "0", error_msg: str = "ok") -> None:
            self.error_code = error_code
            self.error_msg = error_msg
            self._rows = list(rows)
            self._idx = -1

        def next(self) -> bool:
            self._idx += 1
            return self._idx < len(self._rows)

        def get_row_data(self) -> List[str]:
            return self._rows[self._idx]

    login_ok = MagicMock(error_code="0", error_msg="ok")

    # 1. xdxr 缓存已跨日 (2026-05-14 != 2026-05-15) 时应回退全市场扫描
    stale_cache = SnapshotCache()
    stale_cache.replace_rows(
        "ashare.xdxr",
        columns=["symbol"],
        rows=[{"symbol": "sh.600519"}],
        source="eastmoney",
        ts=int(datetime(2026, 5, 14, 8, 35, tzinfo=TZ_SH).timestamp() * 1000),
        mode="events",
        trade_date="2026-05-14",
    )
    stale_ctx = LivingContext(LivingConfig(), cache=stale_cache)
    src_stale = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock", xdxr="ashare.xdxr"), context=stale_ctx)

    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_all_stock",
            return_value=_FakeRS([["sh.600000"], ["sh.000001"]]),
        ) as mock_all,
        patch(
            "cq.data.living.events.baostock.bs.query_adjust_factor",
            return_value=_FakeRS([
                ["sh.600000", "2026-05-15", "1.0", "NaN", "1.0"],
                ["sh.600000", "2026-05-15", "1.0", "-2.0", "1.0"],
                ["sh.600000", "2026-05-15", "1.0", "bad", "1.0"],
                ["sh.600000", "2026-05-15", "1.0", "2.5", "1.0"],
            ]),
        ),
    ):
        res = await src_stale.fetch("ashare.adj_factor", "2026-05-15")
        mock_all.assert_called_once_with(day="2026-05-15")
        assert len(res.rows) == 1
        assert res.rows[0]["back_adj_factor"] == pytest.approx(2.5)

    # 2. 显式 config["symbols"] 覆盖
    src_explicit = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock", symbols=["sz.000001"]))
    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch("cq.data.living.events.baostock.bs.query_adjust_factor", return_value=_FakeRS([])) as mock_adj,
    ):
        await src_explicit.fetch("ashare.adj_factor", "2026-05-15")
        mock_adj.assert_called_once_with(code="sz.000001", start_date="2026-05-15", end_date="2026-05-15")

    # 3. login / query_all_stock / query_adjust_factor 失败与 stop_event 中断
    with patch("cq.data.living.events.baostock.bs.login", return_value=MagicMock(error_code="-1", error_msg="denied")):
        with pytest.raises(RuntimeError, match="Baostock login failed"):
            await src_explicit.fetch("ashare.adj_factor", "2026-05-15")

    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_all_stock",
            return_value=_FakeRS([], error_code="-1", error_msg="bad stock"),
        ),
    ):
        with pytest.raises(RuntimeError, match="query_all_stock failed"):
            await src_stale.fetch("ashare.adj_factor", "2026-05-15")

    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_adjust_factor",
            return_value=_FakeRS([], error_code="-1", error_msg="bad factor"),
        ),
    ):
        with pytest.raises(RuntimeError, match="query_adjust_factor"):
            await src_explicit.fetch("ashare.adj_factor", "2026-05-15")

    stop_ctx = LivingContext(LivingConfig())
    stop_ctx.reset_stop_event().set()
    src_stopped = BaostockAdjFactorSource(
        config=SourceItemConfig(name="baostock", symbols=["sz.000001"]),
        context=stop_ctx,
    )
    with (
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
    ):
        with pytest.raises(InterruptedError):
            await src_stopped.fetch("ashare.adj_factor", "2026-05-15")
