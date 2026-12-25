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
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
import websockets

from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.config.living import (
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
        sessions=["09:30-11:30", "13:00-15:00"],
        timezone="Asia/Shanghai",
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


def test_snapshot_cache_stream_only_contract():
    from cq.data.living.model import AShareSnapshotFrame

    store = SnapshotCache()
    store.register_table("ashare.snapshot.living")
    assert store.has_table("ashare.snapshot.living") is True
    assert not hasattr(store, "replace_rows")
    assert not hasattr(store, "is_on_change")

    store.update(
        "ashare.snapshot.living",
        [
            AShareSnapshotFrame(
                symbol="sz.000001",
                timestamp=1000,
                datetime="2026-11-26T10:00:00.000+08:00",
                price=11.0,
                open=10.8,
                high=11.2,
                low=10.7,
                close=11.0,
                preclose=10.8,
                volume=100.0,
                amount=1100.0,
            ),
            AShareSnapshotFrame(
                symbol="sh.600000",
                timestamp=1000,
                datetime="2026-11-26T10:00:00.000+08:00",
                price=10.0,
                open=9.9,
                high=10.1,
                low=9.8,
                close=10.0,
                preclose=9.9,
                volume=200.0,
                amount=2000.0,
            ),
        ],
        source="qmt",
        ts=1000,
    )
    payload = store.format_snapshot_payload("ashare.snapshot.living", symbols=["sz.000001", "sz.000001"])
    assert payload["count"] == 1
    assert "trade_date" not in payload


# ---------------------------------------------------------------------------
# 2. EventSourceRegistry & FieldSourceRegistry 装饰器注册与原语复用
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_and_field_registries_reuse_primitives():
    assert ("eastmoney", "ashare.dragon_tiger.eastmoney.living") in EventSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.inst_trade.eastmoney.living") in EventSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.concept.eastmoney.living") in FieldSourceRegistry.list_supported()
    assert ("eastmoney", "ashare.industry.eastmoney.living") in FieldSourceRegistry.list_supported()

    lhb_src = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.dragon_tiger.eastmoney.living")
    assert isinstance(lhb_src, EastMoneyDragonTigerSource)
    assert lhb_src.close_shift_hours == 18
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
        res = await lhb_src.fetch("ashare.dragon_tiger.eastmoney.living", "2026-11-26")
    assert res.source == "eastmoney"
    assert len(res.rows) == 1
    assert res.rows[0]["symbol"] == "sz.000001"
    assert res.rows[0]["close_price"] == 11.2
    assert res.rows[0]["datetime"] == "2026-11-26T18:00:00.000+08:00"
    assert res.rows[0]["timestamp"] == int(datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)

    inst_src = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.inst_trade.eastmoney.living")
    assert isinstance(inst_src, EastMoneyInstTradeSource)
    assert inst_src.close_shift_hours == 18
    with patch("cq.data.provider.em_primitives.em_datacenter", return_value=mock_dc_resp):
        inst_res = await inst_src.fetch("ashare.inst_trade.eastmoney.living", "2026-11-26")
    assert inst_res.rows[0]["datetime"] == "2026-11-26T18:00:00.000+08:00"
    assert inst_res.rows[0]["timestamp"] == int(datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)

    concept_src = FieldSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.concept.eastmoney.living")
    assert isinstance(concept_src, EastMoneyConceptSource)
    board_list_resp = MagicMock()
    board_list_resp.json.return_value = {"data": {"total": 1, "diff": [{"f12": "BK001", "f14": "人工智能"}]}}
    board_cons_resp = MagicMock()
    board_cons_resp.json.return_value = {"data": {"total": 1, "diff": [{"f12": "600000", "f14": "浦发银行"}]}}
    with patch("cq.data.provider.em_primitives.em_push2", side_effect=[board_list_resp, board_cons_resp]):
        field_res = await concept_src.fetch("ashare.concept.eastmoney.living", "2026-11-26")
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

    async def on_status(
        table: str,
        connected: bool,
        source: Optional[str],
        reason: str,
        trade_date: Optional[str] = None,
        row_count: Optional[int] = None,
    ):
        statuses.append((table, connected, source, reason, trade_date, row_count))

    cfg = EventConfig(
        calendar="cn_stock",
        table="ashare.dragon_tiger.eastmoney.living",
        update_at="18:00",
        retry_interval="0s",
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda _, __, **kw: stub_src,
        on_status=on_status,
    )

    now_26_evening = datetime(2026, 11, 26, 18, 5, tzinfo=TZ_SH)
    assert runner.load_watermark(now=now_26_evening) is False

    assert await runner.poll_once(now=now_26_evening) is False
    assert runner.get_status()["last_error"] is not None
    assert statuses[-1][1] is False

    assert await runner.poll_once(now=now_26_evening) is False
    assert runner.get_status(now=now_26_evening)["row_count"] == 0

    assert await runner.poll_once(now=now_26_evening) is True
    assert statuses[-1] == ("ashare.dragon_tiger.eastmoney.living", True, "stub_em", "refreshed", "2026-11-26", 1)
    assert runner.get_status(now=now_26_evening)["last_error"] is None
    assert runner.get_status(now=now_26_evening)["ready"] is True
    assert runner.get_status(now=now_26_evening)["stale"] is False
    assert runner.get_status(now=now_26_evening)["trade_date"] == "2026-11-26"

    # 跨日仅重置错误并由水位派生 ready=False / stale=True，trade_date 保留上次已确认同步日
    cal._set_trading_days(["2026-11-25", "2026-11-26", "2026-11-27"], start_date="2026-11-25", end_date="2026-11-27")
    now_27_morning = datetime(2026, 11, 27, 9, 30, tzinfo=TZ_SH)
    runner.on_new_day("2026-11-27")
    assert runner.get_status(now=now_27_morning)["ready"] is False
    assert runner.get_status(now=now_27_morning)["stale"] is True
    assert runner.get_status(now=now_27_morning)["last_error"] is None
    assert runner.get_status(now=now_27_morning)["trade_date"] == "2026-11-26"


@pytest.mark.asyncio
async def test_scheduled_runner_field_carries_previous_day_cache(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-25", "2026-11-26"])
    storage = ScheduledStorage(tmp_path, timezone="Asia/Shanghai")
    await storage.save_result(
        "ashare.concept.eastmoney.living",
        TableFetchResult(
            columns=["board_code", "symbol", "trade_date"],
            rows=[{"board_code": "BK001", "symbol": "sz.000001", "trade_date": "2026-11-25"}],
            source="eastmoney",
            trade_date="2026-11-25",
        ),
        kind="fields",
    )

    cfg = FieldConfig(
        calendar="cn_stock",
        table="ashare.concept.eastmoney.living",
        update_at="15:30",
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="fields",
        calendar=cal,
        source_factory=lambda _, __, **kw: _StubTableSource([]),
        storage=storage,
    )

    now_26_morning = datetime(2026, 11, 26, 10, 0, tzinfo=TZ_SH)
    assert runner.load_watermark(now=now_26_morning) is True
    assert runner.get_status(now=now_26_morning)["ready"] is True
    assert runner.get_status(now=now_26_morning)["row_count"] == 1
    assert await runner.poll_once(now=now_26_morning) is False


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
    storage = ScheduledStorage(tmp_path, timezone="Asia/Shanghai")
    await storage.save_result(
        "ashare.concept.eastmoney.living",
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
                sessions=["09:30-11:30", "13:00-15:00"],
                timezone="Asia/Shanghai",
                file=str(cal_file),
                update_at=None,
                sources=[SourceItemConfig(name="szse", priority=1)],
            )
        },
        events=[
            EventConfig(
                calendar="cn_stock",
                table="ashare.dragon_tiger.eastmoney.living",
                update_at="23:59",
                sources=[SourceItemConfig(name="stub_em", priority=1)],
            )
        ],
        fields=[
            FieldConfig(
                calendar="cn_stock",
                table="ashare.concept.eastmoney.living",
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
                        "tables": ["ashare.dragon_tiger.eastmoney.living", "ashare.concept.eastmoney.living"],
                    }
                )
            )
            ack = json.loads(await ws.recv())
            assert ack["type"] == "ack" and ack["ok"] is True

            # 纯采集透传：订阅定时表不回送全量快照行
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(ws.recv(), timeout=0.15)

            # 落盘更新后通过轻量 status 帧通知订阅端（含 trade_date 与 row_count）
            await runtime._dispatch_scheduled_status(
                "ashare.dragon_tiger.eastmoney.living",
                True,
                "stub_em",
                "refreshed",
                trade_date="2026-11-26",
                row_count=1,
            )
            pushed = json.loads(await ws.recv())
            assert pushed["type"] == "status"
            assert pushed["table"] == "ashare.dragon_tiger.eastmoney.living"
            assert pushed["reason"] == "refreshed"
            assert pushed["trade_date"] == "2026-11-26"
            assert pushed["row_count"] == 1

            # snapshot 操作对定时表显式报错引导使用 DataReader
            await ws.send(json.dumps({"op": "snapshot", "req_id": "snap-1", "table": "ashare.dragon_tiger.eastmoney.living"}))
            err_resp = json.loads(await ws.recv())
            assert err_resp["type"] == "ack"
            assert err_resp["ok"] is False
            assert err_resp["req_id"] == "snap-1"
            assert "DataReader" in err_resp["error"]

            await ws.send(json.dumps({"op": "health", "req_id": "h-1"}))
            health = json.loads(await ws.recv())
            assert "ashare.dragon_tiger.eastmoney.living" in health["events"]
            assert "ashare.concept.eastmoney.living" in health["fields"]


# ---------------------------------------------------------------------------
# 5. 隐藏隐患回归验证：表名唯一性、跨日清错、空块防御、停机中断
# ---------------------------------------------------------------------------


def test_living_config_rejects_duplicate_table_across_sections():
    with pytest.raises(ValueError, match="重复的数据表定义"):
        LivingConfig(
            calendars={"cn_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai")},
            events=[EventConfig(calendar="cn_stock", update_at="18:00", table="ashare.dragon_tiger.eastmoney.living", sources=[SourceItemConfig(name="eastmoney")])],
            fields=[FieldConfig(calendar="cn_stock", update_at="15:30", table="ashare.dragon_tiger.eastmoney.living", sources=[SourceItemConfig(name="eastmoney")])],
        )


def test_field_config_rejects_removed_max_stale_days():
    """方案 A 移除 FieldConfig.max_stale_days 后，旧配置显式传入必须立即报错。"""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        FieldConfig(
            calendar="cn_stock",
            update_at="07:00",
            table="ashare.concept.eastmoney.living",
            max_stale_days=7,
            sources=[SourceItemConfig(name="eastmoney")],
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
        calendar="cn_stock",
        table="ashare.dragon_tiger.eastmoney.living",
        update_at="18:00",
        retry_interval="0s",
        sources=[SourceItemConfig(name="stub_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda _, __, **kw: stub_src,
    )
    assert await runner.poll_once(now=datetime(2026, 11, 26, 18, 5, tzinfo=TZ_SH)) is True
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
    inst_src = EventSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.inst_trade.eastmoney.living")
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
        res = await inst_src.fetch("ashare.inst_trade.eastmoney.living", "2026-11-26")
    assert res.rows[0]["symbol"] == "sh.600519"
    assert res.rows[0]["buy_times"] == 2.0

    ind_src = FieldSourceRegistry.create(SourceItemConfig(name="eastmoney"), table="ashare.industry.eastmoney.living")
    assert isinstance(ind_src, EastMoneyIndustrySource)
    b_list = MagicMock()
    b_list.json.return_value = {"data": {"total": 1, "diff": [{"f12": "BK0428", "f14": "白酒"}]}}
    b_cons = MagicMock()
    b_cons.json.return_value = {"data": {"total": 1, "diff": [{"f12": "600519", "f14": "贵州茅台"}]}}
    with patch("cq.data.provider.em_primitives.em_push2", side_effect=[b_list, b_cons]):
        ind_res = await ind_src.fetch("ashare.industry.eastmoney.living", "2026-11-26")
    assert ind_res.rows == [
        {"board_code": "BK0428", "board_name": "白酒", "symbol": "sh.600519", "stock_name": "贵州茅台"}
    ]


@pytest.mark.asyncio
async def test_scheduled_runner_fallback_cooldown_nontrading_and_interrupted(tmp_path: Path):
    cal = _make_calendar(tmp_path, ["2026-11-26"])
    store = SnapshotCache()

    # 1) 非交易日直接跳过
    cfg = EventConfig(
        calendar="cn_stock",
        table="ashare.dragon_tiger.eastmoney.living",
        update_at="18:00",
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
        source_factory=lambda scfg, _, **kw: sources_map[scfg.name],
    )
    daily = DailyRunner(
        name="events-test",
        calendar=cal,
        update_at=cfg.update_at,
        retry_interval_seconds=cfg.retry_interval_seconds,
        fn=lambda: runner.poll_once(now=datetime(2026, 11, 28, 18, 0, tzinfo=TZ_SH)),
        needs_refresh_fn=lambda dt: runner.needs_refresh(now=dt),
        trading_days_only=True,
        on_new_day=runner.on_new_day,
    )
    assert await daily.tick_once(now=datetime(2026, 11, 28, 18, 0, tzinfo=TZ_SH)) is False
    assert len(src_b.calls) == 0 and len(src_a.calls) == 0

    # 2) 多源按 priority 排序：priority=1 的 src_b 返回空时，应继续回退到 src_a 并成功
    now_ok = datetime(2026, 11, 26, 18, 5, tzinfo=TZ_SH)
    assert await runner.poll_once(now=now_ok) is True
    assert len(src_b.calls) == 1 and len(src_a.calls) == 1
    assert runner.get_status()["active_source"] == "src_a"

    # 3) retry_interval="60s" 冷却窗口：首次抛错后，窗口内再次 tick_once 不重复请求
    src_fail = _StubTableSource([RuntimeError("err1"), RuntimeError("err2")])
    runner2 = ScheduledTableRunner(
        EventConfig(calendar="cn_stock", table="ashare.inst_trade.eastmoney.living", update_at="18:00", retry_interval="60s", sources=[SourceItemConfig(name="s")]),
        kind="events",
        calendar=cal,
        source_factory=lambda _, __, **kw: src_fail,
    )
    daily2 = DailyRunner(
        name="events-retry-test",
        calendar=cal,
        update_at="18:00",
        retry_interval_seconds=60.0,
        fn=lambda: runner2.poll_once(now=now_ok),
        needs_refresh_fn=lambda dt: runner2.needs_refresh(now=dt),
        trading_days_only=True,
    )
    assert await daily2.tick_once(now=now_ok) is False
    assert await daily2.tick_once(now=now_ok) is False
    assert len(src_fail.calls) == 1  # 冷却期内未重复发起

    # 4) InterruptedError 通过 poll_once 时优雅返回 False 且不记录 last_error
    src_int = _StubTableSource([InterruptedError("stop")])
    runner3 = ScheduledTableRunner(
        FieldConfig(calendar="cn_stock", table="ashare.concept.eastmoney.living", update_at="15:30", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="fields",
        calendar=cal,
        source_factory=lambda _, __, **kw: src_int,
    )
    assert await runner3.poll_once(now=now_ok) is False
    assert runner3.get_status()["last_error"] is None

    # 5) 空 sources 在 open() 时显式抛错
    with pytest.raises(ValueError, match="未配置任何数据源"):
        ScheduledTableRunner(
            EventConfig(calendar="cn_stock", update_at="18:00", table="ashare.empty_test", sources=[]),
            kind="events",
            calendar=cal,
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
        EventConfig(calendar="cn_stock", table="ashare.dragon_tiger.eastmoney.living", update_at="18:00", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="events",
        calendar=cal,
        source_factory=lambda _, __, **kw: event_src,
    )
    t_before = datetime(2026, 11, 27, 13, 55, tzinfo=TZ_SH)
    t_after = datetime(2026, 11, 27, 18, 0, tzinfo=TZ_SH)
    current_t = t_before
    event_daily = DailyRunner(
        name="events-cutoff-test",
        calendar=cal,
        update_at="18:00",
        retry_interval_seconds=0.05,
        fn=lambda: event_runner.poll_once(now=current_t),
        needs_refresh_fn=lambda dt: event_runner.needs_refresh(now=dt),
        trading_days_only=True,
    )

    # 盘中 13:55 尚未到 18:00，event 无缓存也不应提前发起请求
    assert await event_daily.tick_once(now=t_before) is False
    assert len(event_src.calls) == 0

    # 到达 18:00 后正常拉取
    current_t = t_after
    assert await event_daily.tick_once(now=t_after) is True
    assert len(event_src.calls) == 1

    # field 无缓存时同样统一等待 update_at 到达后再拉取（与 events / timeseries 一致）
    field_src = _StubTableSource(
        [TableFetchResult(columns=["symbol"], rows=[{"symbol": "sh.600519"}], source="s", trade_date="2026-11-27")]
    )
    field_runner = ScheduledTableRunner(
        FieldConfig(calendar="cn_stock", table="ashare.concept.eastmoney.living", update_at="18:00", retry_interval="0s", sources=[SourceItemConfig(name="s")]),
        kind="fields",
        calendar=cal,
        source_factory=lambda _, __, **kw: field_src,
    )
    field_t = t_before
    field_daily = DailyRunner(
        name="fields-cutoff-test",
        calendar=cal,
        update_at="18:00",
        retry_interval_seconds=0.05,
        fn=lambda: field_runner.poll_once(now=field_t),
        needs_refresh_fn=lambda dt: field_runner.needs_refresh(now=dt),
        trading_days_only=True,
    )
    assert await field_daily.tick_once(now=t_before) is False
    assert len(field_src.calls) == 0
    field_t = t_after
    assert await field_daily.tick_once(now=t_after) is True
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

    # 板块分页第 2 页返回 data=None 或空 diff 时必须显式抛错，禁止静默丢页
    p_bad = MagicMock()
    p_bad.json.return_value = {"data": None}
    with pytest.raises(RuntimeError, match="pagination truncated"):
        fetch_board_list("concept", push2_fn=MagicMock(side_effect=[p1, p_bad]))

    # datacenter 翻页提前返回空 data 且未凑齐 total 时必须显式抛错
    def fake_dc_trunc(**kwargs):
        if kwargs["page_number"] == 1:
            return {"count": 2, "data": [{"SECURITY_CODE": "000001", "TRADE_DATE": "2026-12-31", "CLOSE_PRICE": "12.5"}]}
        return {"count": 2, "data": []}

    with pytest.raises(RuntimeError, match="pagination truncated"):
        fetch_datacenter_paginated(
            "RPT_DAILYBILLBOARD_DETAILSNEW",
            "SECURITY_CODE,TRADE_DATE,CLOSE_PRICE",
            "2026-12-31",
            "2026-12-31",
            datacenter_fn=fake_dc_trunc,
        )


def test_runtime_stream_filter_and_missing_calendar_validation(tmp_path: Path):
    cal_file = tmp_path / "cal.json"
    cal_file.write_text('{"trading_days": ["2026-11-26"]}', encoding="utf-8")
    cfg = LivingConfig(
        calendars={"cn_stock": CalendarConfig(sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None, sources=[SourceItemConfig(name="szse")])},
        events=[EventConfig(calendar="cn_stock", update_at="18:00", table="ashare.dragon_tiger.eastmoney.living", sources=[SourceItemConfig(name="eastmoney")])],
        fields=[FieldConfig(calendar="cn_stock", update_at="15:30", table="ashare.concept.eastmoney.living", sources=[SourceItemConfig(name="eastmoney")])],
    )
    rt = LivingRuntime(cfg, stream_filter="ashare.dragon_tiger.eastmoney.living")
    assert list(rt.scheduled_runners.keys()) == ["ashare.dragon_tiger.eastmoney.living"]

    with pytest.raises(ValueError, match="未定义的 calendar"):
        LivingConfig(
            calendars={"cn_stock": CalendarConfig(sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None, sources=[SourceItemConfig(name="szse")])},
            events=[EventConfig(update_at="18:00", table="ashare.dragon_tiger.eastmoney.living", calendar="missing_cal", sources=[SourceItemConfig(name="eastmoney")])],
        )


@pytest.mark.asyncio
async def test_xdxr_and_adj_factor_sources_registered_and_independent(tmp_path: Path):
    """验证 ashare.xdxr.eastmoney.living 与 ashare.adj_factor.baostock.living 源各自独立注册且不再依赖 xdxr 缓存。"""
    from cq.data.living.events import BaostockAdjFactorSource, EastMoneyXdxrSource

    assert EventSourceRegistry.get_source_class("eastmoney", "ashare.xdxr.eastmoney.living") is EastMoneyXdxrSource
    assert EventSourceRegistry.get_source_class("baostock", "ashare.adj_factor.baostock.living") is BaostockAdjFactorSource

    xdxr_src = EastMoneyXdxrSource(config=SourceItemConfig(name="eastmoney"))
    with patch("cq.data.living.events.eastmoney.fetch_xdxr_rows", return_value=(["symbol"], [])):
        xdxr_res = await xdxr_src.fetch("ashare.xdxr.eastmoney.living", "2026-05-15")
    assert xdxr_res.empty_is_valid is True


@pytest.mark.asyncio
async def test_baostock_adj_factor_full_market_scan_and_validation():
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

    # 1. 默认全市场扫描与无效数值过滤
    src_full = BaostockAdjFactorSource(config=SourceItemConfig(name="baostock"))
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
        res = await src_full.fetch("ashare.adj_factor.baostock.living", "2026-05-15")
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
        await src_explicit.fetch("ashare.adj_factor.baostock.living", "2026-05-15")
        mock_adj.assert_called_once_with(code="sz.000001", start_date="1990-01-01", end_date="2026-05-15")

    # 3. login / query_all_stock / query_adjust_factor 失败与 stop_event 中断
    with patch("cq.data.living.events.baostock.bs.login", return_value=MagicMock(error_code="-1", error_msg="denied")):
        with pytest.raises(RuntimeError, match="Baostock login failed"):
            await src_explicit.fetch("ashare.adj_factor.baostock.living", "2026-05-15")

    with (
        patch("cq.data.provider.bs_primitives.time.sleep"),
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_all_stock",
            return_value=_FakeRS([], error_code="-1", error_msg="bad stock"),
        ),
    ):
        with pytest.raises(RuntimeError, match=r"query_all_stock.*failed"):
            await src_full.fetch("ashare.adj_factor.baostock.living", "2026-05-15")

    with (
        patch("cq.data.provider.bs_primitives.time.sleep"),
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch(
            "cq.data.living.events.baostock.bs.query_adjust_factor",
            return_value=_FakeRS([], error_code="-1", error_msg="bad factor"),
        ),
    ):
        with pytest.raises(RuntimeError, match="query_adjust_factor"):
            await src_explicit.fetch("ashare.adj_factor.baostock.living", "2026-05-15")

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
            await src_stopped.fetch("ashare.adj_factor.baostock.living", "2026-05-15")

    # 4. query_all_stock 翻页中途断流时必须重登重试，绝不以残缺标的列表静默覆盖
    class _MidFailRS(_FakeRS):
        def __init__(self, rows: List[List[str]], *, fail_after: int) -> None:
            super().__init__(rows)
            self._fail_after = fail_after

        def next(self) -> bool:
            self._idx += 1
            if self._idx >= self._fail_after:
                self.error_code = "10002007"
                self.error_msg = "网络接收错误"
                return False
            return self._idx < len(self._rows)

    all_calls = 0

    def _flaky_all_stock(*, day: str):
        nonlocal all_calls
        all_calls += 1
        if all_calls == 1:
            return _MidFailRS([["sh.600000"], ["sz.000001"]], fail_after=1)
        return _FakeRS([["sh.600000"], ["sz.000001"]])

    with (
        patch("cq.data.provider.bs_primitives.time.sleep"),
        patch("cq.data.living.events.baostock.bs.login", return_value=login_ok),
        patch("cq.data.living.events.baostock.bs.logout"),
        patch("cq.data.living.events.baostock.bs.query_all_stock", side_effect=_flaky_all_stock),
        patch(
            "cq.data.living.events.baostock.bs.query_adjust_factor",
            side_effect=lambda *, code, start_date, end_date: _FakeRS(
                [[code, "2026-05-15", "1.0", "2.0", "1.0"]]
            ),
        ),
    ):
        res_retry = await src_full.fetch("ashare.adj_factor.baostock.living", "2026-05-15")
        assert all_calls == 2
        assert {r["symbol"] for r in res_retry.rows} == {"sh.600000", "sz.000001"}


@pytest.mark.asyncio
async def test_scheduled_runner_reports_fetching_state_during_poll(tmp_path: Path):
    """验证 ScheduledTableRunner.get_status() 在拉取期间暴露 fetching/fetching_started_at 并于结束后复原。"""
    cal = _make_calendar(tmp_path, ["2026-11-26"])
    store = SnapshotCache()
    entered = asyncio.Event()
    release = asyncio.Event()

    class _SlowFieldSource(BaseTableSource):
        name = "slow_em"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            self.report_progress(1, 2, "AI", log_label="ashare.concept.eastmoney.living")
            entered.set()
            await release.wait()
            return TableFetchResult(
                columns=["symbol", "concept"],
                rows=[{"symbol": "sh.600000", "concept": "AI"}],
                source="slow_em",
                trade_date=trade_date,
            )

    cfg = FieldConfig(
        calendar="cn_stock",
        table="ashare.concept.eastmoney.living",
        update_at="08:50",
        sources=[SourceItemConfig(name="slow_em", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="fields",
        calendar=cal,
        source_factory=lambda s, _, **kw: _SlowFieldSource(s, **kw),
    )

    assert runner.get_status()["fetching"] is False
    assert runner.get_status()["fetching_started_at"] is None
    assert runner.get_status()["progress"] is None

    now_dt = datetime(2026, 11, 26, 9, 18, tzinfo=TZ_SH)
    task = asyncio.create_task(runner.poll_once(now=now_dt))
    await entered.wait()

    mid_status = runner.get_status()
    assert mid_status["fetching"] is True
    assert mid_status["fetching_started_at"] is not None
    assert mid_status["progress"] == {"done": 1, "total": 2, "percent": 50.0, "detail": "AI"}
    assert mid_status["ready"] is False

    release.set()
    assert await task is True

    done_status = runner.get_status()
    assert done_status["fetching"] is False
    assert done_status["fetching_started_at"] is None
    assert done_status["progress"] is None
    assert done_status["ready"] is True
    assert done_status["row_count"] == 1


def test_fetch_all_board_cons_rows_reports_progress():
    """验证 em_primitives.fetch_all_board_cons_rows 每完成一个板块回调 on_progress。"""
    from cq.data.provider.em_primitives import fetch_all_board_cons_rows

    events: List[tuple] = []

    from types import SimpleNamespace

    def _fake_push2(*, params=None, **kw):
        if params and "fs" in params and "b:" not in str(params.get("fs", "")):
            payload = {"data": {"total": 2, "diff": [{"f12": "BK0001", "f14": "概念A"}, {"f12": "BK0002", "f14": "概念B"}]}}
        else:
            payload = {"data": {"total": 1, "diff": [{"f12": "600000", "f14": "浦发银行"}]}}
        return SimpleNamespace(json=lambda: payload)

    cols, rows = fetch_all_board_cons_rows(
        "concept",
        push2_fn=_fake_push2,
        on_progress=lambda done, total, detail: events.append((done, total, detail)),
    )
    assert "board_code" in cols
    assert len(rows) == 2
    assert events == [(1, 2, "概念A"), (2, 2, "概念B")]


@pytest.mark.asyncio
async def test_runtime_has_no_startup_fn_and_does_not_cache_scheduled_tables(tmp_path: Path):
    """验证 LivingRuntime 纯采集透传装配：定时表不注册进 SnapshotCache，且不挂载历史预热 startup_fn。"""
    from cq.data.config.living import TimeseriesConfig

    cal = _make_calendar(tmp_path, ["2026-11-26"])
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path / "data")),
        calendars={
            "cn_stock": CalendarConfig(
                sessions=["09:30-11:30", "13:00-15:00"],
                timezone="Asia/Shanghai",
                file=str(tmp_path / "cal.json"),
                update_at=None,
                sources=[],
            )
        },
        events=[
            EventConfig(
                calendar="cn_stock",
                table="ashare.dragon_tiger.eastmoney.living",
                update_at="18:00",
                sources=[SourceItemConfig(name="eastmoney", priority=1)],
            )
        ],
        fields=[
            FieldConfig(
                calendar="cn_stock",
                table="ashare.concept.eastmoney.living",
                update_at="07:00",
                sources=[SourceItemConfig(name="eastmoney", priority=1)],
            )
        ],
        timeseries=[
            TimeseriesConfig(
                calendar="cn_stock",
                table="ashare.kline.1d.raw.living",
                update_at="15:05",
                sources=[SourceItemConfig(name="sina", priority=1)],
            )
        ],
    )
    rt = LivingRuntime(cfg, calendar_factory=lambda _, __: cal)
    for tbl in ("ashare.dragon_tiger.eastmoney.living", "ashare.concept.eastmoney.living", "ashare.kline.1d.raw.living"):
        assert tbl in rt.scheduled_runners
        assert not rt.cache.has_table(tbl)


@pytest.mark.asyncio
async def test_scheduled_storage_multi_date_events_partition_and_same_day_preserve(tmp_path: Path):
    """验证跨多年多月的 events 批量写入能按各自 trade_date 分月归档，且保留同日多条合法记录。"""
    import polars as pl
    from cq.data.living.storage import ScheduledStorage
    from cq.data.living.utils import trade_date_close_ts

    def _ev_row(sym: str, td: str, factor: float) -> dict:
        return {
            "symbol": sym,
            "datetime": f"{td}T15:00:00.000+08:00",
            "timestamp": trade_date_close_ts(td, "Asia/Shanghai"),
            "back_adj_factor": factor,
        }

    data_dir = tmp_path / "data"
    storage = ScheduledStorage(data_dir)
    result = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "back_adj_factor"],
        rows=[
            _ev_row("sh.600000", "1999-11-10", 1.0),
            _ev_row("sh.600000", "2026-11-25", 2.5),
            _ev_row("sz.000001", "2026-11-25", 2.6),
            _ev_row("sz.000001", "2026-12-01", 3.1),
        ],
        source="baostock",
        trade_date="2026-12-01",
    )
    saved_n = await storage.save_result("ashare.adj_factor.baostock.living", result, kind="events", tz_name="Asia/Shanghai")
    assert saved_n == 4

    p_1999 = data_dir / "ashare.adj_factor.baostock.living" / "year=1999" / "month=11" / "data.parquet"
    p_2026_11 = data_dir / "ashare.adj_factor.baostock.living" / "year=2026" / "month=11" / "data.parquet"
    p_2026_12 = data_dir / "ashare.adj_factor.baostock.living" / "year=2026" / "month=12" / "data.parquet"
    assert p_1999.is_file()
    assert p_2026_11.is_file()
    assert p_2026_12.is_file()

    df_nov = pl.read_parquet(p_2026_11)
    assert len(df_nov) == 2
    assert storage.read_watermark("ashare.adj_factor.baostock.living")[0] == "2026-12-01"

    # 次日增量写入 2026-12-02，同月 2026-12-01 的历史记录完好保留
    inc_result = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "back_adj_factor"],
        rows=[_ev_row("sh.600000", "2026-12-02", 2.7)],
        source="baostock",
        trade_date="2026-12-02",
    )
    await storage.save_result("ashare.adj_factor.baostock.living", inc_result, kind="events", tz_name="Asia/Shanghai")

    df_dec = pl.read_parquet(p_2026_12)
    assert "trade_date" not in df_dec.columns
    assert sorted(df_dec["timestamp"].to_list()) == [
        trade_date_close_ts("2026-12-01", "Asia/Shanghai"),
        trade_date_close_ts("2026-12-02", "Asia/Shanghai"),
    ]

    # 当结果显式声明 overwrite=True 时，以平铺单文件 data.parquet 覆盖写入并保留 events 时间列
    from cq.data.storage.metadata import load_metadata

    flat_storage = ScheduledStorage(tmp_path / "flat_data")
    flat_result = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "back_adj_factor"],
        rows=[
            _ev_row("sh.600000", "1999-11-10", 1.0),
            _ev_row("sz.000001", "2026-12-02", 3.2),
        ],
        source="baostock",
        trade_date="2026-12-02",
        overwrite=True,
    )
    saved_flat = await flat_storage.save_result("ashare.adj_factor.baostock.living", flat_result, kind="events", tz_name="Asia/Shanghai")
    assert saved_flat == 2

    flat_file = tmp_path / "flat_data" / "ashare.adj_factor.baostock.living" / "data.parquet"
    assert flat_file.is_file()
    df_flat = pl.read_parquet(flat_file)
    assert len(df_flat) == 2
    assert {"timestamp", "datetime"} <= set(df_flat.columns)
    assert "trade_date" not in df_flat.columns
    assert flat_storage.read_watermark("ashare.adj_factor.baostock.living")[0] == "2026-12-02"

    meta = load_metadata(tmp_path / "flat_data", "ashare.adj_factor.baostock.living", "parquet", format_suffix=False)
    assert meta is not None
    assert meta["layout"] == "flat"
    assert meta["partition"] == "none"
    assert meta["category"] == "events"
    assert meta["statistics"]["synced_date"] == "2026-12-02"
    assert meta["statistics"]["start_timestamp"] > 0
    assert meta["statistics"]["end_timestamp"] > meta["statistics"]["start_timestamp"]

    from cq.data.service.metadata_reader import MetadataReader
    start_dt, end_dt = MetadataReader(data_dir=tmp_path / "flat_data").get_time_range("ashare.adj_factor.baostock.living")
    assert start_dt.startswith("1999-11-10")
    assert end_dt.startswith("2026-12-02")


@pytest.mark.asyncio
async def test_baostock_adj_factor_cold_start_and_relogin_retry(tmp_path: Path):
    """验证 BaostockAdjFactorSource 每次均全量拉取并声明 overwrite=True，且网络错误自动重登重试。"""
    from types import SimpleNamespace
    from cq.data.config.living import LivingConfig
    from cq.data.living.context import LivingContext
    from cq.data.living.events.baostock import BaostockAdjFactorSource

    queries: List[tuple[str, str, str]] = []
    relogins = 0
    attempt_map: dict[str, int] = {}

    class _FakeRS:
        def __init__(self, rows: List[List[str]], error_code: str = "0", error_msg: str = "") -> None:
            self._rows = rows
            self._idx = -1
            self.error_code = error_code
            self.error_msg = error_msg

        def next(self) -> bool:
            self._idx += 1
            return self._idx < len(self._rows)

        def get_row_data(self) -> List[str]:
            return self._rows[self._idx]

    class _FakeBS:
        def login(self):
            nonlocal relogins
            relogins += 1
            return SimpleNamespace(error_code="0", error_msg="")

        def logout(self):
            return SimpleNamespace(error_code="0", error_msg="")

        def query_all_stock(self, day: str):
            return _FakeRS([["sh.600000"], ["sh.688722"]])

        def query_adjust_factor(self, code: str, start_date: str, end_date: str):
            queries.append((code, start_date, end_date))
            attempt_map[code] = attempt_map.get(code, 0) + 1
            if code == "sh.688722" and attempt_map[code] == 1:
                return _FakeRS([], error_code="10002007", error_msg="网络接收错误。")
            return _FakeRS([
                [code, "2024-07-01", "1.0", "2.30", "2.30"],
                [code, "2024-07-01", "1.0", "2.34", "2.34"],  # 同股同日去重保留最后一条
            ])

    data_dir = tmp_path / "data"
    ctx = LivingContext(LivingConfig(), storage_dir=str(data_dir), storage_enabled=True)
    src = BaostockAdjFactorSource(context=ctx, bs_module=_FakeBS())

    # 1. 首次拉取：全量 (1990-01-01 ~ 2026-12-01)，按 (symbol, trade_date) 去重，且 overwrite=True
    res = await src.fetch("ashare.adj_factor.baostock.living", "2026-12-01")
    assert res.overwrite is True
    assert len(res.rows) == 2
    assert all(r["back_adj_factor"] == pytest.approx(2.34) for r in res.rows)
    assert ("sh.600000", "1990-01-01", "2026-12-01") in queries
    assert queries.count(("sh.688722", "1990-01-01", "2026-12-01")) == 2
    assert relogins == 2  # 初始登录 1 次 + 10002007 重登 1 次

    # 2. 即使本地已有 parquet，次日仍执行自洽全量拉取 (1990-01-01 ~ 2026-12-02)
    pq_dir = data_dir / "ashare.adj_factor.baostock.living"
    pq_dir.mkdir(parents=True, exist_ok=True)
    (pq_dir / "data.parquet").write_bytes(b"stub")

    queries.clear()
    res2 = await src.fetch("ashare.adj_factor.baostock.living", "2026-12-02")
    assert res2.overwrite is True
    assert ("sh.600000", "1990-01-01", "2026-12-02") in queries
    assert ("sh.688722", "1990-01-01", "2026-12-02") in queries


@pytest.mark.asyncio
async def test_incremental_events_empty_is_valid_marks_synced_across_new_month(tmp_path: Path):
    """验证增量 events 表跨月首个交易日合法空 (empty_is_valid=True) 时写入 synced_date 且跳过重复拉取。"""
    from cq.data.living.storage import ScheduledStorage
    from cq.data.living.utils import trade_date_close_ts

    cal = _make_calendar(tmp_path, ["2026-11-30", "2026-12-01"])
    storage = ScheduledStorage(tmp_path / "data")

    await storage.save_result(
        "ashare.xdxr.eastmoney.living",
        TableFetchResult(
            columns=["symbol", "datetime", "timestamp", "info"],
            rows=[
                {
                    "symbol": "sh.600000",
                    "datetime": "2026-11-30T15:00:00.000+08:00",
                    "timestamp": trade_date_close_ts("2026-11-30", "Asia/Shanghai"),
                    "info": "分红",
                }
            ],
            source="eastmoney",
            trade_date="2026-11-30",
        ),
        kind="events",
        tz_name="Asia/Shanghai",
    )

    calls: List[str] = []

    class _EmptyValidSrc(BaseTableSource):
        name = "eastmoney"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            calls.append(trade_date)
            return TableFetchResult(
                columns=["symbol", "trade_date", "info"],
                rows=[],
                source="eastmoney",
                trade_date=trade_date,
                empty_is_valid=True,
            )

    cfg = EventConfig(
        calendar="cn_stock",
        table="ashare.xdxr.eastmoney.living",
        update_at="08:15",
        sources=[SourceItemConfig(name="eastmoney", priority=1)],
    )
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _EmptyValidSrc(s, **kw),
        storage=storage,
    )
    now_dec1 = datetime(2026, 12, 1, 8, 20, tzinfo=TZ_SH)
    assert await runner.poll_once(now=now_dec1) is True
    assert not (tmp_path / "data" / "ashare.xdxr.eastmoney.living" / "year=2026" / "month=12" / "data.parquet").exists()
    assert storage.read_watermark("ashare.xdxr.eastmoney.living")[0] == "2026-12-01"

    # 重启加载水位后，即使无 2026/12 分区文件，仍跳过重复拉取
    restarted = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _EmptyValidSrc(s, **kw),
        storage=storage,
    )
    assert restarted.load_watermark(now=now_dec1) is True
    assert restarted.get_status(now=now_dec1)["ready"] is True
    assert restarted.get_status(now=now_dec1)["stale"] is False
    assert restarted.needs_refresh(now=now_dec1) is False
    assert await restarted.poll_once(now=now_dec1) is False
    assert calls == ["2026-12-01"]


def test_base_table_source_standardize_event_rows_offset_and_boundaries():
    """验证 BaseTableSource._standardize_event_rows 支持自定义收盘偏移、空白回退、空表列序与非法日期抛错。"""

    class _UsEventSource(BaseTableSource):
        name = "us_stub"
        default_timezone = "America/New_York"
        close_shift_hours = 16

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            raise NotImplementedError

    src = _UsEventSource()

    # 1. 美股夏令时 16:00 收盘偏移 + None/空白回退到 fallback_trade_date + 剥离 trade_date
    cols, rows, schema = src._standardize_event_rows(
        ["val", "trade_date", "symbol"],
        [
            {"val": 1.0, "trade_date": None, "symbol": "AAPL"},
            {"val": 2.0, "trade_date": "   ", "symbol": "MSFT"},
            {"val": 3.0, "trade_date": " 2024-03-10 00:00:00 ", "symbol": "NVDA"},
        ],
        {"val": "Float64", "trade_date": "String", "symbol": "String"},
        fallback_trade_date="2024-03-11",
    )
    assert cols == ["symbol", "datetime", "timestamp", "val"]
    assert "trade_date" not in schema
    assert schema["timestamp"] == "Int64" and schema["datetime"] == "String"
    assert [r["datetime"] for r in rows] == [
        "2024-03-11T16:00:00.000-04:00",
        "2024-03-11T16:00:00.000-04:00",
        "2024-03-10T16:00:00.000-04:00",
    ]

    # 2. 空行仍返回标准列序与 schema
    empty_cols, empty_rows, empty_schema = src._standardize_event_rows(
        ["symbol", "trade_date", "val"],
        [],
        {"symbol": "String", "trade_date": "String", "val": "Float64"},
        fallback_trade_date="2024-03-11",
    )
    assert empty_rows == []
    assert empty_cols == ["symbol", "datetime", "timestamp", "val"]
    assert empty_schema == {"symbol": "String", "datetime": "String", "timestamp": "Int64", "val": "Float64"}

    # 3. 非法日期显式抛 ValueError
    with pytest.raises(ValueError, match="Invalid trade_date"):
        src._standardize_event_rows(
            ["symbol", "trade_date"],
            [{"symbol": "AAPL", "trade_date": "bad-date"}],
            None,
            fallback_trade_date="2024-03-11",
        )


@pytest.mark.asyncio
async def test_pure_passthrough_cold_and_warm_start_matrix(tmp_path: Path):
    """全面验证纯采集透传架构下的冷/热启动边界：精确 cutoff、周末/节假日、滞后源、落盘失败补偿与跨日翻转。"""
    from cq.data.living.storage import ScheduledStorage
    from cq.data.storage.metadata import load_metadata, save_metadata

    # 2026-12-18 (周五) 交易日；12-19/12-20 周末；12-21 (周一) 休市；12-22 (周二) 交易日
    cal = _make_calendar(tmp_path, ["2026-12-18", "2026-12-22"])
    data_dir = tmp_path / "data"
    storage = ScheduledStorage(data_dir, timezone="Asia/Shanghai")
    calls: List[str] = []

    class _EvSrc(BaseTableSource):
        name = "em"
        default_timezone = "Asia/Shanghai"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            calls.append(trade_date)
            cols, rows, schema = self._standardize_event_rows(
                ["symbol", "trade_date"],
                [{"symbol": "sh.600000", "trade_date": trade_date}],
                None,
                fallback_trade_date=trade_date,
            )
            return TableFetchResult(columns=cols, rows=rows, source="em", trade_date=trade_date, schema=schema)

    cfg = EventConfig(
        calendar="cn_stock",
        table="ashare.xdxr.eastmoney.living",
        update_at="08:15",
        sources=[SourceItemConfig(name="em", priority=1)],
    )
    daily_of = lambda r, now_dt: DailyRunner(
        name="ev",
        calendar=cal,
        update_at=cfg.update_at,
        retry_interval_seconds=60.0,
        fn=lambda: r.poll_once(now=now_dt),
        needs_refresh_fn=lambda dt: r.needs_refresh(now=dt),
        trading_days_only=True,
        on_new_day=r.on_new_day,
    )

    # 1) 空盘冷启动：08:14:59（cutoff 前 1 秒）与节假日均不拉取，也不提前预热昨日
    r_cold = ScheduledTableRunner(cfg, kind="events", calendar=cal, source_factory=lambda s, _, **kw: _EvSrc(s, **kw), storage=storage)
    assert r_cold.load_watermark(now=datetime(2026, 12, 22, 8, 14, 59, tzinfo=TZ_SH)) is False
    assert r_cold.needs_refresh(now=datetime(2026, 12, 22, 8, 14, 59, tzinfo=TZ_SH)) is False
    assert await daily_of(r_cold, datetime(2026, 12, 22, 8, 14, 59, tzinfo=TZ_SH)).tick_once(now=datetime(2026, 12, 22, 8, 14, 59, tzinfo=TZ_SH)) is False
    assert await daily_of(r_cold, datetime(2026, 12, 21, 10, 0, tzinfo=TZ_SH)).tick_once(now=datetime(2026, 12, 21, 10, 0, tzinfo=TZ_SH)) is False
    assert calls == []

    # 2) 到达精确 cutoff 08:15:00 -> 立即拉取今日 2026-12-22 并写水位
    t_exact = datetime(2026, 12, 22, 8, 15, 0, tzinfo=TZ_SH)
    assert r_cold.needs_refresh(now=t_exact) is True
    assert await daily_of(r_cold, t_exact).tick_once(now=t_exact) is True
    assert calls == ["2026-12-22"]
    assert r_cold.get_status(now=t_exact)["ready"] is True
    assert r_cold.get_status(now=t_exact)["stale"] is False
    assert r_cold.get_status(now=t_exact)["trade_date"] == "2026-12-22"

    # 3) 今日已完成后的热重启：仅读 metadata.json 即 ready=True，跳过重复拉取
    r_warm = ScheduledTableRunner(cfg, kind="events", calendar=cal, source_factory=lambda s, _, **kw: _EvSrc(s, **kw), storage=storage)
    t_intraday = datetime(2026, 12, 22, 9, 30, tzinfo=TZ_SH)
    assert r_warm.load_watermark(now=t_intraday) is True
    assert r_warm.get_status(now=t_intraday)["ready"] is True
    assert r_warm.get_status(now=t_intraday)["row_count"] == 1
    assert r_warm.needs_refresh(now=t_intraday) is False
    assert await daily_of(r_warm, t_intraday).tick_once(now=t_intraday) is False
    assert calls == ["2026-12-22"]

    # 4) 跨自然日 00:00 无需重写数据，ready/stale 自动翻转
    t_next = datetime(2026, 12, 23, 0, 0, 1, tzinfo=TZ_SH)
    r_warm.on_new_day("2026-12-23")
    assert r_warm.get_status(now=t_next)["ready"] is False
    assert r_warm.get_status(now=t_next)["stale"] is True
    assert r_warm.get_status(now=t_next)["trade_date"] == "2026-12-22"

    # 5) 落盘失败时 _synced_date 与 ready 不提前推进；磁盘恢复后 flush_pending_save 补偿且不重打源
    class _FlakyStorage:
        def __init__(self) -> None:
            self.fail = True
            self.saved = 0

        def read_watermark(self, table: str):
            return (None, None, 0, None)

        async def save_result(self, *args, **kwargs) -> int:
            if self.fail:
                raise OSError("temporary io error")
            self.saved += 1
            return 1

    emitted: List[tuple] = []

    async def _on_status(table, connected, source, reason, td=None, rc=None):
        emitted.append((table, connected, source, reason, td, rc))

    flaky = _FlakyStorage()
    r_flaky = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _EvSrc(s, **kw),
        storage=flaky,
        on_status=_on_status,
    )
    assert await r_flaky.poll_once(now=t_exact) is False
    assert r_flaky.has_pending_save is True
    assert r_flaky.get_status(now=t_exact)["ready"] is False
    assert r_flaky.needs_refresh(now=t_exact) is True
    assert emitted == []

    flaky.fail = False
    calls_before = list(calls)
    assert await r_flaky.poll_once(now=t_exact) is True
    assert flaky.saved == 1
    assert calls == calls_before
    assert r_flaky.has_pending_save is False
    assert r_flaky.get_status(now=t_exact)["ready"] is True
    assert r_flaky.needs_refresh(now=t_exact) is False
    assert emitted[-1] == ("ashare.xdxr.eastmoney.living", True, "em", "refreshed", "2026-12-22", 1)

    # 6) fields 统一由 synced_date 与今日 update_at 判定刷新（不依赖 updated_at），跨日仍保持 ready=True
    await storage.save_result(
        "ashare.concept.eastmoney.living",
        TableFetchResult(
            columns=["board_code", "symbol"],
            rows=[{"board_code": "BK001", "symbol": "sh.600000"}],
            source="em",
            trade_date="2026-12-10",
        ),
        kind="fields",
    )
    f_meta = load_metadata(data_dir, "ashare.concept.eastmoney.living", "parquet", format_suffix=False)
    assert f_meta["statistics"]["synced_date"] == "2026-12-10"
    # 故意将 updated_at 拨到今日，验证调度器只认 synced_date 不受墙钟审计时间误导
    f_meta["statistics"]["updated_at"] = "2026-12-22T07:05:00+08:00"
    save_metadata(data_dir, "ashare.concept.eastmoney.living", "parquet", f_meta, format_suffix=False)
    f_runner = ScheduledTableRunner(
        FieldConfig(calendar="cn_stock", table="ashare.concept.eastmoney.living", update_at="07:00", sources=[SourceItemConfig(name="em")]),
        kind="fields",
        calendar=cal,
        source_factory=lambda s, _, **kw: _StubTableSource([]),
        storage=storage,
    )
    t_before_cutoff = datetime(2026, 12, 22, 6, 30, tzinfo=TZ_SH)
    t_at_cutoff = datetime(2026, 12, 22, 7, 0, tzinfo=TZ_SH)
    assert f_runner.load_watermark(now=t_before_cutoff) is True
    assert f_runner.get_status(now=t_before_cutoff)["ready"] is True
    assert f_runner.get_status(now=t_before_cutoff)["row_count"] == 1
    assert f_runner.needs_refresh(now=t_before_cutoff) is False
    assert f_runner.needs_refresh(now=t_at_cutoff) is True


@pytest.mark.asyncio
async def test_delayed_flush_and_lag_sources_retry_and_naive_tz(tmp_path: Path):
    """验证延迟补写导致 updated_at 为今日壁钟、上游滞后 (非空/合法空) 仍继续重试今日，以及 naive ISO 时区。"""
    from cq.data.living.storage import ScheduledStorage
    from cq.data.storage.metadata import load_metadata, save_metadata

    prev_str = "2026-12-18"
    today_str = "2026-12-21"
    cal = _make_calendar(tmp_path, [prev_str, today_str])
    data_dir = tmp_path / "data"
    storage = ScheduledStorage(data_dir, timezone="Asia/Shanghai")

    class _LagSrc(BaseTableSource):
        name = "stub"
        default_timezone = "Asia/Shanghai"
        responses: List[tuple[str, bool, bool]] = []  # (trade_date, has_rows, empty_is_valid)
        calls: List[str] = []

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            self.calls.append(trade_date)
            ret_td, has_rows, empty_valid = self.responses.pop(0)
            if not has_rows:
                return TableFetchResult(
                    columns=["symbol", "datetime", "timestamp"],
                    rows=[],
                    source="stub",
                    trade_date=ret_td,
                    empty_is_valid=empty_valid,
                )
            cols, rows, schema = self._standardize_event_rows(
                ["symbol", "trade_date"],
                [{"symbol": "sh.600000", "trade_date": ret_td}],
                None,
                fallback_trade_date=ret_td,
            )
            return TableFetchResult(columns=cols, rows=rows, source="stub", trade_date=ret_td, schema=schema)

    seed_src = _LagSrc(SourceItemConfig(name="stub"))
    _LagSrc.responses = [(prev_str, True, False)]
    await storage.save_result("ashare.premarket_ev", await seed_src.fetch("ashare.premarket_ev", prev_str), kind="events", tz_name="Asia/Shanghai")
    meta = load_metadata(data_dir, "ashare.premarket_ev", "parquet", format_suffix=False)
    meta["statistics"]["updated_at"] = f"{today_str}T09:05:00+08:00"
    meta["statistics"]["synced_date"] = prev_str
    save_metadata(data_dir, "ashare.premarket_ev", "parquet", meta, format_suffix=False)

    cfg = EventConfig(
        calendar="cn_stock",
        table="ashare.premarket_ev",
        update_at="09:00",
        retry_interval="60s",
        sources=[SourceItemConfig(name="stub", priority=1)],
    )
    _LagSrc.calls = []
    _LagSrc.responses = [
        (prev_str, True, False),   # 1. 非空滞后昨日 -> ready=False，待重试
        (prev_str, False, True),   # 2. 合法空滞后昨日 -> ready=False，待重试
        (today_str, True, False),  # 3. 返回今日 -> ready=True
    ]
    runner = ScheduledTableRunner(
        cfg,
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _LagSrc(s, **kw),
        storage=storage,
    )
    now_0910 = datetime(2026, 12, 21, 9, 10, tzinfo=TZ_SH)
    assert runner.load_watermark(now=now_0910) is True
    assert runner.get_status(now=now_0910)["ready"] is False
    assert runner.get_status(now=now_0910)["stale"] is True
    assert runner.needs_refresh(now=now_0910) is True

    daily = DailyRunner(
        name="ev-lag",
        calendar=cal,
        update_at=cfg.update_at,
        retry_interval_seconds=0.05,
        fn=lambda: runner.poll_once(now=now_0910),
        needs_refresh_fn=lambda dt: runner.needs_refresh(now=dt),
        trading_days_only=True,
        on_new_day=runner.on_new_day,
    )
    assert await daily.tick_once(now=now_0910) is False
    assert runner.get_status(now=now_0910)["ready"] is False
    await asyncio.sleep(0.06)
    assert await daily.tick_once(now=now_0910) is False
    assert runner.get_status(now=now_0910)["ready"] is False
    await asyncio.sleep(0.06)
    assert await daily.tick_once(now=now_0910) is True
    assert runner.get_status(now=now_0910)["ready"] is True
    assert runner.get_status(now=now_0910)["stale"] is False
    assert _LagSrc.calls == [today_str, today_str, today_str]


@pytest.mark.asyncio
async def test_audit_p2_mark_synced_failure_lag_empty_and_fields_empty_preserve_state(tmp_path: Path):
    """回归 P2：mark_synced IO 异常写 last_error 并推失败状态；滞后空日与 fields 空确认不破坏既有状态。"""
    cal = _make_calendar(tmp_path, ["2026-12-18", "2026-12-21"])
    events: List[tuple] = []

    async def _on_status(table, connected, source, reason, td=None, rc=None):
        events.append((table, connected, source, reason, td, rc))

    # 1) mark_synced 抛错 -> 捕获并写入 last_error + 发出失败 StatusEvent
    class _BrokenMarkStorage:
        def read_watermark(self, table: str):
            return ("2026-12-18", "2026-12-18T08:20:00+08:00", 5, "em")

        def mark_synced(self, *args, **kwargs):
            raise OSError("disk read-only")

    err_runner = ScheduledTableRunner(
        EventConfig(calendar="cn_stock", table="ashare.xdxr.eastmoney.living", update_at="08:15", sources=[SourceItemConfig(name="em")]),
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _StubTableSource([
            TableFetchResult(columns=["symbol"], rows=[], source="em", trade_date="2026-12-21", empty_is_valid=True)
        ]),
        storage=_BrokenMarkStorage(),
        on_status=_on_status,
    )
    now_21 = datetime(2026, 12, 21, 8, 20, tzinfo=TZ_SH)
    err_runner.load_watermark(now=now_21)
    assert await err_runner.poll_once(now=now_21) is False
    assert err_runner.get_status(now=now_21)["last_error"] == "disk read-only"
    assert events[-1] == ("ashare.xdxr.eastmoney.living", False, "em", "disk read-only", None, None)

    # 2) 滞后空日不覆盖既有非空 row_count / active_source / updated_at
    class _OkMarkStorage:
        def __init__(self) -> None:
            self.confirmed_at_args: List[Optional[str]] = []

        def read_watermark(self, table: str):
            return ("2026-12-18", "2026-12-18T08:20:00+08:00", 5, "em")

        def mark_synced(self, *args, confirmed_at=None, **kwargs):
            self.confirmed_at_args.append(confirmed_at)

    ok_store = _OkMarkStorage()
    lag_empty_runner = ScheduledTableRunner(
        EventConfig(calendar="cn_stock", table="ashare.xdxr.eastmoney.living", update_at="08:15", sources=[SourceItemConfig(name="em")]),
        kind="events",
        calendar=cal,
        source_factory=lambda s, _, **kw: _StubTableSource([
            TableFetchResult(columns=["symbol"], rows=[], source="em_bak", trade_date="2026-12-18", empty_is_valid=True)
        ]),
        storage=ok_store,
    )
    lag_empty_runner.load_watermark(now=now_21)
    assert await lag_empty_runner.poll_once(now=now_21) is False
    st = lag_empty_runner.get_status(now=now_21)
    assert st["row_count"] == 5
    assert st["active_source"] == "em"
    assert st["updated_at"] == "2026-12-18T08:20:00+08:00"
    assert ok_store.confirmed_at_args == [None]

    # 3) fields 返回 empty_is_valid 时保留磁盘既有 row_count，避免内存/磁盘分叉
    field_store = ScheduledStorage(tmp_path / "fdata", timezone="Asia/Shanghai")
    await field_store.save_result(
        "ashare.concept.eastmoney.living",
        TableFetchResult(columns=["board_code", "symbol"], rows=[{"board_code": "BK1", "symbol": "sh.600000"}], source="em", trade_date="2026-12-18"),
        kind="fields",
    )
    f_runner = ScheduledTableRunner(
        FieldConfig(calendar="cn_stock", table="ashare.concept.eastmoney.living", update_at="07:00", sources=[SourceItemConfig(name="em")]),
        kind="fields",
        calendar=cal,
        source_factory=lambda s, _, **kw: _StubTableSource([
            TableFetchResult(columns=["board_code", "symbol"], rows=[], source="em", trade_date="2026-12-21", empty_is_valid=True)
        ]),
        storage=field_store,
    )
    import cq.data.living.scheduled_runner as sr_mod

    logged_infos: List[str] = []
    orig_info = sr_mod.logger.info

    def _capture_info(msg: str, *args, **kwargs):
        logged_infos.append(str(msg))
        return orig_info(msg, *args, **kwargs)

    sr_mod.logger.info = _capture_info
    try:
        assert f_runner.load_watermark(now=now_21) is True
    finally:
        sr_mod.logger.info = orig_info
    assert any(
        "[Living:fields] ashare.concept.eastmoney.living 已加载水位 (synced_date=2026-12-18, rows=1, ready=True)" in msg
        for msg in logged_infos
    )
    assert await f_runner.poll_once(now=now_21) is True
    assert f_runner.get_status(now=now_21)["row_count"] == 1
    assert f_runner.get_status(now=now_21)["ready"] is True
    assert field_store.read_watermark("ashare.concept.eastmoney.living")[0] == "2026-12-21"
    assert f_runner.needs_refresh(now=now_21) is False

