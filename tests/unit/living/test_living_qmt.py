"""Living QMT 异步客户端、WS 共享缓存、快照驱动、盘后日线、板块维度表与配置继承单元测试。"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence
from unittest.mock import AsyncMock

import pytest
from websockets.exceptions import ConnectionClosedError
from websockets.frames import Close

from cq.data.config.app import load_config
from cq.data.config.living import (
    LivingConfig,
    ProviderConfig,
    SourceItemConfig,
)
from cq.data.living.context import LivingContext
from cq.data.living.events import EventSourceRegistry, QmtAdjFactorEventSource, QmtXdxrEventSource
from cq.data.living.fields import FieldSourceRegistry, QmtSectorFieldSource
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider import LivingProviderRegistry, QmtAIndexProvider, QmtAShareProvider
from cq.data.living.provider.qmt import tick_to_aindex_frame, tick_to_ashare_frame
from cq.data.living.storage import ScheduledStorage
from cq.data.living.symbols import (
    QmtAShareSymbolSource,
    QmtIndexSymbolSource,
    SymbolPoolService,
    SymbolSourceRegistry,
)
from cq.data.living.timeseries import QmtDailyKlineSource, TimeseriesSourceRegistry
from cq.data.living.timeseries._utils import DAILY_KLINE_COLUMNS
from cq.data.provider.qmt_client import (
    QMT_ADJ_FACTOR_COLUMNS,
    QMT_AINDEX_UNIVERSE_SECTORS,
    QMT_ASHARE_UNIVERSE_SECTOR,
    QMT_SECTOR_COLUMNS,
    QMT_XDXR_COLUMNS,
    AsyncQmtRestClient,
    QmtAuthError,
    QmtChannelUnavailableError,
    QmtGatewayError,
    QmtTimeoutError,
    QmtWsTickCache,
    QmtWsTickCacheHub,
    filter_public_sectors,
    http_to_ws_url,
)


# ---------------------------------------------------------------------------
# Fixtures / Fakes
# ---------------------------------------------------------------------------

SAMPLE_TS_MS = 1765763400000  # 2025-12-15 09:50:00+08:00


def _sample_stock_tick(price: float = 10.50, ts_ms: int = SAMPLE_TS_MS) -> Dict[str, Any]:
    return {
        "time": ts_ms,
        "lastPrice": price,
        "open": 10.10,
        "high": 10.80,
        "low": 10.05,
        "lastClose": 10.00,
        "volume": 12345.0,
        "amount": 12962250.0,
        "bidPrice": [10.49, 10.48, 10.47, 10.46, 10.45],
        "bidVol": [100, 200, 300, 400, 500],
        "askPrice": [10.50, 10.51, 10.52, 10.53, 10.54],
        "askVol": [150, 250, 350, 450, 550],
    }


def _sample_index_tick(price: float = 3420.5, ts_ms: int = SAMPLE_TS_MS) -> Dict[str, Any]:
    return {
        "time": ts_ms,
        "lastPrice": price,
        "open": 3400.0,
        "high": 3435.0,
        "low": 3395.0,
        "lastClose": 3390.0,
        "volume": 350000000.0,
        "amount": 480000000000.0,
    }


@dataclass
class _FakeResponse:
    status_code: int
    payload: Any = None
    text: str = ""

    def json(self) -> Any:
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


class _FakeAsyncSession:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: List[Dict[str, Any]] = []
        self.closed = False

    async def request(self, **kwargs: Any) -> _FakeResponse:
        self.calls.append(kwargs)
        result = self._handler(kwargs)
        if isinstance(result, Exception):
            raise result
        return result

    async def close(self) -> None:
        self.closed = True


class _FakeWsConnection:
    """可编程异步假 WS 连接，用于确定性测试订阅、推送、心跳与 1008 背压重连。"""

    def __init__(self, script: Sequence[Any]) -> None:
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        for item in script:
            self._queue.put_nowait(item)
        self.sent: List[Dict[str, Any]] = []
        self.closed = False

    async def send(self, payload: str) -> None:
        self.sent.append(json.loads(payload))

    async def recv(self) -> str:
        item = await self._queue.get()
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, float):
            await asyncio.sleep(item)
            return await self.recv()
        return json.dumps(item)

    async def __aenter__(self) -> "_FakeWsConnection":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. URL / Sector helpers & AsyncQmtRestClient
# ---------------------------------------------------------------------------


def test_http_to_ws_url_variants() -> None:
    assert http_to_ws_url("http://127.0.0.1:18800") == "ws://127.0.0.1:18800/v1/ws"
    assert http_to_ws_url("https://qmt.example.com:8443/gw/") == "wss://qmt.example.com:8443/gw/v1/ws"
    assert http_to_ws_url("ws://127.0.0.1:18800/v1/ws") == "ws://127.0.0.1:18800/v1/ws"
    assert http_to_ws_url("wss://host/v1/ws") == "wss://host/v1/ws"

    with pytest.raises(ValueError, match="scheme"):
        http_to_ws_url("ftp://127.0.0.1:18800")
    with pytest.raises(ValueError, match="missing host"):
        http_to_ws_url("http:///v1/ws")
    with pytest.raises(ValueError, match="non-empty"):
        http_to_ws_url("")


def test_filter_public_sectors_excludes_private_roots_and_sorts() -> None:
    raw = {
        "我的/自选股": "自选股",
        "持仓板块/当前持仓": "当前持仓",
        "扩展数据/自定义": "自定义",
        "过期合约/旧合约": "旧合约",
        "行业/申万一级/银行": "银行",
        "概念/人工智能": "人工智能",
        " ": "空路径",
        "行业/空名": "",
    }
    assert filter_public_sectors(raw) == [
        ("概念/人工智能", "人工智能"),
        ("行业/申万一级/银行", "银行"),
    ]


@pytest.mark.asyncio
async def test_async_qmt_rest_client_endpoints_and_errors() -> None:
    def _handler(req: Dict[str, Any]) -> Any:
        url = req["url"]
        if url.endswith("/health"):
            assert "Authorization" not in req["headers"]
            return _FakeResponse(200, {"status": "ok"})
        if url.endswith("/v1/status"):
            assert req["headers"]["Authorization"] == "Bearer secret"
            return _FakeResponse(200, {"quote": {"state": "connected"}})
        if url.endswith("/v1/quote/full-tick"):
            return _FakeResponse(200, {"ticks": {"SH.600000": _sample_stock_tick()}})
        if url.endswith("/v1/quote/sectors"):
            return _FakeResponse(200, {"sectors": {"行业/银行": "银行"}})
        if "/stocks" in url:
            return _FakeResponse(200, {"symbols": ["sh.600000", "sz.000001"]})
        if url.endswith("/divid-factors"):
            return _FakeResponse(200, {"symbol": "sh.600000", "factors": {"20240718": {"dr": 1.05}}})
        return _FakeResponse(500, {"detail": "boom"})

    session = _FakeAsyncSession(_handler)
    async with AsyncQmtRestClient("http://127.0.0.1:18800", token="secret", session=session) as client:
        assert (await client.health())["status"] == "ok"
        assert (await client.status())["quote"]["state"] == "connected"
        tick_resp = await client.get_full_tick(["sh.600000"])
        assert "SH.600000" in tick_resp["ticks"]
        assert await client.get_sector_list() == {"行业/银行": "银行"}
        assert await client.get_stock_list_in_sector("银行") == ["sh.600000", "sz.000001"]
        assert await client.get_divid_factors("sh.600000") == {"20240718": {"dr": 1.05}}

        with pytest.raises(ValueError, match="non-empty"):
            await client.get_full_tick([])
        with pytest.raises(ValueError, match="non-empty"):
            await client.get_stock_list_in_sector("")

    # 外部注入的 session 不会被 client.close() 关闭，但 client 自身已标记关闭
    assert session.closed is False
    with pytest.raises(QmtGatewayError, match="already closed"):
        await client.health()

    # 鉴权与状态码异常映射
    no_tok = AsyncQmtRestClient("http://127.0.0.1:18800", token="", session=session)
    with pytest.raises(QmtAuthError):
        await no_tok.status()

    for code, exc_cls in (
        (401, QmtAuthError),
        (503, QmtChannelUnavailableError),
        (504, QmtTimeoutError),
        (500, QmtGatewayError),
    ):
        err_sess = _FakeAsyncSession(lambda _req, c=code: _FakeResponse(c, {"detail": f"err-{c}"}))
        c_err = AsyncQmtRestClient("http://127.0.0.1:18800", token="t", session=err_sess)
        with pytest.raises(exc_cls):
            await c_err.status()

    timeout_sess = _FakeAsyncSession(lambda _req: TimeoutError("read timed out"))
    c_to = AsyncQmtRestClient("http://127.0.0.1:18800", token="t", session=timeout_sess)
    with pytest.raises(QmtTimeoutError):
        await c_to.status()


# ---------------------------------------------------------------------------
# 2. QmtWsTickCache & QmtWsTickCacheHub
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ws_tick_cache_subscribe_push_warm_and_gateway_state() -> None:
    push_tick = _sample_stock_tick(price=11.20, ts_ms=SAMPLE_TS_MS + 3000)
    ws_conn = _FakeWsConnection(
        [
            {"type": "ack", "req_id": "sub-tick"},
            {
                "type": "event",
                "topic": "quote.tick",
                "ts": SAMPLE_TS_MS + 3000,
                "data": {"ticks": {"sh.600000": push_tick}},
            },
            {
                "type": "event",
                "topic": "gateway.state",
                "ts": SAMPLE_TS_MS + 4000,
                "data": {"channel": "quote", "state": "disconnected", "reason": "qmt_lost"},
            },
            {
                "type": "event",
                "topic": "gateway.state",
                "ts": SAMPLE_TS_MS + 5000,
                "data": {"channel": "quote", "state": "connected", "reason": "restored"},
            },
            30.0,  # 保持连接等待 stop
        ]
    )

    captured_headers: Dict[str, Any] = {}

    def _ws_connect(url: str, **kwargs: Any) -> _FakeWsConnection:
        captured_headers["url"] = url
        captured_headers.update(kwargs.get("additional_headers") or {})
        return ws_conn

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    # REST 返回 sh.600000 的旧时间戳和 sz.000001 的冷门基线
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": _sample_stock_tick(price=9.99, ts_ms=SAMPLE_TS_MS),
            "sz.000001": _sample_stock_tick(price=15.00, ts_ms=SAMPLE_TS_MS),
        }
    }

    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-123",
        rest_client=rest_mock,
        ws_connect=_ws_connect,
        ping_interval=10.0,
    )
    await cache.start()
    try:
        assert await cache.wait_ready(timeout=2.0) is True
        assert captured_headers["url"] == "ws://127.0.0.1:18800/v1/ws"
        assert captured_headers["Authorization"] == "Bearer tok-123"

        # 等待 WS 消息被消费
        for _ in range(40):
            if cache.quote_channel_state == "connected":
                break
            await asyncio.sleep(0.02)

        assert cache.is_healthy() is True
        assert [m["topic"] for m in ws_conn.sent[:2]] == ["quote.tick", "gateway.state"]

        # 预热冷门股 sz.000001，同时验证不会用旧 REST 覆盖更新的 WS 推送 sh.600000
        await cache.warm_symbols(["sh.600000", "sz.000001"])
        ticks = cache.get_ticks(["sh.600000", "sz.000001"])
        assert ticks["sh.600000"]["lastPrice"] == pytest.approx(11.20)
        assert ticks["sz.000001"]["lastPrice"] == pytest.approx(15.00)
    finally:
        await cache.stop()


@pytest.mark.asyncio
async def test_ws_tick_cache_handles_1008_reconnect_and_rebaseline() -> None:
    conn1 = _FakeWsConnection(
        [
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sh.600000": _sample_stock_tick(price=10.50, ts_ms=SAMPLE_TS_MS)}},
            },
            ConnectionClosedError(Close(1008, "slow consumer"), None),
        ]
    )
    conn2 = _FakeWsConnection(
        [
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sh.600000": _sample_stock_tick(price=10.88, ts_ms=SAMPLE_TS_MS + 6000)}},
            },
            30.0,
        ]
    )
    conns = [conn1, conn2]

    def _ws_connect(_url: str, **_kwargs: Any) -> _FakeWsConnection:
        return conns.pop(0)

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sz.000001": _sample_stock_tick(price=16.20, ts_ms=SAMPLE_TS_MS + 5000),
        }
    }

    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-123",
        rest_client=rest_mock,
        ws_connect=_ws_connect,
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.1,
    )
    cache._tracked_symbols.add("sz.000001")
    await cache.start()
    try:
        for _ in range(80):
            if cache.reconnect_count >= 1 and "sz.000001" in cache.get_ticks(["sz.000001"]):
                break
            await asyncio.sleep(0.02)

        assert cache.backpressure_1008_count == 1
        assert cache.reconnect_count >= 1
        assert cache.is_healthy() is True
        ticks = cache.get_ticks(["sh.600000", "sz.000001"])
        assert ticks["sh.600000"]["lastPrice"] == pytest.approx(10.88)
        assert ticks["sz.000001"]["lastPrice"] == pytest.approx(16.20)
    finally:
        await cache.stop()


@pytest.mark.asyncio
async def test_ws_tick_cache_sends_ping_on_idle_timeout() -> None:
    ws_conn = _FakeWsConnection([30.0])
    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-123",
        rest_client=AsyncMock(spec=AsyncQmtRestClient),
        ws_connect=lambda _u, **_kw: ws_conn,
        ping_interval=0.2,
    )
    await cache.start()
    try:
        assert await cache.wait_ready(timeout=2.0) is True
        for _ in range(30):
            if any(m.get("op") == "ping" for m in ws_conn.sent):
                break
            await asyncio.sleep(0.03)
        assert any(m.get("op") == "ping" for m in ws_conn.sent)
    finally:
        await cache.stop()


@pytest.mark.asyncio
async def test_ws_tick_cache_hub_shares_and_releases_refcount(monkeypatch: pytest.MonkeyPatch) -> None:
    created: List[QmtWsTickCache] = []

    async def _fake_start(self: QmtWsTickCache) -> None:
        self._connected = True
        created.append(self)

    stopped: List[QmtWsTickCache] = []

    async def _fake_stop(self: QmtWsTickCache) -> None:
        self._connected = False
        stopped.append(self)

    monkeypatch.setattr(QmtWsTickCache, "start", _fake_start)
    monkeypatch.setattr(QmtWsTickCache, "stop", _fake_stop)

    c1 = await QmtWsTickCacheHub.acquire("http://127.0.0.1:18800", "tok-share")
    c2 = await QmtWsTickCacheHub.acquire("http://127.0.0.1:18800", "tok-share")
    assert c1 is c2
    assert len(created) == 1

    await QmtWsTickCacheHub.release("http://127.0.0.1:18800", "tok-share")
    assert len(stopped) == 0

    await QmtWsTickCacheHub.release("http://127.0.0.1:18800", "tok-share")
    assert len(stopped) == 1


# ---------------------------------------------------------------------------
# 3. Living Snapshot Providers (QmtAShareProvider & QmtAIndexProvider)
# ---------------------------------------------------------------------------


def test_tick_to_frame_conversions() -> None:
    af = tick_to_ashare_frame("SH.600000", _sample_stock_tick())
    assert isinstance(af, AShareSnapshotFrame)
    assert af.symbol == "sh.600000"
    assert af.timestamp == SAMPLE_TS_MS
    assert af.price == pytest.approx(10.50)
    assert af.close == pytest.approx(10.50)
    assert af.preclose == pytest.approx(10.00)
    assert af.volume == pytest.approx(1234500.0)  # 单位由手换算为股
    assert af.amount == pytest.approx(12962250.0)
    assert len(af.bids) == 5
    assert af.bids[0] == (10.49, 10000.0)
    assert len(af.asks) == 5
    assert af.asks[0] == (10.50, 15000.0)

    ix = tick_to_aindex_frame("sh.000001", _sample_index_tick())
    assert isinstance(ix, AIndexSnapshotFrame)
    assert ix.symbol == "sh.000001"
    assert ix.price == pytest.approx(3420.5)
    assert ix.preclose == pytest.approx(3390.0)
    assert ix.volume == pytest.approx(35000000000.0)


@pytest.mark.asyncio
async def test_qmt_living_providers_rest_and_ws_modes() -> None:
    assert LivingProviderRegistry.get_provider_class("qmt", "ashare.snapshot.living") is QmtAShareProvider
    assert LivingProviderRegistry.get_provider_class("qmt", "aindex.snapshot.living") is QmtAIndexProvider

    with pytest.raises(ValueError, match="Unsupported QMT living mode"):
        QmtAShareProvider(config=ProviderConfig(name="qmt", mode="grpc"))

    # REST mode
    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": _sample_stock_tick(price=10.66),
            "sh.000001": _sample_index_tick(price=3450.0),
        }
    }
    ashare_rest = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="rest"),
        rest_client=rest_mock,
    )
    async with ashare_rest:
        frames = await ashare_rest.fetch_quotes(["sh.600000"])
        assert len(frames) == 1
        assert frames[0].price == pytest.approx(10.66)
        probe_res = await ashare_rest.probe()
        assert probe_res.ok is True
        assert probe_res.sample_count == 1
        with pytest.raises(ValueError, match="non-empty symbols"):
            await ashare_rest.fetch_quotes([])

    aindex_rest = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="rest"),
        rest_client=rest_mock,
    )
    async with aindex_rest:
        idx_frames = await aindex_rest.fetch_quotes(["sh.000001"])
        assert len(idx_frames) == 1
        assert idx_frames[0].price == pytest.approx(3450.0)

    # WS mode: unhealthy cache raises QmtChannelUnavailableError for FailoverChain
    fake_cache = AsyncMock(spec=QmtWsTickCache)
    fake_cache.is_healthy.return_value = False
    fake_cache.last_error = "quote channel disconnected"
    ashare_ws = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=fake_cache,
    )
    async with ashare_ws:
        with pytest.raises(QmtChannelUnavailableError, match="quote channel disconnected"):
            await ashare_ws.fetch_quotes(["sh.600000"])

        # Recover to healthy
        fake_cache.is_healthy.return_value = True
        fake_cache.get_ticks.return_value = {"sh.600000": _sample_stock_tick(price=10.77)}
        ws_frames = await ashare_ws.fetch_quotes(["sh.600000"])
        assert len(ws_frames) == 1
        assert ws_frames[0].price == pytest.approx(10.77)


# ---------------------------------------------------------------------------
# 4. QmtDailyKlineSource & QmtSectorFieldSource
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_qmt_daily_kline_source() -> None:
    assert TimeseriesSourceRegistry.get_source_class("qmt", "ashare.kline.1d.raw.living") is QmtDailyKlineSource

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_stock_list_in_sector.return_value = ["sh.600000", "sz.000001"]
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": _sample_stock_tick(price=10.50, ts_ms=SAMPLE_TS_MS),
            # 昨日陈旧 tick（2025-12-12），应被 frames_to_daily_result 按 timestamp 过滤
            "sz.000001": _sample_stock_tick(price=15.00, ts_ms=SAMPLE_TS_MS - 3 * 86400 * 1000),
        }
    }
    src = QmtDailyKlineSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t", timeout="15s"),
        rest_client=rest_mock,
    )
    src.set_timezone("Asia/Shanghai")
    result = await src.fetch("ashare.kline.1d.raw.living", "2025-12-15")
    await src.close()

    assert result.columns == DAILY_KLINE_COLUMNS
    assert result.source == "qmt"
    assert len(result.rows) == 1
    assert result.rows[0]["symbol"] == "sh.600000"
    assert result.rows[0]["close"] == pytest.approx(10.50)
    assert result.rows[0]["preclose"] == pytest.approx(10.00)
    assert result.rows[0]["volume"] == pytest.approx(1234500.0)


@pytest.mark.asyncio
async def test_qmt_sector_field_source_and_stop_signal() -> None:
    assert FieldSourceRegistry.get_source_class("qmt", "ashare.sector.qmt.living") is QmtSectorFieldSource

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_sector_list.return_value = {
        "我的/自选": "自选",
        "行业/申万一级/银行": "银行",
        "概念/算力": "算力",
    }
    rest_mock.get_stock_list_in_sector.side_effect = lambda name: (
        ["sh.600000", "sh.600000", "sz.000001"] if name == "银行" else ["sz.300750"]
    )

    src = QmtSectorFieldSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t", timeout="10s"),
        rest_client=rest_mock,
    )
    res = await src.fetch("ashare.sector.qmt.living", "2025-12-15")
    await src.close()

    assert res.columns == list(QMT_SECTOR_COLUMNS)
    assert res.source == "qmt"
    assert len(res.rows) == 3
    assert {r["sector_path"] for r in res.rows} == {"行业/申万一级/银行", "概念/算力"}
    # 银行板块去重后应只有 2 条
    bank_syms = [r["symbol"] for r in res.rows if r["sector_name"] == "银行"]
    assert bank_syms == ["sh.600000", "sz.000001"]

    # 停机信号中断测试
    living_cfg = LivingConfig()
    ctx = LivingContext(living_cfg)
    ctx.reset_stop_event()
    ctx.request_stop()
    src_stop = QmtSectorFieldSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t"),
        context=ctx,
        rest_client=rest_mock,
    )
    with pytest.raises(InterruptedError):
        await src_stop.fetch("ashare.sector.qmt.living", "2025-12-15")


@pytest.mark.asyncio
async def test_qmt_living_event_sources_adj_factor_and_xdxr(tmp_path) -> None:
    """验证 Living 独立事件表 ashare.adj_factor.qmt.living 与 ashare.xdxr.qmt.living 注册、计算、停机中断与平铺覆盖落盘。"""
    import polars as pl

    assert EventSourceRegistry.get_source_class("qmt", "ashare.adj_factor.qmt.living") is QmtAdjFactorEventSource
    assert EventSourceRegistry.get_source_class("qmt", "ashare.xdxr.qmt.living") is QmtXdxrEventSource

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_stock_list_in_sector.return_value = ["sh.600000"]
    rest_mock.get_divid_factors.return_value = {
        "20240718": {"interest": 0.32, "stockBonus": 0.0, "stockGift": 0.0, "allotNum": 0.0, "allotPrice": 0.0, "gugai": 0.0, "dr": 1.05},
        "20250718": {"interest": 0.41, "stockBonus": 0.0, "stockGift": 0.0, "allotNum": 0.0, "allotPrice": 0.0, "gugai": 0.0, "dr": 1.04},
    }

    adj_src = QmtAdjFactorEventSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t"),
        rest_client=rest_mock,
    )
    adj_res = await adj_src.fetch("ashare.adj_factor.qmt.living", "2025-12-15")
    await adj_src.close()

    assert adj_res.overwrite is True
    assert adj_res.columns == list(QMT_ADJ_FACTOR_COLUMNS)
    assert len(adj_res.rows) == 2
    assert adj_res.rows[-1]["back_adj_factor"] == pytest.approx(1.05 * 1.04)

    xdxr_src = QmtXdxrEventSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t", symbols=["sh.600000"]),
        rest_client=rest_mock,
    )
    xdxr_res = await xdxr_src.fetch("ashare.xdxr.qmt.living", "2025-12-15")
    await xdxr_src.close()

    assert xdxr_res.overwrite is True
    assert xdxr_res.columns == list(QMT_XDXR_COLUMNS)
    assert len(xdxr_res.rows) == 2

    # 校验 ScheduledStorage 平铺覆盖落盘
    storage = ScheduledStorage(tmp_path)
    written = await storage.save_result("ashare.adj_factor.qmt.living", adj_res, kind="events", tz_name="Asia/Shanghai")
    assert written == 2
    pq_file = tmp_path / "ashare.adj_factor.qmt.living" / "data.parquet"
    assert pq_file.is_file()
    df_saved = pl.read_parquet(pq_file)
    assert df_saved.columns == list(QMT_ADJ_FACTOR_COLUMNS)
    assert df_saved["back_adj_factor"].to_list() == pytest.approx([1.05, 1.05 * 1.04])

    # 停机信号中断校验
    ctx = LivingContext(LivingConfig())
    ctx.reset_stop_event()
    ctx.request_stop()
    stop_src = QmtAdjFactorEventSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t", symbols=["sh.600000"]),
        context=ctx,
        rest_client=rest_mock,
    )
    with pytest.raises(InterruptedError):
        await stop_src.fetch("ashare.adj_factor.qmt.living", "2025-12-15")


# ---------------------------------------------------------------------------
# 5. LivingConfig providers.<name> 继承与内联覆写
# ---------------------------------------------------------------------------


def test_living_config_inherits_top_level_providers_into_sources(tmp_path) -> None:
    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        """
providers:
  qmt:
    url: "http://127.0.0.1:18800"
    token: "top-secret-key"
    timeout: 25

living:
  calendars:
    cn_stock:
      timezone: "Asia/Shanghai"
      update_at: null
      sources: [baostock]
      sessions: ["09:30-11:30", "13:00-15:00"]
  streams:
    - table: ashare.snapshot.living
      calendar: cn_stock
      flush:
        archive: "15:10"
      sources:
        - qmt
        - name: tencent
    - table: aindex.snapshot.living
      calendar: cn_stock
      flush:
        archive: "15:10"
      sources:
        - name: qmt
          mode: rest
          timeout: 5s
  timeseries:
    - table: ashare.kline.1d.raw.living
      calendar: cn_stock
      update_at: "15:15"
      sources:
        - qmt
  fields:
    - table: ashare.sector.qmt.living
      calendar: cn_stock
      update_at: "15:30"
      sources:
        - qmt
""",
        encoding="utf-8",
    )

    living_cfg = load_config(cfg_file).living
    s_ashare = living_cfg.get_stream("ashare.snapshot.living")
    assert s_ashare is not None
    qmt_src = s_ashare.sources[0]
    assert qmt_src.name == "qmt"
    assert qmt_src.priority == 1
    assert qmt_src.get("url") == "http://127.0.0.1:18800"
    assert qmt_src.get("token") == "top-secret-key"
    assert qmt_src.timeout_seconds == pytest.approx(25.0)

    # 内联覆写优先
    s_aindex = living_cfg.get_stream("aindex.snapshot.living")
    assert s_aindex is not None
    idx_qmt = s_aindex.sources[0]
    assert idx_qmt.get("url") == "http://127.0.0.1:18800"
    assert idx_qmt.get("token") == "top-secret-key"
    assert idx_qmt.get("mode") == "rest"
    assert idx_qmt.timeout_seconds == pytest.approx(5.0)

    # timeseries & fields 同样继承
    ts_cfg = living_cfg.get_timeseries("ashare.kline.1d.raw.living")
    assert ts_cfg is not None
    assert ts_cfg.sources[0].get("url") == "http://127.0.0.1:18800"
    assert ts_cfg.sources[0].get("token") == "top-secret-key"

    fl_cfg = living_cfg.get_field("ashare.sector.qmt.living")
    assert fl_cfg is not None
    assert fl_cfg.sources[0].get("url") == "http://127.0.0.1:18800"
    assert fl_cfg.sources[0].get("token") == "top-secret-key"


# ---------------------------------------------------------------------------
# 6. 审计回归测试：WS 重连重置通道状态、冷门缺口不重复打 REST、open 取消归还租约、心跳超时重连、name/priority 保护
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ws_reconnect_resets_stale_quote_channel_state() -> None:
    """P1-1: 重连成功后重置旧的 disconnected 状态，避免 is_healthy() 永久卡死为 False。"""
    conn1 = _FakeWsConnection(
        [
            {
                "type": "event",
                "topic": "gateway.state",
                "data": {"channel": "quote", "state": "disconnected", "reason": "gw_restart"},
            },
            ConnectionClosedError(Close(1006, "abnormal"), None),
        ]
    )
    conn2 = _FakeWsConnection(
        [
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sh.600000": _sample_stock_tick(price=11.00)}},
            },
            30.0,
        ]
    )
    conns = [conn1, conn2]

    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-reset",
        rest_client=AsyncMock(spec=AsyncQmtRestClient),
        ws_connect=lambda _u, **_kw: conns.pop(0),
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.05,
    )
    await cache.start()
    try:
        for _ in range(80):
            if cache.reconnect_count >= 1 and cache.is_healthy():
                break
            await asyncio.sleep(0.02)
        assert cache.reconnect_count >= 1
        assert cache.quote_channel_state == "unknown"
        assert cache.is_healthy() is True
    finally:
        await cache.stop()


@pytest.mark.asyncio
async def test_ws_warm_symbols_does_not_hammer_rest_for_absent_symbols() -> None:
    """P1-2: QMT 缺失的停牌/退市标的仅尝试预热一次，不在每轮 3s 轮询中重复打 REST。"""
    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {"sh.600000": _sample_stock_tick(price=10.50)}
    }
    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-warm",
        rest_client=rest_mock,
    )
    await cache.warm_symbols(["sh.600000", "sz.999999"])
    await cache.warm_symbols(["sh.600000", "sz.999999"])
    await cache.warm_symbols(["sh.600000", "sz.999999"])
    assert rest_mock.get_full_tick.await_count == 1
    assert "sh.600000" in cache.get_ticks(["sh.600000", "sz.999999"])


@pytest.mark.asyncio
async def test_ws_provider_open_cancellation_releases_hub_lease(monkeypatch: pytest.MonkeyPatch) -> None:
    """P1-3: open() 在 wait_ready 期间被取消或抛错时必须立即归还 Hub 引用，不泄露后台 WS 任务。"""
    released: List[tuple[str, str]] = []
    fake_cache = AsyncMock(spec=QmtWsTickCache)
    fake_cache.wait_ready.side_effect = asyncio.CancelledError()

    async def _fake_acquire(cls, base_url: str, token: str, **_kw: Any) -> QmtWsTickCache:
        return fake_cache

    async def _fake_release(cls, base_url: str, token: str) -> None:
        released.append((base_url, token))

    monkeypatch.setattr(QmtWsTickCacheHub, "acquire", classmethod(_fake_acquire))
    monkeypatch.setattr(QmtWsTickCacheHub, "release", classmethod(_fake_release))

    provider = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="tok-cancel", mode="ws")
    )
    with pytest.raises(asyncio.CancelledError):
        await provider.open()

    assert released == [("http://127.0.0.1:18800", "tok-cancel")]
    assert provider._opened is False
    assert provider._owns_hub_lease is False


@pytest.mark.asyncio
async def test_ws_heartbeat_pong_timeout_triggers_reconnect() -> None:
    """P1-5: 半开死链下发送 ping 后第二个空闲周期仍无 pong，主动断开并触发重连。"""
    conn1 = _FakeWsConnection([30.0])  # 永不回复 pong
    conn2 = _FakeWsConnection(
        [
            {"type": "pong", "req_id": "ping-1"},
            30.0,
        ]
    )
    conns = [conn1, conn2]

    cache = QmtWsTickCache(
        base_url="http://127.0.0.1:18800",
        token="tok-hb",
        rest_client=AsyncMock(spec=AsyncQmtRestClient),
        ws_connect=lambda _u, **_kw: conns.pop(0),
        ping_interval=0.2,
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.05,
    )
    await cache.start()
    try:
        for _ in range(80):
            if cache.reconnect_count >= 1:
                break
            await asyncio.sleep(0.03)
        assert cache.reconnect_count >= 1
        assert any(m.get("op") == "ping" for m in conn1.sent)
    finally:
        await cache.stop()


def test_living_provider_defaults_never_override_name_or_priority() -> None:
    """P2-4: providers.<name> 中即便误含 name/priority 也不得劫持源标识与顺位优先级。"""
    from cq.data.config.app import AppConfig

    cfg = AppConfig.model_validate(
        {
            "providers": {
                "qmt": {
                    "name": "evil_name",
                    "priority": 99,
                    "url": "http://127.0.0.1:18800",
                    "token": "tok-safe",
                }
            },
            "living": {
                "calendars": {
                    "cn_stock": {
                        "timezone": "Asia/Shanghai",
                        "update_at": None,
                        "sources": ["baostock"],
                        "sessions": ["09:30-11:30", "13:00-15:00"],
                    }
                },
                "streams": [
                    {
                        "table": "ashare.snapshot.living",
                        "calendar": "cn_stock",
                        "flush": {"archive": "15:05"},
                        "sources": ["sina", "qmt"],
                    }
                ],
            },
        }
    ).living
    qmt_src = cfg.streams[0].sources[1]
    assert qmt_src.name == "qmt"
    assert qmt_src.priority == 2
    assert qmt_src.get("url") == "http://127.0.0.1:18800"
    assert qmt_src.get("token") == "tok-safe"


def test_qmt_depth_preserves_all_levels_and_defaults() -> None:
    """盘口解析应原样保留全部有效档位；基类 probe_symbols 为空、默认 batch_size 为 1000。"""
    from cq.data.living.provider.qmt import _QmtBaseLivingProvider

    tick = _sample_stock_tick()
    tick["bidPrice"] = [10.49 - i * 0.01 for i in range(10)]
    tick["bidVol"] = [100 * (i + 1) for i in range(10)]
    tick["askPrice"] = [10.50 + i * 0.01 for i in range(10)]
    tick["askVol"] = [150 * (i + 1) for i in range(10)]

    frame = tick_to_ashare_frame("sh.600000", tick)
    assert len(frame.bids) == 10
    assert len(frame.asks) == 10
    assert _QmtBaseLivingProvider.probe_symbols == ()
    assert QmtAShareProvider.probe_symbols == ("sh.600000",)
    assert QmtAIndexProvider.probe_symbols == ("sh.000001",)
    assert QmtAShareProvider.default_batch_size == 1000
    assert QmtAIndexProvider.default_batch_size == 1000


@pytest.mark.asyncio
async def test_qmt_ws_warm_symbols_chunks_by_batch_size() -> None:
    """warm_symbols 超过 batch_size 时应自动分批请求 full-tick，不丢数据。"""
    batches_seen: List[List[str]] = []

    def _handler(req: Dict[str, Any]) -> _FakeResponse:
        syms = list(req["json"]["symbols"])
        batches_seen.append(syms)
        return _FakeResponse(
            200,
            {"ticks": {s: _sample_stock_tick(price=10.0 + i * 0.01) for i, s in enumerate(syms)}},
        )

    session = _FakeAsyncSession(_handler)
    rest = AsyncQmtRestClient("http://127.0.0.1:18800", token="tok", session=session)
    cache = QmtWsTickCache("http://127.0.0.1:18800", token="tok", rest_client=rest)

    symbols = [f"sh.60{i:04d}" for i in range(5)]
    updated = await cache.warm_symbols(symbols, batch_size=2)

    assert updated == 5
    assert [len(b) for b in batches_seen] == [2, 2, 1]
    assert set(cache.get_ticks(symbols).keys()) == set(symbols)


@pytest.mark.asyncio
async def test_qmt_ws_rebaseline_chunks_by_batch_size_and_keeps_warmed_set() -> None:
    """后台重连 _schedule_rebaseline 必须按 batch_size 分批请求，且不清空 _warmed_symbols 触发前台重复打 REST。"""
    batches_seen: List[List[str]] = []

    def _handler(req: Dict[str, Any]) -> _FakeResponse:
        syms = list(req["json"]["symbols"])
        batches_seen.append(syms)
        # 模拟 sh.600004 为停牌股不返回 tick
        return _FakeResponse(
            200,
            {
                "ticks": {
                    s: _sample_stock_tick(price=11.0, ts_ms=1742000005000)
                    for s in syms
                    if s != "sh.600004"
                }
            },
        )

    session = _FakeAsyncSession(_handler)
    rest = AsyncQmtRestClient("http://127.0.0.1:18800", token="tok", session=session)
    cache = QmtWsTickCache("http://127.0.0.1:18800", token="tok", rest_client=rest, batch_size=2)

    symbols = [f"sh.60{i:04d}" for i in range(5)]
    await cache.warm_symbols(symbols)
    assert [len(b) for b in batches_seen] == [2, 2, 1]
    assert "sh.600004" in cache._warmed_symbols

    batches_seen.clear()
    cache._schedule_rebaseline()
    assert cache._rebaseline_task is not None
    await cache._rebaseline_task
    assert [len(b) for b in batches_seen] == [2, 2, 1]
    assert "sh.600004" in cache._warmed_symbols

    # 前台再次 warm_symbols 不得因停牌股再次打 REST
    batches_seen.clear()
    assert await cache.warm_symbols(symbols) == 0
    assert batches_seen == []


@pytest.mark.asyncio
async def test_qmt_ws_provider_probe_bypasses_stale_cache_and_passes_batch_size() -> None:
    """WS 模式下 probe() 必须强制绕过内存旧缓存实测网关最新快照，且 fetch_quotes 透传 batch_size。"""
    calls: List[List[str]] = []
    rest_price = [10.00]

    def _handler(req: Dict[str, Any]) -> _FakeResponse:
        syms = list(req["json"]["symbols"])
        calls.append(syms)
        return _FakeResponse(
            200,
            {"ticks": {s: _sample_stock_tick(price=rest_price[0], ts_ms=1742000010000) for s in syms}},
        )

    session = _FakeAsyncSession(_handler)
    rest = AsyncQmtRestClient("http://127.0.0.1:18800", token="tok", session=session)
    cache = QmtWsTickCache("http://127.0.0.1:18800", token="tok", rest_client=rest)
    cache._connected = True
    cache._quote_channel_state = "ready"
    # 预置旧缓存
    cache._merge_ticks({"sh.600000": _sample_stock_tick(price=9.50, ts_ms=1742000000000)})

    provider = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="tok", mode="ws", batch_size=2),
        ws_cache=cache,
    )
    provider._opened = True

    # 1. probe() 必须绕过旧缓存（9.50），向网关实测拉取新价（10.88）
    rest_price[0] = 10.88
    res = await provider.probe()
    assert res.ok is True
    assert calls == [["sh.600000"]]
    assert cache.get_ticks(["sh.600000"])["sh.600000"]["lastPrice"] == pytest.approx(10.88)

    # 2. fetch_quotes 必须透传 batch_size=2 给 warm_symbols
    calls.clear()
    await provider.fetch_quotes(["sh.600001", "sh.600002", "sh.600003"])
    assert [len(c) for c in calls] == [2, 1]


@pytest.mark.asyncio
async def test_qmt_divid_event_sources_trigger_single_sentinel_download() -> None:
    """Living QmtAdjFactorEventSource/QmtXdxrEventSource 每次 fetch 前必须先触发 1 次单股哨兵 1d 下载。"""
    call_order: List[str] = []

    def _handler(req: Dict[str, Any]) -> _FakeResponse:
        url = str(req["url"])
        if url.endswith("/v1/quote/download-history"):
            call_order.append(
                f"download:{req['json']['symbol']}:{req['json']['period']}:"
                f"{req['json']['start_time']}:{req['json']['end_time']}"
            )
            return _FakeResponse(200, {"symbol": req["json"]["symbol"], "period": "1d", "done": True})
        if url.endswith("/divid-factors"):
            sym = url.split("/")[-2]
            call_order.append(f"divid:{sym}")
            return _FakeResponse(
                200,
                {
                    "factors": {
                        "1797264000000": [0.18, 0.0, 0.0, 0.0, 0.0, 0.0, 1.019543],
                    }
                },
            )
        raise AssertionError(f"Unexpected request: {req}")

    session = _FakeAsyncSession(_handler)
    rest = AsyncQmtRestClient("http://127.0.0.1:18800", token="tok", session=session)
    cfg = SourceItemConfig(
        name="qmt",
        url="http://127.0.0.1:18800",
        token="tok",
        symbols=["sh.600826", "sz.000791"],
    )

    adj_src = QmtAdjFactorEventSource(config=cfg, rest_client=rest)
    adj_res = await adj_src.fetch("ashare.adj_factor.qmt.living", "2026-12-15")
    assert adj_res.overwrite is True
    assert len(adj_res.rows) == 2
    assert call_order == [
        "download:sh.600000:1d:20261215:20261215",
        "divid:sh.600826",
        "divid:sz.000791",
    ]

    call_order.clear()
    xdxr_src = QmtXdxrEventSource(config=cfg, rest_client=rest)
    xdxr_res = await xdxr_src.fetch("ashare.xdxr.qmt.living", "2026-12-15")
    assert xdxr_res.overwrite is True
    assert len(xdxr_res.rows) == 2
    assert call_order[0] == "download:sh.600000:1d:20261215:20261215"

    # 非法 trade_date 强校验抛错，不触发全历史下载
    with pytest.raises(ValueError, match="Invalid date string"):
        await adj_src.fetch("ashare.adj_factor.qmt.living", "")
    with pytest.raises(ValueError, match="Invalid date string"):
        await adj_src.fetch("ashare.adj_factor.qmt.living", "2026/12/15")

    # AsyncQmtRestClient.download_history_data 入参空校验
    with pytest.raises(ValueError, match="symbol"):
        await rest.download_history_data("")
    with pytest.raises(ValueError, match="period"):
        await rest.download_history_data("sh.600000", period="")


@pytest.mark.asyncio
async def test_qmt_living_symbol_sources_and_provider_inheritance(tmp_path) -> None:
    """验证 Living 标的池 QMT 发现源注册、去重合并、超时透传、异常回退、生命周期与 providers.qmt 继承。"""
    assert SymbolSourceRegistry.get_class("qmt", "ashare") is QmtAShareSymbolSource
    assert SymbolSourceRegistry.get_class("qmt", "aindex") is QmtIndexSymbolSource

    sector_map = {
        QMT_ASHARE_UNIVERSE_SECTOR: ["sz.000001", "sh.600000", "sh.600000", "bj.920001", " ", None],
        QMT_AINDEX_UNIVERSE_SECTORS[0]: ["sh.000300", "sh.000001"],
        QMT_AINDEX_UNIVERSE_SECTORS[1]: ["bj.899050", "sh.000001"],
    }
    detail_map = {
        "bj.920001": {"InstrumentName": "纬达光电"},
        "sh.600000": {"InstrumentName": "浦发银行"},
        "sz.000001": {"InstrumentName": "平安银行"},
        "bj.899050": {"InstrumentName": "北证50"},
        "sh.000001": {"InstrumentName": "上证指数"},
        "sh.000300": None,  # 缺失详情时优雅留空，不阻断整体同步
    }
    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_stock_list_in_sector.side_effect = lambda sec: list(sector_map[sec])
    rest_mock.get_instrument_detail.side_effect = lambda sym: detail_map.get(sym)

    ashare_src = QmtAShareSymbolSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="tok"),
        rest_client=rest_mock,
    )
    async with ashare_src:
        ashare_syms = await ashare_src.fetch_symbols()
    assert ashare_syms == {"bj.920001": "纬达光电", "sh.600000": "浦发银行", "sz.000001": "平安银行"}
    # 外部注入 rest_client 不归属当前源，async with 退出不得关闭外部客户端
    rest_mock.close.assert_not_awaited()

    aindex_src = QmtIndexSymbolSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="tok"),
        rest_client=rest_mock,
    )
    async with aindex_src:
        aindex_syms = await aindex_src.fetch_symbols()
    assert aindex_syms == {"bj.899050": "北证50", "sh.000001": "上证指数", "sh.000300": ""}

    # 显式 timeout_seconds 必须透传至底层 AsyncQmtRestClient（SSOT）
    override_src = QmtAShareSymbolSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="tok", timeout=12),
        timeout_seconds=5.0,
    )
    assert override_src.timeout_seconds == pytest.approx(5.0)
    assert override_src._client.timeout == pytest.approx(5.0)
    await override_src.close()
    await override_src.close()  # 幂等二次 close

    # SymbolPoolService 落盘与二次 load 闭环
    cfg_file = tmp_path / "cqdata.yaml"
    cfg_file.write_text(
        f"""
providers:
  qmt:
    url: "http://127.0.0.1:18800"
    token: "sym-secret"
    timeout: 12

living:
  storage:
    dir: "{tmp_path.as_posix()}"
  calendars:
    cn_stock:
      timezone: "Asia/Shanghai"
      update_at: null
      sources: [baostock]
      sessions: ["09:30-11:30", "13:00-15:00"]
  symbols:
    cn_ashare:
      kind: "ashare"
      calendar: cn_stock
      file: "symbols_ashare.json"
      update_at: "09:15"
      sources: [qmt, sina]
    cn_aindex:
      kind: "aindex"
      calendar: cn_stock
      file: "symbols_aindex.json"
      update_at: "09:15"
      sources: [qmt, sina]
""",
        encoding="utf-8",
    )
    living_cfg = load_config(cfg_file).living
    for pool_key in ("cn_ashare", "cn_aindex"):
        sym_qmt = living_cfg.symbols[pool_key].sources[0]
        assert sym_qmt.name == "qmt"
        assert sym_qmt.get("url") == "http://127.0.0.1:18800"
        assert sym_qmt.get("token") == "sym-secret"
        assert sym_qmt.get("timeout") == 12
        built = SymbolSourceRegistry.create(sym_qmt, living_cfg.symbols[pool_key].kind)
        assert built.timeout_seconds == pytest.approx(12.0)
        assert built._client.timeout == pytest.approx(12.0)
        await built.close()

    svc = SymbolPoolService(
        living_cfg.symbols["cn_ashare"],
        pool_name="cn_ashare",
        sources=[ashare_src],
    )
    payload = await svc.sync(save=True)
    assert payload["source"] == "qmt"
    assert payload["total_symbols"] == 3
    assert svc.symbols == ["bj.920001", "sh.600000", "sz.000001"]
    assert svc.names == {"bj.920001": "纬达光电", "sh.600000": "浦发银行", "sz.000001": "平安银行"}

    svc_reloaded = SymbolPoolService(living_cfg.symbols["cn_ashare"], pool_name="cn_ashare")
    assert svc_reloaded.load() is True
    assert svc_reloaded.symbols == ["bj.920001", "sh.600000", "sz.000001"]
    assert svc_reloaded.names == {"bj.920001": "纬达光电", "sh.600000": "浦发银行", "sz.000001": "平安银行"}
    assert svc_reloaded.active_source == "qmt"

    # 多板块部分失败必须整体抛错（不返回残缺列表），由 SymbolPoolService 自动顺位回退备源
    partial_fail_rest = AsyncMock(spec=AsyncQmtRestClient)

    async def _partial_fail(sector: str) -> List[str]:
        if sector == QMT_AINDEX_UNIVERSE_SECTORS[1]:
            raise QmtChannelUnavailableError("gateway down", status_code=503)
        return ["sh.000001"]

    partial_fail_rest.get_stock_list_in_sector.side_effect = _partial_fail
    broken_qmt_idx = QmtIndexSymbolSource(
        config=SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="tok"),
        rest_client=partial_fail_rest,
    )
    with pytest.raises(QmtChannelUnavailableError):
        await broken_qmt_idx.fetch_symbols()

    backup_src = AsyncMock()
    backup_src.name = "sina"
    backup_src.fetch_symbols.return_value = {"sh.000001": "上证指数", "sh.000300": "沪深300"}
    fallback_svc = SymbolPoolService(
        living_cfg.symbols["cn_aindex"],
        pool_name="cn_aindex",
        sources=[broken_qmt_idx, backup_src],
    )
    fb_payload = await fallback_svc.sync(save=False)
    assert fb_payload["source"] == "sina"
    assert fallback_svc.symbols == ["sh.000001", "sh.000300"]


@pytest.mark.asyncio
async def test_qmt_ws_push_coalescing_isolation_and_disconnect() -> None:
    """验证 QMT WS push 模式能力声明、50ms 固定窗微批聚合、跨表标的隔离、probe 不污染推送与断线即时唤醒。"""
    from cq.data.provider.qmt_client import QmtChannelUnavailableError

    provider_ws = QmtAShareProvider(config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"))
    provider_rest = QmtAShareProvider(config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="rest"))
    assert provider_ws.delivery_mode == "push"
    assert provider_rest.delivery_mode == "poll"

    # rest 模式调用 wait_push_quotes 必须显式抛出 NotImplementedError
    with pytest.raises(NotImplementedError):
        await provider_rest.wait_push_quotes(["sh.600000"])

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": {"time": 1797318000000, "lastPrice": 10.0, "volume": 10, "amount": 1000.0},
            "sz.000001": {"time": 1797318000000, "lastPrice": 12.0, "volume": 20, "amount": 2400.0},
            "sh.000001": {"time": 1797318000000, "lastPrice": 3500.0, "volume": 100, "amount": 350000.0},
        }
    }
    cache = QmtWsTickCache(base_url="http://127.0.0.1:18800", token="t", rest_client=rest_mock)
    cache._connected = True
    cache._quote_channel_state = "ready"

    ashare = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )
    aindex = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )
    ashare._opened = True
    aindex._opened = True

    # 1) probe(force=True) 触发 warm_symbols，不得往 push 订阅里注入虚假增量更新
    probe_res = await ashare.probe()
    assert probe_res.ok is True

    # 首次 wait_push_quotes 自动建立订阅并返回全量基线
    ashare_baseline = await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=1.0, coalesce_seconds=0.04)
    assert [f.symbol for f in ashare_baseline] == ["sh.600000", "sz.000001"]
    aindex_baseline = await aindex.wait_push_quotes(["sh.000001"], timeout=1.0, coalesce_seconds=0.01)
    assert [f.symbol for f in aindex_baseline] == ["sh.000001"]

    # 后续 wait_push_quotes 进入纯增量阻塞等待
    push_task = asyncio.create_task(
        ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=1.0, coalesce_seconds=0.04)
    )
    idx_task = asyncio.create_task(
        aindex.wait_push_quotes(["sh.000001"], timeout=0.06, coalesce_seconds=0.01)
    )
    await asyncio.sleep(0.01)

    # 连续两个交易所分包在 40ms 窗口内到达，均只含股票（无指数）
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sh.600000": {"time": 1797318003000, "lastPrice": 10.2, "volume": 12, "amount": 1224.0}}},
            }
        )
    )
    await asyncio.sleep(0.015)
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sz.000001": {"time": 1797318003000, "lastPrice": 12.3, "volume": 25, "amount": 3075.0}}},
            }
        )
    )

    frames = await push_task
    assert [f.symbol for f in frames] == ["sh.600000", "sz.000001"]
    assert frames[0].price == pytest.approx(10.2)
    assert frames[1].price == pytest.approx(12.3)

    # aindex 未收到指数 Tick，应超时返回空列表，不被股票 Tick 误唤醒
    assert await idx_task == []

    # 2) 上游通道断连/不健康必须立即唤醒阻塞中的 wait_push_quotes 并抛 QmtChannelUnavailableError
    wait_err_task = asyncio.create_task(
        ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=5.0, coalesce_seconds=0.02)
    )
    await asyncio.sleep(0.01)
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "gateway.state",
                "data": {"channel": "quote", "state": "disconnected", "reason": "ipc down"},
            }
        )
    )
    with pytest.raises(QmtChannelUnavailableError, match="disconnected"):
        await asyncio.wait_for(wait_err_task, timeout=1.0)
    # 断连异常路径已清空 stale pending_symbols，重连恢复后不会吐出断线前旧标的
    cache._connected = True
    cache._quote_channel_state = "ready"
    assert await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.03, coalesce_seconds=0.0) == []

    await ashare.close()
    await aindex.close()


@pytest.mark.asyncio
async def test_qmt_ws_open_does_not_leak_cross_table_symbols() -> None:
    """验证经由真实 open() 建连共享 QmtWsTickCache 时，空档期推送不会造成 ashare/aindex 跨表串数据。"""
    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": {"time": 1797318000000, "lastPrice": 10.0, "volume": 10, "amount": 1000.0},
            "sh.000001": {"time": 1797318000000, "lastPrice": 3500.0, "volume": 100, "amount": 350000.0},
        }
    }
    cache = QmtWsTickCache(base_url="http://127.0.0.1:18800", token="t", rest_client=rest_mock)
    cache._connected = True
    cache._quote_channel_state = "ready"

    async def _noop_start() -> None:
        return None

    cache.start = _noop_start  # type: ignore[method-assign]

    ashare = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )
    aindex = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )

    await ashare.open()
    await aindex.open()
    # open() 阶段未绑定表级标的集合前，不注册全市场订阅
    assert ashare._ws_sub is None
    assert aindex._ws_sub is None

    # 模拟 open() 后、首轮 wait_push_quotes 前收到混合推送
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {
                    "ticks": {
                        "sh.600000": {"time": 1797318001000, "lastPrice": 10.1, "volume": 11, "amount": 1111.0},
                        "sh.000001": {"time": 1797318001000, "lastPrice": 3501.0, "volume": 101, "amount": 353601.0},
                    }
                },
            }
        )
    )

    # 首次 wait_push_quotes 仅订阅自身标的并返回自身基线，不得把之前混发的跨表标的带入
    idx_baseline = await aindex.wait_push_quotes(["sh.000001"], timeout=0.2, coalesce_seconds=0.01)
    assert [f.symbol for f in idx_baseline] == ["sh.000001"]

    idx_wait = asyncio.create_task(
        aindex.wait_push_quotes(["sh.000001"], timeout=0.2, coalesce_seconds=0.01)
    )
    await asyncio.sleep(0.01)
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {
                    "ticks": {
                        "sh.600000": {"time": 1797318003000, "lastPrice": 10.2, "volume": 12, "amount": 1224.0},
                        "sh.000001": {"time": 1797318003000, "lastPrice": 3502.0, "volume": 102, "amount": 357204.0},
                    }
                },
            }
        )
    )
    idx_frames = await idx_wait
    assert [f.symbol for f in idx_frames] == ["sh.000001"]

    # update_subscription_symbols 收缩标的集合时同步裁剪 pending_symbols
    sub = cache.subscribe_updates(None)
    cache._notify_tick_updates(["sh.600000", "sh.000001"])
    cache.update_subscription_symbols(sub, ["sh.000001"])
    assert sub.pending_symbols == {"sh.000001"}
    cache.unsubscribe_updates(sub)

    await ashare.close()
    await aindex.close()


@pytest.mark.asyncio
async def test_qmt_ws_fetch_quotes_eliminates_cold_start_gap_and_rebaseline_notifies_push() -> None:
    """验证 fetch_quotes 提前注册订阅消除冷启动丢包与残留重复，且重连 _schedule_rebaseline 主动通知 push 订阅者。"""
    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": {"time": 1797318000000, "lastPrice": 10.0, "volume": 10, "amount": 1000.0},
            "sz.000001": {"time": 1797318000000, "lastPrice": 12.0, "volume": 20, "amount": 2400.0},
        }
    }
    cache = QmtWsTickCache(base_url="http://127.0.0.1:18800", token="t", rest_client=rest_mock)
    cache._connected = True
    cache._quote_channel_state = "ready"

    ashare = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )
    ashare._opened = True

    # 1) 冷启动 fetch_quotes 返回全量基线并已完成订阅注册、清空已覆盖的 pending_symbols
    baseline = await ashare.fetch_quotes(["sh.600000", "sz.000001"])
    assert [f.symbol for f in baseline] == ["sh.600000", "sz.000001"]
    assert ashare._ws_sub is not None
    assert ashare._ws_sub.pending_symbols == set()

    # 2) fetch_quotes 结束到首次 wait_push_quotes 之前的空档期到达 Tick，不得丢失
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sh.600000": {"time": 1797318001000, "lastPrice": 10.15, "volume": 15, "amount": 1522.5}}},
            }
        )
    )
    delta = await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.5, coalesce_seconds=0.0)
    assert [f.symbol for f in delta] == ["sh.600000"]
    assert delta[0].price == pytest.approx(10.15)

    # 3) 午休/休市后再次 fetch_quotes 必须清空此前残留的 pending_symbols，防止重复投递
    cache._handle_message(
        json.dumps(
            {
                "type": "event",
                "topic": "quote.tick",
                "data": {"ticks": {"sz.000001": {"time": 1797318002000, "lastPrice": 12.25, "volume": 25, "amount": 3062.5}}},
            }
        )
    )
    assert "sz.000001" in ashare._ws_sub.pending_symbols
    reopen_baseline = await ashare.fetch_quotes(["sh.600000", "sz.000001"])
    assert len(reopen_baseline) == 2
    assert await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.03, coalesce_seconds=0.0) == []

    # 4) 后台重连 _schedule_rebaseline 补齐冷门股最新快照时，必须通知 push 订阅者
    rest_mock.get_full_tick.return_value = {
        "ticks": {
            "sh.600000": {"time": 1797318005000, "lastPrice": 10.50, "volume": 30, "amount": 3150.0},
            "sz.000001": {"time": 1797318005000, "lastPrice": 12.50, "volume": 40, "amount": 5000.0},
        }
    }
    cache._schedule_rebaseline()
    assert cache._rebaseline_task is not None
    await cache._rebaseline_task
    rebased = await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.5, coalesce_seconds=0.0)
    assert [f.symbol for f in rebased] == ["sh.600000", "sz.000001"]
    assert rebased[1].price == pytest.approx(12.50)

    await ashare.close()


@pytest.mark.asyncio
async def test_qmt_ws_wait_push_retries_baseline_after_warm_failure_and_on_symbol_change() -> None:
    """验证首次 wait_push_quotes 预热失败后重试仍补齐全量基线，且标的池动态变更时重建基线。"""
    call_cnt = [0]

    async def _flaky_full_tick(symbols: List[str]) -> Dict[str, Any]:
        call_cnt[0] += 1
        if call_cnt[0] == 1:
            raise TimeoutError("transient rest full-tick timeout")
        return {
            "ticks": {
                s: {"time": 1797318000000 + call_cnt[0] * 1000, "lastPrice": 10.0 + call_cnt[0], "volume": 10, "amount": 1000.0}
                for s in symbols
            }
        }

    rest_mock = AsyncMock(spec=AsyncQmtRestClient)
    rest_mock.get_full_tick.side_effect = _flaky_full_tick
    cache = QmtWsTickCache(base_url="http://127.0.0.1:18800", token="t", rest_client=rest_mock)
    cache._connected = True
    cache._quote_channel_state = "ready"

    ashare = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="ws"),
        ws_cache=cache,
    )
    ashare._opened = True

    # 1) 首次预热失败抛错：_ws_baseline_ready 必须保持 False
    with pytest.raises(TimeoutError, match="transient rest"):
        await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.5, coalesce_seconds=0.0)
    assert ashare._ws_baseline_ready is False

    # 2) 重试 wait_push_quotes 必须补齐并返回完整 2 只标的基线，绝不可跳过直接阻塞等增量
    baseline = await ashare.wait_push_quotes(["sh.600000", "sz.000001"], timeout=0.5, coalesce_seconds=0.0)
    assert [f.symbol for f in baseline] == ["sh.600000", "sz.000001"]
    assert ashare._ws_baseline_ready is True

    # 3) 标的池动态新增标的：必须触发新基线返回全部 3 只标的
    expanded = await ashare.wait_push_quotes(
        ["sh.600000", "sz.000001", "sh.600036"], timeout=0.5, coalesce_seconds=0.0
    )
    assert [f.symbol for f in expanded] == ["sh.600000", "sz.000001", "sh.600036"]
    assert ashare._ws_baseline_ready is True

    # 4) 阻塞中的 wait_updates 必须能被 cache.stop() 即时唤醒并抛 QmtChannelUnavailableError
    from cq.data.provider.qmt_client import QmtChannelUnavailableError

    wait_stop_task = asyncio.create_task(
        ashare.wait_push_quotes(["sh.600000", "sz.000001", "sh.600036"], timeout=5.0, coalesce_seconds=0.0)
    )
    await asyncio.sleep(0.01)
    await cache.stop()
    with pytest.raises(QmtChannelUnavailableError):
        await asyncio.wait_for(wait_stop_task, timeout=1.0)

    await ashare.close()
    assert ashare._ws_baseline_ready is False


@pytest.mark.asyncio
async def test_async_qmt_rest_client_unified_retry_policy(monkeypatch):
    """验证 AsyncQmtRestClient 分级重试内核：默认 1 零重试、批量源默认 3、4xx 与 clear-cache 503 不重试。"""
    from unittest.mock import AsyncMock, MagicMock
    from cq.data.living.events.qmt import QmtAdjFactorEventSource, QmtXdxrEventSource
    from cq.data.living.fields.qmt import QmtSectorFieldSource
    from cq.data.living.timeseries.qmt import QmtDailyKlineSource
    from cq.data.provider.qmt_client import (
        DEFAULT_QMT_MAX_RETRIES,
        QmtAuthError,
        QmtChannelUnavailableError,
        QmtGatewayError,
        QmtTimeoutError,
        QmtTransportError,
    )

    # 1) 非法 max_retries 校验与同步端一致
    for bad in (0, -1, True, 1.5, "abc"):
        with pytest.raises(ValueError, match="max_retries"):
            AsyncQmtRestClient(url="http://127.0.0.1:18800", token="t", max_retries=bad)  # type: ignore[arg-type]

    # 2) 默认 max_retries=1 零重试（streams / probe 语义，含 QmtAShareProvider mode="rest" 自建客户端）
    assert AsyncQmtRestClient(url="http://127.0.0.1:18800", token="t").max_retries == 1
    rest_provider = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url="http://127.0.0.1:18800", token="t", mode="rest")
    )
    await rest_provider.open()
    assert rest_provider._rest_client is not None
    assert rest_provider._rest_client.max_retries == 1
    await rest_provider.close()

    # 3) 批量/逐股 RPC 源统一使用 DEFAULT_QMT_MAX_RETRIES
    cfg = SourceItemConfig(name="qmt", url="http://127.0.0.1:18800", token="t")
    for cls in (
        QmtAShareSymbolSource,
        QmtIndexSymbolSource,
        QmtAdjFactorEventSource,
        QmtXdxrEventSource,
        QmtSectorFieldSource,
        QmtDailyKlineSource,
    ):
        src = cls(config=cfg)
        assert src._client.max_retries == DEFAULT_QMT_MAX_RETRIES
        await src.close()

    # 4) 跳过 tenacity 休眠，实测重试与不重试边界
    import cq.data.provider.qmt_client as qmt_mod

    monkeypatch.setattr(qmt_mod, "wait_exponential", lambda **kw: (lambda retry_state: 0.0))

    def _resp(status_code: int, payload: Dict[str, Any]) -> MagicMock:
        r = MagicMock()
        r.status_code = status_code
        r.json.return_value = payload
        r.text = str(payload)
        return r

    # 瞬时超时 + 503 恢复成功
    calls = {"n": 0}
    session = AsyncMock()

    async def _flaky_ok(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("transient timeout")
        if calls["n"] == 2:
            return _resp(503, {"error": "busy"})
        return _resp(200, {"status": "ok"})

    session.request.side_effect = _flaky_ok
    async with AsyncQmtRestClient(
        url="http://127.0.0.1:18800",
        token="t",
        max_retries=3,
        session=session,
    ) as client:
        assert await client.status() == {"status": "ok"}
        assert calls["n"] == 3

        # 502 + QmtTransportError 重试恢复
        session.request.side_effect = [
            _resp(502, {"error": "bad gateway"}),
            ConnectionResetError("reset by peer"),
            _resp(200, {"status": "recovered"}),
        ]
        assert await client.status() == {"status": "recovered"}
        assert session.request.call_count == 6

        # 504 属瞬时网关超时，验证映射并重试
        session.request.side_effect = [
            _resp(504, {"error": "gateway timeout"}),
            _resp(200, {"status": "ok504"}),
        ]
        assert await client.status() == {"status": "ok504"}
        assert session.request.call_count == 8

        # 鉴权 401 与业务 400 绝不重试
        session.request.side_effect = [_resp(401, {"error": "unauthorized"})]
        with pytest.raises(QmtAuthError):
            await client.status()
        assert session.request.call_count == 9

        session.request.side_effect = [_resp(400, {"error": "bad request"})]
        with pytest.raises(QmtGatewayError):
            await client.status()
        assert session.request.call_count == 10

        # clear_cache 遇 503 强制不重试
        session.request.side_effect = [_resp(503, {"error": "no datadir"})]
        with pytest.raises(QmtChannelUnavailableError):
            await client.clear_cache(["sh.600000"], period="tick")
        assert session.request.call_count == 11

    # 5) max_retries=1 时首次超时立即抛出，不触发重试
    once_session = AsyncMock()
    once_session.request.side_effect = [TimeoutError("boom")]
    async with AsyncQmtRestClient(
        url="http://127.0.0.1:18800",
        token="t",
        max_retries=1,
        session=once_session,
    ) as once_client:
        with pytest.raises(QmtTimeoutError):
            await once_client.status()
    assert once_session.request.call_count == 1
