"""Living QMT 端到端集成测试：本地真实 FastAPI + WebSocket Mock Gateway 联调。"""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

import polars as pl
import pytest
import uvicorn
import websockets
from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect

from cq.data.living.cache import SnapshotCache
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.config.app import AppConfig
from cq.data.config.living import (
    CalendarConfig,
    FallbackConfig,
    FieldConfig,
    FlushConfig,
    LivingConfig,
    ProviderConfig,
    ServerConfig,
    SourceItemConfig,
    StorageConfig,
    StreamConfig,
    TimeseriesConfig,
)
from cq.data.living.context import LivingContext
from cq.data.living.fields import FieldSourceRegistry
from cq.data.living.model import AShareSnapshotFrame
from cq.data.living.provider import BaseQuoteProvider, ProbeResult, QmtAIndexProvider, QmtAShareProvider
from cq.data.living.runtime import LivingRuntime
from cq.data.living.scheduled_runner import ScheduledTableRunner
from cq.data.living.server import LivingWSServer
from cq.data.living.storage import ScheduledStorage, StreamStorage
from cq.data.living.timeseries import TimeseriesSourceRegistry

MOCK_TOKEN = "e2e-quote-secret"
MOCK_TS_MS = 1765763400000  # 2025-12-15 09:50:00+08:00


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _build_mock_gateway_app(ws_connections_counter: List[int]) -> FastAPI:
    app = FastAPI()

    def _check_auth(authorization: str | None) -> None:
        if authorization != f"Bearer {MOCK_TOKEN}":
            raise HTTPException(status_code=401, detail="Unauthorized")

    @app.get("/health")
    async def health() -> Dict[str, Any]:
        return {"status": "ok"}

    @app.post("/v1/quote/full-tick")
    async def full_tick(body: Dict[str, Any], authorization: str | None = Header(default=None)) -> Dict[str, Any]:
        _check_auth(authorization)
        symbols = body.get("symbols") or []
        ticks: Dict[str, Any] = {}
        for sym in symbols:
            if sym == "sh.600000":
                ticks[sym] = {
                    "time": MOCK_TS_MS,
                    "lastPrice": 10.50,
                    "open": 10.20,
                    "high": 10.70,
                    "low": 10.10,
                    "lastClose": 10.00,
                    "volume": 50000.0,
                    "amount": 52500000.0,
                    "bidPrice": [10.49, 10.48, 10.47, 10.46, 10.45],
                    "bidVol": [100, 200, 300, 400, 500],
                    "askPrice": [10.50, 10.51, 10.52, 10.53, 10.54],
                    "askVol": [110, 210, 310, 410, 510],
                }
            elif sym == "sz.000001":
                ticks[sym] = {
                    "time": MOCK_TS_MS,
                    "lastPrice": 12.80,
                    "open": 12.60,
                    "high": 12.90,
                    "low": 12.50,
                    "lastClose": 12.55,
                    "volume": 32000.0,
                    "amount": 40960000.0,
                    "bidPrice": [12.79, 12.78, 12.77, 12.76, 12.75],
                    "bidVol": [80, 90, 100, 110, 120],
                    "askPrice": [12.80, 12.81, 12.82, 12.83, 12.84],
                    "askVol": [85, 95, 105, 115, 125],
                }
            elif sym == "sh.000001":
                ticks[sym] = {
                    "time": MOCK_TS_MS,
                    "lastPrice": 3410.25,
                    "open": 3400.0,
                    "high": 3420.0,
                    "low": 3395.0,
                    "lastClose": 3398.0,
                    "volume": 300000000.0,
                    "amount": 410000000000.0,
                }
        return {"ticks": ticks, "timestamp": MOCK_TS_MS}

    @app.get("/v1/quote/sectors")
    async def sectors(authorization: str | None = Header(default=None)) -> Dict[str, Any]:
        _check_auth(authorization)
        return {
            "sectors": {
                "我的/自选股": "自选股",
                "行业/申万一级/银行": "银行",
                "概念/人工智能": "人工智能",
            }
        }

    @app.get("/v1/quote/sectors/{sector_name}/stocks")
    async def sector_stocks(
        sector_name: str,
        authorization: str | None = Header(default=None),
    ) -> Dict[str, Any]:
        _check_auth(authorization)
        mapping = {
            "沪深京A股": ["sh.600000", "sz.000001"],
            "银行": ["sh.600000", "sz.000001"],
            "人工智能": ["sh.600000"],
        }
        return {"symbols": mapping.get(sector_name, [])}

    @app.websocket("/v1/ws")
    async def ws_endpoint(websocket: WebSocket) -> None:
        auth = websocket.headers.get("authorization")
        if auth != f"Bearer {MOCK_TOKEN}":
            await websocket.close(code=4401)
            return
        await websocket.accept()
        ws_connections_counter.append(1)
        try:
            subscribed = set()
            while True:
                msg = await websocket.receive_json()
                op = msg.get("op")
                if op == "subscribe":
                    topic = msg.get("topic")
                    subscribed.add(topic)
                    await websocket.send_json({"type": "ack", "req_id": msg.get("req_id"), "topic": topic})
                    if topic == "quote.tick":
                        await websocket.send_json(
                            {
                                "type": "event",
                                "topic": "quote.tick",
                                "ts": MOCK_TS_MS + 3000,
                                "data": {
                                    "ticks": {
                                        "sh.600000": {
                                            "time": MOCK_TS_MS + 3000,
                                            "lastPrice": 10.68,
                                            "open": 10.20,
                                            "high": 10.72,
                                            "low": 10.10,
                                            "lastClose": 10.00,
                                            "volume": 51200.0,
                                            "amount": 54681600.0,
                                            "bidPrice": [10.67, 10.66, 10.65, 10.64, 10.63],
                                            "bidVol": [200, 200, 300, 400, 500],
                                            "askPrice": [10.68, 10.69, 10.70, 10.71, 10.72],
                                            "askVol": [180, 210, 310, 410, 510],
                                        },
                                        "sh.000001": {
                                            "time": MOCK_TS_MS + 3000,
                                            "lastPrice": 3418.90,
                                            "open": 3400.0,
                                            "high": 3422.0,
                                            "low": 3395.0,
                                            "lastClose": 3398.0,
                                            "volume": 310000000.0,
                                            "amount": 420000000000.0,
                                        },
                                    }
                                },
                            }
                        )
                elif op == "ping":
                    await websocket.send_json({"type": "pong", "req_id": msg.get("req_id")})
        except WebSocketDisconnect:
            return

    return app


@pytest.fixture()
def mock_qmt_gateway():
    port = _free_port()
    ws_counter: List[int] = []
    app = _build_mock_gateway_app(ws_counter)
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", ws="websockets-sansio")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    deadline = time.monotonic() + 5.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    assert server.started, "Mock QMT gateway failed to start"

    yield f"http://127.0.0.1:{port}", ws_counter

    server.should_exit = True
    thread.join(timeout=5.0)


@pytest.mark.asyncio
async def test_living_qmt_ws_shared_stream_and_scheduled_tables_e2e(mock_qmt_gateway, tmp_path) -> None:
    base_url, ws_counter = mock_qmt_gateway

    # 1. AShare + AIndex 共享单条真实 WS 连接，且冷门股 sz.000001 通过 REST full-tick 自动预热
    p_ashare = QmtAShareProvider(
        config=ProviderConfig(name="qmt", url=base_url, token=MOCK_TOKEN, mode="ws", timeout=5.0)
    )
    p_aindex = QmtAIndexProvider(
        config=ProviderConfig(name="qmt", url=base_url, token=MOCK_TOKEN, mode="ws", timeout=5.0)
    )

    async with p_ashare, p_aindex:
        # 等待 WS 推送帧落入共享缓存
        for _ in range(50):
            frames = await p_ashare.fetch_quotes(["sh.600000", "sz.000001"])
            by_sym = {f.symbol: f for f in frames}
            if by_sym.get("sh.600000") and by_sym["sh.600000"].price == pytest.approx(10.68):
                break
            await asyncio.sleep(0.05)

        assert len(ws_counter) == 1  # 两条流严格复用同一条 WS 长连接
        assert by_sym["sh.600000"].price == pytest.approx(10.68)  # 来自 WS 推送
        assert by_sym["sh.600000"].volume == pytest.approx(5120000.0)
        assert by_sym["sh.600000"].bids[0] == (10.67, 20000.0)
        assert by_sym["sz.000001"].price == pytest.approx(12.80)  # 来自 REST 冷门股预热
        assert by_sym["sz.000001"].volume == pytest.approx(3200000.0)

        idx_frames = await p_aindex.fetch_quotes(["sh.000001"])
        assert len(idx_frames) == 1
        assert idx_frames[0].price == pytest.approx(3418.90)
        assert idx_frames[0].volume == pytest.approx(31000000000.0)

    # 2. ScheduledTableRunner 端到端执行 ashare.kline.1d.raw.living (timeseries) 与 ashare.sector.qmt.living (fields) 落盘
    cal_cfg = CalendarConfig(
        timezone="Asia/Shanghai",
        file=str(tmp_path / "cal.json"),
        update_at=None,
        sources=["baostock"],
        sessions=["09:30-11:30", "13:00-15:00"],
    )
    living_cfg = AppConfig(
        providers={"qmt": {"url": base_url, "token": MOCK_TOKEN, "timeout": 5.0}},
        living=LivingConfig(
            calendars={"cn_stock": cal_cfg},
            timeseries=[
                TimeseriesConfig(
                    table="ashare.kline.1d.raw.living",
                    calendar="cn_stock",
                    update_at="15:15",
                    sources=["qmt"],
                )
            ],
            fields=[
                FieldConfig(
                    table="ashare.sector.qmt.living",
                    calendar="cn_stock",
                    update_at="15:30",
                    sources=["qmt"],
                )
            ],
        ),
    ).living

    storage_dir = tmp_path / "living_data"
    cache = SnapshotCache()
    ctx = LivingContext(living_cfg, cache=cache, storage_dir=str(storage_dir))
    cal_svc = TradeCalendarService(config=cal_cfg, market="cn_stock")
    storage = ScheduledStorage(
        str(storage_dir),
        table_attrs={"ashare.kline.1d.raw.living": {"freq": "1d"}},
    )

    ts_runner = ScheduledTableRunner(
        config=living_cfg.timeseries[0],
        kind="timeseries",
        calendar=cal_svc,
        source_factory=TimeseriesSourceRegistry.create,
        context=ctx,
        storage=storage,
        tz_name="Asia/Shanghai",
    )
    fl_runner = ScheduledTableRunner(
        config=living_cfg.fields[0],
        kind="fields",
        calendar=cal_svc,
        source_factory=FieldSourceRegistry.create,
        context=ctx,
        storage=storage,
        tz_name="Asia/Shanghai",
    )

    fixed_now = datetime(2025, 12, 15, 15, 35, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
    try:
        assert await ts_runner.poll_once(now=fixed_now) is True
        assert await fl_runner.poll_once(now=fixed_now) is True

        # 校验 timeseries Parquet 落盘
        kline_files = list((storage_dir / "ashare.kline.1d.raw.living").rglob("*.parquet"))
        assert len(kline_files) >= 1
        kline_df = pl.read_parquet(kline_files[0])
        assert set(kline_df["symbol"].to_list()) == {"sh.600000", "sz.000001"}
        vol_by_sym = dict(zip(kline_df["symbol"].to_list(), kline_df["volume"].to_list()))
        assert vol_by_sym["sh.600000"] == pytest.approx(5000000.0)
        assert vol_by_sym["sz.000001"] == pytest.approx(3200000.0)

        # 校验 fields Parquet 落盘（已排除 个人板块 "我的/自选股"）
        sector_file = storage_dir / "ashare.sector.qmt.living" / "data.parquet"
        assert sector_file.exists()
        sector_df = pl.read_parquet(sector_file)
        assert sector_df.columns == ["sector_path", "sector_name", "symbol"]
        assert set(sector_df["sector_path"].to_list()) == {"行业/申万一级/银行", "概念/人工智能"}
        assert len(sector_df) == 3
    finally:
        await ts_runner.close()
        await fl_runner.close()


class _MockGatewayController:
    """跨线程控制本地真实 FastAPI Mock QMT Gateway（动态推送 Tick、修改 REST 价格与触发 1008 断连）。"""

    def __init__(self) -> None:
        self.ws_connections: int = 0
        self.full_tick_calls: int = 0
        self.reject_ws: bool = False
        self.ticks: Dict[str, Dict[str, Any]] = {
            "sh.600000": {
                "time": MOCK_TS_MS,
                "lastPrice": 10.50,
                "open": 10.20,
                "high": 10.70,
                "low": 10.10,
                "lastClose": 10.00,
                "volume": 50000.0,
                "amount": 52500000.0,
                "bidPrice": [10.49, 10.48, 10.47, 10.46, 10.45],
                "bidVol": [100, 200, 300, 400, 500],
                "askPrice": [10.50, 10.51, 10.52, 10.53, 10.54],
                "askVol": [110, 210, 310, 410, 510],
            },
            "sz.000001": {
                "time": MOCK_TS_MS,
                "lastPrice": 12.80,
                "open": 12.60,
                "high": 12.90,
                "low": 12.50,
                "lastClose": 12.55,
                "volume": 32000.0,
                "amount": 40960000.0,
                "bidPrice": [12.79, 12.78, 12.77, 12.76, 12.75],
                "bidVol": [80, 90, 100, 110, 120],
                "askPrice": [12.80, 12.81, 12.82, 12.83, 12.84],
                "askVol": [85, 95, 105, 115, 125],
            },
            "sh.000001": {
                "time": MOCK_TS_MS,
                "lastPrice": 3410.25,
                "open": 3400.0,
                "high": 3420.0,
                "low": 3395.0,
                "lastClose": 3398.0,
                "volume": 300000000.0,
                "amount": 410000000000.0,
            },
        }
        self._lock = threading.Lock()
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        self._active_ws: Optional[WebSocket] = None

    def register_ws(self, loop: asyncio.AbstractEventLoop, ws: WebSocket) -> None:
        with self._lock:
            self._ws_loop = loop
            self._active_ws = ws

    def unregister_ws(self, ws: WebSocket) -> None:
        with self._lock:
            if self._active_ws is ws:
                self._active_ws = None

    def push_ticks(self, ticks: Dict[str, Dict[str, Any]], ts: int) -> None:
        for sym, tick in ticks.items():
            self.ticks[sym] = dict(tick)
        with self._lock:
            loop, ws = self._ws_loop, self._active_ws
        assert loop is not None and ws is not None, "No active WS connection to push ticks"
        fut = asyncio.run_coroutine_threadsafe(
            ws.send_json({"type": "event", "topic": "quote.tick", "ts": ts, "data": {"ticks": ticks}}),
            loop,
        )
        fut.result(timeout=3.0)

    def close_ws(self, code: int = 1008, reason: str = "slow consumer") -> None:
        with self._lock:
            loop, ws = self._ws_loop, self._active_ws
        assert loop is not None and ws is not None, "No active WS connection to close"
        fut = asyncio.run_coroutine_threadsafe(ws.close(code=code, reason=reason), loop)
        fut.result(timeout=3.0)


@pytest.fixture()
def controllable_qmt_gateway():
    controller = _MockGatewayController()
    app = FastAPI()

    def _check_auth(authorization: str | None) -> None:
        if authorization != f"Bearer {MOCK_TOKEN}":
            raise HTTPException(status_code=401, detail="Unauthorized")

    @app.post("/v1/quote/full-tick")
    async def full_tick(body: Dict[str, Any], authorization: str | None = Header(default=None)) -> Dict[str, Any]:
        _check_auth(authorization)
        controller.full_tick_calls += 1
        symbols = body.get("symbols") or []
        ticks = {sym: dict(controller.ticks[sym]) for sym in symbols if sym in controller.ticks}
        return {"ticks": ticks, "timestamp": MOCK_TS_MS}

    @app.websocket("/v1/ws")
    async def ws_endpoint(websocket: WebSocket) -> None:
        if websocket.headers.get("authorization") != f"Bearer {MOCK_TOKEN}":
            await websocket.close(code=4401)
            return
        if controller.reject_ws:
            await websocket.close(code=1013, reason="gateway unavailable")
            return
        await websocket.accept()
        controller.ws_connections += 1
        controller.register_ws(asyncio.get_running_loop(), websocket)
        try:
            while True:
                msg = await websocket.receive_json()
                op = msg.get("op")
                if op == "subscribe":
                    await websocket.send_json(
                        {"type": "ack", "req_id": msg.get("req_id"), "topic": msg.get("topic")}
                    )
                elif op == "ping":
                    await websocket.send_json({"type": "pong", "req_id": msg.get("req_id")})
        except WebSocketDisconnect:
            return
        finally:
            controller.unregister_ws(websocket)

    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", ws="websockets-sansio")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5.0
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    assert server.started, "Controllable Mock QMT gateway failed to start"

    yield f"http://127.0.0.1:{port}", controller

    server.should_exit = True
    thread.join(timeout=5.0)


class _AlwaysInSessionCalendar:
    async def ensure_ready(self, *, save: bool = True) -> bool:
        return True

    def is_in_session(self, dt: Optional[datetime] = None) -> bool:
        return True

    def seconds_until_next_session(self, dt: Optional[datetime] = None, max_sleep: float = 60.0) -> float:
        return 0.05

    def get_status(self) -> Dict[str, Any]:
        return {"ready": True, "in_session": True}


def _write_e2e_calendar(path) -> None:
    path.write_text(
        json.dumps(
            {
                "market": "cn_stock",
                "source": "mock",
                "updated_at": "2025-12-15T08:00:00+08:00",
                "days": ["2025-12-15"],
            }
        ),
        encoding="utf-8",
    )


@pytest.mark.asyncio
async def test_living_qmt_ws_push_full_chain_e2e(controllable_qmt_gateway, tmp_path) -> None:
    """链路 1：真实 Mock QMT Gateway -> 共享 WS Push -> LivingRuntime -> LivingWSServer -> 真实客户端增量推流与归档。"""
    base_url, ctrl = controllable_qmt_gateway
    cal_file = tmp_path / "cal.json"
    _write_e2e_calendar(cal_file)
    storage_dir = tmp_path / "living_data"

    cfg = AppConfig(
        providers={"qmt": {"url": base_url, "token": MOCK_TOKEN, "mode": "ws", "timeout": 5.0}},
        living=LivingConfig(
            storage=StorageConfig(enabled=True, dir=str(storage_dir)),
            server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
            calendars={
                "cn_stock": CalendarConfig(
                    sources=[SourceItemConfig(name="szse")],
                    sessions=["09:30-11:30", "13:00-15:00"],
                    timezone="Asia/Shanghai",
                    file=str(cal_file),
                    update_at=None,
                )
            },
            streams=[
                StreamConfig(
                    table="ashare.snapshot.living",
                    calendar="cn_stock",
                    # 故意设置超大 interval，验证 push 模式完全不受 interval 阻塞
                    interval="60s",
                    push_window="20ms",
                    close_delay="0s",
                    flush=FlushConfig(chunk="10m", archive="15:05"),
                    sources=[ProviderConfig(name="qmt", priority=1)],
                ),
                StreamConfig(
                    table="aindex.snapshot.living",
                    calendar="cn_stock",
                    interval="60s",
                    push_window="20ms",
                    close_delay="0s",
                    flush=FlushConfig(chunk="10m", archive="15:05"),
                    sources=[ProviderConfig(name="qmt", priority=1)],
                ),
            ],
        ),
    ).living

    rt = LivingRuntime(
        cfg,
        calendar_factory=lambda *_: _AlwaysInSessionCalendar(),  # type: ignore[arg-type]
        symbols_override={
            "ashare.snapshot.living": ["sh.600000", "sz.000001"],
            "aindex.snapshot.living": ["sh.000001"],
        },
    )
    ws_server = LivingWSServer(rt, cfg.server, manage_runtime=True)
    await ws_server.start()
    try:
        # 1) 等待两条 push 流完成冷启动全量基线（不得等 60s）
        for _ in range(80):
            s_cnt = rt.cache.get_table_meta("ashare.snapshot.living")[0]
            i_cnt = rt.cache.get_table_meta("aindex.snapshot.living")[0]
            if s_cnt == 2 and i_cnt == 1:
                break
            await asyncio.sleep(0.02)
        assert rt.cache.get_table_meta("ashare.snapshot.living")[0] == 2
        assert rt.cache.get_table_meta("aindex.snapshot.living")[0] == 1
        assert ctrl.ws_connections == 1  # 双表严格共享 1 条真实 WS 连接

        async with (
            websockets.connect(ws_server.ws_url) as ws_all,
            websockets.connect(ws_server.ws_url) as ws_watch,
        ):
            # 2) 订阅立即收到全量基线首帧（含冷门股 sz.000001 REST 预热）
            await ws_all.send(
                json.dumps({"op": "subscribe", "req_id": "sub-all", "tables": ["ashare.snapshot.living", "aindex.snapshot.living"]})
            )
            await ws_watch.send(
                json.dumps(
                    {"op": "subscribe", "req_id": "sub-watch", "tables": ["ashare.snapshot.living"], "symbols": ["sz.000001"]}
                )
            )

            assert json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))["type"] == "ack"
            b1 = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            b2 = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            baselines = {b1["table"]: b1, b2["table"]: b2}
            assert baselines["ashare.snapshot.living"]["count"] == 2
            assert baselines["aindex.snapshot.living"]["count"] == 1

            assert json.loads(await asyncio.wait_for(ws_watch.recv(), timeout=2.0))["type"] == "ack"
            watch_base = json.loads(await asyncio.wait_for(ws_watch.recv(), timeout=2.0))
            assert watch_base["count"] == 1
            assert watch_base["data"][0][0] == "sz.000001"

            # 3) Mock Gateway 推单股 sh.600000 更新 -> ws_all 只收 1 条增量、ws_watch 静默、aindex 不串帧
            ctrl.push_ticks(
                {
                    "sh.600000": {
                        **ctrl.ticks["sh.600000"],
                        "time": MOCK_TS_MS + 3000,
                        "lastPrice": 10.88,
                        "volume": 55000.0,
                        "amount": 59840000.0,
                    }
                },
                ts=MOCK_TS_MS + 3000,
            )
            delta_stock = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert delta_stock["table"] == "ashare.snapshot.living"
            assert delta_stock["count"] == 1
            assert delta_stock["data"][0][0] == "sh.600000"
            assert delta_stock["data"][0][3] == pytest.approx(10.88)
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(ws_watch.recv(), timeout=0.08)

            # 4) Mock Gateway 推指数 sh.000001 更新 -> 仅触发 aindex.snapshot.living 增量
            ctrl.push_ticks(
                {
                    "sh.000001": {
                        **ctrl.ticks["sh.000001"],
                        "time": MOCK_TS_MS + 6000,
                        "lastPrice": 3425.50,
                    }
                },
                ts=MOCK_TS_MS + 6000,
            )
            delta_idx = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert delta_idx["table"] == "aindex.snapshot.living"
            assert delta_idx["count"] == 1
            assert delta_idx["data"][0][0] == "sh.000001"
            assert delta_idx["data"][0][3] == pytest.approx(3425.50)

            # 5) Pull 点查 (op="snapshot") 返回完整 2 条最新截面；health 显示 delivery_mode="push"
            await ws_all.send(json.dumps({"op": "snapshot", "req_id": "pull-1", "table": "ashare.snapshot.living"}))
            pull_msg = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert pull_msg["req_id"] == "pull-1"
            assert pull_msg["count"] == 2

            await ws_all.send(json.dumps({"op": "health", "req_id": "h-1"}))
            health_msg = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert health_msg["streams"]["ashare.snapshot.living"]["delivery_mode"] == "push"
            assert health_msg["streams"]["aindex.snapshot.living"]["delivery_mode"] == "push"
    finally:
        await ws_server.stop()

    # 6) 归档落盘验证：基线 (2) + 增量 (1) 全部真实持久化为 Parquet
    ashare_storage = rt._stream_storages["ashare.snapshot.living"]
    assert isinstance(ashare_storage, StreamStorage)
    await ashare_storage.archive()
    parquet_files = list((storage_dir / "ashare.snapshot.living").rglob("data.parquet"))
    assert len(parquet_files) == 1
    df = pl.read_parquet(parquet_files[0])
    assert len(df) == 3
    assert set(df["symbol"].to_list()) == {"sh.600000", "sz.000001"}
    assert 10.88 in df["price"].to_list()


@pytest.mark.asyncio
async def test_living_qmt_ws_1008_failover_rebaseline_and_recovery_e2e(controllable_qmt_gateway, tmp_path) -> None:
    """链路 2：QMT WS 1008 断线 -> Failover 降级备源并推 status -> 网关恢复重连 rebaseline 补冷门股 -> 切回 push。"""
    base_url, ctrl = controllable_qmt_gateway
    cal_file = tmp_path / "cal.json"
    _write_e2e_calendar(cal_file)

    class _BackupPollProvider(BaseQuoteProvider[AShareSnapshotFrame]):
        source_name = "tencent"
        supported_table = "ashare.snapshot.living"
        delivery_mode = "poll"
        requires_symbols = True
        supports_full_market = False

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table=self.supported_table, sample_count=1)

        async def fetch_quotes(self, symbols: Optional[Sequence[str]] = None) -> List[AShareSnapshotFrame]:
            return [
                AShareSnapshotFrame(
                    symbol=s,
                    timestamp=MOCK_TS_MS + 9000,
                    datetime="2025-12-15T09:50:09.000+08:00",
                    price=9.99,
                    open=10.0,
                    high=10.0,
                    low=9.99,
                    close=9.99,
                    preclose=10.0,
                    volume=100.0,
                    amount=999.0,
                )
                for s in (symbols or [])
            ]

    cfg = AppConfig(
        providers={"qmt": {"url": base_url, "token": MOCK_TOKEN, "mode": "ws", "timeout": 5.0}},
        living=LivingConfig(
            storage=StorageConfig(enabled=False, dir=str(tmp_path)),
            server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
            calendars={
                "cn_stock": CalendarConfig(
                    sources=[SourceItemConfig(name="szse")],
                    sessions=["09:30-11:30", "13:00-15:00"],
                    timezone="Asia/Shanghai",
                    file=str(cal_file),
                    update_at=None,
                )
            },
            streams=[
                StreamConfig(
                    table="ashare.snapshot.living",
                    calendar="cn_stock",
                    interval="0.1s",
                    push_window="20ms",
                    close_delay="0s",
                    flush=FlushConfig(chunk="10m", archive="15:05"),
                    fallback=FallbackConfig(max_failures=1, health_check="0.1s"),
                    sources=[
                        ProviderConfig(name="qmt", priority=1),
                        ProviderConfig(name="tencent", priority=2),
                    ],
                )
            ],
        ),
    ).living

    def _factory(pcfg: ProviderConfig, table: str) -> BaseQuoteProvider:
        if pcfg.name == "qmt":
            return QmtAShareProvider(config=pcfg)
        return _BackupPollProvider(config=pcfg)

    rt = LivingRuntime(
        cfg,
        provider_factory=_factory,
        calendar_factory=lambda *_: _AlwaysInSessionCalendar(),  # type: ignore[arg-type]
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"]},
    )
    ws_server = LivingWSServer(rt, cfg.server, manage_runtime=True)
    runner = rt.runners["ashare.snapshot.living"]
    await ws_server.start()
    try:
        for _ in range(80):
            if rt.cache.get_table_meta("ashare.snapshot.living")[0] == 2 and runner.active_provider_name == "qmt":
                break
            await asyncio.sleep(0.02)
        assert runner.active_provider_name == "qmt"
        assert runner.active_delivery_mode == "push"

        async with websockets.connect(ws_server.ws_url) as ws:
            await ws.send(json.dumps({"op": "subscribe", "req_id": "s1", "tables": ["ashare.snapshot.living"]}))
            assert json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))["type"] == "ack"
            assert json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))["type"] == "snapshot"

            # 1) 网关拒绝重连并以 1008 踢掉 WS -> 立即降级至 tencent (poll) 并推 status 事件
            ctrl.reject_ws = True
            ctrl.close_ws(code=1008, reason="slow consumer")

            saw_failover_status = False
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
                if msg.get("type") == "status" and msg.get("active_provider") == "tencent":
                    saw_failover_status = True
                    break
            assert saw_failover_status is True
            assert runner.active_provider_name == "tencent"
            assert runner.active_delivery_mode == "poll"

            # 2) 网关恢复接受重连并更新冷门股 sz.000001 价格 -> QMT 自动重连 rebaseline 并恢复切回 push
            ctrl.ticks["sz.000001"] = {
                **ctrl.ticks["sz.000001"],
                "time": MOCK_TS_MS + 15000,
                "lastPrice": 13.66,
            }
            ctrl.reject_ws = False

            saw_recover_status = False
            saw_rebased_cold_stock = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not (saw_recover_status and saw_rebased_cold_stock):
                msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
                if msg.get("type") == "status" and msg.get("active_provider") == "qmt":
                    saw_recover_status = True
                elif msg.get("type") == "snapshot":
                    for row in msg.get("data", []):
                        if row[0] == "sz.000001" and abs(float(row[3]) - 13.66) < 1e-6:
                            saw_rebased_cold_stock = True
            assert saw_recover_status is True
            assert saw_rebased_cold_stock is True
            assert runner.active_provider_name == "qmt"
            assert runner.active_delivery_mode == "push"
            assert ctrl.ws_connections >= 2
    finally:
        await ws_server.stop()


@pytest.mark.asyncio
async def test_living_qmt_rest_poll_full_chain_e2e(controllable_qmt_gateway, tmp_path) -> None:
    """链路 3：QMT REST 模式 (mode='rest' -> delivery_mode='poll') 全链路端到端验证，零 WS 建连。"""
    base_url, ctrl = controllable_qmt_gateway
    cal_file = tmp_path / "cal.json"
    _write_e2e_calendar(cal_file)

    cfg = AppConfig(
        providers={"qmt": {"url": base_url, "token": MOCK_TOKEN, "mode": "rest", "timeout": 5.0}},
        living=LivingConfig(
            storage=StorageConfig(enabled=False, dir=str(tmp_path)),
            server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
            calendars={
                "cn_stock": CalendarConfig(
                    sources=[SourceItemConfig(name="szse")],
                    sessions=["09:30-11:30", "13:00-15:00"],
                    timezone="Asia/Shanghai",
                    file=str(cal_file),
                    update_at=None,
                )
            },
            streams=[
                StreamConfig(
                    table="ashare.snapshot.living",
                    calendar="cn_stock",
                    interval="0.08s",
                    close_delay="0s",
                    flush=FlushConfig(chunk="10m", archive="15:05"),
                    sources=[ProviderConfig(name="qmt", priority=1)],
                )
            ],
        ),
    ).living

    rt = LivingRuntime(
        cfg,
        calendar_factory=lambda *_: _AlwaysInSessionCalendar(),  # type: ignore[arg-type]
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"]},
    )
    ws_server = LivingWSServer(rt, cfg.server, manage_runtime=True)
    await ws_server.start()
    try:
        for _ in range(50):
            if rt.cache.get_table_meta("ashare.snapshot.living")[0] == 2:
                break
            await asyncio.sleep(0.02)
        assert ctrl.ws_connections == 0
        assert ctrl.full_tick_calls >= 1

        async with websockets.connect(ws_server.ws_url) as ws:
            await ws.send(json.dumps({"op": "health", "req_id": "h-rest"}))
            h = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert h["streams"]["ashare.snapshot.living"]["delivery_mode"] == "poll"

            await ws.send(json.dumps({"op": "subscribe", "req_id": "s-rest", "tables": ["ashare.snapshot.living"]}))
            assert json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))["type"] == "ack"
            base = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert base["count"] == 2

            # 更新 REST 返回价，验证下一轮 poll 自动拉取并推流到下游 WS 客户端
            ctrl.ticks["sh.600000"] = {
                **ctrl.ticks["sh.600000"],
                "time": MOCK_TS_MS + 20000,
                "lastPrice": 11.22,
            }
            saw_updated = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not saw_updated:
                snap = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
                if snap.get("type") == "snapshot":
                    for row in snap.get("data", []):
                        if row[0] == "sh.600000" and abs(float(row[3]) - 11.22) < 1e-6:
                            saw_updated = True
            assert saw_updated is True
            assert ctrl.ws_connections == 0
    finally:
        await ws_server.stop()
