"""Living QMT 端到端集成测试：本地真实 FastAPI + WebSocket Mock Gateway 联调。"""

from __future__ import annotations

import asyncio
import socket
import threading
import time
from datetime import datetime
from typing import Any, Dict, List
from zoneinfo import ZoneInfo

import polars as pl
import pytest
import uvicorn
from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect

from cq.data.living.cache import SnapshotCache
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import (
    CalendarConfig,
    FieldConfig,
    LivingConfig,
    ProviderConfig,
    TimeseriesConfig,
)
from cq.data.living.context import LivingContext
from cq.data.living.fields import FieldSourceRegistry
from cq.data.living.provider import QmtAIndexProvider, QmtAShareProvider
from cq.data.living.scheduled_runner import ScheduledTableRunner
from cq.data.living.storage import ScheduledStorage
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

    # 2. ScheduledTableRunner 端到端执行 ashare.kline.1d (timeseries) 与 ashare.sector (fields) 落盘
    cal_cfg = CalendarConfig(
        timezone="Asia/Shanghai",
        file=str(tmp_path / "cal.json"),
        update_at=None,
        sources=["baostock"],
        sessions=["09:30-11:30", "13:00-15:00"],
    )
    living_cfg = LivingConfig(
        providers={"qmt": {"url": base_url, "token": MOCK_TOKEN, "timeout": 5.0}},
        calendars={"cn_stock": cal_cfg},
        timeseries=[
            TimeseriesConfig(
                table="ashare.kline.1d",
                calendar="cn_stock",
                update_at="15:15",
                sources=["qmt"],
            )
        ],
        fields=[
            FieldConfig(
                table="ashare.sector",
                calendar="cn_stock",
                update_at="15:30",
                sources=["qmt"],
            )
        ],
    )

    storage_dir = tmp_path / "living_data"
    cache = SnapshotCache()
    ctx = LivingContext(living_cfg, cache=cache, storage_dir=str(storage_dir))
    cal_svc = TradeCalendarService(config=cal_cfg, market="cn_stock")
    storage = ScheduledStorage(str(storage_dir))

    ts_runner = ScheduledTableRunner(
        config=living_cfg.timeseries[0],
        kind="timeseries",
        calendar=cal_svc,
        cache=cache,
        source_factory=TimeseriesSourceRegistry.create,
        context=ctx,
        storage=storage,
        tz_name="Asia/Shanghai",
    )
    fl_runner = ScheduledTableRunner(
        config=living_cfg.fields[0],
        kind="fields",
        calendar=cal_svc,
        cache=cache,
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
        kline_files = list((storage_dir / "ashare.kline.1d").rglob("*.parquet"))
        assert len(kline_files) >= 1
        kline_df = pl.read_parquet(kline_files[0])
        assert set(kline_df["symbol"].to_list()) == {"sh.600000", "sz.000001"}
        vol_by_sym = dict(zip(kline_df["symbol"].to_list(), kline_df["volume"].to_list()))
        assert vol_by_sym["sh.600000"] == pytest.approx(5000000.0)
        assert vol_by_sym["sz.000001"] == pytest.approx(3200000.0)

        # 校验 fields Parquet 落盘（已排除 个人板块 "我的/自选股"）
        sector_file = storage_dir / "ashare.sector" / "data.parquet"
        assert sector_file.exists()
        sector_df = pl.read_parquet(sector_file)
        assert sector_df.columns == ["sector_path", "sector_name", "symbol"]
        assert set(sector_df["sector_path"].to_list()) == {"行业/申万一级/银行", "概念/人工智能"}
        assert len(sector_df) == 3
    finally:
        await ts_runner.close()
        await fl_runner.close()
