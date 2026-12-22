"""
tests/integration/living/test_living_storage_e2e.py

Living 离线全链路集成测试（不依赖外网）：
1. 启动真实 LivingRuntime(storage_enabled=True) + LivingWSServer；
2. 客户端通过 WebSocket 订阅并接收实时快照推送；
3. 盘中 .staging 落盘 -> DataReader 隔离校验 -> 盘后自动归档 -> 遗留异常分片启动自愈；
4. 验证产出数据与离线 Python SDK (cq.data.read/list_tables)、REST API 与 Typer CLI 完全互通。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List
from zoneinfo import ZoneInfo

import polars as pl
import pytest
import websockets
from fastapi.testclient import TestClient
from typer.testing import CliRunner

import cq.data
from cq.data.config import settings
from cq.data.entrypoints.cli import app as cli_app
from cq.data.entrypoints.rest_api import app as rest_app
from cq.data.config.living import (
    CalendarConfig,
    EventConfig,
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
from cq.data.living.model.frame import AShareSnapshotFrame
from cq.data.living.provider.base import BaseQuoteProvider, ProbeResult
from cq.data.living.runtime import LivingRuntime
from cq.data.living.model import TableFetchResult
from cq.data.living.table_source import BaseTableSource
from cq.data.living.server import LivingWSServer
from cq.data.provider.em_primitives import LHB_SCHEMA
from cq.data.service.reader import DataReader


@dataclass
class _StubCalendar:
    trading_day: bool = True
    in_session: bool = True

    def load(self) -> bool:
        return True

    def is_trading_day(self, target=None) -> bool:
        return self.trading_day

    def is_in_session(self, dt=None) -> bool:
        return self.in_session

    async def ensure_ready(self, *, save: bool = True) -> bool:
        return False


class _LocalAShareProvider(BaseQuoteProvider):
    name = "tencent"
    table = "ashare.snapshot.living"
    requires_symbols = True
    supports_full_market = False

    def __init__(self, ts_active: int, ts_suspended: int) -> None:
        super().__init__(ProviderConfig(name="tencent"))
        self._ts_active = ts_active
        self._ts_suspended = ts_suspended
        self._step = 0

    async def probe(self) -> ProbeResult:
        return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table=self.table, sample_count=2)

    async def fetch_quotes(self, symbols=None) -> List[AShareSnapshotFrame]:
        self._step += 1
        ts_cur = self._ts_active + self._step * 3000
        dt_cur = datetime.fromtimestamp(ts_cur / 1000.0, tz=ZoneInfo("Asia/Shanghai"))
        dt_susp = datetime.fromtimestamp(self._ts_suspended / 1000.0, tz=ZoneInfo("Asia/Shanghai"))
        return [
            AShareSnapshotFrame(
                symbol="sh.600000",
                timestamp=ts_cur,
                datetime=dt_cur.isoformat(timespec="milliseconds"),
                price=10.0 + self._step * 0.1,
                open=9.9,
                high=10.5,
                low=9.8,
                close=10.0 + self._step * 0.1,
                preclose=9.9,
                volume=1000.0 * self._step,
                amount=10000.0 * self._step,
                bids=[(9.99, 100.0)],
                asks=[(10.01, 200.0)],
            ),
            AShareSnapshotFrame(
                symbol="sz.000001",
                timestamp=self._ts_suspended,
                datetime=dt_susp.isoformat(timespec="milliseconds"),
                price=11.5,
                open=11.5,
                high=11.5,
                low=11.5,
                close=11.5,
                preclose=11.5,
                volume=0.0,
                amount=0.0,
                bids=[],
                asks=[],
            ),
        ]


class _LocalTableSource(BaseTableSource):
    name = "eastmoney"

    def __init__(self, result: TableFetchResult) -> None:
        super().__init__(SourceItemConfig(name="eastmoney"))
        self._result = result

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        return self._result


@pytest.mark.asyncio
async def test_living_ws_persistence_heal_and_offline_interop_e2e(tmp_path, monkeypatch):
    """端到端验证 Living 采集/WS广播/微批归档/崩溃自愈与离线 SDK/REST/CLI 互通。"""
    import cq.data.living.scheduler as scheduler_mod

    class _FrozenIntradayDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 27, 14, 59, 30, tzinfo=tz)

    monkeypatch.setattr(scheduler_mod, "datetime", _FrozenIntradayDatetime)
    ts_active = int(datetime(2026, 11, 27, 14, 59, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ts_suspended = int(datetime(2026, 11, 25, 15, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)

    cfg = LivingConfig(
        server=ServerConfig(ws="ws://127.0.0.1:0/ws", token="e2e-token"),
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30", "13:00-15:00"])},
        streams=[
            StreamConfig(
                table="ashare.snapshot.living",
                calendar="cn_stock",
                interval="40ms",
                flush=FlushConfig(chunk="150ms", archive="15:05"),
                sources=[ProviderConfig(name="tencent")],
            )
        ],
        events=[
            EventConfig(
                table="ashare.dragon_tiger.eastmoney.living",
                calendar="cn_stock",
                update_at="00:00",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
        fields=[
            FieldConfig(
                table="ashare.concept.eastmoney.living",
                calendar="cn_stock",
                update_at="00:00",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
        timeseries=[
            TimeseriesConfig(
                table="ashare.kline.1d.raw.living",
                calendar="cn_stock",
                update_at="00:00",
                sources=[SourceItemConfig(name="sina")],
            )
        ],
    )

    ts_ev = int(datetime(2026, 11, 27, 15, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    ev_schema = {k: v for k, v in LHB_SCHEMA.items() if k != "trade_date"}
    ev_schema = {"symbol": "String", "datetime": "String", "timestamp": "Int64", **ev_schema}
    ev_res = TableFetchResult(
        columns=list(ev_schema.keys()),
        rows=[
            {
                "symbol": "sh.600000",
                "datetime": "2026-11-27T15:00:00.000+08:00",
                "timestamp": ts_ev,
                "stock_name": "浦发银行",
                "explain": "买一主买",
                "close_price": 10.3,
                "change_rate": 3.0,
                "net_amount": 500.0,
                "buy_amount": 800.0,
                "sell_amount": 300.0,
                "deal_amount": 1100.0,
                "market_amount": 5000.0,
                "deal_net_ratio": 10.0,
                "deal_amount_ratio": 22.0,
                "turnover_rate": 2.5,
                "float_market_cap": 100000.0,
                "explanation": "日涨幅偏离",
                "day1_change_rate": None,
                "day2_change_rate": None,
                "day5_change_rate": None,
                "day10_change_rate": None,
            }
        ],
        source="eastmoney",
        trade_date="2026-11-27",
        schema=ev_schema,
    )
    fld_res = TableFetchResult(
        columns=["board_code", "board_name", "symbol", "stock_name"],
        rows=[{"board_code": "BK01", "board_name": "算力", "symbol": "sh.600000", "stock_name": "浦发银行"}],
        source="eastmoney",
        trade_date="2026-11-27",
    )
    ts_res = TableFetchResult(
        columns=["symbol", "datetime", "timestamp", "open", "high", "low", "close", "preclose", "volume", "amount"],
        rows=[
            {
                "symbol": "sh.600000",
                "datetime": "2026-11-27T15:00:00.000+08:00",
                "timestamp": ts_ev,
                "open": 10.2,
                "high": 10.6,
                "low": 10.1,
                "close": 10.5,
                "preclose": 10.3,
                "volume": 50000.0,
                "amount": 52000000.0,
            }
        ],
        source="sina",
        trade_date="2026-11-27",
    )

    cal = _StubCalendar(trading_day=True, in_session=True)
    provider = _LocalAShareProvider(ts_active, ts_suspended)
    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: provider,
        calendar_factory=lambda _, __: cal,
        event_source_factory=lambda _, __, **kw: _LocalTableSource(ev_res),
        field_source_factory=lambda _, __, **kw: _LocalTableSource(fld_res),
        timeseries_source_factory=lambda _, __, **kw: _LocalTableSource(ts_res),
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"]},
        max_idle_sleep_seconds=0.05,
    )
    server = LivingWSServer(runtime, cfg.server, manage_runtime=True)

    await server.start()
    try:
        # 1. WS 客户端订阅并接收实时快照推送
        ws_uri = f"ws://127.0.0.1:{server.bound_port}/ws?token=e2e-token"
        async with websockets.connect(ws_uri) as ws:
            await ws.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-e2e",
                        "tables": ["ashare.snapshot.living"],
                    }
                )
            )
            ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
            assert ack["type"] == "ack"

            received_snap = None
            for _ in range(10):
                frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
                if frame.get("type") == "snapshot":
                    received_snap = frame
                    break
            assert received_snap is not None
            assert received_snap["table"] == "ashare.snapshot.living"
            assert received_snap["count"] == 2

        # 2. 等待 run() 周期刷出 .staging 与定时表写入 Parquet（events 月度、fields 平铺覆盖）
        runner = runtime.runners["ashare.snapshot.living"]
        assert runner._storage is not None
        for _ in range(40):
            if (
                runner._storage.has_staged_data("2026-11-27")
                and (tmp_path / "ashare.dragon_tiger.eastmoney.living" / "year=2026" / "month=11" / "data.parquet").is_file()
                and (tmp_path / "ashare.concept.eastmoney.living" / "data.parquet").is_file()
                and (tmp_path / "ashare.kline.1d.raw.living" / "year=2026" / "data.parquet").is_file()
            ):
                break
            await asyncio.sleep(0.05)

        assert (tmp_path / "ashare.concept.eastmoney.living" / "data.parquet").is_file()
        assert (tmp_path / "ashare.kline.1d.raw.living" / "year=2026" / "data.parquet").is_file()

        assert runner._storage.has_staged_data("2026-11-27") is True
        # 仅存在 .staging 时 DataReader 隔离，不读取未归档分片
        assert DataReader(data_dir=tmp_path).read_series("ashare.snapshot.living").is_empty()

        # 3. 到达盘后归档时间点：当日 + 停牌历史日一并归档
        await runtime._archive_runners["ashare.snapshot.living"].tick_once(
            now=datetime(2026, 11, 27, 15, 5, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
        )
        assert runner._storage.has_staged_data() is False
    finally:
        await server.stop()

    # 4. 模拟进程崩溃遗留 .staging（streams 与 fields），重新启动 LivingRuntime 验证 prepare() 自动自愈
    orphan_stream_stage = tmp_path / "ashare.snapshot.living" / "year=2026" / "month=11" / "day=26" / ".staging"
    orphan_stream_stage.mkdir(parents=True, exist_ok=True)
    ts_crash = int(datetime(2026, 11, 26, 14, 58, 0, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    (
        pl.DataFrame([
            (await provider.fetch_quotes())[0].to_dict()
        ])
        .with_columns(
            pl.lit(ts_crash, dtype=pl.Int64).alias("timestamp"),
            pl.lit("2026-11-26T14:58:00.000+08:00").alias("datetime"),
        )
        .write_parquet(orphan_stream_stage / "part_crash.parquet")
    )

    orphan_field_stage = tmp_path / "ashare.concept.eastmoney.living" / ".staging"
    orphan_field_stage.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "board_code": ["BK01"],
        "board_name": ["AI"],
        "symbol": ["sh.600000"],
        "stock_name": ["浦发银行"],
        "trade_date": ["2026-11-27"],
    }).write_parquet(orphan_field_stage / "part_crash.parquet")

    rt_recover = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: provider,
        calendar_factory=lambda _, __: cal,
        event_source_factory=lambda _, __, **kw: _LocalTableSource(ev_res),
        field_source_factory=lambda _, __, **kw: _LocalTableSource(fld_res),
        timeseries_source_factory=lambda _, __, **kw: _LocalTableSource(ts_res),
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"]},
    )
    await rt_recover.prepare()
    assert not orphan_stream_stage.exists()
    assert not orphan_field_stage.exists()
    assert (tmp_path / "ashare.snapshot.living" / "year=2026" / "month=11" / "day=26" / "data.parquet").is_file()
    assert (tmp_path / "ashare.concept.eastmoney.living" / "data.parquet").is_file()
    assert not rt_recover.cache.has_table("ashare.concept.eastmoney.living")
    concept_status = rt_recover.scheduled_runners["ashare.concept.eastmoney.living"].get_status()
    assert concept_status["ready"] is True
    assert concept_status["row_count"] == 1

    # 5. 验证与离线 Python SDK、FastAPI REST 与 Typer CLI 100% 互通（退出前恢复全局 settings）
    orig_data_dir = settings.offline.storage.dir
    orig_mounts = list(settings.mounts)
    try:
        settings.offline.storage.dir = str(tmp_path)
        settings.mounts = [str(tmp_path)]

        tables = {t["table_id"] for t in cq.data.list_tables()}
        assert {"ashare.snapshot.living", "ashare.dragon_tiger.eastmoney.living", "ashare.concept.eastmoney.living", "ashare.kline.1d.raw.living"} <= tables
        assert cq.data.list_symbols("ashare.snapshot.living") == ["sh.600000", "sz.000001"]
        assert cq.data.get_row_count("ashare.snapshot.living") >= 3

        sdk_df = cq.data.read("ashare.snapshot.living", symbols=["sz.000001"])
        assert len(sdk_df) == 1
        assert sdk_df["price"][0] == 11.5

        lhb_df = cq.data.read("ashare.dragon_tiger.eastmoney.living")
        assert lhb_df.schema["day1_change_rate"] == pl.Float64

        concept_df = cq.data.read("ashare.concept.eastmoney.living")
        assert len(concept_df) == 1
        assert concept_df["board_code"][0] == "BK01"

        client = TestClient(rest_app)
        resp_tables = client.get("/api/v1/tables")
        assert resp_tables.status_code == 200
        assert any(t["table_id"] == "ashare.snapshot.living" for t in resp_tables.json()["tables"])

        resp_query = client.get("/api/v1/tables/ashare.snapshot.living/data", params={"symbols": "sz.000001"})
        assert resp_query.status_code == 200
        assert len(resp_query.json()["data"]) == 1

        cli_res = CliRunner().invoke(cli_app, ["info"])
        assert cli_res.exit_code == 0, cli_res.output
        assert "ashare.snapshot.living" in cli_res.output
    finally:
        settings.offline.storage.dir = orig_data_dir
        settings.mounts = orig_mounts
