"""
tests/unit/living/test_living_runtime_and_server.py

Living 内存快照缓冲、异步流式调度/主备熔断恢复与纯 WebSocket 协议网关单元测试（全离线 Mock）。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence
from unittest.mock import patch

import pytest
import websockets
from typer.testing import CliRunner
from websockets.exceptions import InvalidStatus

from cq.data.entrypoints.cli import app
from cq.data.config.living import (
    CalendarConfig,
    FallbackConfig,
    FlushConfig,
    LimiterConfig,
    LivingConfig,
    ProviderConfig,
    ServerConfig,
    SourceItemConfig,
    StorageConfig,
    StreamConfig,
    SymbolsConfig,
)
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider.base import BaseQuoteProvider, ProbeResult
from cq.data.living.runtime import LivingRuntime, StatusEvent
from cq.data.living.stream_runner import StreamRunner
from cq.data.living.server import DEFAULT_MAX_CLIENT_QUEUE, LivingWSServer
from cq.data.living.cache import SnapshotCache
from cq.data.living.symbols import SymbolPoolService
from cq.data.living.utils import should_refresh_daily_cache


def _write_valid_calendar_cache(path, trading_days: Optional[List[str]] = None) -> None:
    """写入覆盖当前年份的本地交易日历缓存，确保离线单测不触发外网日历拉取。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    now_sh = datetime.now(ZoneInfo("Asia/Shanghai"))
    year = now_sh.year
    days = trading_days if trading_days is not None else [now_sh.strftime("%Y-%m-%d")]
    payload = {
        "timezone": "Asia/Shanghai",
        "start_date": f"{year:04d}-01-01",
        "end_date": f"{year:04d}-12-31",
        "updated_at": now_sh.isoformat(),
        "trading_days": days,
    }
    path.write_text(json.dumps(payload), encoding="utf-8")


def _make_stock_frame(symbol: str, price: float, ts: int = 1764034260000) -> AShareSnapshotFrame:
    return AShareSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime="2026-11-24T09:31:00.000+08:00",
        price=price,
        open=price - 0.1,
        high=price + 0.1,
        low=price - 0.2,
        close=price,
        preclose=price - 0.05,
        volume=51510.0,
        amount=54986947.0,
        bids=[(price, 100.0)],
        asks=[(price + 0.01, 200.0)],
    )


def _make_index_frame(symbol: str, price: float, ts: int = 1764034260000) -> AIndexSnapshotFrame:
    return AIndexSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime="2026-11-24T09:31:00.000+08:00",
        price=price,
        open=price - 5.0,
        high=price + 10.0,
        low=price - 8.0,
        close=price,
        preclose=price - 2.0,
        volume=450000000.0,
        amount=620000000000.0,
    )


@dataclass
class _StubCalendar:
    """可控交易日历替身。"""

    in_session: bool = True
    load_ok: bool = True
    sync_calls: int = 0

    def load(self) -> bool:
        return self.load_ok

    def needs_refresh(self) -> bool:
        return False

    async def sync(self, *args, **kwargs) -> Dict[str, Any]:
        self.sync_calls += 1
        self.load_ok = True
        return {"days": 1}

    def is_trading_day(self, target=None) -> bool:
        return self.in_session

    def is_in_session(self, dt=None) -> bool:
        return self.in_session

    async def ensure_ready(self, *, save: bool = True) -> bool:
        return False

    def seconds_until_next_session(self, max_sleep: float = 60.0) -> float:
        return max_sleep

    def get_status(self) -> Dict[str, Any]:
        return {
            "is_trading_day": self.in_session,
            "in_session": self.in_session,
            "valid": True,
            "last_error": None,
        }


class _MockQuoteProvider(BaseQuoteProvider):
    """可控行情驱动替身，支持模拟失败、恢复与标的发现。"""

    def __init__(
        self,
        name: str,
        table: str,
        *,
        requires_symbols: bool = True,
        supports_full_market: bool = False,
        fetch_error: Optional[Exception] = None,
        probe_ok: bool = True,
        base_price: float = 10.64,
    ) -> None:
        self.name = name
        self.source_name = name
        self.table = table
        self.supported_table = table
        self.requires_symbols = requires_symbols
        self.supports_full_market = supports_full_market
        self.fetch_error = fetch_error
        self.probe_ok = probe_ok
        self.base_price = base_price
        self.fetch_calls: int = 0
        self.probe_calls: int = 0
        self.opened: bool = False
        self.closed: bool = False
        self.last_symbols_arg: Optional[Sequence[str]] = None

    async def open(self) -> None:
        self.opened = True

    async def close(self) -> None:
        self.closed = True

    async def fetch_quotes(self, symbols: Optional[Sequence[str]] = None):
        self.fetch_calls += 1
        self.last_symbols_arg = list(symbols) if symbols is not None else None
        if self.fetch_error is not None:
            raise self.fetch_error

        target_syms = list(symbols) if symbols else (["sh.000001"] if "aindex" in self.table else ["sh.600000"])
        if self.table == "aindex.snapshot.living":
            return [_make_index_frame(sym, 3380.5 + idx) for idx, sym in enumerate(target_syms)]
        return [_make_stock_frame(sym, self.base_price + idx) for idx, sym in enumerate(target_syms)]

    async def probe(self) -> ProbeResult:
        self.probe_calls += 1
        return ProbeResult(
            provider=self.name,
            table=self.table,
            ok=self.probe_ok,
            latency_ms=1.5,
            sample_count=1 if self.probe_ok else 0,
            error=None if self.probe_ok else "still failing",
        )


def _build_test_config(
    *,
    token: Optional[str] = None,
    port: int = 0,
    max_failures: int = 2,
    health_check: str = "50ms",
    interval: str = "50ms",
    include_index: bool = True,
) -> LivingConfig:
    streams = [
        StreamConfig(
            flush=FlushConfig(archive="15:05"),
            table="ashare.snapshot.living",
            calendar="cn_stock",
            symbols="cn_ashare",
            interval=interval,
            fallback=FallbackConfig(max_failures=max_failures, health_check=health_check),
            sources=[
                ProviderConfig(name="tencent", priority=1),
                ProviderConfig(name="sina", priority=2),
                ProviderConfig(name="eastmoney", priority=3),
            ],
        )
    ]
    if include_index:
        streams.append(
            StreamConfig(
                flush=FlushConfig(archive="15:05"),
                table="aindex.snapshot.living",
                calendar="cn_stock",
                symbols="cn_aindex",
                interval=interval,
                fallback=FallbackConfig(max_failures=max_failures, health_check=health_check),
                sources=[
                    ProviderConfig(name="sina", priority=1),
                    ProviderConfig(name="tencent", priority=2),
                ],
            )
        )
    return LivingConfig(
        server=ServerConfig(ws=f"ws://127.0.0.1:{port if port is not None else 8765}/ws", token=token),
        storage=StorageConfig(enabled=False),
        calendars={"cn_stock": CalendarConfig(sources=[], timezone="Asia/Shanghai", update_at=None, sessions=["09:30-11:30", "13:00-15:00"])},
        symbols={
            "cn_ashare": SymbolsConfig(calendar="cn_stock", timezone="Asia/Shanghai", kind="ashare", update_at=None, sources=["eastmoney"]),
            "cn_aindex": SymbolsConfig(calendar="cn_stock", timezone="Asia/Shanghai", kind="aindex", update_at=None, sources=["sina"]),
        },
        streams=streams,
    )


def test_snapshot_store_payload_and_empty_defaults():
    """验证 SnapshotCache 空表默认响应、全量 33 列契约与空帧防御。"""
    store = SnapshotCache(["ashare.snapshot.living", "aindex.snapshot.living"])

    empty_stock = store.format_snapshot_payload("ashare.snapshot.living")
    assert empty_stock["count"] == 0
    assert empty_stock["columns"] == []
    assert empty_stock["data"] == []

    empty_index = store.format_snapshot_payload("aindex.snapshot.living")
    assert empty_index["count"] == 0
    assert empty_index["columns"] == []
    assert empty_index["data"] == []

    inserted = store.update(
        "ashare.snapshot.living",
        [_make_stock_frame("sh.600000", 10.64), _make_stock_frame("sz.000001", 11.20)],
        source="tencent",
        ts=1764034260000,
    )
    assert inserted == 2
    # 空列表刷新不得清空既有缓存
    assert store.update("ashare.snapshot.living", [], source="tencent", ts=1764034265000) == 0

    compact = store.format_snapshot_payload(
        "ashare.snapshot.living",
        symbols=["sz.000001", "sz.000001", "sh.999999"],
        envelope_type="snapshot",
    )
    assert compact["type"] == "snapshot"
    assert compact["source"] == "tencent"
    assert compact["count"] == 1
    assert len(compact["columns"]) == 31
    assert compact["data"][0][0] == "sz.000001"
    assert compact["data"][0][3] == 11.20

    multi = store.format_multi_snapshot_payload(["ashare.snapshot.living", "aindex.snapshot.living"])
    assert set(multi["results"].keys()) == {"ashare.snapshot.living", "aindex.snapshot.living"}
    assert multi["results"]["ashare.snapshot.living"]["count"] == 2
    assert multi["results"]["aindex.snapshot.living"]["count"] == 0


@pytest.mark.asyncio
async def test_stream_runner_discovery_failover_and_recovery():
    """验证自动标的发现、主备熔断切换、全断开降级与探活恢复及 StatusEvent 广播。"""
    cfg = _build_test_config(max_failures=2, health_check="30ms", include_index=False)
    cal = _StubCalendar(in_session=True)
    providers_map: Dict[str, _MockQuoteProvider] = {
        "tencent": _MockQuoteProvider("tencent", "ashare.snapshot.living", requires_symbols=True),
        "sina": _MockQuoteProvider(
            "sina",
            "ashare.snapshot.living",
            requires_symbols=True,
            base_price=20.0,
        ),
        "eastmoney": _MockQuoteProvider(
            "eastmoney",
            "ashare.snapshot.living",
            requires_symbols=False,
            supports_full_market=True,
            base_price=30.0,
        ),
    }
    events: List[StatusEvent] = []

    async def on_status(ev: StatusEvent) -> None:
        events.append(ev)

    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda pcfg, table: providers_map[pcfg.name],
        calendar_factory=lambda cal_cfg, name: cal,
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.300750"]},
    )
    runtime.add_status_listener(on_status)
    runner = runtime.runners["ashare.snapshot.living"]
    await runner.open()

    # 1. 首次轮询通过独立 SymbolPoolService 解析标的并由主源 tencent 完成采集
    count = await runner.poll_once()
    assert count == 2
    assert runner.active_provider_name == "tencent"
    assert providers_map["tencent"].last_symbols_arg == ["sh.600000", "sz.300750"]

    # 2. 主源第 1 次失败未达熔断阈值但同轮即时兜底备源 sina（0 丢帧），第 2 次失败才正式熔断切至 sina
    providers_map["tencent"].fetch_error = TimeoutError("tencent timeout")
    providers_map["tencent"].probe_ok = False
    assert await runner.poll_once() == 2  # 第 1 次失败，即时兜底 sina 成功
    assert runner.active_provider_name == "tencent"  # 未达连续 2 次熔断阈值，主源槽位保持

    count_after_failover = await runner.poll_once()  # 第 2 次失败触发正式熔断并由 sina 补采
    assert count_after_failover == 2
    assert runner.active_provider_name == "sina"
    assert len(events) == 1
    assert events[0].connected is True
    assert events[0].active_provider == "sina"
    assert "failover from tencent" in events[0].reason

    # 3. 备源也全部熔断 -> 每轮即时尝试全部未熔断备源，连续失败达到阈值后整体断连
    providers_map["sina"].fetch_error = RuntimeError("sina down")
    providers_map["sina"].probe_ok = False
    providers_map["eastmoney"].fetch_error = RuntimeError("em blocked")
    providers_map["eastmoney"].probe_ok = False
    assert await runner.poll_once() == 0  # sina 1/2 + 即时兜底 eastmoney 1/2
    assert await runner.poll_once() == 0  # sina 2/2 熔断 -> eastmoney 2/2 熔断 -> all tripped
    assert runner.is_connected is False
    assert runtime.get_health()["status"] == "degraded"
    assert events[-1].connected is False
    assert events[-1].active_provider is None

    # 4. 冷却过 health_check 后主源探针恢复 -> 切回 tencent 并触发恢复 StatusEvent
    await asyncio.sleep(0.05)
    providers_map["tencent"].fetch_error = None
    providers_map["tencent"].probe_ok = True
    recovered_count = await runner.poll_once()
    assert recovered_count == 2
    assert runner.is_connected is True
    assert runner.active_provider_name == "tencent"
    assert runtime.get_health()["status"] == "ok"
    assert events[-1].connected is True
    assert events[-1].active_provider == "tencent"
    assert "recovered" in events[-1].reason

    await runner.close()


@pytest.mark.asyncio
async def test_stream_runner_sleeps_outside_session():
    """验证非交易时段严格零高频采集请求。"""
    cfg = _build_test_config(interval="20ms", include_index=False)
    cal = _StubCalendar(in_session=False)
    provider = _MockQuoteProvider(
        "tencent",
        "ashare.snapshot.living",
        requires_symbols=True,
    )
    runner = StreamRunner(
        cfg.streams[0],
        cal,
        SnapshotCache(),
        provider_factory=lambda pcfg, table: provider,
        max_idle_sleep_seconds=0.05,
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(runner.run(stop_event))
    await asyncio.sleep(0.12)
    stop_event.set()
    await task
    await runner.close()
    assert provider.fetch_calls == 0


def test_default_max_client_queue_is_1024_and_rejects_non_positive():
    """验证 WS 默认客户端队列容量为 1024 批，且拒绝非法 <= 0 容量。"""
    assert DEFAULT_MAX_CLIENT_QUEUE == 1024
    cfg = _build_test_config(port=0)
    rt = LivingRuntime(cfg)
    with pytest.raises(ValueError, match="max_client_queue"):
        LivingWSServer(rt, cfg.server, max_client_queue=0, manage_runtime=False)


@pytest.mark.asyncio
async def test_ws_server_auth_queries_subscriptions_and_status_push():
    """端到端验证纯 WebSocket 鉴权、ping/health/snapshot 点查与订阅/状态推流。"""
    cfg = _build_test_config(token="secret-token", max_failures=1, health_check="5s", interval="30ms", port=0)
    cal = _StubCalendar(in_session=True)
    providers = {
        ("ashare.snapshot.living", "tencent"): _MockQuoteProvider(
            "tencent", "ashare.snapshot.living", requires_symbols=True
        ),
        ("ashare.snapshot.living", "sina"): _MockQuoteProvider(
            "sina", "ashare.snapshot.living", requires_symbols=True, base_price=15.0
        ),
        ("ashare.snapshot.living", "eastmoney"): _MockQuoteProvider(
            "eastmoney", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True
        ),
        ("aindex.snapshot.living", "sina"): _MockQuoteProvider(
            "sina", "aindex.snapshot.living", requires_symbols=True
        ),
        ("aindex.snapshot.living", "tencent"): _MockQuoteProvider(
            "tencent", "aindex.snapshot.living", requires_symbols=True
        ),
    }

    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda pcfg, table: providers[(table, pcfg.name)],
        calendar_factory=lambda cal_cfg, name: cal,
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"], "aindex.snapshot.living": ["sh.000001"]},
    )
    server = LivingWSServer(runtime, cfg.server, manage_runtime=False)
    await server.start()

    try:
        # 手动预热一轮快照，确保订阅与按需点查立即可见
        await runtime.runners["ashare.snapshot.living"].poll_once()
        await runtime.runners["aindex.snapshot.living"].poll_once()

        # 1. 错误路径与未授权/错误 Token 均在握手阶段拒绝
        base_host = f"ws://127.0.0.1:{server.bound_port}"
        with pytest.raises(InvalidStatus) as exc_404:
            async with websockets.connect(f"{base_host}/wrong?token=secret-token"):
                pass
        assert exc_404.value.response.status_code == 404

        with pytest.raises(InvalidStatus) as exc_no_tok:
            async with websockets.connect(server.ws_url):
                pass
        assert exc_no_tok.value.response.status_code == 401

        with pytest.raises(InvalidStatus) as exc_bad_tok:
            async with websockets.connect(f"{server.ws_url}?token=wrong"):
                pass
        assert exc_bad_tok.value.response.status_code == 401

        # 2. 通过 Header Bearer 鉴权连接并测试 ping / health / snapshot(单表+多表)
        async with websockets.connect(
            server.ws_url,
            additional_headers={"Authorization": "Bearer secret-token"},
        ) as ws:
            await ws.send(json.dumps({"op": "ping", "req_id": "p-1"}))
            pong = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert pong["type"] == "pong"
            assert pong["req_id"] == "p-1"

            await ws.send(json.dumps({"op": "health", "req_id": "h-1"}))
            health = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert health["type"] == "health"
            assert health["status"] == "ok"
            assert health["ws_clients"] == 1
            assert "ashare.snapshot.living" in health["streams"]

            # 单表点查 (compact 31列)
            await ws.send(
                json.dumps(
                    {
                        "op": "snapshot",
                        "req_id": "s-1",
                        "table": "ashare.snapshot.living",
                        "symbols": ["sz.000001"],
                    }
                )
            )
            snap_single = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert snap_single["type"] == "snapshot"
            assert snap_single["req_id"] == "s-1"
            assert snap_single["count"] == 1
            assert len(snap_single["columns"]) == 31
            assert snap_single["data"][0][0] == "sz.000001"

            # 多表点查
            await ws.send(
                json.dumps(
                    {
                        "op": "snapshot",
                        "req_id": "s-2",
                        "tables": ["ashare.snapshot.living", "aindex.snapshot.living"],
                    }
                )
            )
            snap_multi = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert snap_multi["type"] == "snapshot"
            assert set(snap_multi["results"].keys()) == {"ashare.snapshot.living", "aindex.snapshot.living"}
            assert snap_multi["results"]["aindex.snapshot.living"]["data"][0][0] == "sh.000001"

        # 3. 通过 ?token=... 查询参数鉴权订阅即时推流 + 主备切换 status 帧
        async with websockets.connect(f"{server.ws_url}?token=secret-token") as ws2:
            await ws2.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-1",
                        "tables": ["ashare.snapshot.living"],
                        "symbols": ["sh.600000"],
                    }
                )
            )
            ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert ack["type"] == "ack"
            assert ack["ok"] is True
            assert ack["tables"] == ["ashare.snapshot.living"]

            # 订阅后立即收到首帧暖快照
            first_push = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert first_push["type"] == "snapshot"
            assert first_push["source"] == "tencent"

            # 触发一次主备切换，应依次收到 status 通知与 sina 补采新快照
            providers[("ashare.snapshot.living", "tencent")].fetch_error = RuntimeError("broken")
            await runtime.runners["ashare.snapshot.living"].poll_once()

            msg_a = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            msg_b = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            by_type = {msg_a["type"]: msg_a, msg_b["type"]: msg_b}
            assert "status" in by_type
            assert by_type["status"]["active_provider"] == "sina"
            assert by_type["snapshot"]["source"] == "sina"

            await ws2.send(json.dumps({"op": "unsubscribe", "req_id": "u-1", "tables": ["*"]}))
            unsub_ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert unsub_ack["type"] == "ack"
            assert unsub_ack["op"] == "unsubscribe"

            # 4. 增量订阅首帧全量基线 + 按需 snapshot (Pull) + 非法操作显式错误 ack 校验
            await ws2.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-index",
                        "tables": ["aindex.snapshot.living"],
                    }
                )
            )
            p_ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert p_ack["ok"] is True
            p_first = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert p_first["table"] == "aindex.snapshot.living"

            await ws2.send(json.dumps({"op": "unsubscribe", "req_id": "u-2", "tables": ["*"]}))
            while True:
                msg = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
                if msg.get("type") == "ack" and msg.get("req_id") == "u-2":
                    break

            await ws2.send(json.dumps({"op": "snapshot", "req_id": "bad-t", "table": "unknown.table"}))
            err_ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert err_ack["type"] == "ack"
            assert err_ack["ok"] is False
            assert "未知的数据表" in err_ack["error"]

            await ws2.send("{invalid json")
            json_err = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert json_err["type"] == "ack"
            assert json_err["ok"] is False
    finally:
        await server.stop()
        await runtime.stop()


def test_cli_living_run_wiring(config_dir):
    """验证 cqdata living run 命令行参数装配（Mock _serve_living 防止阻塞）。"""
    runner = CliRunner()
    yaml_path = config_dir / "cqdata.yaml"
    captured: Dict[str, Any] = {}

    async def fake_serve(cfg, *, stream_filter=None):
        living_cfg = cfg.living if hasattr(cfg, "living") else cfg
        captured["ws"] = living_cfg.server.ws
        captured["token"] = living_cfg.server.token
        captured["stream_filter"] = stream_filter

    with patch("cq.data.living.cli._serve_living", side_effect=fake_serve):
        res = runner.invoke(
            app,
            [
                "living",
                "run",
                "--config",
                str(yaml_path),
                "--stream",
                "ashare.snapshot.living",
            ],
        )
        assert res.exit_code == 0, res.output
        assert "ws://127.0.0.1:8765/ws" in res.output
        assert captured == {
            "ws": "ws://127.0.0.1:8765/ws",
            "token": None,
            "stream_filter": "ashare.snapshot.living",
        }

        res_bad = runner.invoke(
            app,
            ["living", "run", "--config", str(yaml_path), "--stream", "not.exists"],
        )
        assert res_bad.exit_code != 0


def test_cli_living_probe_and_removed_compact(config_dir):
    """验证 cqdata living probe 真实探针输出与 compact 命令已移除。"""
    runner = CliRunner()
    yaml_path = config_dir / "cqdata.yaml"

    res_compact = runner.invoke(app, ["living", "compact"])
    assert res_compact.exit_code != 0

    with patch(
        "cq.data.living.provider.registry.LivingProviderRegistry.create",
        side_effect=lambda pcfg, table: _MockQuoteProvider(pcfg.name, table),
    ):
        res_probe = runner.invoke(
            app,
            ["living", "probe", "--config", str(yaml_path), "--stream", "aindex.snapshot.living"],
        )
        assert res_probe.exit_code == 0, res_probe.output
        assert "[OK]" in res_probe.output
        assert "aindex.snapshot.living" in res_probe.output


@pytest.mark.asyncio
async def test_symbol_pool_service_sync_cache_and_daily_refresh(tmp_path):
    """验证 SymbolPoolService 顺位回退、全量原子覆盖缓存与基于 update_at 的每日刷新判定。"""
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    cache_file = tmp_path / "symbols_ashare.json"
    pool_cfg = SymbolsConfig(
        calendar="cn_stock",
        timezone="Asia/Shanghai",
        kind="ashare",
        file=str(cache_file),
        update_at="09:15",
        sources=["eastmoney", "sina"],
    )

    class _FailingSource:
        name = "eastmoney"

        async def fetch_symbols(self):
            raise RuntimeError("rate limited")

    class _OkSource:
        name = "sina"

        async def fetch_symbols(self):
            return {"sz.300750": "宁德时代", "sh.600000": "浦发银行"}

    svc = SymbolPoolService(
        pool_cfg,
        pool_name="cn_ashare",
        sources=[_FailingSource(), _OkSource()],
    )
    assert svc.load() is False
    assert svc.needs_refresh() is True

    payload = await svc.sync(save=True)
    assert payload["source"] == "sina"
    assert "symbols" not in payload
    assert payload["names"] == {"sh.600000": "浦发银行", "sz.300750": "宁德时代"}
    assert cache_file.is_file()

    # 重新实例化并从本地 JSON 载入
    svc2 = SymbolPoolService(pool_cfg, pool_name="cn_ashare", sources=[_OkSource()])
    assert svc2.load() is True
    assert svc2.symbols == ["sh.600000", "sz.300750"]

    tz = ZoneInfo("Asia/Shanghai")
    # 同一天 09:15 之前更新过 -> 10:00 需要刷新；10:00 更新过 -> 14:00 不需要刷新
    assert should_refresh_daily_cache(
        "2026-11-26T08:00:00+08:00",
        "09:15",
        "Asia/Shanghai",
        now=datetime(2026, 11, 26, 10, 0, tzinfo=tz),
    ) is True
    assert should_refresh_daily_cache(
        "2026-11-26T09:16:00+08:00",
        "09:15",
        "Asia/Shanghai",
        now=datetime(2026, 11, 26, 14, 0, tzinfo=tz),
    ) is False
    assert should_refresh_daily_cache(
        "2026-11-26T09:16:00+08:00",
        None,
        "Asia/Shanghai",
        now=datetime(2026, 11, 27, 14, 0, tzinfo=tz),
    ) is False

    # 验证 max_stale_days 失效边界：未超期失败沿用旧缓存，超期失败直接 Fail-Fast
    svc_fail = SymbolPoolService(
        pool_cfg,
        pool_name="cn_ashare",
        sources=[_FailingSource()],
        refresh_retry_seconds=60.0,
        max_stale_days=7,
    )
    assert svc_fail.load() is True
    # 缓存刚刚写入，模拟次日 10:00（未超 7 天）例行刷新失败 -> 沿用旧缓存不抛错
    next_day = datetime.now(tz) + timedelta(days=1)
    assert await svc_fail.ensure_ready(save=False, now=next_day) is False
    assert svc_fail.symbols == ["sh.600000", "sz.300750"]
    # 模拟超过 7 天未刷新 -> 缓存失效，刷新失败直接抛错
    stale_day = datetime.now(tz) + timedelta(days=8)
    assert svc_fail.is_cache_valid(now=stale_day) is False
    with pytest.raises(RuntimeError, match="All symbol sources failed"):
        await svc_fail.ensure_ready(save=False, now=stale_day)


def test_limiter_registry_shared_across_sources_and_explicit_ref():
    """验证顶层 limiters 配置通过 RateLimiterRegistry 跨 provider 与 symbol source 共享及显式引用覆盖。"""
    from cq.data.config.living import LimiterConfig, SourceItemConfig
    from cq.data.living.limiter import RateLimiterRegistry
    from cq.data.living.provider.eastmoney import EastMoneyAShareProvider
    from cq.data.living.symbols import EastMoneyAShareSymbolSource

    RateLimiterRegistry.clear()
    try:
        cfg = _build_test_config(include_index=False)
        cfg.limiters = {
            "eastmoney": LimiterConfig(concurrency=1, min_interval=1.5, jitter=(0.1, 0.2), rpm=30),
            "em_strict": LimiterConfig(concurrency=1, min_interval=3.0, jitter=(0.0, 0.0), rpm=10),
        }
        rt = LivingRuntime(cfg, calendar_factory=lambda cal_cfg, name: _StubCalendar())

        p_default = EastMoneyAShareProvider(
            ProviderConfig(name="eastmoney"),
            rate_limiter=rt.context.limiters.get("eastmoney"),
        )
        s_default = EastMoneyAShareSymbolSource(
            SourceItemConfig(name="eastmoney"),
            rate_limiter=rt.context.limiters.get("eastmoney"),
        )
        assert p_default._rate_limiter is s_default._limiter
        assert p_default._rate_limiter.concurrency == 1
        assert p_default._rate_limiter.min_interval == 1.5
        assert p_default._rate_limiter.rpm == 30

        p_strict = EastMoneyAShareProvider(
            ProviderConfig(name="eastmoney", limiter="em_strict"),
            rate_limiter=rt.context.limiters.get("em_strict"),
        )
        assert p_strict._rate_limiter is not p_default._rate_limiter
        assert p_strict._rate_limiter.min_interval == 3.0
        assert p_strict._rate_limiter.rpm == 10
    finally:
        RateLimiterRegistry.clear()


def test_runtime_health_includes_calendars_and_symbols(tmp_path):
    """验证 get_health 汇总 calendars 与 symbols 状态，并在无有效缓存或过期时触发 degraded。"""
    from datetime import datetime
    from cq.data.living.calendar import TradeCalendarService
    from cq.data.config.living import CalendarConfig, SymbolsConfig
    from cq.data.living.symbols import SymbolPoolService

    now_local = datetime.now().astimezone()
    today_str = now_local.date().isoformat()
    year_str = str(now_local.year)

    cfg = _build_test_config(include_index=False)
    cfg.calendars = {
        "cn_stock": CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json")),
    }
    cfg.symbols = {
        "cn_ashare": SymbolsConfig(calendar="cn_stock", update_at="09:15", timezone="Asia/Shanghai", kind="ashare", file=str(tmp_path / "sym.json")),
    }
    cfg.streams[0].symbols = "cn_ashare"

    cal_svc = TradeCalendarService(cfg.calendars["cn_stock"], market="cn_stock")
    cal_svc._set_trading_days([today_str], start_date=f"{year_str}-01-01", end_date=f"{year_str}-12-31")
    cal_svc._active_source = "szse"
    cal_svc._updated_at = now_local.isoformat(timespec="milliseconds")

    sym_svc = SymbolPoolService(cfg.symbols["cn_ashare"], pool_name="cn_ashare")
    sym_svc._symbols = ["sh.600000", "sz.000001"]
    sym_svc._active_source = "eastmoney"
    sym_svc._updated_at = now_local.isoformat(timespec="milliseconds")

    runtime = LivingRuntime(
        cfg,
        calendar_factory=lambda cal_cfg, name: cal_svc,
        symbol_pool_factory=lambda sym_cfg, name: sym_svc,
    )

    health_ok = runtime.get_health(ws_clients=1)
    assert health_ok["status"] == "ok"
    assert health_ok["calendars"]["cn_stock"]["source"] == "szse"
    assert health_ok["calendars"]["cn_stock"]["total_days"] == 1
    assert health_ok["symbols"]["cn_ashare"]["count"] == 2
    assert health_ok["symbols"]["cn_ashare"]["valid"] is True

    # 有可用缓存时偶发刷新失败只暴露 last_error，不误报 degraded
    sym_svc._last_error = "transient timeout"
    health_warn = runtime.get_health()
    assert health_warn["status"] == "ok"
    assert health_warn["symbols"]["cn_ashare"]["last_error"] == "transient timeout"

    # 缓存过期失效时触发 degraded
    sym_svc._updated_at = "2020-01-01T09:15:00.000+08:00"
    health_deg = runtime.get_health()
    assert health_deg["status"] == "degraded"
    assert health_deg["symbols"]["cn_ashare"]["stale"] is True


def test_living_context_limiter_isolation():
    """验证不同 LivingContext 实例拥有完全隔离的 LimiterManager，不污染全局 RateLimiterRegistry。"""
    from cq.data.living.context import LivingContext
    from cq.data.living.limiter import RateLimiterRegistry

    RateLimiterRegistry.clear()
    try:
        cfg_a = LivingConfig(limiters={"eastmoney": LimiterConfig(concurrency=1, min_interval=2.0, rpm=20)})
        cfg_b = LivingConfig(limiters={"eastmoney": LimiterConfig(concurrency=2, min_interval=0.5, rpm=60)})
        ctx_a = LivingContext(cfg_a)
        ctx_b = LivingContext(cfg_b)

        lim_a = ctx_a.limiters.get("eastmoney")
        lim_b = ctx_b.limiters.get("eastmoney")
        assert lim_a is not lim_b
        assert lim_a.min_interval == 2.0 and lim_a.rpm == 20
        assert lim_b.min_interval == 0.5 and lim_b.rpm == 60
        assert "eastmoney" not in RateLimiterRegistry.list_registered()
    finally:
        RateLimiterRegistry.clear()


@pytest.mark.asyncio
async def test_runtime_end_to_end_limiter_wiring_across_stream_symbols_and_timeseries(tmp_path):
    """验证 LivingRuntime 默认工厂将 context.limiters 注入 StreamRunner、SymbolPoolService 与 EastMoneyDailyKlineSource。"""
    from cq.data.config.living import SymbolsConfig, TimeseriesConfig
    from cq.data.living.limiter import RateLimiterRegistry
    from cq.data.living.timeseries.eastmoney import EastMoneyDailyKlineSource

    RateLimiterRegistry.clear()
    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-11-27"])
    sym_file = tmp_path / "sym.json"

    cfg = LivingConfig(
        storage=StorageConfig(enabled=False, dir=str(tmp_path)),
        calendars={"cn_stock": CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None)},
        symbols={
            "cn_ashare": SymbolsConfig(
                calendar="cn_stock",
                timezone="Asia/Shanghai",
                kind="ashare",
                file=str(sym_file),
                update_at=None,
                sources=[SourceItemConfig(name="eastmoney")],
            )
        },
        limiters={"eastmoney": LimiterConfig(concurrency=1, min_interval=2.5, rpm=12)},
        streams=[
            StreamConfig(
                flush=FlushConfig(archive="15:05"),
                table="ashare.snapshot.living",
                calendar="cn_stock",
                symbols="cn_ashare",
                sources=[ProviderConfig(name="eastmoney")],
            )
        ],
        timeseries=[
            TimeseriesConfig(
                update_at="15:05",
                table="ashare.kline.1d.raw.living",
                calendar="cn_stock",
                sources=[SourceItemConfig(name="eastmoney")],
            )
        ],
    )
    rt = LivingRuntime(cfg)
    expected_limiter = rt.context.limiters.get("eastmoney")
    assert expected_limiter.min_interval == 2.5
    assert expected_limiter.rpm == 12

    await rt.runners["ashare.snapshot.living"].open()
    try:
        em_provider = rt.runners["ashare.snapshot.living"]._chain.active_slot.item
        assert em_provider._rate_limiter is expected_limiter
    finally:
        await rt.runners["ashare.snapshot.living"].close()

    rt.scheduled_runners["ashare.kline.1d.raw.living"].open()
    em_ts_src = rt.scheduled_runners["ashare.kline.1d.raw.living"]._sources[0]
    assert isinstance(em_ts_src, EastMoneyDailyKlineSource)
    assert em_ts_src._provider._rate_limiter is expected_limiter
    await rt.scheduled_runners["ashare.kline.1d.raw.living"].close()

    assert rt._symbol_pools["cn_ashare"]._limiters is rt.context.limiters
    assert RateLimiterRegistry.get("eastmoney") is not expected_limiter
    assert RateLimiterRegistry.get("eastmoney").rpm != 12


@pytest.mark.asyncio
async def test_stream_runner_priority_symbol_isolation_and_cooldown_skip(tmp_path):
    """验证 StreamRunner 按 priority 排序、标的池异常隔离，以及东财冷却期直接跳过不阻塞。"""
    from cq.data.living.calendar.service import TradeCalendarService
    from cq.data.living.context import LivingContext
    from cq.data.living.provider.eastmoney import EastMoneyAShareProvider

    class _NamedProvider(BaseQuoteProvider):
        def __init__(self, cfg: ProviderConfig) -> None:
            super().__init__(cfg)
            self.name = cfg.name
            self.requires_symbols = True
            self.supports_full_market = False

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table="t", sample_count=1)

        async def fetch_quotes(self, symbols=None):
            return []

    cal = TradeCalendarService(CalendarConfig(update_at=None, sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(tmp_path / "cal.json")))
    cfg = StreamConfig(
        flush=FlushConfig(archive="15:05"),
        table="ashare.snapshot.living",
        calendar="cn_stock",
        fallback=FallbackConfig(max_failures=1, health_check="30s"),
        sources=[
            ProviderConfig(name="backup_p2", priority=2),
            ProviderConfig(name="primary_p1", priority=1),
        ],
    )
    runner = StreamRunner(
        cfg,
        cal,
        LivingContext(LivingConfig()).cache,
        provider_factory=lambda pcfg, _: _NamedProvider(pcfg),
    )
    await runner.open()
    assert runner.active_provider_name == "primary_p1"
    assert await runner.poll_once() == 0
    assert runner.active_provider_name == "primary_p1"
    assert runner._chain.consecutive_failures == 0
    assert runner.is_connected is True
    await runner.close()

    em = EastMoneyAShareProvider(ProviderConfig(name="eastmoney"), interval="60s")
    em._last_poll_completed_at = 10**12
    runner_em = StreamRunner(
        StreamConfig(flush=FlushConfig(archive="15:05"), table="ashare.snapshot.living", calendar="cn_stock", sources=[ProviderConfig(name="eastmoney")]),
        cal,
        LivingContext(LivingConfig()).cache,
        provider_factory=lambda _, __: em,
    )
    await runner_em.open()
    try:
        assert await runner_em.poll_once() == 0
    finally:
        await runner_em.close()


@pytest.mark.asyncio
async def test_runtime_start_rollback_and_server_serve_forever_cleanup(tmp_path):
    """验证 LivingRuntime.start 半途失败回滚与 WS serve_forever 启动失败清理。"""
    import cq.data.living.server as server_mod

    closed_tables: list[str] = []

    class _OpenControlProvider(BaseQuoteProvider):
        def __init__(self, cfg: ProviderConfig, table: str, fail_open: bool) -> None:
            super().__init__(cfg)
            self.name = cfg.name
            self.table = table
            self._fail_open = fail_open

        async def open(self) -> None:
            if self._fail_open:
                raise ConnectionError("open boom")

        async def close(self) -> None:
            closed_tables.append(self.table)

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table=self.table, sample_count=0)

        async def fetch_quotes(self, symbols=None):
            return []

    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-11-27"])
    cfg = LivingConfig(
        storage=StorageConfig(enabled=False),
        server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
        calendars={"cn_stock": CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None)},
        streams=[
            StreamConfig(flush=FlushConfig(archive="15:05"), table="s1.snapshot", calendar="cn_stock", sources=[ProviderConfig(name="p1")]),
            StreamConfig(flush=FlushConfig(archive="15:05"), table="s2.snapshot", calendar="cn_stock", sources=[ProviderConfig(name="p2")]),
        ],
    )
    rt = LivingRuntime(
        cfg,
        provider_factory=lambda pcfg, tbl: _OpenControlProvider(pcfg, tbl, fail_open=(tbl == "s2.snapshot")),
    )
    with pytest.raises(RuntimeError, match="所有驱动均初始化失败"):
        await rt.start()
    assert "s1.snapshot" in closed_tables

    cfg_ok = LivingConfig(
        storage=StorageConfig(enabled=False),
        server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
        calendars={"cn_stock": CalendarConfig(sources=[], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None)},
    )
    rt_ok = LivingRuntime(cfg_ok)
    server = LivingWSServer(rt_ok, cfg_ok.server, manage_runtime=True)

    async def _fail_serve(*args, **kwargs):
        raise OSError("address already in use")

    orig_serve = server_mod.serve
    server_mod.serve = _fail_serve
    try:
        with pytest.raises(OSError, match="address already in use"):
            await server.serve_forever()
        assert not rt_ok.scheduler.is_running
    finally:
        server_mod.serve = orig_serve


@pytest.mark.asyncio
async def test_runtime_health_prepare_order_force_stop_and_push_config(tmp_path):
    """验证 health 分类/archive_error、prepare 自愈顺序、强杀刷盘、跨日补偿不提前拉取及 push_window 校验。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from cq.data.config.living import EventConfig, FieldConfig, TimeseriesConfig
    from cq.data.living.context import LivingContext
    from cq.data.living.model import TableFetchResult
    from cq.data.living.scheduled_runner import ScheduledTableRunner
    from cq.data.living.table_source import BaseTableSource, EastMoneyScheduledBase

    tz_sh = ZoneInfo("Asia/Shanghai")
    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-11-26", "2026-11-27"])

    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
        server=ServerConfig(ws="ws://127.0.0.1:0/ws"),
        calendars={"cn_stock": CalendarConfig(sources=[SourceItemConfig(name="szse")], sessions=["09:30-11:30", "13:00-15:00"], timezone="Asia/Shanghai", file=str(cal_file), update_at=None)},
        limiters={"em_custom": LimiterConfig(concurrency=1, min_interval=0.0, rpm=7)},
        streams=[StreamConfig(flush=FlushConfig(archive="15:05"), table="aindex.snapshot.living", calendar="cn_stock", sources=[ProviderConfig(name="sina")])],
        events=[EventConfig(update_at="18:00", table="ashare.dragon_tiger.eastmoney.living", calendar="cn_stock", sources=[SourceItemConfig(name="eastmoney")])],
        fields=[FieldConfig(update_at="15:30", table="ashare.concept.eastmoney.living", calendar="cn_stock", sources=[SourceItemConfig(name="eastmoney", limiter="em_custom")])],
        timeseries=[TimeseriesConfig(update_at="15:05", table="ashare.kline.1d.raw.living", calendar="cn_stock", sources=[SourceItemConfig(name="sina")])],
    )

    class _DummyFieldSource(EastMoneyScheduledBase):
        def _fetch_sync(self, trade_date: str):
            return ["symbol", "board"], [{"symbol": "sh.600000", "board": "B1"}]

    class _DummySource(BaseTableSource):
        name = "stub"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            return TableFetchResult(columns=["symbol"], rows=[], source="stub")

    class _BlockingProvider(BaseQuoteProvider):
        name = "sina"
        table = "aindex.snapshot.living"
        requires_symbols = False
        supports_full_market = True

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider="sina", table="aindex.snapshot.living", sample_count=1)

        async def fetch_quotes(self, symbols=None):
            return [
                AIndexSnapshotFrame(
                    symbol="sh.000001",
                    timestamp=1795762800000,
                    datetime="2026-11-27 14:59:00",
                    price=3000.0,
                    open=3000.0,
                    high=3010.0,
                    low=2990.0,
                    close=3000.0,
                    preclose=2995.0,
                    volume=100.0,
                    amount=1000.0,
                )
            ]

    rt = LivingRuntime(
        cfg,
        provider_factory=lambda _, __: _BlockingProvider(ProviderConfig(name="sina")),
        event_source_factory=lambda s, _, **kw: _DummySource(s, **kw),
        field_source_factory=lambda s, _, **kw: _DummyFieldSource(s, **kw),
        timeseries_source_factory=lambda s, _, **kw: _DummySource(s, **kw),
    )

    # 1) get_health 独立分类与 archive_error
    health_ok = rt.get_health()
    assert "ashare.kline.1d.raw.living" in health_ok["timeseries"]
    assert "ashare.kline.1d.raw.living" not in health_ok["fields"]
    rt._archive_runners["aindex.snapshot.living"]._last_error = "archive io error"
    health_deg = rt.get_health()
    assert health_deg["status"] == "degraded"
    assert health_deg["streams"]["aindex.snapshot.living"]["archive_error"] == "archive io error"
    rt._archive_runners["aindex.snapshot.living"]._last_error = None

    # 2) prepare() 先 heal_pending 再 load_watermark，且 EastMoneyScheduledBase 消费显式 limiter
    observed: list[str] = []
    orig_heal = rt._scheduled_storage.heal_pending
    orig_load = rt.scheduled_runners["ashare.concept.eastmoney.living"].load_watermark

    async def _spy_heal(table, *args, **kwargs):
        if table == "ashare.concept.eastmoney.living":
            observed.append("heal")
        return await orig_heal(table, *args, **kwargs)

    def _spy_load(*args, **kwargs):
        observed.append("load_watermark")
        return orig_load(*args, **kwargs)

    rt._scheduled_storage.heal_pending = _spy_heal
    rt.scheduled_runners["ashare.concept.eastmoney.living"].load_watermark = _spy_load
    await rt.prepare()
    assert observed == ["heal", "load_watermark"]

    rt.scheduled_runners["ashare.concept.eastmoney.living"].open()
    res_field = await rt.scheduled_runners["ashare.concept.eastmoney.living"]._sources[0].fetch("ashare.concept.eastmoney.living", "2026-11-27")
    assert len(res_field.rows) == 1
    assert len(rt.context.limiters.get("em_custom")._window) == 1
    await rt.scheduled_runners["ashare.concept.eastmoney.living"].close()

    # 3) 超时强杀仍将微批缓冲刷盘至 .staging
    await rt.runners["aindex.snapshot.living"].open()
    await rt.runners["aindex.snapshot.living"].poll_once()

    class _HungJob:
        name = "hung"

        async def run(self, stop_event: asyncio.Event) -> None:
            await asyncio.sleep(30.0)

    rt.scheduler.add_job(_HungJob())
    stop_ev = rt.context.reset_stop_event()
    rt.scheduler.start(stop_ev)
    rt.context.request_stop()
    await rt.scheduler.stop(timeout=0.05)
    await rt._close_runners()
    assert rt._stream_storages["aindex.snapshot.living"].has_staged_data("2026-11-27") is True

    # 4) events 跨日补偿落盘后在 update_at 前不提前拉取今日数据
    fetch_count = 0

    class _CountingEventSrc(BaseTableSource):
        name = "eastmoney"

        async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
            nonlocal fetch_count
            fetch_count += 1
            return TableFetchResult(columns=["symbol"], rows=[], source="eastmoney", trade_date=trade_date)

    cal = rt.context.calendars["cn_stock"]
    ctx = LivingContext(cfg)
    ev_runner = ScheduledTableRunner(
        EventConfig(calendar="cn_stock", table="ashare.dragon_tiger.eastmoney.living", update_at="18:00", sources=[SourceItemConfig(name="eastmoney")]),
        kind="events",
        calendar=cal,
        context=ctx,
        storage=rt._scheduled_storage,
        source_factory=lambda s, _, **kw: _CountingEventSrc(s),
    )
    ev_runner._pending_save = TableFetchResult(
        columns=["symbol", "datetime", "timestamp"],
        rows=[
            {
                "symbol": "sh.600000",
                "datetime": "2026-11-26T15:00:00.000+08:00",
                "timestamp": int(datetime(2026, 11, 26, 15, 0, tzinfo=tz_sh).timestamp() * 1000),
            }
        ],
        source="eastmoney",
        trade_date="2026-11-26",
    )
    ev_runner._updated_at = "2026-11-26T18:05:00+08:00"
    assert await ev_runner.poll_once(now=datetime(2026, 11, 27, 9, 0, tzinfo=tz_sh)) is False
    assert ev_runner._pending_save is None
    assert fetch_count == 0

    # 5) 校验 push_window 负值拒绝与 health 包含 delivery_mode
    with pytest.raises(ValueError, match="push_window"):
        StreamConfig(
            table="aindex.snapshot.living",
            calendar="cn_stock",
            push_window="-10ms",
            flush=FlushConfig(archive="15:05"),
        )
    assert rt.get_health()["streams"]["aindex.snapshot.living"]["delivery_mode"] == "poll"


@pytest.mark.asyncio
async def test_rate_limiter_rpm_window_and_concurrency_semaphore(monkeypatch):
    """验证 AsyncRateLimiter 的 concurrency 信号量与 rpm 滑动窗口限流分支。"""
    from cq.data.living.limiter import AsyncRateLimiter

    sleep_calls: list[float] = []
    clock = {"now": 100.0}

    async def _fake_sleep(sec: float) -> None:
        sleep_calls.append(sec)
        clock["now"] += sec

    monkeypatch.setattr("cq.data.living.limiter.asyncio.sleep", _fake_sleep)
    monkeypatch.setattr("cq.data.living.limiter.time.monotonic", lambda: clock["now"])

    limiter = AsyncRateLimiter(concurrency=1, min_interval=0.0, rpm=2)
    async with limiter.slot():
        pass
    async with limiter:
        pass
    # 第 3 次请求仍在 60s 窗口内，应触发 rpm 窗口等待
    async with limiter.slot():
        pass
    assert len(sleep_calls) == 1
    assert sleep_calls[0] > 59.0


@pytest.mark.asyncio
async def test_living_ws_server_logs_query_and_subscription():
    """验证 LivingWSServer 支持 logs 一次性查询、subscribe_logs 实时订阅与 unsubscribe_logs 退订。"""
    from cq.data.logger import log_broadcaster

    log_broadcaster.clear_history()
    log_broadcaster.publish(
        {
            "timestamp": "2026-12-02 15:00:00.000",
            "level": "INFO",
            "logger": "cq.data.living.runtime",
            "service": "living",
            "message": "seed living log",
        }
    )

    cfg = _build_test_config(include_index=False)
    rt = LivingRuntime(cfg)
    server = LivingWSServer(rt, cfg.server, manage_runtime=False)
    async with server:
        ws_uri = f"ws://127.0.0.1:{server.bound_port}/ws"
        async with websockets.connect(ws_uri) as ws:
            # 1) 一次性 logs 查询
            await ws.send(json.dumps({"op": "logs", "req_id": "q1", "limit": 10, "service": "living", "keyword": "seed living"}))
            logs_resp = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert logs_resp["type"] == "logs"
            assert logs_resp["req_id"] == "q1"
            assert len(logs_resp["items"]) == 1
            assert logs_resp["items"][0]["message"] == "seed living log"

            # 2) subscribe_logs + 实时推流 + unsubscribe_logs
            await ws.send(json.dumps({"op": "subscribe_logs", "req_id": "s1", "history": 10, "level": "WARNING"}))
            ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert ack["type"] == "ack" and ack["op"] == "subscribe_logs"

            # history 仅包含 INFO，被 WARNING 过滤后应为空列表
            hist = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert hist["type"] == "logs_history"
            assert hist["items"] == []

            # 发布 INFO (应被过滤) 与 ERROR (应实时推送)
            log_broadcaster.publish({"level": "INFO", "service": "living", "logger": "x", "message": "ignored info"})
            log_broadcaster.publish({"level": "ERROR", "service": "living", "logger": "x", "message": "alert error"})
            pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert pushed["type"] == "log"
            assert pushed["data"]["message"] == "alert error"

            await ws.send(json.dumps({"op": "unsubscribe_logs", "req_id": "u1"}))
            unsub_ack = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert unsub_ack["type"] == "ack" and unsub_ack["op"] == "unsubscribe_logs"


@pytest.mark.asyncio
async def test_runtime_start_calendar_sync_offline_mock(tmp_path, monkeypatch):
    """验证 LivingRuntime.start 在无本地日历缓存时通过 Mock 日历源完成同步与失败隔离（全离线）。"""
    from cq.data.living.calendar import CalendarSourceRegistry

    class _MockCalendarSource:
        def __init__(self, name: str, *, fail: bool = False) -> None:
            self.name = name
            self._fail = fail
            self.closed = False

        async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
            if self._fail:
                raise ConnectionError("mock network down")
            return {start_date: True}

        async def close(self) -> None:
            self.closed = True

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb) -> None:
            await self.close()

    class _StubProvider(BaseQuoteProvider):
        name = "p1"
        table = "s1.snapshot"

        async def open(self) -> None:
            return None

        async def close(self) -> None:
            return None

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider="p1", table="s1.snapshot", sample_count=0)

        async def fetch_quotes(self, symbols=None):
            return []

    cal_file = tmp_path / "missing_cal.json"
    cfg = LivingConfig(
        storage=StorageConfig(enabled=False),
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
                flush=FlushConfig(archive="15:05"),
                table="s1.snapshot",
                calendar="cn_stock",
                sources=[ProviderConfig(name="p1")],
            )
        ],
    )

    fail_src = _MockCalendarSource("szse", fail=True)
    monkeypatch.setattr(CalendarSourceRegistry, "create", classmethod(lambda cls, src_cfg: fail_src))
    rt_fail = LivingRuntime(cfg, provider_factory=lambda pcfg, _: _StubProvider(pcfg))
    with pytest.raises(RuntimeError, match="mock network down"):
        await rt_fail.start()
    assert fail_src.closed is True
    assert not rt_fail.scheduler.is_running

    ok_src = _MockCalendarSource("szse", fail=False)
    monkeypatch.setattr(CalendarSourceRegistry, "create", classmethod(lambda cls, src_cfg: ok_src))
    rt_ok = LivingRuntime(cfg, provider_factory=lambda pcfg, _: _StubProvider(pcfg))
    await rt_ok.start()
    try:
        assert ok_src.closed is True
        assert cal_file.is_file()
        assert rt_ok.scheduler.is_running
    finally:
        await rt_ok.stop()



@pytest.mark.asyncio
async def test_stream_runner_close_delay_captures_trailing_frame(tmp_path: Path) -> None:
    """交易时段由 True -> False 时按 close_delay 等待并精确补采 1 帧再刷盘休眠；close_delay=0s 不补采。"""

    class _SeqCalendar(_StubCalendar):
        def __init__(self, states: list[bool]) -> None:
            super().__init__(in_session=states[0])
            self._states = list(states)
            self._idx = 0

        def is_in_session(self, dt=None) -> bool:
            val = self._states[min(self._idx, len(self._states) - 1)]
            self._idx += 1
            return val

    # 1. close_delay=0.05s: 2 次盘中采集后进入休眠，等待后补采 1 次（总计 3 次）
    cal = _SeqCalendar([True, True, False, False, False])
    p1 = _MockQuoteProvider("p1", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True)
    cache = SnapshotCache()
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.02s",
        close_delay="0.05s",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        sources=[ProviderConfig(name="p1")],
    )
    runner = StreamRunner(
        cfg, cal, cache, provider_factory=lambda *_: p1, max_idle_sleep_seconds=0.05
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(runner.run(stop_event))
    await asyncio.sleep(0.18)
    stop_event.set()
    await asyncio.wait_for(task, timeout=2.0)
    await runner.close()
    assert p1.fetch_calls == 3

    # 2. close_delay=0s: 仅盘中 2 次，不补采
    cal2 = _SeqCalendar([True, True, False, False, False])
    p2 = _MockQuoteProvider("p2", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True)
    cfg_zero = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.02s",
        close_delay="0s",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        sources=[ProviderConfig(name="p2")],
    )
    runner2 = StreamRunner(
        cfg_zero, cal2, SnapshotCache(), provider_factory=lambda *_: p2, max_idle_sleep_seconds=0.05
    )
    stop2 = asyncio.Event()
    task2 = asyncio.create_task(runner2.run(stop2))
    await asyncio.sleep(0.12)
    stop2.set()
    await asyncio.wait_for(task2, timeout=2.0)
    await runner2.close()
    assert p2.fetch_calls == 2


@pytest.mark.asyncio
async def test_stream_runner_close_delay_interrupted_by_stop_event() -> None:
    """close_delay 等待期间收到 stop_event 应立即退出，不阻塞停机。"""

    class _SeqCalendar(_StubCalendar):
        def __init__(self) -> None:
            super().__init__(in_session=True)
            self._calls = 0

        def is_in_session(self, dt=None) -> bool:
            self._calls += 1
            return self._calls == 1

    p1 = _MockQuoteProvider("p1", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True)
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.02s",
        close_delay="5s",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        sources=[ProviderConfig(name="p1")],
    )
    runner = StreamRunner(
        cfg, _SeqCalendar(), SnapshotCache(), provider_factory=lambda *_: p1, max_idle_sleep_seconds=0.05
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    task = asyncio.create_task(runner.run(stop_event))
    await asyncio.sleep(0.06)
    stop_event.set()
    await asyncio.wait_for(task, timeout=1.0)
    elapsed = loop.time() - t0
    await runner.close()
    assert elapsed < 1.0
    assert p1.fetch_calls == 1


@pytest.mark.asyncio
async def test_stream_runner_async_flush_chunk_non_blocking_and_no_overlap() -> None:
    """后台异步 flush_chunk 不阻塞主轮询且在刷盘未完成期间不重复派发任务。"""

    class _SlowStorage:
        def __init__(self) -> None:
            self.pending = 5
            self.flush_calls = 0
            self.in_flight = 0
            self.max_in_flight = 0

        def pending_count(self) -> int:
            return self.pending

        async def flush_chunk(self) -> int:
            self.flush_calls += 1
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            await asyncio.sleep(0.12)
            flushed = self.pending
            self.pending = 0
            self.in_flight -= 1
            return flushed

    slow_storage = _SlowStorage()
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.05s",
        flush=FlushConfig(chunk="1s", archive="15:05"),
        sources=[ProviderConfig(name="p1")],
    )
    p1 = _MockQuoteProvider("p1", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True)
    runner = StreamRunner(cfg, _StubCalendar(), SnapshotCache(), provider_factory=lambda *_: p1, storage=slow_storage)
    # 强制触发已到期窗口
    runner._last_flush_mono -= 5.0

    loop = asyncio.get_running_loop()
    t0 = loop.time()
    await runner.flush_chunk_if_due()
    # 必须立即返回（远小于 flush_chunk 耗时 0.12s）
    assert (loop.time() - t0) < 0.05
    # 让出一次事件循环使后台 task 启动
    await asyncio.sleep(0)

    # 未完成期间再触发不得重叠派发
    await runner.flush_chunk_if_due()
    assert slow_storage.flush_calls == 1
    assert slow_storage.max_in_flight == 1

    await runner.close()
    assert slow_storage.pending == 0


@pytest.mark.asyncio
async def test_stream_runner_flush_failure_updates_cooldown_and_close_still_flushes() -> None:
    """后台刷盘异常时应推进冷却时间防止 3s 高频重试，且 close() 仍会执行最终兜底刷盘。"""

    class _FlakyStorage:
        def __init__(self) -> None:
            self.pending = 3
            self.calls = 0

        def pending_count(self) -> int:
            return self.pending

        async def flush_chunk(self) -> int:
            self.calls += 1
            if self.calls == 1:
                raise OSError("transient disk error")
            flushed = self.pending
            self.pending = 0
            return flushed

    flaky = _FlakyStorage()
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.05s",
        flush=FlushConfig(chunk="1s", archive="15:05"),
        sources=[ProviderConfig(name="p1")],
    )
    p1 = _MockQuoteProvider("p1", "ashare.snapshot.living", requires_symbols=False, supports_full_market=True)
    runner = StreamRunner(cfg, _StubCalendar(), SnapshotCache(), provider_factory=lambda *_: p1, storage=flaky)
    runner._last_flush_mono -= 5.0

    await runner.flush_chunk_if_due()
    await asyncio.sleep(0.02)
    assert flaky.calls == 1

    # 失败后 _last_flush_mono 已更新，紧接着再检查不应高频重试
    await runner.flush_chunk_if_due()
    await asyncio.sleep(0.02)
    assert flaky.calls == 1

    # close() 仍会独立执行最后一次兜底 flush_chunk
    await runner.close()
    assert flaky.calls == 2
    assert flaky.pending == 0


@pytest.mark.asyncio
async def test_stream_runner_push_poll_failover_and_incremental_ws(tmp_path) -> None:
    """验证 StreamRunner push/poll 双模式切换、忽略 interval、主备恢复与 WS 增量推送契约。"""
    from cq.data.living.storage import StreamStorage

    class _PushPrimaryProvider(BaseQuoteProvider[AShareSnapshotFrame]):
        source_name = "push_src"
        supported_table = "ashare.snapshot.living"
        delivery_mode = "push"
        requires_symbols = True
        supports_full_market = False

        def __init__(self, cfg: ProviderConfig) -> None:
            super().__init__(cfg)
            self.queue: asyncio.Queue[List[AShareSnapshotFrame] | Exception] = asyncio.Queue()
            self.healthy = True
            self.fetch_calls = 0

        async def probe(self) -> ProbeResult:
            return ProbeResult(
                ok=self.healthy,
                latency_ms=1.0,
                provider=self.name,
                table=self.supported_table,
                sample_count=1 if self.healthy else 0,
                error=None if self.healthy else "push down",
            )

        async def fetch_quotes(self, symbols=None):
            self.fetch_calls += 1
            if not self.healthy:
                raise RuntimeError("push baseline down")
            return [
                AShareSnapshotFrame(
                    symbol=s,
                    timestamp=1797318000000,
                    datetime="2026-12-15T15:00:00.000+08:00",
                    price=10.0,
                    open=10.0,
                    high=10.0,
                    low=10.0,
                    close=10.0,
                    preclose=10.0,
                    volume=100.0,
                    amount=1000.0,
                )
                for s in (symbols or [])
            ]

        async def wait_push_quotes(self, symbols=None, *, timeout=None, coalesce_seconds=0.05):
            if self.fetch_calls == 0:
                return await self.fetch_quotes(symbols)
            item = await asyncio.wait_for(self.queue.get(), timeout=timeout)
            if isinstance(item, Exception):
                raise item
            return item

    class _PollBackupProvider(_MockQuoteProvider):
        pass

    # 非 push 驱动默认 wait_push_quotes 必须显式抛出 NotImplementedError
    poll_backup = _PollBackupProvider("tencent", "ashare.snapshot.living")
    with pytest.raises(NotImplementedError):
        await poll_backup.wait_push_quotes(["sh.600000"])

    push_primary = _PushPrimaryProvider(ProviderConfig(name="push_src", priority=1))
    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-12-15"])
    cfg = LivingConfig(
        storage=StorageConfig(enabled=True, dir=str(tmp_path)),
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
                # 故意把 interval 设很大，验证 push 模式完全不受 interval 控制
                interval="60s",
                push_window="0ms",
                flush=FlushConfig(chunk="10m", archive="15:05"),
                fallback=FallbackConfig(max_failures=1, health_check="0.01s"),
                sources=[
                    ProviderConfig(name="push_src", priority=1),
                    ProviderConfig(name="tencent", priority=2),
                ],
            )
        ],
    )

    def _factory(pcfg: ProviderConfig, table: str) -> BaseQuoteProvider:
        if pcfg.name == "push_src":
            return push_primary
        return poll_backup

    rt = LivingRuntime(
        cfg,
        provider_factory=_factory,
        calendar_factory=lambda *_: _StubCalendar(in_session=True),
        symbols_override={"ashare.snapshot.living": ["sh.600000", "sz.000001"]},
        max_idle_sleep_seconds=0.05,
    )
    server = LivingWSServer(rt, cfg.server, manage_runtime=True)
    runner = rt.runners["ashare.snapshot.living"]
    storage = rt._stream_storages["ashare.snapshot.living"]
    assert isinstance(storage, StreamStorage)

    await server.start()
    try:
        # 1) 等待 push 冷启动基线完成（不应等待 interval=60s）
        for _ in range(40):
            if runner.active_provider_name == "push_src" and runner.active_delivery_mode == "push" and push_primary.fetch_calls >= 1:
                row_cnt, _, _ = rt.cache.get_table_meta("ashare.snapshot.living")
                if row_cnt == 2:
                    break
            await asyncio.sleep(0.02)
        assert rt.cache.get_table_meta("ashare.snapshot.living")[0] == 2

        # 2) WS 客户端全市场订阅先收 2 条基线，随后 push 1 条变更帧只增量推 1 条（不重发全量 2 条）
        async with websockets.connect(f"{server.ws_url}") as ws_all, websockets.connect(f"{server.ws_url}") as ws_watch:
            await ws_all.send(json.dumps({"op": "subscribe", "req_id": "all", "tables": ["ashare.snapshot.living"]}))
            await ws_watch.send(json.dumps({"op": "subscribe", "req_id": "w", "tables": ["ashare.snapshot.living"], "symbols": ["sz.000001"]}))

            assert json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))["type"] == "ack"
            baseline_all = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert baseline_all["count"] == 2

            assert json.loads(await asyncio.wait_for(ws_watch.recv(), timeout=2.0))["type"] == "ack"
            baseline_watch = json.loads(await asyncio.wait_for(ws_watch.recv(), timeout=2.0))
            assert baseline_watch["count"] == 1

            # 仅推送 sh.600000 更新帧 -> ws_all 只收 1 条增量，ws_watch 订阅 sz.000001 不应被无效推送
            await push_primary.queue.put(
                [
                    AShareSnapshotFrame(
                        symbol="sh.600000",
                        timestamp=1797318003000,
                        datetime="2026-12-15T15:00:03.000+08:00",
                        price=10.55,
                        open=10.0,
                        high=10.55,
                        low=10.0,
                        close=10.55,
                        preclose=10.0,
                        volume=200.0,
                        amount=2110.0,
                    )
                ]
            )
            delta_msg = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert delta_msg["count"] == 1
            assert delta_msg["data"][0][0] == "sh.600000"
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(ws_watch.recv(), timeout=0.08)

            # op="snapshot" (Pull) 仍返回全市场 2 条截面，且原样保留到内存缓冲
            await ws_all.send(json.dumps({"op": "snapshot", "req_id": "pull-1", "table": "ashare.snapshot.living"}))
            pull_msg = json.loads(await asyncio.wait_for(ws_all.recv(), timeout=2.0))
            assert pull_msg["req_id"] == "pull-1"
            assert pull_msg["count"] == 2
            assert storage.pending_count() == 3  # 2 基线 + 1 增量原样入内存缓冲

            # 3) push 故障立即触发降级到 poll 备源 tencent，随后恢复主源 push_src 并切回 push
            push_primary.healthy = False
            await push_primary.queue.put(RuntimeError("ws channel lost"))
            for _ in range(40):
                if runner.active_provider_name == "tencent" and runner.active_delivery_mode == "poll":
                    break
                await asyncio.sleep(0.02)
            assert runner.active_provider_name == "tencent"
            assert runner.active_delivery_mode == "poll"

            # 恢复 push_src 后显式触发一次 poll_once（模拟 poll 周期探活恢复）
            push_primary.healthy = True
            await runner.poll_once()
            assert runner.active_provider_name == "push_src"
            assert runner.active_delivery_mode == "push"
    finally:
        await server.stop()
        await rt.stop()


@pytest.mark.asyncio
async def test_stream_runner_run_push_silent_probe_max_failures_2_recovery_and_stop(tmp_path) -> None:
    """验证 max_failures=2 下静默探活失败不重置计数、poll->push 恢复不空睡 interval、及 stop_event 即时打断 push 等待。"""
    import time as _time

    class _SilentProbePushProvider(BaseQuoteProvider[AShareSnapshotFrame]):
        source_name = "push_src"
        supported_table = "ashare.snapshot.living"
        delivery_mode = "push"
        requires_symbols = True
        supports_full_market = False

        def __init__(self, cfg: ProviderConfig) -> None:
            super().__init__(cfg)
            self.healthy = True
            self.fetch_calls = 0
            self.waiting = asyncio.Event()

        async def probe(self) -> ProbeResult:
            return ProbeResult(
                ok=self.healthy,
                latency_ms=1.0,
                provider=self.name,
                table=self.supported_table,
                sample_count=1 if self.healthy else 0,
                error=None if self.healthy else "silent dead link",
            )

        async def fetch_quotes(self, symbols=None):
            self.fetch_calls += 1
            return [
                AShareSnapshotFrame(
                    symbol=s,
                    timestamp=1797318000000,
                    datetime="2026-12-15T15:00:00.000+08:00",
                    price=10.0,
                    open=10.0,
                    high=10.0,
                    low=10.0,
                    close=10.0,
                    preclose=10.0,
                    volume=100.0,
                    amount=1000.0,
                )
                for s in (symbols or [])
            ]

        async def wait_push_quotes(self, symbols=None, *, timeout=None, coalesce_seconds=0.05):
            if self.fetch_calls == 0:
                return await self.fetch_quotes(symbols)
            self.waiting.set()
            await asyncio.sleep(timeout if timeout is not None else 0.01)
            return []

    push_src = _SilentProbePushProvider(ProviderConfig(name="push_src", priority=1))
    poll_backup = _MockQuoteProvider("tencent", "ashare.snapshot.living")
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="60s",
        push_window="0ms",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        fallback=FallbackConfig(max_failures=2, health_check="0.01s"),
        sources=[
            ProviderConfig(name="push_src", priority=1),
            ProviderConfig(name="tencent", priority=2),
        ],
    )
    runner = StreamRunner(
        cfg,
        _StubCalendar(in_session=True),
        SnapshotCache(),
        provider_factory=lambda pcfg, _: push_src if pcfg.name == "push_src" else poll_backup,
        initial_symbols=["sh.600000"],
    )

    # 1) 基线预热
    assert await runner.push_once(timeout=0.01) == 1
    assert push_src.fetch_calls == 1

    # 2) 静默探活第 1 次失败：不重置也不双倍计数，且由备源兜底采回 1 帧
    push_src.healthy = False
    runner._last_push_activity_mono -= 1.0
    assert await runner.push_once(timeout=0.005) == 1
    assert runner.active_provider_name == "push_src"
    assert runner._chain.slots[0].consecutive_failures == 1
    assert poll_backup.fetch_calls == 1

    # 3) 静默探活第 2 次失败：达到 max_failures=2 熔断切换至 tencent (poll)
    runner._last_push_activity_mono -= 1.0
    assert await runner.push_once(timeout=0.005) == 1
    assert runner.active_provider_name == "tencent"
    assert runner.active_delivery_mode == "poll"
    assert runner._chain.slots[0].is_tripped is True

    # 4) 在 run() 主循环中恢复 push_src：保持 interval=60s，待 health_check(0.01s) 到期后
    # 验证首轮 poll_once 触发 try_recover 立即切回 push（不得空睡 60s）且不得重复拉取第 2 次基线
    push_src.healthy = True
    push_src.waiting.clear()
    await asyncio.sleep(0.02)
    prev_fetch_calls = push_src.fetch_calls
    stop_ev = asyncio.Event()
    t_recover = _time.monotonic()
    run_task = asyncio.create_task(runner.run(stop_ev))

    # 等待首轮 poll_once 触发 try_recover 并立即切回 push 进入 wait_push_quotes 阻塞等待
    for _ in range(40):
        if runner.active_delivery_mode == "push" and push_src.waiting.is_set():
            break
        await asyncio.sleep(0.02)
    assert (_time.monotonic() - t_recover) < 0.5
    assert runner.active_provider_name == "push_src"
    assert runner.active_delivery_mode == "push"
    assert push_src.waiting.is_set()
    assert push_src.fetch_calls == prev_fetch_calls + 1

    # 5) stop_event 必须在百毫秒内打断 push 等待，不能等 5s 超时
    t0 = _time.monotonic()
    stop_ev.set()
    await asyncio.wait_for(run_task, timeout=0.5)
    assert (_time.monotonic() - t0) < 0.3
    await runner.close()


@pytest.mark.asyncio
async def test_stream_runner_push_backoff_and_config_non_finite_validation() -> None:
    """验证 push 模式异常/瞬断退避不空转 CPU，且 push_window / close_delay 拒绝 NaN 与 inf。"""
    for bad in ("nan", "inf", "-1s"):
        with pytest.raises(ValueError):
            StreamConfig(table="ashare.snapshot.living", calendar="cn_stock", push_window=bad)
        with pytest.raises(ValueError):
            StreamConfig(table="ashare.snapshot.living", calendar="cn_stock", close_delay=bad)

    class _FlakyPushProvider(BaseQuoteProvider[AShareSnapshotFrame]):
        source_name = "push_src"
        supported_table = "ashare.snapshot.living"
        delivery_mode = "push"
        requires_symbols = True
        supports_full_market = False

        def __init__(self, cfg: ProviderConfig) -> None:
            super().__init__(cfg)
            self.wait_calls = 0

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=True, latency_ms=1.0, provider=self.name, table=self.supported_table, sample_count=1)

        async def fetch_quotes(self, symbols=None):
            return [
                AShareSnapshotFrame(
                    symbol=s,
                    timestamp=1797318000000,
                    datetime="2026-12-15T15:00:00.000+08:00",
                    price=10.0,
                    open=10.0,
                    high=10.0,
                    low=10.0,
                    close=10.0,
                    preclose=10.0,
                    volume=100.0,
                    amount=1000.0,
                )
                for s in (symbols or [])
            ]

        async def wait_push_quotes(self, symbols=None, *, timeout=None, coalesce_seconds=0.05):
            self.wait_calls += 1
            raise RuntimeError("transient ws disconnect")

    push_src = _FlakyPushProvider(ProviderConfig(name="push_src", priority=1))
    poll_backup = _MockQuoteProvider("tencent", "ashare.snapshot.living")
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="0.2s",
        push_window="0ms",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        fallback=FallbackConfig(max_failures=2, health_check="10s"),
        sources=[
            ProviderConfig(name="push_src", priority=1),
            ProviderConfig(name="tencent", priority=2),
        ],
    )
    runner = StreamRunner(
        cfg,
        _StubCalendar(in_session=True),
        SnapshotCache(),
        provider_factory=lambda pcfg, _: push_src if pcfg.name == "push_src" else poll_backup,
        initial_symbols=["sh.600000"],
    )
    stop_ev = asyncio.Event()
    run_task = asyncio.create_task(runner.run(stop_ev))
    # 80ms 内第 1 次瞬断后应处于 0.2s 退避窗，绝不能在 1ms 内连撞 2 次直接熔断
    await asyncio.sleep(0.08)
    assert push_src.wait_calls == 1
    assert runner.active_provider_name == "push_src"
    assert runner._chain.slots[0].is_tripped is False
    stop_ev.set()
    await asyncio.wait_for(run_task, timeout=0.5)
    await runner.close()


@pytest.mark.asyncio
async def test_ws_server_slow_consumer_closes_with_1008(tmp_path) -> None:
    """验证慢消费者发送队列满载时服务端主动按 1008 (slow consumer) 断开连接，零静默丢增量。"""
    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-12-15"])
    cfg = LivingConfig(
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
        streams=[],
    )
    rt = LivingRuntime(cfg)
    rt.cache.register_table("ashare.snapshot.living")
    rt.cache.update(
        "ashare.snapshot.living",
        [
            AShareSnapshotFrame(
                symbol="sh.600000",
                timestamp=1797318000000,
                datetime="2026-12-15T15:00:00.000+08:00",
                price=10.0,
                open=10.0,
                high=10.0,
                low=10.0,
                close=10.0,
                preclose=10.0,
                volume=100.0,
                amount=1000.0,
            ),
        ],
        source="qmt",
        ts=1797318000000,
    )
    server = LivingWSServer(rt, cfg.server, max_client_queue=2, manage_runtime=False)
    from cq.data.living.server import _ClientSession

    closed_with: List[tuple[int, str]] = []

    class _DummyWS:
        async def close(self, code: int = 1000, reason: str = "") -> None:
            closed_with.append((code, reason))

    session = _ClientSession(client_id=1, websocket=_DummyWS(), queue=asyncio.Queue(maxsize=2))  # type: ignore[arg-type]
    server._clients[1] = session

    # 订阅入队 ack (1) + 全量基线 (2)，队列已满
    server._handle_subscribe(session, {"tables": ["ashare.snapshot.living"]}, req_id="sub-1")
    assert session.queue.qsize() == 2
    assert session.closing is False

    # 第 3 帧到来触发 QueueFull -> 立即标记 closing 并按 1008 关闭连接（不重复派发）
    await server._on_runtime_snapshot("ashare.snapshot.living", 1797318001000, ["sh.600000"])
    await server._on_runtime_snapshot("ashare.snapshot.living", 1797318002000, ["sh.600000"])
    assert session.close_task is not None
    await session.close_task
    assert session.closing is True
    assert closed_with == [(1008, "slow consumer")]


@pytest.mark.asyncio
async def test_ws_server_slow_consumer_e2e_closes_real_connection_with_1008(tmp_path) -> None:
    """端到端验证真实 websockets 客户端在队列满载时收到 1008 (slow consumer) 关闭码。"""
    cal_file = tmp_path / "cal.json"
    _write_valid_calendar_cache(cal_file, ["2026-12-15"])
    cfg = LivingConfig(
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
        streams=[],
    )
    rt = LivingRuntime(cfg)
    rt.cache.register_table("ashare.snapshot.living")
    rt.cache.update(
        "ashare.snapshot.living",
        [
            AShareSnapshotFrame(
                symbol="sh.600000",
                timestamp=1797318000000,
                datetime="2026-12-15T15:00:00.000+08:00",
                price=10.0,
                open=10.0,
                high=10.0,
                low=10.0,
                close=10.0,
                preclose=10.0,
                volume=100.0,
                amount=1000.0,
            ),
        ],
        source="qmt",
        ts=1797318000000,
    )
    server = LivingWSServer(rt, cfg.server, max_client_queue=2, manage_runtime=False)
    await server.start()
    try:
        async with websockets.connect(server.ws_url) as ws:
            await ws.send(json.dumps({"op": "subscribe", "req_id": "sub-e2e", "tables": ["ashare.snapshot.living"]}))
            # 消费完 ack 和首帧基线，确保订阅已生效
            assert json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))["type"] == "ack"
            assert json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))["type"] == "snapshot"

            # 空变更列表 symbols=[] 必须直接忽略，绝不可误广播为全表快照
            await server._on_runtime_snapshot("ashare.snapshot.living", 1797318000500, [])
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(ws.recv(), timeout=0.05)

            # 同一个事件循环 tick 内连续压入 3 批快照（> max_client_queue=2），触发真实 1008 断连
            for i in range(3):
                await server._on_runtime_snapshot("ashare.snapshot.living", 1797318001000 + i, ["sh.600000"])

            closed_exc: Optional[websockets.exceptions.ConnectionClosed] = None
            try:
                for _ in range(10):
                    await asyncio.wait_for(ws.recv(), timeout=2.0)
            except websockets.exceptions.ConnectionClosed as exc:
                closed_exc = exc

            assert closed_exc is not None
            assert closed_exc.rcvd is not None
            assert closed_exc.rcvd.code == 1008
            assert closed_exc.rcvd.reason == "slow consumer"
        for _ in range(20):
            if server.client_count == 0:
                break
            await asyncio.sleep(0.01)
        assert server.client_count == 0
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_stream_runner_push_failover_to_poll_does_not_double_fetch() -> None:
    """验证 push 主源熔断切换至 poll 备源瞬间遵守 interval 节拍，不零间隔双倍拉取备源。"""
    class _FailingPushProvider(BaseQuoteProvider[AShareSnapshotFrame]):
        source_name = "push_src"
        supported_table = "ashare.snapshot.living"
        delivery_mode = "push"
        requires_symbols = True
        supports_full_market = False

        async def probe(self) -> ProbeResult:
            return ProbeResult(ok=False, latency_ms=1.0, provider=self.name, table=self.supported_table, sample_count=0, error="down")

        async def fetch_quotes(self, symbols=None):
            raise RuntimeError("push down")

        async def wait_push_quotes(self, symbols=None, *, timeout=None, coalesce_seconds=0.05):
            raise RuntimeError("push down")

    push_src = _FailingPushProvider(ProviderConfig(name="push_src", priority=1))
    poll_backup = _MockQuoteProvider("tencent", "ashare.snapshot.living")
    cfg = StreamConfig(
        table="ashare.snapshot.living",
        calendar="cn_stock",
        interval="5s",
        push_window="0ms",
        flush=FlushConfig(chunk="10m", archive="15:05"),
        fallback=FallbackConfig(max_failures=1, health_check="10s"),
        sources=[
            ProviderConfig(name="push_src", priority=1),
            ProviderConfig(name="tencent", priority=2),
        ],
    )
    runner = StreamRunner(
        cfg,
        _StubCalendar(in_session=True),
        SnapshotCache(),
        provider_factory=lambda pcfg, _: push_src if pcfg.name == "push_src" else poll_backup,
        initial_symbols=["sh.600000"],
    )
    stop_ev = asyncio.Event()
    run_task = asyncio.create_task(runner.run(stop_ev))
    await asyncio.sleep(0.1)
    assert runner.active_provider_name == "tencent"
    assert runner.active_delivery_mode == "poll"
    # 切源瞬间备源必须只被拉取 1 次（随后按 interval=5s 等待），绝不能零间隔双倍拉取
    assert poll_backup.fetch_calls == 1
    stop_ev.set()
    await asyncio.wait_for(run_task, timeout=0.5)
    await runner.close()
