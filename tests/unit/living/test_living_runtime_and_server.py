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
from cq.data.living.config.models import (
    CalendarConfig,
    FallbackConfig,
    LivingConfig,
    ProviderConfig,
    ServerConfig,
    StorageConfig,
    StreamConfig,
    SymbolsConfig,
)
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider.base import BaseQuoteProvider, ProbeResult
from cq.data.living.runtime import LivingRuntime, StatusEvent, StreamRunner
from cq.data.living.server import LivingWSServer, _BoundedClientQueue, _QueuedMessage
from cq.data.living.cache import SnapshotCache
from cq.data.living.symbols import SymbolPoolService
from cq.data.living.utils import should_refresh_daily_cache


def _make_stock_frame(symbol: str, price: float, ts: int = 1764034260000) -> AShareSnapshotFrame:
    return AShareSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime="2026-11-24T09:31:00.000+08:00",
        date="2026-11-24",
        time="09:31:00",
        price=price,
        open=price - 0.1,
        high=price + 0.1,
        low=price - 0.2,
        close=price,
        pre_close=price - 0.05,
        volume=51510.0,
        amount=54986947.0,
        bids=[(price, 100.0)],
        asks=[(price + 0.01, 200.0)],
        high_limit=round(price * 1.1, 2),
        low_limit=round(price * 0.9, 2),
    )


def _make_index_frame(symbol: str, price: float, ts: int = 1764034260000) -> AIndexSnapshotFrame:
    return AIndexSnapshotFrame(
        symbol=symbol,
        timestamp=ts,
        datetime="2026-11-24T09:31:00.000+08:00",
        date="2026-11-24",
        time="09:31:00",
        price=price,
        open=price - 5.0,
        high=price + 10.0,
        low=price - 8.0,
        close=price,
        pre_close=price - 2.0,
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
        if self.table == "aindex.snapshot":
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
            table="ashare.snapshot",
            calendar="cn_stock",
            symbols="cn_ashare",
            interval=interval,
            fallback=FallbackConfig(max_failures=max_failures, health_check=health_check),
            providers=[
                ProviderConfig(name="tencent", priority=1),
                ProviderConfig(name="sina", priority=2),
                ProviderConfig(name="eastmoney", priority=3),
            ],
        )
    ]
    if include_index:
        streams.append(
            StreamConfig(
                table="aindex.snapshot",
                calendar="cn_stock",
                symbols="cn_aindex",
                interval=interval,
                fallback=FallbackConfig(max_failures=max_failures, health_check=health_check),
                providers=[
                    ProviderConfig(name="sina", priority=1),
                    ProviderConfig(name="tencent", priority=2),
                ],
            )
        )
    return LivingConfig(
        server=ServerConfig(ws=f"ws://127.0.0.1:{port if port is not None else 8765}/ws", token=token),
        storage=StorageConfig(enabled=False),
        calendars={"cn_stock": CalendarConfig(update_at=None, sessions=["09:30-11:30", "13:00-15:00"])},
        symbols={
            "cn_ashare": SymbolsConfig(kind="ashare", update_at=None, sources=["eastmoney"]),
            "cn_aindex": SymbolsConfig(kind="aindex", update_at=None, sources=["sina"]),
        },
        streams=streams,
    )


def test_snapshot_store_payload_and_empty_defaults():
    """验证 SnapshotCache 空表默认响应、全量 35 列契约与空帧防御。"""
    store = SnapshotCache(["ashare.snapshot", "aindex.snapshot"])

    empty_stock = store.format_snapshot_payload("ashare.snapshot")
    assert empty_stock["count"] == 0
    assert empty_stock["columns"] == []
    assert empty_stock["data"] == []

    empty_index = store.format_snapshot_payload("aindex.snapshot")
    assert empty_index["count"] == 0
    assert empty_index["columns"] == []
    assert empty_index["data"] == []

    inserted = store.update(
        "ashare.snapshot",
        [_make_stock_frame("sh.600000", 10.64), _make_stock_frame("sz.000001", 11.20)],
        source="tencent",
        ts=1764034260000,
    )
    assert inserted == 2
    # 空列表刷新不得清空既有缓存
    assert store.update("ashare.snapshot", [], source="tencent", ts=1764034265000) == 0

    compact = store.format_snapshot_payload(
        "ashare.snapshot",
        symbols=["sz.000001", "sz.000001", "sh.999999"],
        envelope_type="snapshot",
    )
    assert compact["type"] == "snapshot"
    assert compact["source"] == "tencent"
    assert compact["count"] == 1
    assert len(compact["columns"]) == 35
    assert compact["data"][0][0] == "sz.000001"
    assert compact["data"][0][5] == 11.20

    multi = store.format_multi_snapshot_payload(["ashare.snapshot", "aindex.snapshot"])
    assert set(multi["results"].keys()) == {"ashare.snapshot", "aindex.snapshot"}
    assert multi["results"]["ashare.snapshot"]["count"] == 2
    assert multi["results"]["aindex.snapshot"]["count"] == 0


@pytest.mark.asyncio
async def test_stream_runner_discovery_failover_and_recovery():
    """验证自动标的发现、主备熔断切换、全断开降级与探活恢复及 StatusEvent 广播。"""
    cfg = _build_test_config(max_failures=2, health_check="30ms", include_index=False)
    cal = _StubCalendar(in_session=True)
    providers_map: Dict[str, _MockQuoteProvider] = {
        "tencent": _MockQuoteProvider("tencent", "ashare.snapshot", requires_symbols=True),
        "sina": _MockQuoteProvider(
            "sina",
            "ashare.snapshot",
            requires_symbols=True,
            base_price=20.0,
        ),
        "eastmoney": _MockQuoteProvider(
            "eastmoney",
            "ashare.snapshot",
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
        symbols_override={"ashare.snapshot": ["sh.600000", "sz.300750"]},
    )
    runtime.add_status_listener(on_status)
    runner = runtime.runners["ashare.snapshot"]
    await runner.open()

    # 1. 首次轮询通过独立 SymbolPoolService 解析标的并由主源 tencent 完成采集
    count = await runner.poll_once()
    assert count == 2
    assert runner.active_provider_name == "tencent"
    assert providers_map["tencent"].last_symbols_arg == ["sh.600000", "sz.300750"]

    # 2. 主源连续两次失败 -> 熔断切换至 sina 并立即同轮补采，触发 StatusEvent
    providers_map["tencent"].fetch_error = TimeoutError("tencent timeout")
    providers_map["tencent"].probe_ok = False
    assert await runner.poll_once() == 0  # 第 1 次失败，未达阈值 2
    assert runner.active_provider_name == "tencent"

    count_after_failover = await runner.poll_once()  # 第 2 次失败触发切换并由 sina 补采
    assert count_after_failover == 2
    assert runner.active_provider_name == "sina"
    assert len(events) == 1
    assert events[0].connected is True
    assert events[0].active_provider == "sina"
    assert "failover from tencent" in events[0].reason

    # 3. 备源也全部熔断 -> 整体断连，health() 报告 degraded
    providers_map["sina"].fetch_error = RuntimeError("sina down")
    providers_map["sina"].probe_ok = False
    providers_map["eastmoney"].fetch_error = RuntimeError("em blocked")
    providers_map["eastmoney"].probe_ok = False
    assert await runner.poll_once() == 0  # sina 1/2
    assert await runner.poll_once() == 0  # sina 2/2 -> switch to em -> em fails 1/2
    assert await runner.poll_once() == 0  # em 2/2 -> all tripped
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
        "ashare.snapshot",
        requires_symbols=True,
    )
    runner = StreamRunner(
        cfg.streams[0],
        cal,
        SnapshotCache(),
        provider_factory=lambda pcfg, table: provider,
        idle_sleep_seconds=0.05,
    )
    stop_event = asyncio.Event()
    task = asyncio.create_task(runner.run(stop_event))
    await asyncio.sleep(0.12)
    stop_event.set()
    await task
    await runner.close()
    assert provider.fetch_calls == 0


def test_bounded_client_queue_drops_oldest_snapshot_for_slow_consumer():
    """验证慢消费者有界队列优先淘汰最旧快照帧且保留控制与最新行情帧。"""
    q = _BoundedClientQueue(maxsize=3)
    q.put(_QueuedMessage(payload_text="ack-1", is_streaming_snapshot=False))
    q.put(_QueuedMessage(payload_text="snap-1", is_streaming_snapshot=True, table="ashare.snapshot"))
    q.put(_QueuedMessage(payload_text="snap-2", is_streaming_snapshot=True, table="ashare.snapshot"))
    # 第 4 条新快照进入时应丢弃 snap-1，保留 ack-1、snap-2 与 snap-3
    q.put(_QueuedMessage(payload_text="snap-3", is_streaming_snapshot=True, table="ashare.snapshot"))

    assert q.dropped_count == 1
    assert [item.payload_text for item in q._items] == ["ack-1", "snap-2", "snap-3"]


@pytest.mark.asyncio
async def test_ws_server_auth_queries_subscriptions_and_status_push():
    """端到端验证纯 WebSocket 鉴权、ping/health/snapshot 点查与订阅/状态推流。"""
    cfg = _build_test_config(token="secret-token", max_failures=1, health_check="5s", interval="30ms", port=0)
    cal = _StubCalendar(in_session=True)
    providers = {
        ("ashare.snapshot", "tencent"): _MockQuoteProvider(
            "tencent", "ashare.snapshot", requires_symbols=True
        ),
        ("ashare.snapshot", "sina"): _MockQuoteProvider(
            "sina", "ashare.snapshot", requires_symbols=True, base_price=15.0
        ),
        ("ashare.snapshot", "eastmoney"): _MockQuoteProvider(
            "eastmoney", "ashare.snapshot", requires_symbols=False, supports_full_market=True
        ),
        ("aindex.snapshot", "sina"): _MockQuoteProvider(
            "sina", "aindex.snapshot", requires_symbols=True
        ),
        ("aindex.snapshot", "tencent"): _MockQuoteProvider(
            "tencent", "aindex.snapshot", requires_symbols=True
        ),
    }

    runtime = LivingRuntime(
        cfg,
        provider_factory=lambda pcfg, table: providers[(table, pcfg.name)],
        calendar_factory=lambda cal_cfg, name: cal,
        symbols_override={"ashare.snapshot": ["sh.600000", "sz.000001"], "aindex.snapshot": ["sh.000001"]},
    )
    server = LivingWSServer(runtime, cfg.server, manage_runtime=False)
    await server.start()

    try:
        # 手动预热一轮快照，确保订阅与按需点查立即可见
        await runtime.runners["ashare.snapshot"].poll_once()
        await runtime.runners["aindex.snapshot"].poll_once()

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
            assert "ashare.snapshot" in health["streams"]

            # 单表点查 (compact 35列)
            await ws.send(
                json.dumps(
                    {
                        "op": "snapshot",
                        "req_id": "s-1",
                        "table": "ashare.snapshot",
                        "symbols": ["sz.000001"],
                    }
                )
            )
            snap_single = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert snap_single["type"] == "snapshot"
            assert snap_single["req_id"] == "s-1"
            assert snap_single["count"] == 1
            assert len(snap_single["columns"]) == 35
            assert snap_single["data"][0][0] == "sz.000001"

            # 多表点查
            await ws.send(
                json.dumps(
                    {
                        "op": "snapshot",
                        "req_id": "s-2",
                        "tables": ["ashare.snapshot", "aindex.snapshot"],
                    }
                )
            )
            snap_multi = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
            assert snap_multi["type"] == "snapshot"
            assert set(snap_multi["results"].keys()) == {"ashare.snapshot", "aindex.snapshot"}
            assert snap_multi["results"]["aindex.snapshot"]["data"][0][0] == "sh.000001"

        # 3. 通过 ?token=... 查询参数鉴权订阅即时推流 + 主备切换 status 帧
        async with websockets.connect(f"{server.ws_url}?token=secret-token") as ws2:
            await ws2.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-1",
                        "tables": ["ashare.snapshot"],
                        "symbols": ["sh.600000"],
                        "interval_ms": 0,
                    }
                )
            )
            ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert ack["type"] == "ack"
            assert ack["ok"] is True
            assert ack["tables"] == ["ashare.snapshot"]

            # 订阅后立即收到首帧暖快照
            first_push = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert first_push["type"] == "snapshot"
            assert first_push["source"] == "tencent"

            # 触发一次主备切换，应依次收到 status 通知与 sina 补采新快照
            providers[("ashare.snapshot", "tencent")].fetch_error = RuntimeError("broken")
            await runtime.runners["ashare.snapshot"].poll_once()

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

            # 4. 周期推流 (interval_ms > 0) 与非法操作显式错误 ack 校验
            await ws2.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "req_id": "sub-periodic",
                        "tables": ["aindex.snapshot"],
                        "interval_ms": 40,
                    }
                )
            )
            p_ack = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert p_ack["ok"] is True
            p_first = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            p_second = json.loads(await asyncio.wait_for(ws2.recv(), timeout=2.0))
            assert p_first["table"] == "aindex.snapshot"
            assert p_second["table"] == "aindex.snapshot"

            # 退订周期推流后再校验错误 ack，避免 40ms 周期帧抢占响应顺序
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
    """验证 cqdata living run 命令行参数覆写与启动装配（Mock _serve_living 防止阻塞）。"""
    runner = CliRunner()
    yaml_path = config_dir / "living.yaml"
    captured: Dict[str, Any] = {}

    async def fake_serve(cfg, *, stream_filter=None):
        captured["ws"] = cfg.server.ws
        captured["token"] = cfg.server.token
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
                "ashare.snapshot",
                "--ws",
                "ws://0.0.0.0:9876/live",
                "--token",
                "cli-tok",
            ],
        )
        assert res.exit_code == 0, res.output
        assert "ws://0.0.0.0:9876/live" in res.output
        assert "已启用 Token 校验" in res.output
        assert captured == {
            "ws": "ws://0.0.0.0:9876/live",
            "token": "cli-tok",
            "stream_filter": "ashare.snapshot",
        }

        res_bad = runner.invoke(
            app,
            ["living", "run", "--config", str(yaml_path), "--stream", "not.exists"],
        )
        assert res_bad.exit_code != 0


def test_cli_living_probe_and_removed_compact(config_dir):
    """验证 cqdata living probe 真实探针输出与 compact 命令已移除。"""
    runner = CliRunner()
    yaml_path = config_dir / "living.yaml"

    res_compact = runner.invoke(app, ["living", "compact"])
    assert res_compact.exit_code != 0

    with patch(
        "cq.data.living.cli.LivingProviderRegistry.create",
        side_effect=lambda pcfg, table: _MockQuoteProvider(pcfg.name, table),
    ):
        res_probe = runner.invoke(
            app,
            ["living", "probe", "--config", str(yaml_path), "--stream", "aindex.snapshot"],
        )
        assert res_probe.exit_code == 0, res_probe.output
        assert "[OK]" in res_probe.output
        assert "aindex.snapshot" in res_probe.output


@pytest.mark.asyncio
async def test_symbol_pool_service_sync_cache_and_daily_refresh(tmp_path):
    """验证 SymbolPoolService 顺位回退、全量原子覆盖缓存与基于 update_at 的每日刷新判定。"""
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    cache_file = tmp_path / "symbols_ashare.json"
    pool_cfg = SymbolsConfig(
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
            return ["sz.300750", "sh.600000", "sh.600000"]

    svc = SymbolPoolService(
        pool_cfg,
        pool_name="cn_ashare",
        sources=[_FailingSource(), _OkSource()],
    )
    assert svc.load() is False
    assert svc.needs_refresh() is True

    payload = await svc.sync(save=True)
    assert payload["source"] == "sina"
    assert payload["symbols"] == ["sh.600000", "sz.300750"]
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
    from cq.data.living.config.models import LimiterConfig, SourceItemConfig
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
        LivingRuntime(cfg, calendar_factory=lambda cal_cfg, name: _StubCalendar())

        p_default = EastMoneyAShareProvider(ProviderConfig(name="eastmoney"))
        s_default = EastMoneyAShareSymbolSource(SourceItemConfig(name="eastmoney"))
        assert p_default._rate_limiter is s_default._limiter
        assert p_default._rate_limiter.concurrency == 1
        assert p_default._rate_limiter.min_interval == 1.5
        assert p_default._rate_limiter.rpm == 30

        p_strict = EastMoneyAShareProvider(ProviderConfig(name="eastmoney", limiter="em_strict"))
        assert p_strict._rate_limiter is not p_default._rate_limiter
        assert p_strict._rate_limiter.min_interval == 3.0
        assert p_strict._rate_limiter.rpm == 10
    finally:
        RateLimiterRegistry.clear()


def test_runtime_health_includes_calendars_and_symbols(tmp_path):
    """验证 get_health 汇总 calendars 与 symbols 状态，并在无有效缓存或过期时触发 degraded。"""
    from cq.data.living.calendar import TradeCalendarService
    from cq.data.living.config.models import CalendarConfig, SymbolsConfig
    from cq.data.living.symbols import SymbolPoolService

    cfg = _build_test_config(include_index=False)
    cfg.calendars = {
        "cn_stock": CalendarConfig(file=str(tmp_path / "cal.json")),
    }
    cfg.symbols = {
        "cn_ashare": SymbolsConfig(kind="ashare", file=str(tmp_path / "sym.json")),
    }
    cfg.streams[0].symbols = "cn_ashare"

    cal_svc = TradeCalendarService(cfg.calendars["cn_stock"], market="cn_stock")
    cal_svc._set_trading_days(["2026-11-26"], start_date="2026-01-01", end_date="2026-12-31")
    cal_svc._active_source = "szse"
    cal_svc._updated_at = "2026-11-26T08:30:00.000+08:00"

    sym_svc = SymbolPoolService(cfg.symbols["cn_ashare"], pool_name="cn_ashare")
    sym_svc._symbols = ["sh.600000", "sz.000001"]
    sym_svc._active_source = "eastmoney"
    sym_svc._updated_at = "2026-11-26T09:15:00.000+08:00"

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
