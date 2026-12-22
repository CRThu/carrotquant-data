"""
tests/integration/living/test_living_providers_network.py

Living 5 大公网实时行情驱动实盘连通性与截面一致性集成测试。
标记为 @pytest.mark.network，仅在显式执行 `uv run pytest -m network` 时运行。
"""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from cq.data.entrypoints.cli import app

from cq.data.living.calendar import TradeCalendarService
from cq.data.config.living import CalendarConfig, ProviderConfig, SourceItemConfig
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider import (
    EastMoneyIndexProvider,
    LivingProviderRegistry,
)
from cq.data.living.symbols.sources.sina import (
    SinaAShareSymbolSource,
    SinaIndexSymbolSource,
)

pytestmark = [pytest.mark.network, pytest.mark.xdist_group("living_network")]

_PUBLIC_SOURCES = ("tencent", "sina", "wallstreetcn", "xueqiu", "eastmoney")
_STOCK_SYMBOLS = ("sh.600000", "sh.688001", "sz.000001")
_INDEX_SYMBOLS = ("sh.000001", "sz.399001")


@pytest.mark.asyncio
@pytest.mark.parametrize("source", _PUBLIC_SOURCES)
async def test_live_ashare_snapshot_and_probe(source: str):
    """验证 5 大公网源实盘个股快照拉取、探针健康度及科创板 688 量纲统一（股）"""
    cfg = ProviderConfig(name=source, interval=0.0)
    provider = LivingProviderRegistry.create(cfg, table="ashare.snapshot.living")
    async with provider:
        probe = await provider.probe()
        assert probe.ok is True, f"{source} ashare probe failed: {probe.error}"
        assert probe.sample_count >= 1

        frames = await provider.fetch_quotes(_STOCK_SYMBOLS)
        by_sym = {f.symbol: f for f in frames}
        assert set(_STOCK_SYMBOLS).issubset(by_sym.keys())

        for sym in _STOCK_SYMBOLS:
            f = by_sym[sym]
            assert isinstance(f, AShareSnapshotFrame)
            assert f.price > 0
            assert f.preclose > 0
            assert f.volume > 0
            assert f.amount > 0
            assert f.datetime.endswith("+08:00")

        # 交叉校验全部标的成交额与成交量比例约为股价 (确认主板与科创板 688 单位均统一为股)
        for sym in _STOCK_SYMBOLS:
            f = by_sym[sym]
            implied_shares = f.amount / f.price
            assert 0.5 <= (f.volume / implied_shares) <= 2.0, (
                f"{source} {sym} volume unit mismatch: vol={f.volume}, implied_shares={implied_shares}"
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("source", _PUBLIC_SOURCES)
async def test_live_aindex_snapshot_and_probe(source: str):
    """验证 5 大公网源实盘指数快照拉取、探针健康度及成交量量纲统一（股）"""
    cfg = ProviderConfig(name=source, interval=0.0)
    provider = LivingProviderRegistry.create(cfg, table="aindex.snapshot.living")
    async with provider:
        probe = await provider.probe()
        assert probe.ok is True, f"{source} aindex probe failed: {probe.error}"

        frames = await provider.fetch_quotes(_INDEX_SYMBOLS)
        by_sym = {f.symbol: f for f in frames}
        assert set(_INDEX_SYMBOLS).issubset(by_sym.keys())

        for sym in _INDEX_SYMBOLS:
            f = by_sym[sym]
            assert isinstance(f, AIndexSnapshotFrame)
            assert f.price > 0
            assert f.volume > 0
            assert f.amount > 0


@pytest.mark.asyncio
async def test_live_eastmoney_index_clist_full_market():
    """验证东财指数 clist 全市场分页接口在受控限流下正常工作"""
    provider = EastMoneyIndexProvider(interval=0.0)
    async with provider:
        frames = await provider.fetch_quotes(None)
        assert len(frames) >= 50
        assert all(isinstance(f, AIndexSnapshotFrame) for f in frames)


@pytest.mark.asyncio
async def test_live_full_batch_capacity_and_cross_source_index_consistency():
    """验证腾讯/新浪/华尔街见闻/雪球大批量 (1200+ 标的) 并发无 400/414/HTTP2 报错，且沪深指数成交量跨源量纲一致"""
    # 构造 1200 个沪深代码以跨越多批次切分 (覆盖 400 / 800 批上限)
    batch_syms = [f"sh.{600000 + i}" for i in range(600)] + [f"sz.{1 + i:06d}" for i in range(600)]
    for source in ("tencent", "sina", "wallstreetcn", "xueqiu"):
        cfg = ProviderConfig(name=source, interval=0.3)
        p = LivingProviderRegistry.create(cfg, table="ashare.snapshot.living")
        async with p:
            frames = await p.fetch_quotes(batch_syms)
            assert len(frames) >= 50, f"{source} large batch returned too few rows: {len(frames)}"

    # 验证 sz.399001 深证成指成交量在各源均为股数，不发生 100 倍偏差
    vols: dict[str, float] = {}
    for source in _PUBLIC_SOURCES:
        cfg = ProviderConfig(name=source, interval=0.3)
        p = LivingProviderRegistry.create(cfg, table="aindex.snapshot.living")
        async with p:
            frames = await p.fetch_quotes(["sh.000001", "sz.399001"])
            by_sym = {f.symbol: f for f in frames}
            vols[source] = by_sym["sz.399001"].volume

    ref = vols["eastmoney"]
    for source, v in vols.items():
        assert 0.8 <= (v / ref) <= 1.25, f"{source} sz.399001 volume mismatch: {v} vs eastmoney {ref}"


@pytest.mark.asyncio
async def test_live_sina_today_symbol_discovery():
    """验证新浪今日在市股票与指数全量代码发现 (<2s)"""
    async with SinaAShareSymbolSource() as s_stock:
        stock_syms = await s_stock.fetch_symbols()
        assert isinstance(stock_syms, dict)
        assert len(stock_syms) >= 5000
        assert "sh.600000" in stock_syms
        assert stock_syms["sh.600000"]
        assert "sz.000001" in stock_syms
        assert any(s.startswith("bj.") for s in stock_syms)

    async with SinaIndexSymbolSource() as s_idx:
        idx_syms = await s_idx.fetch_symbols()
        assert isinstance(idx_syms, dict)
        assert len(idx_syms) >= 400
        assert "sh.000001" in idx_syms


@pytest.mark.asyncio
async def test_live_trade_calendar_priority_fallback(tmp_path):
    """验证交易日历严格按配置顺位执行：szse 主力源直接命中 (<1s)，不冗余阻塞请求 baostock"""
    cfg = CalendarConfig(
        update_at=None,
        sources=[
            SourceItemConfig(name="szse", priority=1),
            SourceItemConfig(name="baostock", priority=2),
        ],
        sessions=["09:30-11:30", "13:00-15:00"],
        timezone="Asia/Shanghai",
        file=str(tmp_path / "trade_calendar.json"),
    )
    svc = TradeCalendarService(config=cfg)
    payload = await svc.sync("2026-11-01", "2026-11-30", save=True)

    assert payload["source"] == "szse"
    assert payload["total_trading_days"] == 21
    assert svc.is_trading_day("2026-11-25") is True
    assert svc.is_trading_day("2026-11-22") is False
    assert (tmp_path / "trade_calendar.json").is_file()


def test_cli_living_probe_network(config_dir):
    """真实公网连通性验证：执行 cqdata living probe 检测所有配置数据源。"""
    yaml_path = config_dir / "cqdata.yaml"
    result_probe = CliRunner().invoke(app, ["living", "probe", "--config", str(yaml_path)])
    assert result_probe.exit_code == 0
    assert "启动数据源探针健康检测" in result_probe.output
    assert "ashare.snapshot.living" in result_probe.output
    assert "aindex.snapshot.living" in result_probe.output
