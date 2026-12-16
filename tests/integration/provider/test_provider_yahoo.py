"""YahooProvider 真实公网集成测试（需海外网络或配置环境代理，打标 network）。"""

from __future__ import annotations

import os

import pytest

from cq.data.config import settings
from cq.data.provider.yahoo_provider import YahooProvider

pytestmark = pytest.mark.network


def _has_env_proxy() -> bool:
    return any(
        bool((os.getenv(k) or "").strip())
        for k in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")
    )


@pytest.fixture
def yahoo_provider():
    """若已配置顶层 settings.proxy 或环境代理则显式开启 proxy=True，否则直连。"""
    provider = YahooProvider(proxy=(settings.proxy is not None or _has_env_proxy()), min_interval=0.2)
    try:
        yield provider
    finally:
        provider.close()


def test_yahoo_live_fetch_spx_vix_dxy(yahoo_provider):
    """真实拉取 SPX / VIX / DXY 近期日线，校验 9 列基准 Schema、美东时区与 OHLC 物理约束。"""
    for sym in ("SPX", "VIX", "DXY"):
        df = yahoo_provider.fetch("usindex.kline.1d.raw.yahoo", sym, "2024-11-01", "2024-12-15")
        assert not df.is_empty(), f"{sym} 返回为空"
        assert df.columns == [
            "symbol", "datetime", "timestamp", "open", "high", "low", "close", "volume", "amount"
        ]
        assert df["symbol"].unique().to_list() == [sym]
        assert all(dt.endswith(("-04:00", "-05:00")) for dt in df["datetime"].to_list())
        assert (df["close"] > 0).all()
        assert (df["low"] <= df["high"]).all()
        assert (df["low"] <= df["open"]).all()
        assert (df["low"] <= df["close"]).all()
        assert (df["high"] >= df["open"]).all()
        assert (df["high"] >= df["close"]).all()


def test_yahoo_live_basic_table(yahoo_provider):
    """验证 usindex.basic.yahoo 元数据全量返回 8 个核心指数。"""
    df = yahoo_provider.fetch("usindex.basic.yahoo", "_ALL_", None, None)
    assert df.height == 8
    assert set(df["symbol"].to_list()) == {"DJI", "IXIC", "SPX", "NDX", "RUT", "SOX", "VIX", "DXY"}
