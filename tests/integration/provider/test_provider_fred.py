"""FredProvider 真实公网集成测试（免 API Key，需海外网络或配置环境代理，打标 network）。"""

from __future__ import annotations

import os

import pytest

from cq.data.config import settings
from cq.data.provider.fred_provider import FredProvider

pytestmark = pytest.mark.network


def _has_env_proxy() -> bool:
    return any(
        bool((os.getenv(k) or "").strip())
        for k in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy")
    )


@pytest.fixture
def fred_provider():
    """若已配置顶层 settings.proxy 或环境代理则显式开启 proxy=True，否则直连。"""
    provider = FredProvider(proxy=(settings.proxy is not None or _has_env_proxy()), min_interval=0.2)
    try:
        yield provider
    finally:
        provider.close()


def test_fred_live_fetch_yield_tips_and_policy_rates(fred_provider):
    """真实拉取 US10Y / US2Y / TIPS10Y / DFEDTARU / DFF 近期日频利率，校验 Schema 与数值契约。"""
    for sym in ("US10Y", "US2Y", "TIPS10Y", "DFEDTARU", "DFF"):
        df = fred_provider.fetch("usrate.1d.fred", sym, "2024-11-01", "2024-12-15")
        assert not df.is_empty(), f"{sym} 返回为空"
        assert df.columns == ["symbol", "datetime", "timestamp", "value"]
        assert df["symbol"].unique().to_list() == [sym]
        assert all(dt.endswith(("-04:00", "-05:00")) for dt in df["datetime"].to_list())
        assert df["value"].null_count() == 0
        # 合理利率数值边界校验（-5% ~ 25%）
        assert ((df["value"] > -5.0) & (df["value"] < 25.0)).all()


def test_fred_live_basic_table(fred_provider):
    """验证 usrate.basic.fred 元数据全量返回 21 个美国利率序列。"""
    df = fred_provider.fetch("usrate.basic.fred", "_ALL_", None, None)
    assert df.height == 21
    assert set(df["group"].unique().to_list()) == {"yield_curve", "real_yield", "policy"}
