"""
tests/unit/living/test_living_providers.py

Living 行情驱动抽象契约、注册工厂、5 大实盘数据源解析与东财防封限流单元测试。
全程使用协议级 Mock AsyncSession，零真实网络请求，离线极速校验。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

import pytest

from cq.data.config.living import ProviderConfig
from cq.data.living.symbols import (
    EastMoneyAShareSymbolSource,
    SinaAShareSymbolSource,
    SymbolSourceRegistry,
)
from cq.data.living.model.frame import (
    AIndexSnapshotFrame,
    AShareSnapshotFrame,
)
from cq.data.living.limiter import AsyncRateLimiter
from cq.data.living.provider import (
    BaseQuoteProvider,
    EastMoneyAShareProvider,
    EastMoneyIndexProvider,
    LivingProviderRegistry,
    ProbeResult,
    SinaAShareProvider,
    SinaIndexProvider,
    TencentAShareProvider,
    TencentIndexProvider,
    WallstreetcnAShareProvider,
    WallstreetcnIndexProvider,
    XueqiuAShareProvider,
    XueqiuIndexProvider,
)
from cq.data.living.provider._utils import (
    normalize_symbol,
    split_symbol,
    to_compact_symbol,
)
from cq.data.living.provider.eastmoney import from_em_market_code, to_em_secid
from cq.data.living.provider.wallstreetcn import to_wscn_symbol
from cq.data.living.provider.xueqiu import to_xueqiu_symbol


@dataclass
class FakeResponse:
    status_code: int = 200
    content: bytes = b""
    text: str = ""
    json_data: Any = None

    def json(self) -> Any:
        return self.json_data


class FakeAsyncSession:
    """可编程异步 HTTP 会话桩，记录每次请求 URL / params / headers。"""

    def __init__(self, handler: Callable[[str, Dict[str, Any]], FakeResponse]):
        self.handler = handler
        self.calls: List[Dict[str, Any]] = []
        self.closed = False

    async def get(self, url: str, **kwargs) -> FakeResponse:
        self.calls.append({"url": url, **kwargs})
        return self.handler(url, kwargs)

    async def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. 注册工厂与抽象契约测试
# ---------------------------------------------------------------------------


def test_registry_covers_all_active_sources_and_tables():
    """验证所有内置实时源 (含 qmt) × (个股/指数) 全部完成注册并可按 (source, table) 实例化"""
    expected_sources = ["eastmoney", "qmt", "sina", "tencent", "wallstreetcn", "xueqiu"]
    for table in ("ashare.snapshot.living", "aindex.snapshot.living"):
        registered = LivingProviderRegistry.list_supported(table=table)
        assert [src for src, _ in registered] == expected_sources

        for src in expected_sources:
            cfg = ProviderConfig(name=src, priority=1, timeout="2s")
            provider = LivingProviderRegistry.create(cfg, table=table)
            assert isinstance(provider, BaseQuoteProvider)
            assert provider.supported_table == table
            assert not hasattr(provider, "priority")


def test_registry_unknown_pair_raises_keyerror():
    """未注册的 (source, table) 组合必须显式抛出 KeyError"""
    cfg = ProviderConfig(name="unknown_src")
    with pytest.raises(KeyError, match="No living provider registered"):
        LivingProviderRegistry.create(cfg, table="ashare.snapshot.living")


def test_symbol_converters():
    """验证各数据源双向代码转换与北交所识别"""
    assert split_symbol("SH600000") == ("sh", "600000")
    assert normalize_symbol("600000.SS") == "sh.600000"
    assert to_compact_symbol("sz.000001") == "sz000001"
    assert to_xueqiu_symbol("bj.832000") == "BJ832000"
    assert to_wscn_symbol("sh.600000") == "600000.SS"
    assert to_wscn_symbol("sz.000001") == "000001.SZ"
    assert to_em_secid("sh.600000") == "1.600000"
    assert to_em_secid("sz.000001") == "0.000001"
    assert to_em_secid("bj.832000") == "0.832000"
    assert from_em_market_code(1, "600000") == "sh.600000"
    assert from_em_market_code(0, "000001") == "sz.000001"
    assert from_em_market_code(0, "832000") == "bj.832000"
    assert from_em_market_code(0, "920001") == "bj.920001"

    with pytest.raises(ValueError):
        split_symbol("invalid_code")


@pytest.mark.asyncio
async def test_requires_symbols_rejects_empty_input():
    """需要指定标的的驱动收到空列表必须立即抛 ValueError"""
    provider = TencentAShareProvider(session=FakeAsyncSession(lambda u, k: FakeResponse()))
    with pytest.raises(ValueError, match="requires non-empty symbols"):
        await provider.fetch_quotes([])
    with pytest.raises(ValueError, match="requires non-empty symbols"):
        await provider.fetch_quotes(None)


@pytest.mark.asyncio
async def test_async_context_manager_lifecycle():
    """验证 async with 正确调用 open 与 close"""
    provider = TencentIndexProvider()
    async with provider as p:
        assert p._session is not None
    assert provider._session is None


# ---------------------------------------------------------------------------
# 2. 腾讯驱动测试 (含科创板 688 归一化与精确成交额)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_tencent_ashare_parsing_and_688_normalization():
    """验证腾讯个股五档盘口、涨跌停、parts[35] 精确成交额与 688 科创板单位归一化"""
    def _make_line(var_name: str, overrides: Dict[int, str]) -> str:
        fields = ["0"] * 50
        for idx, val in overrides.items():
            fields[idx] = val
        return f'{var_name}="' + "~".join(fields) + '";'

    line_main = _make_line(
        "v_sh600000",
        {
            1: "浦发银行",
            2: "600000",
            3: "10.64",
            4: "10.69",
            5: "10.74",
            6: "51510",
            9: "10.64",
            10: "634",
            11: "10.63",
            12: "888",
            19: "10.65",
            20: "549",
            30: "20261125093953",
            33: "10.74",
            34: "10.63",
            35: "10.64/51510/54986947",
            37: "5499",
            47: "11.76",
            48: "9.62",
        },
    )
    line_star = _make_line(
        "v_sh688001",
        {
            1: "华兴源创",
            2: "688001",
            3: "32.80",
            4: "33.35",
            5: "32.67",
            6: "1419203",  # 科创板 688 返回股数
            9: "32.71",
            10: "4",
            19: "32.75",
            20: "2",
            30: "20261125093954",
            33: "33.40",
            34: "32.50",
            35: "32.71/1419203/46658855",
            37: "4666",
            47: "40.02",
            48: "26.68",
        },
    )
    payload_bytes = (line_main + "\n" + line_star).encode("gbk")
    session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, content=payload_bytes))

    provider = TencentAShareProvider(batch_size=1, max_concurrency=2, session=session)
    frames = await provider.fetch_quotes(["sh.600000", "sh.688001"])

    # batch_size=1 会切为 2 次 HTTP 请求，每次返回模拟全量解析2条 -> 验证切批确实发生了 2 次请求
    assert len(session.calls) == 2
    by_sym = {f.symbol: f for f in frames}
    f_main = by_sym["sh.600000"]
    f_star = by_sym["sh.688001"]

    assert isinstance(f_main, AShareSnapshotFrame)
    assert f_main.price == 10.64
    assert f_main.volume == pytest.approx(5151000.0)
    assert f_main.amount == 54986947.0
    assert f_main.bids[:2] == [(10.64, 63400.0), (10.63, 88800.0)]
    assert f_main.asks[0] == (10.65, 54900.0)
    assert f_main.datetime.endswith("+08:00")

    # 科创板 688 成交量原生为股（无需换算），五档盘口量原生为手（*100 转股）
    assert f_star.volume == pytest.approx(1419203.0)
    assert f_star.bids[0] == (32.71, 400.0)
    assert f_star.asks[0] == (32.75, 200.0)
    assert f_star.amount == 46658855.0


@pytest.mark.asyncio
async def test_tencent_index_probe_and_parsing():
    """验证腾讯指数解析与 ProbeResult 诊断结果"""
    fields = ["0"] * 50
    fields[1] = "上证指数"
    fields[2] = "000001"
    fields[3] = "3521.10"
    fields[4] = "3548.37"
    fields[5] = "3522.59"
    fields[6] = "71803513"
    fields[30] = "20261125093954"
    fields[33] = "3524.23"
    fields[34] = "3508.39"
    fields[37] = "10146021"
    fields[47] = "-1"
    fields[48] = "-1"
    raw = f'v_sh000001="{"~".join(fields)}";'.encode("gbk")

    session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, content=raw))
    provider = TencentIndexProvider(session=session)
    probe_res = await provider.probe()

    assert isinstance(probe_res, ProbeResult)
    assert probe_res.ok is True
    assert probe_res.sample_count == 1
    assert probe_res.table == "aindex.snapshot.living"

    frames = await provider.fetch_quotes(["sh.000001"])
    assert len(frames) == 1
    assert isinstance(frames[0], AIndexSnapshotFrame)
    assert frames[0].volume == pytest.approx(7180351300.0)
    assert frames[0].amount == 101460210000.0


# ---------------------------------------------------------------------------
# 3. 新浪驱动测试 (Referer 校验与个股/指数成交量单位区分)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sina_stock_vs_index_volume_units_and_referer():
    """验证新浪请求携带 Referer，个股成交量/盘口与深市指数保持股数，沪市指数手数 * 100 转股"""
    stock_items = [
        "浦发银行", "10.740", "10.690", "10.640", "10.740", "10.630",
        "10.640", "10.650", "5129923", "54762402.000",
        "10100", "10.640", "88800", "10.630", "0", "0", "0", "0", "0", "0",
        "6500", "10.650", "18400", "10.660", "0", "0", "0", "0", "0", "0",
        "2026-11-25", "09:39:53", "00",
    ]
    stock_raw = f'var hq_str_sh600000="{",".join(stock_items)}";\nvar hq_str_sz000002="";'.encode("gbk")
    stock_session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, content=stock_raw))

    stock_provider = SinaAShareProvider(session=stock_session)
    stock_frames = await stock_provider.fetch_quotes(["sh.600000", "sz.000002"])

    assert stock_session.calls[0]["headers"]["Referer"] == "https://finance.sina.com.cn"
    assert len(stock_frames) == 1
    assert stock_frames[0].volume == pytest.approx(5129923.0)
    assert stock_frames[0].bids == [(10.64, 10100.0), (10.63, 88800.0)]
    assert stock_frames[0].asks == [(10.65, 6500.0), (10.66, 18400.0)]

    idx_items_sh = [
        "上证指数", "3522.5883", "3548.3694", "3521.0967", "3524.2299", "3508.3886",
        "0", "0", "71803513", "101460212646",
        *["0"] * 20,
        "2026-11-25", "09:39:53", "00",
    ]
    idx_items_sz = [
        "深证成指", "10170.0", "10160.0", "10170.75", "10200.0", "10100.0",
        "0", "0", "39301245581", "520393029197",
        *["0"] * 20,
        "2026-11-25", "13:50:00", "00",
    ]
    idx_raw = (
        f'var hq_str_sh000001="{",".join(idx_items_sh)}";\n'
        f'var hq_str_sz399001="{",".join(idx_items_sz)}";'
    ).encode("gbk")
    idx_session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, content=idx_raw))
    idx_provider = SinaIndexProvider(session=idx_session)
    idx_frames = await idx_provider.fetch_quotes(["sh.000001", "sz.399001"])

    assert len(idx_frames) == 2
    by_idx = {f.symbol: f for f in idx_frames}
    assert by_idx["sh.000001"].volume == pytest.approx(7180351300.0)
    assert by_idx["sh.000001"].amount == 101460212646.0
    assert by_idx["sz.399001"].volume == pytest.approx(39301245581.0)


@pytest.mark.asyncio
async def test_sina_and_eastmoney_symbol_discovery():
    """验证新浪今日在市标的分页发现与东财退市/定转过滤"""
    def sina_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        if "getHQNodeStockCount" in url:
            return FakeResponse(status_code=200, json_data=3)
        page = kwargs["params"]["page"]
        if page == 1:
            return FakeResponse(
                status_code=200,
                json_data=[{"symbol": "sh600000"}, {"symbol": "bj430047"}],
            )
        return FakeResponse(status_code=200, json_data=[{"symbol": "sz000001"}])

    sina_session = FakeAsyncSession(sina_handler)
    sina_stock = SinaAShareSymbolSource(session=sina_session)
    sina_stock.discovery_page_size = 2
    syms = await sina_stock.fetch_symbols()
    assert sorted(syms.keys()) == ["bj.430047", "sh.600000", "sz.000001"]

    # 东财 SymbolSource 应过滤掉昨收与现价均为 0 的退市僵尸股，以及 bj.81xxxx 定转
    def em_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        return FakeResponse(
            status_code=200,
            json_data={
                "data": {
                    "total": 4,
                    "diff": [
                        {"f12": "600000", "f13": 1, "f2": 10.5, "f18": 10.4},
                        {"f12": "600001", "f13": 1, "f2": "-", "f18": "-"},  # 已退市
                        {"f12": "810011", "f13": 0, "f2": 100.0, "f18": 100.0},  # 定转
                        {"f12": "920992", "f13": 0, "f2": 8.8, "f18": 9.0},
                    ],
                }
            },
        )

    em_limiter = AsyncRateLimiter(min_interval=0.0, jitter_range=(0.0, 0.0))
    em_stock = EastMoneyAShareSymbolSource(
        rate_limiter=em_limiter,
        session=FakeAsyncSession(em_handler),
    )
    em_syms = await em_stock.fetch_symbols()
    assert sorted(em_syms.keys()) == ["bj.920992", "sh.600000"]
    assert ("eastmoney", "ashare") in SymbolSourceRegistry.list_supported("ashare")
    assert ("sina", "aindex") in SymbolSourceRegistry.list_supported("aindex")

    # 新浪标的池分页遇到非 list 载荷（如限流空包）必须显式抛错而非静默丢页
    def sina_bad_page_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        if "getHQNodeStockCount" in url:
            return FakeResponse(status_code=200, json_data="3")
        if kwargs["params"]["page"] == 1:
            return FakeResponse(status_code=200, json_data=[{"symbol": "sh600000", "name": "浦发"}])
        return FakeResponse(status_code=200, json_data=None)

    sina_bad = SinaAShareSymbolSource(session=FakeAsyncSession(sina_bad_page_handler))
    sina_bad.discovery_page_size = 2
    with pytest.raises(RuntimeError, match="non-list payload"):
        await sina_bad.fetch_symbols()

    # 东财标的池第 2 页返回空 diff 必须显式抛错而非静默丢页
    def em_trunc_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        if kwargs["params"]["pn"] == 1:
            return FakeResponse(
                status_code=200,
                json_data={"data": {"total": 3, "diff": [{"f12": "600000", "f13": 1, "f2": 10.0, "f18": 10.0}]}},
            )
        return FakeResponse(status_code=200, json_data={"data": {"total": 3, "diff": []}})

    em_trunc = EastMoneyAShareSymbolSource(
        rate_limiter=em_limiter,
        session=FakeAsyncSession(em_trunc_handler),
    )
    with pytest.raises(RuntimeError, match="pagination truncated"):
        await em_trunc.fetch_symbols()


# ---------------------------------------------------------------------------
# 4. 华尔街见闻驱动测试
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wallstreetcn_stock_and_error_handling():
    """验证华尔街见闻 code=20000 字段映射、五档字符串解析及异常报错"""
    payload = {
        "code": 20000,
        "message": "OK",
        "data": {
            "fields": [
                "symbol", "prod_code", "last_px", "open_px", "high_px", "low_px",
                "preclose_px", "turnover_volume", "turnover_value",
                "bid_grp", "offer_grp", "update_time",
            ],
            "snapshot": {
                "600000.SS": [
                    "600000.SS", "600000.SS", 10.64, 10.74, 10.74, 10.63,
                    10.69, 5129923, 54762402,
                    "10.640000,10100,0,10.630000,88800,0,",
                    "10.650000,6500,0,",
                    1795570791,
                ]
            },
        },
    }
    session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, json_data=payload))
    provider = WallstreetcnAShareProvider(session=session)
    frames = await provider.fetch_quotes(["sh.600000"])

    assert len(frames) == 1
    f = frames[0]
    assert f.symbol == "sh.600000"
    assert f.volume == pytest.approx(5129923.0)
    assert f.amount == 54762402.0
    assert f.bids == [(10.64, 10100.0), (10.63, 88800.0)]
    assert f.asks == [(10.65, 6500.0)]

    # 指数正常解析：turnover_volume 原生为股直通
    idx_payload = {
        "code": 20000,
        "message": "OK",
        "data": {
            "fields": [
                "symbol", "prod_code", "last_px", "open_px", "high_px", "low_px",
                "preclose_px", "turnover_volume", "turnover_value", "update_time",
            ],
            "snapshot": {
                "000001.SS": [
                    "000001.SS", "000001.SS", 3521.10, 3522.59, 3524.23, 3508.39,
                    3548.37, 7180351300, 101460212646, 1795570791,
                ]
            },
        },
    }
    idx_session = FakeAsyncSession(lambda u, k: FakeResponse(status_code=200, json_data=idx_payload))
    idx_frames = await WallstreetcnIndexProvider(session=idx_session).fetch_quotes(["sh.000001"])
    assert len(idx_frames) == 1
    assert idx_frames[0].volume == pytest.approx(7180351300.0)

    # 异常错误码时 probe 返回 ok=False
    bad_session = FakeAsyncSession(
        lambda u, k: FakeResponse(status_code=200, json_data={"code": 50000, "message": "bad"})
    )
    bad_provider = WallstreetcnIndexProvider(session=bad_session)
    probe = await bad_provider.probe()
    assert probe.ok is False
    assert "Wallstreetcn API error" in (probe.error or "")


# ---------------------------------------------------------------------------
# 5. 雪球驱动测试 (游客 Token 获取与过期自动刷新)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_xueqiu_token_init_and_refresh_on_401():
    """验证雪球首次自动获取游客 Token，遇 401 时刷新一次并重试成功"""
    state = {"quote_calls": 0, "home_calls": 0}

    def handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        if url == "https://xueqiu.com":
            state["home_calls"] += 1
            return FakeResponse(status_code=200)
        state["quote_calls"] += 1
        if state["quote_calls"] == 1:
            return FakeResponse(status_code=401)
        return FakeResponse(
            status_code=200,
            json_data={
                "error_code": 0,
                "data": {
                    "items": [
                        {
                            "quote": {
                                "symbol": "SH600000",
                                "current": 10.65,
                                "open": 10.74,
                                "high": 10.74,
                                "low": 10.63,
                                "last_close": 10.69,
                                "volume": 5242823,
                                "amount": 55964159.95,
                                "limit_up": 11.76,
                                "limit_down": 9.62,
                                "timestamp": 1795570810390,
                            }
                        }
                    ]
                },
            },
        )

    session = FakeAsyncSession(handler)
    provider = XueqiuAShareProvider(session=session)
    frames = await provider.fetch_quotes(["sh.600000"])

    assert state["home_calls"] == 2
    assert state["quote_calls"] == 2
    assert len(frames) == 1
    assert frames[0].symbol == "sh.600000"
    assert frames[0].volume == pytest.approx(5242823.0)


@pytest.mark.asyncio
async def test_xueqiu_shared_token_reused_and_missing_cookie_raises():
    """验证雪球跨实例复用进程级 xq_a_token，以及首页未下发 xq_a_token 时显式报错。"""
    from cq.data.living.provider.xueqiu import reset_shared_token

    class _CookieJar:
        def __init__(self) -> None:
            self._data: Dict[str, str] = {}

        def get(self, key: str) -> Optional[str]:
            return self._data.get(key)

        def set(self, key: str, value: str, domain: str = "") -> None:
            self._data[key] = value

    class _CookieSession(FakeAsyncSession):
        def __init__(self, handler) -> None:
            super().__init__(handler)
            self.cookies = _CookieJar()

    reset_shared_token()
    try:
        # 1. 首页返回 200 但未下发 xq_a_token -> 显式抛错
        s_empty = _CookieSession(lambda url, kw: FakeResponse(status_code=200))
        p_empty = XueqiuAShareProvider(session=s_empty)
        with pytest.raises(RuntimeError, match="without xq_a_token"):
            await p_empty.fetch_quotes(["sh.600000"])

        # 2. 首次初始化写入共享 token 后，第二个实例直接复用不再打首页
        home_calls = {"n": 0}

        def ok_handler(url: str, kw: Dict[str, Any]) -> FakeResponse:
            if url == "https://xueqiu.com":
                home_calls["n"] += 1
                resp = FakeResponse(status_code=200)
                resp.cookies = {"xq_a_token": "tok_shared_123"}
                return resp
            return FakeResponse(
                status_code=200,
                json_data={
                    "error_code": 0,
                    "data": {
                        "items": [
                            {
                                "quote": {
                                    "symbol": "SH000001",
                                    "current": 3300.0,
                                    "open": 3290.0,
                                    "high": 3310.0,
                                    "low": 3280.0,
                                    "last_close": 3295.0,
                                    "volume": 100000,
                                    "amount": 1e9,
                                    "timestamp": 1795570810390,
                                }
                            }
                        ]
                    },
                },
            )

        s1 = _CookieSession(ok_handler)
        s2 = _CookieSession(ok_handler)
        p1 = XueqiuAShareProvider(session=s1)
        p2 = XueqiuIndexProvider(session=s2)
        await p1.fetch_quotes(["sh.600000"])
        frames2 = await p2.fetch_quotes(["sh.000001"])

        assert home_calls["n"] == 1
        assert s2.cookies.get("xq_a_token") == "tok_shared_123"
        assert len(frames2) == 1
        assert frames2[0].volume == pytest.approx(100000.0)
    finally:
        reset_shared_token()


# ---------------------------------------------------------------------------
# 6. 东方财富驱动与防封限流测试
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_eastmoney_ulist_clist_and_url_fallback():
    """验证东财 ulist 批量、clist 全市场分页与 push2 多 URL 回退"""
    def handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        # 模拟 webguest 端点失败，回退至 weblogin 成功
        if "webguest" in url:
            return FakeResponse(status_code=502)
        if "ulist.np" in url:
            return FakeResponse(
                status_code=200,
                json_data={
                    "data": {
                        "diff": [
                            {
                                "f12": "600000",
                                "f13": 1,
                                "f2": 10.64,
                                "f5": 51133,
                                "f6": 54585701.0,
                                "f15": 10.74,
                                "f16": 10.63,
                                "f17": 10.74,
                                "f18": 10.69,
                                "f31": 10.64,
                                "f32": 10.65,
                                "f124": 1795570781,
                            },
                            {
                                "f12": "000001",
                                "f13": 0,
                                "f2": "-",  # 停牌占位符安全处理
                                "f5": "-",
                                "f6": "-",
                                "f18": 11.20,
                            },
                        ]
                    }
                },
            )
        # clist 分页全市场模式
        pn = kwargs["params"]["pn"]
        if pn == "1":
            return FakeResponse(
                status_code=200,
                json_data={
                    "data": {
                        "total": 2,
                        "diff": [
                            {"f12": "000001", "f13": 1, "f2": 3522.9, "f5": 70000000, "f6": 1e11}
                        ],
                    }
                },
            )
        return FakeResponse(
            status_code=200,
            json_data={
                "data": {
                    "total": 2,
                    "diff": [
                        {"f12": "399001", "f13": 0, "f2": 11200.5, "f5": 50000000, "f6": 8e10}
                    ],
                }
            },
        )

    limiter = AsyncRateLimiter(min_interval=0.0, jitter_range=(0.0, 0.0))
    session = FakeAsyncSession(handler)

    # 即使在 config 中尝试配置 concurrency=8，东财驱动仍强制压制为 1
    cfg = ProviderConfig(name="eastmoney", concurrency=8, interval=0.0)
    stock_provider = EastMoneyAShareProvider(
        config=cfg,
        rate_limiter=limiter,
        min_interval=0.0,
        session=session,
    )
    assert stock_provider.max_concurrency == 1

    frames = await stock_provider.fetch_quotes(["sh.600000", "sz.000001"])
    assert len(frames) == 2
    assert frames[0].symbol == "sh.600000"
    assert frames[0].volume == pytest.approx(5113300.0)
    assert frames[0].bids == [(10.64, 0.0)]
    assert frames[1].symbol == "sz.000001"
    assert frames[1].price == 0.0
    assert frames[1].preclose == 11.20

    # 验证指数 clist 全市场多页拉取 (symbols=None)
    idx_provider = EastMoneyIndexProvider(
        rate_limiter=limiter,
        min_interval=0.0,
        interval=0.0,
        session=session,
    )
    idx_provider.clist_page_size = 1
    idx_frames = await idx_provider.fetch_quotes(None)
    assert [f.symbol for f in idx_frames] == ["sh.000001", "sz.399001"]
    assert idx_frames[0].volume == pytest.approx(7000000000.0)
    assert idx_frames[1].volume == pytest.approx(5000000000.0)


@pytest.mark.asyncio
async def test_eastmoney_rate_limiter_and_poll_cooldown(monkeypatch):
    """验证东财请求级最小间距限流、防3s高频轮询冷却等待"""
    sleep_calls: List[float] = []
    clock = {"now": 100.0}

    async def fake_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr("cq.data.living.limiter.asyncio.sleep", fake_sleep)
    monkeypatch.setattr("cq.data.living.limiter.time.monotonic", lambda: clock["now"])
    monkeypatch.setattr("cq.data.living.provider.eastmoney.asyncio.sleep", fake_sleep)
    monkeypatch.setattr("cq.data.living.provider.eastmoney.time.monotonic", lambda: clock["now"])

    limiter = AsyncRateLimiter(min_interval=1.0, jitter_range=(0.2, 0.2))
    await limiter.acquire()
    # 模拟 0.3s 后立刻再次请求 -> 应等待 (1.0 - 0.3) + 0.2 = 0.9s
    clock["now"] += 0.3
    await limiter.acquire()
    assert len(sleep_calls) == 1
    assert sleep_calls[0] == pytest.approx(0.9)

    # 验证整轮冷却：模拟调用方每 3s 尝试调一次 EastMoney.fetch_quotes，应补齐到 60s
    sleep_calls.clear()
    session = FakeAsyncSession(
        lambda u, k: FakeResponse(
            status_code=200,
            json_data={"data": {"diff": [{"f12": "600000", "f13": 1, "f2": 10.5}]}},
        )
    )
    provider = EastMoneyAShareProvider(
        rate_limiter=AsyncRateLimiter(min_interval=1.0, jitter_range=(0.0, 0.0)),
        min_interval=1.0,
        interval="60s",
        session=session,
    )
    await provider.fetch_quotes(["sh.600000"])
    # 模拟仅过了 3s 就再次轮询
    clock["now"] += 3.0
    await provider.fetch_quotes(["sh.600000"])

    # 冷却应补齐 57.0s，彻底杜绝 3s 高频击穿东财
    assert any(pytest.approx(57.0) == s for s in sleep_calls)


def test_eastmoney_living_shares_em_utils_ssot():
    """验证 living 东财驱动与离线 em_utils 共享同一份 URL 与防封常量"""
    from cq.data.living.provider.eastmoney import CLIST_URLS, ULIST_URLS
    from cq.data.provider import em_utils

    assert list(CLIST_URLS) == em_utils.PUSH2_URLS
    assert list(ULIST_URLS) == em_utils.PUSH2_ULIST_URLS


@pytest.mark.asyncio
async def test_symbol_pool_saves_names_and_detects_st(tmp_path: Path):
    """验证新浪/东财标的发现同步保留股票简称，并持久化至 SymbolPoolService。"""
    from cq.data.config.living import SymbolsConfig
    from cq.data.living.symbols import SymbolPoolService

    def sina_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        if "getHQNodeStockCount" in url:
            return FakeResponse(status_code=200, json_data="2")
        return FakeResponse(
            status_code=200,
            json_data=[
                {"symbol": "sh600000", "name": "浦发银行"},
                {"symbol": "sz000004", "name": "*ST国华"},
            ],
        )

    sina_src = SinaAShareSymbolSource(session=FakeAsyncSession(sina_handler))
    sina_names = await sina_src.fetch_symbols()
    assert sina_names == {"sh.600000": "浦发银行", "sz.000004": "*ST国华"}

    def em_handler(url: str, kwargs: Dict[str, Any]) -> FakeResponse:
        return FakeResponse(
            status_code=200,
            json_data={
                "data": {
                    "total": 2,
                    "diff": [
                        {"f12": "600000", "f13": 1, "f14": "浦发银行", "f2": 10.5, "f18": 10.3},
                        {"f12": "000004", "f13": 0, "f14": "*ST国华", "f2": 5.0, "f18": 5.1},
                    ],
                }
            },
        )

    em_src = EastMoneyAShareSymbolSource(session=FakeAsyncSession(em_handler))
    em_names = await em_src.fetch_symbols()
    assert em_names == {"sh.600000": "浦发银行", "sz.000004": "*ST国华"}

    cache_file = tmp_path / "symbols_ashare.json"
    svc = SymbolPoolService(
        config=SymbolsConfig(kind="ashare", calendar="cn_stock", timezone="Asia/Shanghai", file=str(cache_file), update_at="09:15"),
        pool_name="cn_ashare",
        sources=[sina_src],
    )
    payload = await svc.sync(save=True)
    assert payload["names"] == {"sh.600000": "浦发银行", "sz.000004": "*ST国华"}
    assert svc.names == {"sh.600000": "浦发银行", "sz.000004": "*ST国华"}

    svc_reloaded = SymbolPoolService(
        config=SymbolsConfig(kind="ashare", calendar="cn_stock", timezone="Asia/Shanghai", file=str(cache_file), update_at="09:15"),
        pool_name="cn_ashare",
    )
    assert svc_reloaded.load() is True
    assert svc_reloaded.names == {"sh.600000": "浦发银行", "sz.000004": "*ST国华"}

    # 旧版无 names 字段的 JSON 缓存加载兼容 + 空名称过滤
    legacy_file = tmp_path / "legacy_symbols.json"
    legacy_file.write_text(
        json.dumps(
            {
                "pool": "cn_ashare",
                "kind": "ashare",
                "symbols": ["sh.600000", "sz.000001"],
                "updated_at": "2026-12-01T09:15:00+08:00",
            }
        ),
        encoding="utf-8",
    )
    svc_legacy = SymbolPoolService(
        config=SymbolsConfig(kind="ashare", calendar="cn_stock", timezone="Asia/Shanghai", file=str(legacy_file), update_at=None),
        pool_name="cn_ashare",
    )
    assert svc_legacy.load() is True
    assert svc_legacy.symbols == ["sh.600000", "sz.000001"]
    assert svc_legacy.names == {}


@pytest.mark.asyncio
async def test_eastmoney_failure_does_not_trigger_cooldown():
    """验证 EastMoneyAShareProvider.fetch_quotes 异常退出时不刷新 _last_poll_completed_at。"""
    from unittest.mock import AsyncMock, patch

    em = EastMoneyAShareProvider(ProviderConfig(name="eastmoney"), interval="60s")
    with patch.object(em, "_fetch_clist_full_market", new=AsyncMock(side_effect=RuntimeError("network err"))):
        with pytest.raises(RuntimeError, match="network err"):
            await em.fetch_quotes(symbols=None)
    assert em.cooldown_remaining() == 0.0
