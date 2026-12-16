"""共享同步 HTTP 客户端 (http_client) 与 em_utils 故障条件单元测试。"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, HTTPServer
import threading
from unittest.mock import MagicMock

from curl_cffi import CurlOpt
import pytest

from typer.testing import CliRunner

from cq.data.config import settings
from cq.data.config.loader import unwrap_config_section
from cq.data.config.models import ProxyConfig
from cq.data.entrypoints.cli import app as cli_app
from cq.data.living.calendar.sources.registry import CalendarSourceRegistry
from cq.data.config.living import LivingConfig, ProviderConfig
from cq.data.living.context import LivingContext
from cq.data.living.provider.eastmoney import EastMoneyAShareProvider
from cq.data.living.runtime import LivingRuntime
from cq.data.living.symbols.sources.eastmoney import EastMoneyAShareSymbolSource
from cq.data.living.symbols.sources.registry import SymbolSourceRegistry
from cq.data.living.table_source import EastMoneyScheduledBase
from cq.data.living.timeseries.eastmoney import EastMoneyDailyKlineSource
from cq.data.living.timeseries.sina import SinaDailyKlineSource
from cq.data.provider import ProviderManager, em_utils
from cq.data.provider.http_client import (
    AsyncCurlClient,
    CurlHttpClient,
    HttpTransientError,
    SyncRateLimiter,
    normalize_ymd,
)


def test_sync_rate_limiter_validation_and_sleep(monkeypatch):
    """验证 SyncRateLimiter 参数校验、首请求零等待、后续节流等待与抖动叠加。"""
    with pytest.raises(ValueError, match="min_interval"):
        SyncRateLimiter(min_interval=-0.1)
    with pytest.raises(ValueError, match="jitter_range"):
        SyncRateLimiter(min_interval=0.5, jitter_range=(0.5, 0.1))

    sleeps: list[float] = []
    now_box = [100.0]

    def fake_monotonic() -> float:
        return now_box[0]

    def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        now_box[0] += sec

    monkeypatch.setattr("cq.data.provider.http_client.time.monotonic", fake_monotonic)
    monkeypatch.setattr("cq.data.provider.http_client.time.sleep", fake_sleep)
    monkeypatch.setattr("cq.data.provider.http_client.random.uniform", lambda a, b: 0.2)

    limiter = SyncRateLimiter(min_interval=0.5, jitter_range=(0.1, 0.3))
    limiter.acquire()
    assert sleeps == []  # 首请求不等待

    now_box[0] += 0.1
    limiter.acquire()
    assert len(sleeps) == 1
    assert sleeps[0] == pytest.approx(0.6)  # 0.4s 间距 + 0.2s 抖动


@pytest.mark.parametrize("status_code", [429, 500, 502, 503, 504])
def test_curl_http_client_retries_transient_statuses_and_recovers(monkeypatch, status_code):
    """验证所有可重试状态码 (429/5xx) 先失败后恢复时自动重试成功。"""
    mock_session = MagicMock()
    mock_session.get.side_effect = [
        MagicMock(status_code=status_code),
        MagicMock(status_code=200, text="ok"),
    ]
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)

    with CurlHttpClient(proxy=False, max_retries=2, min_interval=0) as client:
        monkeypatch.setattr(client, "_get_session", lambda: mock_session)
        resp = client.get("https://example.com/test")
        assert resp.status_code == 200
        assert mock_session.get.call_count == 2


@pytest.mark.parametrize("status_code", [400, 401, 403, 404])
def test_curl_http_client_does_not_retry_non_retryable_4xx(monkeypatch, status_code):
    """验证 400/401/403/404 不可重试，直接返回且仅请求 1 次。"""
    mock_session = MagicMock()
    mock_session.get.return_value = MagicMock(status_code=status_code)
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)

    with CurlHttpClient(proxy=False, max_retries=3, min_interval=0) as client:
        monkeypatch.setattr(client, "_get_session", lambda: mock_session)
        resp = client.get("https://example.com/test")
        assert resp.status_code == status_code
        assert mock_session.get.call_count == 1


def test_curl_http_client_retry_exhaustion_and_disable_retry(monkeypatch):
    """验证传输异常/5xx 重试耗尽抛 HttpTransientError，以及 max_retries=1 关闭重试。"""
    mock_session = MagicMock()
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)

    with CurlHttpClient(proxy=False, max_retries=3, min_interval=0) as client:
        monkeypatch.setattr(client, "_get_session", lambda: mock_session)

        # 传输异常耗尽 2 次尝试
        mock_session.get.side_effect = TimeoutError("timed out")
        with pytest.raises(HttpTransientError, match="transport error"):
            client.get("https://example.com/test", max_retries=2)
        assert mock_session.get.call_count == 2

        # 503 持续失败耗尽 3 次尝试
        mock_session.reset_mock()
        mock_session.get.side_effect = None
        mock_session.get.return_value = MagicMock(status_code=503)
        with pytest.raises(HttpTransientError, match="HTTP 503"):
            client.get("https://example.com/test")
        assert mock_session.get.call_count == 3

        # max_retries=1 彻底关闭重试
        mock_session.reset_mock()
        with pytest.raises(HttpTransientError, match="HTTP 503"):
            client.get("https://example.com/test", max_retries=1)
        assert mock_session.get.call_count == 1


def test_curl_http_client_invalid_init_get_overrides_and_env_proxy_isolation(monkeypatch):
    """验证非法初始化/单次覆盖参数 Fail-Fast，以及 proxy=False 时传入 CurlOpt.NOPROXY='*'。"""
    with pytest.raises(ValueError, match="timeout"):
        CurlHttpClient(timeout=0)
    with pytest.raises(ValueError, match="max_retries"):
        CurlHttpClient(max_retries=0)
    with pytest.raises(ValueError, match="仅接受布尔值"):
        CurlHttpClient(proxy="http://127.0.0.1:7890")  # type: ignore[arg-type]

    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    captured: list[dict] = []

    class DummySession:
        def __init__(self, **kwargs):
            captured.append(kwargs)
            self.headers = {}

        def close(self):
            pass

    monkeypatch.setattr("cq.data.provider.http_client.curl_requests.Session", DummySession)

    with CurlHttpClient(proxy=False) as client:
        client._get_session()
        assert captured[-1]["curl_options"] == {CurlOpt.NOPROXY: "*"}
        assert "proxies" not in captured[-1]

        with pytest.raises(ValueError, match="timeout"):
            client.get("https://example.com", timeout=0)
        with pytest.raises(ValueError, match="max_retries"):
            client.get("https://example.com", max_retries=0)
        with pytest.raises(ValueError, match="min_interval"):
            client.get("https://example.com", min_interval=-0.1)


def test_curl_http_client_real_loopback_bypasses_env_proxy(monkeypatch):
    """真实回环 HTTPServer 回归：proxy=False 绕过不可达环境变量代理直连成功，proxy=True(env) 命中死端口失败。"""

    class _PingHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"pong")

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), _PingHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        monkeypatch.setattr(settings._offline, "proxy", None)
        # 指向不可达死端口并清空 NO_PROXY，确保 libcurl 若读环境代理必然失败
        for k in ("NO_PROXY", "no_proxy"):
            monkeypatch.delenv(k, raising=False)
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")

        url = f"http://127.0.0.1:{port}/ping"
        with CurlHttpClient(proxy=False, timeout=3.0, max_retries=1, min_interval=0) as direct:
            resp = direct.get(url)
            assert resp.status_code == 200
            assert resp.text == "pong"

        with CurlHttpClient(proxy=True, timeout=2.0, max_retries=1, min_interval=0) as via_env:
            with pytest.raises(HttpTransientError):
                via_env.get(url)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


def test_em_utils_push2_failover_and_all_failed(monkeypatch):
    """验证 em_push2 主 URL 失败自动回退备用 URL，全失败时抛 RuntimeError 并保留根因。"""
    ok_resp = MagicMock(status_code=200)
    ok_resp.raise_for_status.return_value = None

    # 前 2 个 URL 失败，第 3 个成功
    calls: list[str] = []

    def fake_em_get(url, **kwargs):
        calls.append(url)
        if len(calls) < 3:
            raise HttpTransientError(f"blocked: {url}")
        return ok_resp

    monkeypatch.setattr(em_utils, "em_get", fake_em_get)
    r = em_utils.em_push2({"fs": "m:90"})
    assert r is ok_resp
    assert calls == em_utils.PUSH2_URLS

    # 全部 URL 均失败时抛 RuntimeError 且保留 __cause__
    def fake_all_fail(url, **kwargs):
        raise ConnectionError(f"down: {url}")

    monkeypatch.setattr(em_utils, "em_get", fake_all_fail)
    with pytest.raises(RuntimeError, match="所有 push2 URL 均失败") as exc_info:
        em_utils.em_push2({"fs": "m:90"})
    assert isinstance(exc_info.value.__cause__, ConnectionError)


def test_em_utils_client_rebuild_non_destructive_and_strict_bool(monkeypatch):
    """验证东财代理变更原子重建（不强杀在途旧会话）、非布尔 proxy 强校验与 living 依赖导出完整。"""
    for attr in (
        "EM_MIN_INTERVAL",
        "EM_PROXY",
        "get_em_min_interval",
        "get_em_proxy",
        "close_em_client",
        "DATACENTER_URL",
        "PUSH2_URLS",
        "PUSH2_ULIST_URLS",
        "EM_REFERER",
        "EM_UT",
        "ASHARE_CLIST_FS",
        "AINDEX_CLIST_FS",
        "from_em_market_code",
    ):
        assert hasattr(em_utils, attr), f"em_utils missing required export: {attr}"

    em_utils.close_em_client()

    c1 = em_utils._get_em_client(proxy=False)
    assert c1.proxy_url == ""
    close_spy = MagicMock()
    monkeypatch.setattr(c1, "close", close_spy)

    # 非布尔字符串 proxy 必须被严格拒绝（禁止 bool("false") -> True 隐式转换）
    with pytest.raises(ValueError, match="仅接受布尔值"):
        em_utils._get_em_client(proxy="false")

    # 切换顶层 proxy 并开启 proxy=True -> 原子替换新客户端，不强杀旧实例
    monkeypatch.setattr(
        settings._offline,
        "proxy",
        ProxyConfig(type="http", address="127.0.0.1:7890"),
    )
    c2 = em_utils._get_em_client(proxy=True)
    assert c2 is not c1
    assert c2.proxy_url == "http://127.0.0.1:7890"
    close_spy.assert_not_called()

    # 动态解析函数跟随配置生效
    monkeypatch.setattr(
        settings._offline,
        "providers",
        {"eastmoney": {"proxy": True, "min_interval": 2.5}},
    )
    assert em_utils.get_em_proxy() == "http://127.0.0.1:7890"
    assert em_utils.get_em_min_interval() == 2.5

    # 显式清理全局缓存防止污染后续测试
    c1.close()
    em_utils.close_em_client()


def test_provider_manager_rebuilds_on_global_proxy_change(monkeypatch):
    """验证仅修改顶层 settings.proxy 时，ProviderManager 缓存失效并重建携带新代理的 Provider。"""
    ProviderManager.close_all()
    try:
        monkeypatch.setattr(settings._offline, "providers", {"yahoo": {"proxy": True}})
        monkeypatch.setattr(
            settings._offline,
            "proxy",
            ProxyConfig(type="http", address="127.0.0.1:7890"),
        )
        pm = ProviderManager()
        p1 = pm.get_provider_by_source("yahoo")
        assert p1._http.proxy_url == "http://127.0.0.1:7890"

        # 同配置命中缓存
        assert pm.get_provider_by_source("yahoo") is p1

        # 仅修改顶层 proxy.address -> 缓存失效重建
        monkeypatch.setattr(
            settings._offline,
            "proxy",
            ProxyConfig(type="socks5", address="127.0.0.1:10808"),
        )
        p2 = pm.get_provider_by_source("yahoo")
        assert p2 is not p1
        assert p2._http.proxy_url == "socks5://127.0.0.1:10808"
    finally:
        ProviderManager.close_all()


def test_living_config_inherits_proxy_and_proxy_config_strict_validation():
    """验证 LivingConfig 继承并校验顶层 proxy，以及 ProxyConfig 对地址与凭证的严格校验。"""
    raw = {
        "proxy": {"type": "http", "address": "127.0.0.1:7890"},
        "living": {"streams": []},
    }
    unwrapped = unwrap_config_section(raw, "living")
    living_cfg = LivingConfig.model_validate(unwrapped)
    assert living_cfg.proxy is not None
    assert living_cfg.proxy.to_url() == "http://127.0.0.1:7890"

    # 非法地址格式与孤立/空白 username 均应 Fail-Fast
    for bad_addr in (
        "user:pass@127.0.0.1:7890",
        "127.0.0.1 7890",
        "127.0.0.1",
        "127.0.0.1:99999",
        "127.0.0.1:abc",
        "::1:7890",
        "[]:7890",
        "[::1:7890",
        "[not-an-ip]:7890",
        "127.0.0.1/foo:7890",
        "127.0.0.1?a=1:7890",
        "127.0.0.1#frag:7890",
    ):
        with pytest.raises(ValueError):
            ProxyConfig(type="http", address=bad_addr)

    with pytest.raises(ValueError, match="username"):
        ProxyConfig(type="http", address="127.0.0.1:7890", password="secret")
    with pytest.raises(ValueError, match="username"):
        ProxyConfig(type="http", address="127.0.0.1:7890", username="   ", password="secret")
    with pytest.raises(ValueError, match="address"):
        ProxyConfig(type="http")
    for bad_type in ("", "   "):
        with pytest.raises(ValueError, match="Invalid proxy type"):
            ProxyConfig(type=bad_type, address="127.0.0.1:7890")

    # 纯空白 username 归一化为 None，不拼入代理 URL
    blank_user_cfg = ProxyConfig(type="http", address="127.0.0.1:7890", username="   ")
    assert blank_user_cfg.username is None
    assert blank_user_cfg.to_url() == "http://127.0.0.1:7890"

    # IPv6 host:port 合法
    ipv6_cfg = ProxyConfig(type="http", address="[::1]:7890")
    assert ipv6_cfg.to_url() == "http://[::1]:7890"

    # 顶层 proxy.env=true 被子段 proxy.address 覆写时自动退出 env 模式
    merged_raw = {
        "proxy": {"env": True},
        "living": {"proxy": {"address": "127.0.0.1:8888"}, "streams": []},
    }
    merged_living = LivingConfig.model_validate(unwrap_config_section(merged_raw, "living"))
    assert merged_living.proxy is not None
    assert merged_living.proxy.env is False
    assert merged_living.proxy.to_url() == "http://127.0.0.1:8888"


@pytest.mark.asyncio
async def test_living_proxy_three_modes_and_real_async_loopback(monkeypatch):
    """验证 living 配置期 proxy 绑定、三态 AsyncSession 装配与默认强制直连绕过系统代理。"""
    monkeypatch.setattr(settings._offline, "proxy", None)

    def _make_raw(proxy_node: dict | None, em_proxy_flag: bool) -> dict:
        cfg: dict = {
            "calendars": {
                "cn": {
                    "timezone": "Asia/Shanghai",
                    "update_at": "08:30",
                    "sources": ["szse"],
                    "sessions": ["09:30-11:30"],
                }
            },
            "symbols": {
                "cn_a": {
                    "kind": "ashare",
                    "calendar": "cn",
                    "update_at": "08:30",
                    "sources": [{"name": "eastmoney", "proxy": em_proxy_flag}],
                }
            },
            "providers": {"eastmoney": {"proxy": em_proxy_flag}},
            "streams": [
                {
                    "table": "ashare.snapshot",
                    "calendar": "cn",
                    "symbols": "cn_a",
                    "flush": {"interval": "5s", "max_rows": 1000, "archive": "15:10"},
                    "sources": ["eastmoney"],
                }
            ],
        }
        if proxy_node is not None:
            cfg["proxy"] = proxy_node
        return cfg

    # 1. 默认 proxy=False：即使宿主机设置死端口环境代理，living 真实 AsyncSession 仍强制直连成功
    class _PingHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"living-ok")

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), _PingHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        for k in ("NO_PROXY", "no_proxy"):
            monkeypatch.delenv(k, raising=False)
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")

        direct_cfg = LivingConfig.model_validate(_make_raw(None, False))
        p_direct = EastMoneyAShareProvider(
            config=direct_cfg.streams[0].sources[0],
            proxy_config=direct_cfg.proxy,
        )
        s_direct = EastMoneyAShareSymbolSource(
            config=direct_cfg.symbols["cn_a"].sources[0],
            proxy_config=direct_cfg.proxy,
        )
        try:
            sess = await p_direct._ensure_session()
            resp = await sess.get(f"http://127.0.0.1:{port}/ping", timeout=3.0)
            assert resp.status_code == 200
            assert resp.text == "living-ok"

            sym_sess = await s_direct._http.ensure_session()
            resp2 = await sym_sess.get(f"http://127.0.0.1:{port}/ping", timeout=3.0)
            assert resp2.status_code == 200
            assert resp2.text == "living-ok"
        finally:
            await p_direct.close()
            await s_direct.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)

    # 2. 显式 proxy: true + living.proxy(address)：不依赖离线 settings.proxy，精准注入 proxies
    captured: list[dict] = []

    class DummyAsyncSession:
        def __init__(self, **kwargs):
            captured.append(kwargs)

        async def close(self):
            pass

    monkeypatch.setattr("cq.data.provider.http_client.AsyncSession", DummyAsyncSession)

    addr_cfg = LivingConfig.model_validate(
        _make_raw({"type": "http", "address": "127.0.0.1:7890"}, True)
    )
    p_addr = EastMoneyAShareProvider(
        config=addr_cfg.streams[0].sources[0],
        proxy_config=addr_cfg.proxy,
    )
    await p_addr.open()
    assert captured[-1]["proxies"] == {
        "http": "http://127.0.0.1:7890",
        "https": "http://127.0.0.1:7890",
    }
    assert "curl_options" not in captured[-1]
    await p_addr.close()

    # 3. 显式 proxy: true + env: true：无环境代理时加载期 Fail-Fast，有环境代理时继承
    for k in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(ValueError, match="HTTP_PROXY"):
        LivingConfig.model_validate(_make_raw({"env": True}, True))

    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")
    env_cfg = LivingConfig.model_validate(_make_raw({"env": True}, True))
    p_env = EastMoneyAShareProvider(
        config=env_cfg.streams[0].sources[0],
        proxy_config=env_cfg.proxy,
    )
    await p_env.open()
    assert "proxies" not in captured[-1]
    assert "curl_options" not in captured[-1]
    await p_env.close()

    # 4. 确认通用 AsyncCurlClient 独立使用时默认严格直连、非法 timeout 报错、外部 session 不被 close 误关
    with pytest.raises(ValueError, match="timeout"):
        AsyncCurlClient(timeout=0)

    bare = AsyncCurlClient()
    await bare.open()
    assert captured[-1]["curl_options"] == {CurlOpt.NOPROXY: "*"}
    assert "proxies" not in captured[-1]
    await bare.close()

    ext_sess = DummyAsyncSession()
    ext_closed = False

    async def _mark_ext_closed():
        nonlocal ext_closed
        ext_closed = True

    ext_sess.close = _mark_ext_closed  # type: ignore[method-assign]
    ext_client = AsyncCurlClient(session=ext_sess)  # type: ignore[arg-type]
    assert await ext_client.ensure_session() is ext_sess
    await ext_client.close()
    assert ext_closed is False
    assert ext_client.session is ext_sess

    # 5. 验证 LivingRuntime 端到端工厂链（StreamRunner / TradeCalendarService / SymbolPoolService）与盘后日线源透传 proxy_config
    ts_raw = _make_raw({"type": "http", "address": "127.0.0.1:7890"}, True)
    ts_raw["calendars"]["cn"]["sources"] = [{"name": "szse", "proxy": True}]
    ts_raw["providers"]["sina"] = {"proxy": True}
    ts_raw["timeseries"] = [
        {
            "table": "ashare.kline.1d",
            "calendar": "cn",
            "update_at": "15:10",
            "sources": ["eastmoney", "sina"],
        }
    ]
    ts_cfg = LivingConfig.model_validate(ts_raw)
    rt = LivingRuntime(ts_cfg, storage_enabled=False)

    runner = rt.runners["ashare.snapshot"]
    rt_provider = runner._default_provider_factory(ts_cfg.streams[0].sources[0], "ashare.snapshot")
    assert rt_provider._http.proxy_url == "http://127.0.0.1:7890"

    cal_svc = rt.context.calendars["cn"]
    cal_src = CalendarSourceRegistry.create(
        ts_cfg.calendars["cn"].sources[0],
        proxy_config=cal_svc._proxy_config,
    )
    assert cal_src._http.proxy_url == "http://127.0.0.1:7890"

    sym_svc = rt.context.symbol_pools["cn_a"]
    sym_src = SymbolSourceRegistry.create(
        ts_cfg.symbols["cn_a"].sources[0],
        ts_cfg.symbols["cn_a"].kind,
        limiters=rt.context.limiters,
        proxy_config=sym_svc._proxy_config,
    )
    assert sym_src._http.proxy_url == "http://127.0.0.1:7890"

    ctx = LivingContext(ts_cfg)
    em_daily = EastMoneyDailyKlineSource(config=ts_cfg.timeseries[0].sources[0], context=ctx)
    sina_daily = SinaDailyKlineSource(config=ts_cfg.timeseries[0].sources[1], context=ctx)
    assert em_daily._provider._http.proxy_url == "http://127.0.0.1:7890"
    assert sina_daily._provider._http.proxy_url == "http://127.0.0.1:7890"
    assert sina_daily._symbol_source._http.proxy_url == "http://127.0.0.1:7890"


    # 6. 验证 AsyncCurlClient.close() 异常路径仍清空内部 _session
    broken_client = AsyncCurlClient()
    await broken_client.open()
    assert broken_client.session is not None

    async def _raise_close():
        raise RuntimeError("close boom")

    broken_client.session.close = _raise_close  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="close boom"):
        await broken_client.close()
    assert broken_client.session is None

    # 7. 验证 EastMoneyScheduledBase 通过 em_proxy_context 透传 living.proxy 到 asyncio.to_thread
    captured_em_proxies: list[str | None] = []

    class _DummyScheduledSource(EastMoneyScheduledBase):
        def _fetch_sync(self, trade_date: str):
            captured_em_proxies.append(em_utils.get_em_proxy())
            return ["symbol", "val"], [{"symbol": "sh.600000", "val": 1}]

    monkeypatch.setattr(settings._offline, "proxy", None)
    monkeypatch.setattr(settings._offline, "providers", {})
    sched_src = _DummyScheduledSource(
        config=ts_cfg.timeseries[0].sources[0],
        context=ctx,
    )
    res = await sched_src.fetch("ashare.lhb", "2026-12-15")
    assert len(res.rows) == 1
    assert captured_em_proxies == ["http://127.0.0.1:7890"]
    # 退出作用域后不污染全局默认直连
    assert em_utils.get_em_proxy() == ""


def test_unified_settings_loads_living_and_shares_proxy_with_cli(tmp_path, monkeypatch):
    """验证统一配置入口 Settings 同时承载 offline/living，living CLI 自动载入顶层 proxy 到 settings。"""
    yaml_file = tmp_path / "unified.yaml"
    yaml_file.write_text(
        """
root: "."
proxy:
  type: "http"
  address: "127.0.0.1:7890"
providers:
  yahoo:
    proxy: true
  eastmoney:
    proxy: true
offline:
  storage:
    dir: "data/offline"
living:
  calendars:
    cn:
      timezone: "Asia/Shanghai"
      update_at: "08:30"
      sources: ["szse"]
      sessions: ["09:30-11:30"]
  symbols:
    cn_a:
      kind: "ashare"
      calendar: "cn"
      update_at: "08:30"
      sources: ["eastmoney"]
  streams:
    - table: "ashare.snapshot"
      calendar: "cn"
      symbols: "cn_a"
      flush:
        interval: "5s"
        max_rows: 1000
        archive: "15:10"
      sources: ["eastmoney"]
""",
        encoding="utf-8",
    )

    old_raw = dict(settings._raw)
    old_global = settings._global.model_copy(deep=True)
    old_config = settings._offline.model_copy(deep=True)
    old_living = settings._living
    try:
        # 1. Settings 一次载入，同时提供 offline / living / 顶层 proxy
        settings.load_from_file(yaml_file)
        assert settings.proxy is not None
        assert settings.proxy.to_url() == "http://127.0.0.1:7890"
        assert settings.living.proxy is not None
        assert settings.living.proxy.to_url() == "http://127.0.0.1:7890"
        assert settings.living.streams[0].sources[0].get("proxy") is True

        # 2. 不传 proxy_config 独立构造 living 驱动，也能对称消费统一的 settings.proxy
        p_living = EastMoneyAShareProvider(config=ProviderConfig(name="eastmoney", proxy=True))
        assert p_living._http.proxy_url == "http://127.0.0.1:7890"

        # 3. configure(proxy/root/logs) 动态更新顶层配置并同步失效/刷新 settings.living
        settings.configure(
            proxy={"type": "socks5", "address": "127.0.0.1:10808"},
            root=str(tmp_path),
        )
        assert settings.proxy is not None
        assert settings.proxy.to_url() == "socks5://127.0.0.1:10808"
        assert settings.living.proxy is not None
        assert settings.living.proxy.to_url() == "socks5://127.0.0.1:10808"
        assert settings.living.root == str(tmp_path)

        # 4. 独立 Living YAML（无 offline 段且 storage.dir: null）也能经统一入口正常加载
        standalone_living = tmp_path / "standalone_living.yaml"
        standalone_living.write_text(
            """
storage:
  enabled: false
  dir: null
streams: []
""",
            encoding="utf-8",
        )
        settings.load_from_file(standalone_living)
        assert settings.offline.storage.dir == "data/offline"
        assert settings.living.storage.enabled is False

        # 5. living probe -c 走统一入口 settings.load_from_file，将顶层 proxy 同步载入 settings
        seen_proxies: list[str | None] = []

        class _OkProbeProvider:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

            async def probe(self):
                from cq.data.living.provider.base import ProbeResult

                return ProbeResult(ok=True, latency_ms=1.0, provider="eastmoney", table="ashare.snapshot", sample_count=1)

        def _fake_create(pcfg, table, proxy_config=None):
            seen_proxies.append(proxy_config.to_url() if proxy_config is not None else None)
            return _OkProbeProvider()

        monkeypatch.setattr("cq.data.living.cli.LivingProviderRegistry.create", _fake_create)
        runner = CliRunner()
        res = runner.invoke(cli_app, ["living", "probe", "-c", str(yaml_file), "-s", "ashare.snapshot"])
        assert res.exit_code == 0, res.output
        assert settings.proxy is not None
        assert settings.proxy.to_url() == "http://127.0.0.1:7890"
        assert seen_proxies == ["http://127.0.0.1:7890"]
    finally:
        settings._raw = old_raw
        settings._global = old_global
        settings._offline = old_config
        settings._living = old_living


def test_normalize_ymd():
    """验证日期截断与非法日期抛错。"""
    assert normalize_ymd("2026-12-15T10:30:00-05:00") == "2026-12-15"
    with pytest.raises(ValueError):
        normalize_ymd("not-a-date")
