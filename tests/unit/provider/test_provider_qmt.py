"""QmtRestClient 与 QmtProvider 单元测试与 Mock 测试。"""

from __future__ import annotations

import copy
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List

import pytest

from cq.data.config import settings
from cq.data.provider.provider_manager import ProviderManager
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_MAX_RETRIES,
    QMT_ADJ_FACTOR_COLUMNS,
    QMT_XDXR_COLUMNS,
    QmtAuthError,
    QmtChannelUnavailableError,
    QmtGatewayError,
    QmtRestClient,
    QmtTimeoutError,
    QmtTransportError,
    compute_qmt_divid_rows,
)
from cq.data.provider.qmt_provider import QmtProvider
from cq.data.service.adjuster import DataAdjuster


@contextmanager
def _isolated_settings_and_providers() -> Iterator[None]:
    """保存并在退出时完整还原全局 settings 单例与 ProviderManager 缓存，确保测试零污染。"""
    orig_raw = copy.deepcopy(settings._raw)
    orig_app = copy.deepcopy(settings._app)
    try:
        yield
    finally:
        ProviderManager.close_all()
        settings._raw = orig_raw
        settings._app = orig_app


class _FakeResponse:
    def __init__(self, status_code: int, payload: Any = None, *, text: str = "", bad_json: bool = False) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self._bad_json = bad_json

    def json(self) -> Any:
        if self._bad_json:
            raise ValueError("invalid json")
        return self._payload


class _FakeSession:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: List[Dict[str, Any]] = []
        self.closed = False

    def request(self, **kwargs: Any) -> _FakeResponse:
        self.calls.append(kwargs)
        return self._handler(kwargs)

    def close(self) -> None:
        self.closed = True


# =========================================================================
# 1. QmtRestClient 单元测试
# =========================================================================


def test_qmt_client_init_and_param_validation():
    with pytest.raises(ValueError, match="url"):
        QmtRestClient(url="   ")
    with pytest.raises(ValueError, match="timeout"):
        QmtRestClient(url="http://127.0.0.1:18800", timeout=0)
    for bad_retries in (0, -1, True, False, 1.5, None, "abc"):
        with pytest.raises(ValueError, match="max_retries"):
            QmtRestClient(url="http://127.0.0.1:18800", max_retries=bad_retries)  # type: ignore[arg-type]

    client = QmtRestClient(token="tok", session=_FakeSession(lambda _r: _FakeResponse(200, {})))
    assert client.max_retries == DEFAULT_QMT_MAX_RETRIES
    with pytest.raises(ValueError, match="symbol"):
        client.download_history_data("   ", period="1d")
    with pytest.raises(ValueError, match="period"):
        client.download_history_data("sh.600000", period=" ")
    with pytest.raises(ValueError, match="timeout"):
        client.download_history_data("sh.600000", period="1d", timeout=-1.0)


def test_qmt_client_health_no_auth_and_missing_token_error():
    session = _FakeSession(lambda req: _FakeResponse(200, {"status": "ok", "version": "0.4.0"}))
    client = QmtRestClient(url="http://127.0.0.1:18800/", token="", session=session)

    # /health 免鉴权，不携带 Authorization 头
    assert client.health() == {"status": "ok", "version": "0.4.0"}
    assert "Authorization" not in session.calls[0]["headers"]
    assert session.calls[0]["url"] == "http://127.0.0.1:18800/health"

    # 访问受保护端点缺少 token 立即抛 QmtAuthError
    with pytest.raises(QmtAuthError, match="token"):
        client.status()


@pytest.mark.parametrize(
    "status_code,exc_cls",
    [
        (401, QmtAuthError),
        (403, QmtAuthError),
        (503, QmtChannelUnavailableError),
        (504, QmtTimeoutError),
        (500, QmtGatewayError),
        (422, QmtGatewayError),
    ],
)
def test_qmt_client_http_error_mapping(status_code: int, exc_cls: type[Exception]):
    session = _FakeSession(lambda req: _FakeResponse(status_code, {"detail": f"err-{status_code}"}))
    client = QmtRestClient(url="http://127.0.0.1:18800", token="tok", max_retries=1, session=session)

    with pytest.raises(exc_cls) as ei:
        client.status()
    assert ei.value.status_code == status_code
    assert f"err-{status_code}" in ei.value.detail
    assert len(session.calls) == 1


def test_qmt_client_invalid_json_and_transport_exceptions():
    bad_json_sess = _FakeSession(lambda req: _FakeResponse(200, bad_json=True))
    with pytest.raises(QmtGatewayError, match="invalid JSON"):
        QmtRestClient(token="tok", max_retries=1, session=bad_json_sess).status()

    non_dict_sess = _FakeSession(lambda req: _FakeResponse(200, [1, 2, 3]))
    with pytest.raises(QmtGatewayError, match="non-object"):
        QmtRestClient(token="tok", max_retries=1, session=non_dict_sess).status()

    def _raise_timeout(_req):
        raise RuntimeError("Operation timed out after 30000 ms")

    with pytest.raises(QmtTimeoutError):
        QmtRestClient(token="tok", max_retries=1, session=_FakeSession(_raise_timeout)).status()

    def _raise_conn(_req):
        raise ConnectionError("connection refused")

    with pytest.raises(QmtTransportError, match="transport error"):
        QmtRestClient(token="tok", max_retries=1, session=_FakeSession(_raise_conn)).status()


@pytest.mark.parametrize(
    "transient_event",
    [
        lambda: _FakeResponse(503, {"detail": "channel unavailable"}),
        lambda: _FakeResponse(504, {"detail": "rpc timeout"}),
        lambda: _FakeResponse(502, {"detail": "bad gateway"}),
        lambda: (_ for _ in ()).throw(TimeoutError("read timed out")),
        lambda: (_ for _ in ()).throw(ConnectionError("connection reset")),
    ],
)
def test_qmt_client_retries_transient_errors_with_backoff(monkeypatch, transient_event):
    sleep_calls: List[float] = []
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda s: sleep_calls.append(float(s)))

    attempts = {"count": 0}

    def _handler(_req):
        attempts["count"] += 1
        if attempts["count"] < 3:
            return transient_event()
        return _FakeResponse(200, {"status": "ok"})

    session = _FakeSession(_handler)
    client = QmtRestClient(token="tok", max_retries=3, session=session)
    assert client.status() == {"status": "ok"}
    assert len(session.calls) == 3
    # 指数退避 multiplier=1, min=0.5, max=5 -> 1.0s, 2.0s
    assert sleep_calls == [1.0, 2.0]


def test_qmt_client_exhausts_retries_and_reraises(monkeypatch):
    sleep_calls: List[float] = []
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda s: sleep_calls.append(float(s)))

    session = _FakeSession(lambda _req: _FakeResponse(504, {"detail": "rpc timeout"}))
    client = QmtRestClient(token="tok", max_retries=3, session=session)

    with pytest.raises(QmtTimeoutError):
        client.status()
    assert len(session.calls) == 3
    assert sleep_calls == [1.0, 2.0]


@pytest.mark.parametrize(
    "response,exc_cls",
    [
        (_FakeResponse(401, {"detail": "unauthorized"}), QmtAuthError),
        (_FakeResponse(403, {"detail": "forbidden"}), QmtAuthError),
        (_FakeResponse(400, {"detail": "bad symbol"}), QmtGatewayError),
        (_FakeResponse(422, {"detail": "validation error"}), QmtGatewayError),
        (_FakeResponse(500, {"detail": "internal error"}), QmtGatewayError),
        (_FakeResponse(200, bad_json=True), QmtGatewayError),
    ],
)
def test_qmt_client_does_not_retry_non_transient_errors(monkeypatch, response, exc_cls):
    sleep_calls: List[float] = []
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda s: sleep_calls.append(float(s)))

    session = _FakeSession(lambda _req: response)
    client = QmtRestClient(token="tok", max_retries=3, session=session)

    with pytest.raises(exc_cls):
        client.status()
    assert len(session.calls) == 1
    assert sleep_calls == []


def test_qmt_client_closed_does_not_retry(monkeypatch):
    sleep_calls: List[float] = []
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda s: sleep_calls.append(float(s)))

    session = _FakeSession(lambda _req: _FakeResponse(200, {"status": "ok"}))
    client = QmtRestClient(token="tok", max_retries=3, session=session)
    client.close()

    with pytest.raises(QmtGatewayError, match="closed"):
        client.status()
    assert len(session.calls) == 0
    assert sleep_calls == []


def test_qmt_client_releases_lock_during_backoff_and_aborts_on_mid_retry_close(monkeypatch):
    sleep_calls: List[float] = []
    lock_free_during_sleep: List[bool] = []

    session = _FakeSession(lambda _req: _FakeResponse(503, {"detail": "channel unavailable"}))
    client = QmtRestClient(token="tok", max_retries=3, session=session)

    def _fake_sleep(seconds: float) -> None:
        sleep_calls.append(float(seconds))
        acquired = client._lock.acquire(blocking=False)
        lock_free_during_sleep.append(acquired)
        if acquired:
            client._lock.release()
        # 退避期间并发关闭客户端，下一次重试必须在获锁后立即失败且不再触发第 3 次
        client.close()

    monkeypatch.setattr("tenacity.nap.time.sleep", _fake_sleep)

    with pytest.raises(QmtGatewayError, match="closed"):
        client.status()
    assert len(session.calls) == 1
    assert sleep_calls == [1.0]
    assert lock_free_during_sleep == [True]


def test_qmt_provider_forwards_max_retries_from_settings(tmp_path):
    with _isolated_settings_and_providers():
        cfg = tmp_path / "cqdata_retries.yaml"
        cfg.write_text(
            """
providers:
  qmt:
    url: "http://127.0.0.1:18800"
    token: "tok"
    timeout: 12.0
    max_retries: 5
""",
            encoding="utf-8",
        )
        settings.configure(config_path=cfg)
        provider = ProviderManager().get_provider("ashare.tick.raw.qmt")
        assert isinstance(provider, QmtProvider)
        assert provider._client.max_retries == 5
        assert provider._client.timeout == 12.0


def test_qmt_client_endpoints_and_url_encoding():
    def _handler(req: Dict[str, Any]) -> _FakeResponse:
        url = req["url"]
        if url.endswith("/v1/quote/full-tick"):
            return _FakeResponse(200, {"ticks": {"sh.600000": {"lastPrice": 10.18}}})
        if url.endswith("/v1/quote/sectors"):
            return _FakeResponse(200, {"sectors": {"沪深板块/沪深京A股": "沪深京A股"}})
        if "/v1/quote/sectors/" in url and url.endswith("/stocks"):
            return _FakeResponse(200, {"symbols": ["sh.600000", "sz.000001"]})
        if url.endswith("/v1/quote/trading-dates"):
            return _FakeResponse(200, {"dates": ["20261211", "20261214"]})
        return _FakeResponse(404, {"detail": "not found"})

    session = _FakeSession(_handler)
    client = QmtRestClient(url="http://127.0.0.1:18800", token="my-key", session=session)

    assert client.get_full_tick(["sh.600000"])["ticks"]["sh.600000"]["lastPrice"] == 10.18
    assert client.get_sector_list() == {"沪深板块/沪深京A股": "沪深京A股"}
    assert client.get_stock_list_in_sector("沪深京A股") == ["sh.600000", "sz.000001"]
    assert "%E6%B2%AA%E6%B7%B1%E4%BA%ACA%E8%82%A1" in session.calls[2]["url"]
    assert client.get_trading_dates(market="SH", start_date="20261201") == ["20261211", "20261214"]

    with pytest.raises(ValueError):
        client.get_full_tick([])
    with pytest.raises(ValueError):
        client.get_market_data([])
    with pytest.raises(ValueError):
        client.get_stock_list_in_sector("   ")


def test_qmt_client_close_and_thread_serialization():
    active = 0
    max_active = 0
    guard = threading.Lock()

    def _slow_handler(_req):
        nonlocal active, max_active
        with guard:
            active += 1
            max_active = max(max_active, active)
        time.sleep(0.02)
        with guard:
            active -= 1
        return _FakeResponse(200, {"status": "ok"})

    session = _FakeSession(_slow_handler)
    client = QmtRestClient(token="tok", session=session)
    threads = [threading.Thread(target=client.health) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # 内部锁强制串行，并发活跃度恒为 1
    assert max_active == 1

    # 外部注入的 session 不由 client.close() 关闭，但 client 关闭后再调用必须抛错（重复 close 幂等）
    client.close()
    client.close()
    assert not session.closed
    with pytest.raises(QmtGatewayError, match="closed"):
        client.health()

    # 上下文管理器与非 JSON 错误响应、非法 payload 结构校验
    err_sess = _FakeSession(lambda _req: _FakeResponse(502, text="bad gateway", bad_json=True))
    with QmtRestClient(token="tok", max_retries=1, session=err_sess) as ctx_client:
        with pytest.raises(QmtGatewayError, match="bad gateway"):
            ctx_client.status()
    assert not err_sess.closed

    bad_payload_sess = _FakeSession(lambda _req: _FakeResponse(200, {"sectors": [], "symbols": {}, "dates": "x"}))
    bad_client = QmtRestClient(token="tok", session=bad_payload_sess)
    with pytest.raises(QmtGatewayError, match="Invalid sectors"):
        bad_client.get_sector_list()
    with pytest.raises(QmtGatewayError, match="Invalid sector stocks"):
        bad_client.get_stock_list_in_sector("SW1银行")
    with pytest.raises(QmtGatewayError, match="Invalid trading dates"):
        bad_client.get_trading_dates()


# =========================================================================
# 2. QmtProvider 单元测试、注册表与 ProviderManager 隔离校验
# =========================================================================


def test_qmt_provider_registration_config_injection_and_cache_isolation(tmp_path):
    expected_tables = {
        "ashare.kline.1d.raw.qmt",
        "ashare.kline.1m.raw.qmt",
        "ashare.tick.raw.qmt",
        "aindex.kline.1d.raw.qmt",
        "aindex.kline.1m.raw.qmt",
        "aindex.tick.raw.qmt",
        "ashare.adj_factor.qmt",
        "ashare.xdxr.qmt",
        "ashare.sector.qmt",
        "ashare.basic.qmt",
        "aindex.basic.qmt",
    }
    specs = {s.table_id: s for s in ProviderManager.list_table_specs(source="qmt")}
    assert set(specs.keys()) == expected_tables
    assert specs["ashare.kline.1m.raw.qmt"].category == "timeseries"
    assert specs["ashare.kline.1m.raw.qmt"].timezone == "Asia/Shanghai"
    assert specs["ashare.tick.raw.qmt"].category == "timeseries"
    assert specs["aindex.tick.raw.qmt"].category == "timeseries"
    assert specs["ashare.adj_factor.qmt"].category == "events"
    assert specs["ashare.xdxr.qmt"].category == "events"
    assert specs["ashare.sector.qmt"].category == "fields"
    assert specs["ashare.sector.qmt"].sort_keys == ("sector_path", "sector_name", "symbol")
    assert specs["ashare.basic.qmt"].category == "fields"
    assert specs["ashare.basic.qmt"].sort_keys == ("symbol",)
    assert specs["aindex.basic.qmt"].category == "fields"
    assert specs["aindex.basic.qmt"].sort_keys == ("symbol",)

    with _isolated_settings_and_providers():
        cfg1 = tmp_path / "cqdata_1.yaml"
        cfg1.write_text(
            """
providers:
  qmt:
    url: "http://127.0.0.1:19900"
    token: "top-token"
    timeout: 12.5
    download_before_read: false
""",
            encoding="utf-8",
        )
        settings.configure(config_path=str(cfg1))
        pm = ProviderManager()
        p1 = pm.get_provider("ashare.kline.1d.raw.qmt")
        assert isinstance(p1, QmtProvider)
        assert p1._client.base_url == "http://127.0.0.1:19900"
        assert p1._client.timeout == 12.5
        assert p1._download_before_read is False

        # 无 kwargs 再次获取应复用同一共享实例
        assert pm.get_provider("ashare.kline.1m.raw.qmt") is p1

        # 显式传入 kwargs 必须返回独立临时实例，且不污染共享缓存
        p_tmp = pm.get_provider("ashare.kline.1d.raw.qmt", download_before_read=True)
        assert isinstance(p_tmp, QmtProvider)
        assert p_tmp is not p1
        assert p_tmp._download_before_read is True
        assert pm.get_provider("ashare.kline.1d.raw.qmt") is p1
        p_tmp.close()

        # 切换配置后共享缓存自动原子重建为新实例
        cfg2 = tmp_path / "cqdata_2.yaml"
        cfg2.write_text(
            """
providers:
  qmt:
    url: "http://127.0.0.1:19901"
    token: "new-token"
    timeout: 20.0
""",
            encoding="utf-8",
        )
        settings.configure(config_path=str(cfg2))
        p2 = pm.get_provider("ashare.kline.1d.raw.qmt")
        assert p2 is not p1
        assert p2._client.base_url == "http://127.0.0.1:19901"
        assert p2._download_before_read is True
        # 旧实例不应被强杀，避免影响在途线程
        assert not p1._client._closed
        p1.close()


class _MockQmtClient:
    """QmtRestClient 轻量替身，记录所有调用参数并返回可控响应。"""

    def __init__(self) -> None:
        self.downloads: List[Dict[str, Any]] = []
        self.market_queries: List[Dict[str, Any]] = []
        self.sectors: Dict[str, str] = {
            "我的/自选股": "自选股",
            "持仓板块/当前持仓": "当前持仓",
            "扩展数据/自定义": "自定义",
            "过期合约/旧合约": "旧合约",
            "沪深板块/沪深京A股": "沪深京A股",
            "指数板块/申万一级行业板块/SW1银行": "SW1银行",
            "指数板块/D概念/人工智能": "人工智能",
        }
        self.sector_stocks: Dict[str, List[str]] = {
            "沪深京A股": ["sz.000001", "sh.600000", "bj.920000"],
            "沪深指数": ["sh.000001", "sz.399001"],
            "京市指数": ["bj.899050"],
            "SW1银行": ["sh.600000", "sz.000001"],
            "人工智能": [],
        }
        self.market_data_resp: Dict[str, Any] = {}
        self.instrument_details: Dict[str, Optional[Dict[str, Any]]] = {}

    def get_instrument_detail(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.instrument_details.get(symbol)

    def get_sector_list(self, parent: str = "") -> Dict[str, str]:
        return dict(self.sectors)

    def get_stock_list_in_sector(self, sector_name: str, *, real_timetag: int = -1) -> List[str]:
        return list(self.sector_stocks.get(sector_name, []))

    def download_history_data(
        self, symbol: str, *, period: str = "1d", start_time: str = "", end_time: str = "", timeout=None
    ) -> Dict[str, Any]:
        self.downloads.append(
            {"symbol": symbol, "period": period, "start_time": start_time, "end_time": end_time}
        )
        return {"symbol": symbol, "period": period, "done": True}

    def get_market_data(self, symbols, **kwargs: Any) -> Dict[str, Any]:
        self.market_queries.append({"symbols": list(symbols), **kwargs})
        return self.market_data_resp

    def close(self) -> None:
        pass


def test_qmt_provider_get_all_symbols_filtering():
    mock_client = _MockQmtClient()
    provider = QmtProvider(client=mock_client)  # type: ignore[arg-type]

    assert provider.get_all_symbols("ashare.kline.1d.raw.qmt") == ["bj.920000", "sh.600000", "sz.000001"]
    assert provider.get_all_symbols("aindex.kline.1m.raw.qmt") == ["bj.899050", "sh.000001", "sz.399001"]

    # 板块表应自动剔除 我的 / 持仓板块 / 扩展数据 / 过期合约
    sector_paths = provider.get_all_symbols("ashare.sector.qmt")
    assert sector_paths == [
        "指数板块/D概念/人工智能",
        "指数板块/申万一级行业板块/SW1银行",
        "沪深板块/沪深京A股",
    ]

    with pytest.raises(ValueError, match="not supported"):
        provider.get_all_symbols("unknown.table.qmt")


def test_qmt_provider_fetch_1d_and_aindex_alignment():
    mock_client = _MockQmtClient()
    # 2026-12-10 00:00:00+08:00 = 1796832000000; 2026-12-11 00:00:00+08:00 = 1796918400000
    # 故意乱序并包含一条越界日期 2026-12-09 (1796745600000) 验证过滤与排序
    mock_client.market_data_resp = {
        "period": "1d",
        "data": {
            "sh.600000": {
                "time": [1796918400000, 1796745600000, 1796832000000],
                "open": [10.30, 10.10, 10.34],
                "high": [10.40, 10.20, 10.35],
                "low": [10.20, 10.00, 10.19],
                "close": [10.38, 10.15, 10.27],
                "volume": [600000, 400000, 561570],
                "amount": [620000000.0, 405000000.0, 577398790.0],
                "preClose": [10.27, 10.05, 10.32],
                "suspendFlag": [0, 0, 0],
            }
        },
    }
    provider = QmtProvider(client=mock_client, download_before_read=True)  # type: ignore[arg-type]
    df = provider.fetch("ashare.kline.1d.raw.qmt", "sh.600000", "2026-12-10", "2026-12-11")

    assert len(mock_client.downloads) == 1
    assert mock_client.downloads[0] == {
        "symbol": "sh.600000",
        "period": "1d",
        "start_time": "20261210",
        "end_time": "20261211",
    }
    assert mock_client.market_queries[0]["fill_data"] is False

    # 越界 12-09 已过滤，结果按 timestamp 升序
    assert df.height == 2
    assert df["datetime"].to_list() == [
        "2026-12-10T15:00:00.000+08:00",
        "2026-12-11T15:00:00.000+08:00",
    ]
    assert df["timestamp"].to_list() == [
        1796832000000 + 15 * 3600 * 1000,
        1796918400000 + 15 * 3600 * 1000,
    ]
    # 手 -> 股 (× 100)，且前收盘价列名为全仓 SSOT `preclose`
    assert df["volume"].to_list() == [56157000.0, 60000000.0]
    assert df["preclose"].to_list() == [10.32, 10.27]
    assert df["suspend_flag"].to_list() == [0, 0]

    # 指数日线 aindex.kline.1d.raw.qmt
    mock_client.market_data_resp = {
        "period": "1d",
        "data": {
            "sh.000001": {
                "time": [1796832000000],
                "open": [3646.8],
                "high": [3679.2],
                "low": [3628.1],
                "close": [3652.7],
                "volume": [473409966],
                "amount": [803781366933.0],
                "preClose": [3635.0],
                "suspendFlag": [0],
            }
        },
    }
    df_idx = provider.fetch("aindex.kline.1d.raw.qmt", "sh.000001", "2026-12-10", "2026-12-10", download_before_read=False)
    assert df_idx.height == 1
    assert df_idx["volume"].to_list() == [47340996600.0]


def test_qmt_provider_fetch_intraday_1m_and_strict_validation():
    mock_client = _MockQmtClient()
    # 2026-12-14 09:30:00+08:00 = 1797211800000
    mock_client.market_data_resp = {
        "period": "1m",
        "data": {
            "sh.600000": {
                "time": [1797211800000],
                "open": [10.31],
                "high": [10.32],
                "low": [10.30],
                "close": [10.31],
                "volume": [4224],
                "amount": [4354944.0],
                "preClose": [10.38],
                "suspendFlag": [0],
            }
        },
    }
    provider = QmtProvider(client=mock_client, download_before_read=True)  # type: ignore[arg-type]
    df = provider.fetch(
        "ashare.kline.1m.raw.qmt",
        "sh.600000",
        "2026-12-14",
        "2026-12-14",
        download_before_read=False,
    )
    assert len(mock_client.downloads) == 0
    assert mock_client.market_queries[0]["end_time"] == "20261214235959"
    assert df["datetime"].to_list() == ["2026-12-14T09:30:00.000+08:00"]
    assert df["volume"].to_list() == [422400.0]

    # 空响应（symbol 缺省或 time=[]）返回标准空 Schema
    mock_client.market_data_resp = {"period": "1m", "data": {"sh.600000": {"time": []}}}
    empty_df = provider.fetch("ashare.kline.1m.raw.qmt", "sh.600000", "2026-12-14", "2026-12-14", download_before_read=False)
    assert empty_df.is_empty()
    assert empty_df.columns == [
        "symbol", "datetime", "timestamp", "open", "high", "low", "close",
        "volume", "amount", "preclose", "suspend_flag",
    ]

    # 网关协议异常：缺少 data 字典必须显式抛 QmtGatewayError，不得静默返回空表
    mock_client.market_data_resp = {"period": "1m", "data": None}
    with pytest.raises(QmtGatewayError, match="'data' field must be dict"):
        provider.fetch("ashare.kline.1m.raw.qmt", "sh.600000", "2026-12-14", "2026-12-14", download_before_read=False)

    # 核心列长度不一致显式抛 ValueError
    mock_client.market_data_resp = {
        "period": "1m",
        "data": {
            "sh.600000": {
                "time": [1797211800000, 1797211860000],
                "open": [10.31],
                "high": [10.32, 10.33],
                "low": [10.30, 10.31],
                "close": [10.31, 10.32],
                "volume": [100, 200],
                "amount": [1000.0, 2000.0],
            }
        },
    }
    with pytest.raises(ValueError, match="length mismatch"):
        provider.fetch("ashare.kline.1m.raw.qmt", "sh.600000", "2026-12-14", "2026-12-14", download_before_read=False)

    # 可选列 preClose 长度不匹配必须显式抛 ValueError（不得静默回填 None）
    mock_client.market_data_resp = {
        "period": "1m",
        "data": {
            "sh.600000": {
                "time": [1797211800000, 1797211860000],
                "open": [10.31, 10.32],
                "high": [10.32, 10.33],
                "low": [10.30, 10.31],
                "close": [10.31, 10.32],
                "volume": [100, 200],
                "amount": [1000.0, 2000.0],
                "preClose": [10.38],
            }
        },
    }
    with pytest.raises(ValueError, match="optional column 'preClose'"):
        provider.fetch("ashare.kline.1m.raw.qmt", "sh.600000", "2026-12-14", "2026-12-14", download_before_read=False)

    # 脏时间戳必须抛出带上下文的 ValueError
    mock_client.market_data_resp = {
        "period": "1m",
        "data": {
            "sh.600000": {
                "time": [None],
                "open": [10.31],
                "high": [10.32],
                "low": [10.30],
                "close": [10.31],
                "volume": [100],
                "amount": [1000.0],
            }
        },
    }
    with pytest.raises(ValueError, match="Invalid timestamp"):
        provider.fetch("ashare.kline.1m.raw.qmt", "sh.600000", "2026-12-14", "2026-12-14", download_before_read=False)


def test_qmt_provider_fetch_sector():
    mock_client = _MockQmtClient()
    provider = QmtProvider(client=mock_client)  # type: ignore[arg-type]

    df = provider.fetch("ashare.sector.qmt", "指数板块/申万一级行业板块/SW1银行", None, None)
    assert df.to_dicts() == [
        {"sector_path": "指数板块/申万一级行业板块/SW1银行", "sector_name": "SW1银行", "symbol": "sh.600000"},
        {"sector_path": "指数板块/申万一级行业板块/SW1银行", "sector_name": "SW1银行", "symbol": "sz.000001"},
    ]

    empty_df = provider.fetch("ashare.sector.qmt", "指数板块/D概念/人工智能", None, None)
    assert empty_df.is_empty()
    assert empty_df.columns == ["sector_path", "sector_name", "symbol"]

    with pytest.raises(ValueError, match="Unknown QMT sector_path"):
        provider.fetch("ashare.sector.qmt", "不存在/板块", None, None)


def test_qmt_provider_fetch_basic_ashare_and_aindex():
    """验证 ashare.basic.qmt 与 aindex.basic.qmt 完整字段映射、科创板哨兵日期过滤、退市状态与空响应处理。"""
    mock_client = _MockQmtClient()
    mock_client.instrument_details = {
        "sh.600000": {
            "ExchangeID": "SH",
            "InstrumentID": "600000",
            "InstrumentName": "浦发银行",
            "OpenDate": 19991110,
            "ExpireDate": 99999999,
            "PriceTick": 0.01,
            "TotalVolume": 33305838300,
            "FloatVolume": 33305838300,
            "InstrumentStatus": 0,
            # 每日变动的行情字段与期货空字段不应泄露进 basic 静态表
            "PreClose": 10.32,
            "UpStopPrice": 11.35,
            "DownStopPrice": 9.29,
            "LongMarginRatio": None,
            "ShortMarginRatio": None,
        },
        "sh.688981": {
            "ExchangeID": "SH",
            "InstrumentName": "中芯国际",
            "OpenDate": 20200716,
            # 国金大 QMT 科创板实测 ExpireDate 哨兵值，必须识别为未退市而非退市
            "ExpireDate": 10011011,
            "PriceTick": 0.01,
            "TotalVolume": 8562503696,
            "FloatVolume": 2000593909,
            "InstrumentStatus": 0,
        },
        "sz.000002": {
            "ExchangeID": "SZ",
            "InstrumentName": "示例退市股",
            "OpenDate": "19910129",
            "ExpireDate": "20240630",
            "PriceTick": 0.01,
            "TotalVolume": 1000000,
            "FloatVolume": 1000000,
            "InstrumentStatus": 5,
        },
        "sh.000001": {
            "ExchangeID": "SH",
            "InstrumentName": "上证指数",
            "OpenDate": 19901219,
            "ExpireDate": 99999999,
            "PriceTick": 0.001,
            "TotalVolume": 0,
            "FloatVolume": 0,
            "InstrumentStatus": None,
        },
        "bj.920000": None,
    }
    provider = QmtProvider(client=mock_client)  # type: ignore[arg-type]

    assert provider.get_all_symbols("ashare.basic.qmt") == ["bj.920000", "sh.600000", "sz.000001"]
    assert provider.get_all_symbols("aindex.basic.qmt") == ["bj.899050", "sh.000001", "sz.399001"]

    stock_df = provider.fetch("ashare.basic.qmt", "sh.600000", None, None)
    assert stock_df.height == 1
    assert "preclose" not in stock_df.columns
    assert "long_margin_ratio" not in stock_df.columns
    row = stock_df.to_dicts()[0]
    assert row == {
        "symbol": "sh.600000",
        "name": "浦发银行",
        "exchange": "SH",
        "list_date": "1999-11-10",
        "delist_date": None,
        "status": "1",
        "price_tick": 0.01,
        "total_share": 33305838300.0,
        "float_share": 33305838300.0,
        "instrument_status": 0,
    }

    star_row = provider.fetch("ashare.basic.qmt", "sh.688981", None, None).to_dicts()[0]
    assert star_row["list_date"] == "2020-07-16"
    assert star_row["delist_date"] is None
    assert star_row["status"] == "1"

    delisted_row = provider.fetch("ashare.basic.qmt", "sz.000002", None, None).to_dicts()[0]
    assert delisted_row["delist_date"] == "2024-06-30"
    assert delisted_row["status"] == "0"
    assert delisted_row["instrument_status"] == 5

    idx_row = provider.fetch("aindex.basic.qmt", "sh.000001", None, None).to_dicts()[0]
    assert idx_row["symbol"] == "sh.000001"
    assert idx_row["name"] == "上证指数"
    assert idx_row["list_date"] == "1990-12-19"
    assert idx_row["delist_date"] is None
    assert idx_row["price_tick"] == 0.001
    assert idx_row["instrument_status"] is None

    empty_df = provider.fetch("ashare.basic.qmt", "bj.920000", None, None)
    assert empty_df.is_empty()
    assert empty_df.columns == stock_df.columns


def test_qmt_provider_fetch_basic_edge_cases():
    """验证 OpenDate 发行占位、非法公历/畸形字符串、ExchangeID 回退、数值异常与网关错误传播。"""
    mock_client = _MockQmtClient()
    mock_client.instrument_details = {
        "sh.600100": {
            # 缺失 ExchangeID 时回退至 symbol 前缀；OpenDate 为官方新股占位码；ExpireDate 为非法公历/畸形串
            "InstrumentName": "占位与畸形测试",
            "OpenDate": 19700101,
            "ExpireDate": "20240230",
            "PriceTick": "bad-num",
            "TotalVolume": float("nan"),
            "FloatVolume": True,
            "InstrumentStatus": "N/A",
        },
        "sz.000100": {
            "ExchangeID": "SZ",
            "InstrumentName": "畸形退市串测试",
            "OpenDate": "20240000",
            "ExpireDate": "N/A",
        },
    }
    provider = QmtProvider(client=mock_client)  # type: ignore[arg-type]

    row1 = provider.fetch("ashare.basic.qmt", "sh.600100", None, None).to_dicts()[0]
    assert row1["exchange"] == "SH"
    assert row1["list_date"] is None
    assert row1["delist_date"] is None
    assert row1["status"] == "1"
    assert row1["price_tick"] is None
    assert row1["total_share"] is None
    assert row1["float_share"] is None
    assert row1["instrument_status"] is None

    row2 = provider.fetch("ashare.basic.qmt", "sz.000100", None, None).to_dicts()[0]
    assert row2["list_date"] is None
    assert row2["delist_date"] is None
    assert row2["status"] == "1"

    def _raise_err(_sym: str):
        raise QmtGatewayError("gateway down")

    mock_client.get_instrument_detail = _raise_err  # type: ignore[method-assign]
    with pytest.raises(QmtGatewayError, match="gateway down"):
        provider.fetch("ashare.basic.qmt", "sh.600100", None, None)


def test_qmt_client_get_instrument_detail_parsing():
    """验证同步与异步 QmtRestClient.get_instrument_detail 对正常、None、缺键、空代码与异常载荷的解析契约。"""
    import asyncio
    from cq.data.provider.qmt_client import AsyncQmtRestClient

    responses = iter(
        [
            _FakeResponse(200, {"symbol": "sh.600000", "detail": {"InstrumentName": "浦发银行"}}),
            _FakeResponse(200, {"symbol": "bj.920000", "detail": None}),
            _FakeResponse(200, {"symbol": "sh.600000"}),
            _FakeResponse(200, {"symbol": "sh.600000", "detail": "malformed"}),
        ]
    )
    session = _FakeSession(lambda _req: next(responses))
    client = QmtRestClient(url="http://127.0.0.1:18800", token="tok", session=session, max_retries=1)
    assert client.get_instrument_detail("sh.600000") == {"InstrumentName": "浦发银行"}
    assert client.get_instrument_detail("bj.920000") is None
    with pytest.raises(QmtGatewayError, match="missing 'detail' key"):
        client.get_instrument_detail("sh.600000")
    with pytest.raises(QmtGatewayError, match="Invalid instrument detail payload"):
        client.get_instrument_detail("sh.600000")
    with pytest.raises(ValueError, match="symbol"):
        client.get_instrument_detail("   ")

    # 异步客户端对称校验
    async_responses = iter(
        [
            _FakeResponse(200, {"symbol": "sh.600000", "detail": {"InstrumentName": "浦发银行"}}),
            _FakeResponse(200, {"symbol": "bj.920000", "detail": None}),
            _FakeResponse(200, {"symbol": "sh.600000"}),
        ]
    )

    class _FakeAsyncSession:
        async def request(self, **kwargs: Any) -> _FakeResponse:
            return next(async_responses)

        async def close(self) -> None:
            pass

    async def _run_async():
        ac = AsyncQmtRestClient(url="http://127.0.0.1:18800", token="tok", session=_FakeAsyncSession())
        assert await ac.get_instrument_detail("sh.600000") == {"InstrumentName": "浦发银行"}
        assert await ac.get_instrument_detail("bj.920000") is None
        with pytest.raises(QmtGatewayError, match="missing 'detail' key"):
            await ac.get_instrument_detail("sh.600000")
        with pytest.raises(ValueError, match="symbol"):
            await ac.get_instrument_detail("")

    asyncio.run(_run_async())


def test_qmt_provider_context_manager_closes_owned_client():
    """BaseProvider.__enter__/__exit__ 应在退出上下文时自动调用 close() 释放临时实例资源。"""
    with QmtProvider(url="http://127.0.0.1:18800", token="tok-ctx") as provider:
        assert provider._client._closed is False
    assert provider._client._closed is True


# =========================================================================
# 3. 历史 Tick（按自然日切片 + 五档/无五档 + 日分区）与除权/复权因子测试
# =========================================================================


def test_qmt_client_get_divid_factors_and_compute_rows():
    """验证 get_divid_factors REST 解析及 compute_qmt_divid_rows 对 dict 与 DataFrame 双载荷的 cumprod(dr) 计算。"""
    sample_factors = {
        "20250718": {
            "interest": 0.41,
            "stockBonus": 0.0,
            "stockGift": 0.0,
            "allotNum": 0.0,
            "allotPrice": 0.0,
            "gugai": 0.0,
            "dr": 1.04,
        },
        "20240718": {
            "interest": 0.32,
            "stockBonus": 0.0,
            "stockGift": 0.0,
            "allotNum": 0.0,
            "allotPrice": 0.0,
            "gugai": 0.0,
            "dr": 1.05,
        },
    }
    session = _FakeSession(lambda req: _FakeResponse(200, {"symbol": "sh.600000", "factors": sample_factors}))
    client = QmtRestClient(token="tok", session=session)
    factors = client.get_divid_factors("sh.600000")
    assert factors == sample_factors
    assert session.calls[0]["url"].endswith("/v1/quote/instruments/sh.600000/divid-factors")

    adj_rows, xdxr_rows = compute_qmt_divid_rows("sh.600000", factors)
    assert len(xdxr_rows) == 2
    assert len(adj_rows) == 2
    # 严格按 timestamp 升序累乘 dr：1.05 -> 1.05 * 1.04 = 1.092
    assert [r["datetime"][:10] for r in adj_rows] == ["2024-07-18", "2025-07-18"]
    assert adj_rows[0]["back_adj_factor"] == pytest.approx(1.05)
    assert adj_rows[1]["back_adj_factor"] == pytest.approx(1.05 * 1.04)
    assert tuple(adj_rows[0].keys()) == QMT_ADJ_FACTOR_COLUMNS
    assert tuple(xdxr_rows[0].keys()) == QMT_XDXR_COLUMNS

    # 兼容 DataFrame 序列化载荷 ({columns, index, data})
    df_payload = {
        "columns": ["interest", "stockBonus", "stockGift", "allotNum", "allotPrice", "gugai", "dr"],
        "index": ["20240718", "20250718"],
        "data": [
            [0.32, 0.0, 0.0, 0.0, 0.0, 0.0, 1.05],
            [0.41, 0.0, 0.0, 0.0, 0.0, 0.0, 1.04],
        ],
    }
    adj_rows2, xdxr_rows2 = compute_qmt_divid_rows("sh.600000", df_payload)
    assert adj_rows2 == adj_rows
    assert xdxr_rows2 == xdxr_rows

    # 兼容大 QMT 实机原生载荷 ({ms_ts_str: [interest, stockBonus, stockGift, allotNum, allotPrice, gugai, dr]})
    list_payload = {
        "1721232000000": [0.32, 0.0, 0.0, 0.0, 0.0, 0, 1.05],
        "1752768000000": [0.41, 0.0, 0.0, 0.0, 0.0, 0, 1.04],
    }
    adj_rows3, xdxr_rows3 = compute_qmt_divid_rows("sh.600000", list_payload)
    assert adj_rows3 == adj_rows
    assert xdxr_rows3 == xdxr_rows

    with pytest.raises(ValueError, match="Malformed QMT divid-factor"):
        compute_qmt_divid_rows("sh.600000", {"1721232000000": [0.32, 1.0]})

    with pytest.raises(ValueError, match="Invalid QMT divid-factor"):
        compute_qmt_divid_rows("sh.600000", {"not-a-date": {"dr": 1.0}})


def test_qmt_provider_fetch_tick_daily_slicing_and_schema():
    """验证 ashare.tick.raw.qmt 与 aindex.tick.raw.qmt 强制按自然日切片、手->股换算及五档隔离。"""

    class _TickMockClient:
        def __init__(self) -> None:
            self.downloads: List[Dict[str, Any]] = []
            self.queries: List[Dict[str, Any]] = []
            self.calendar_calls: List[Dict[str, Any]] = []

        def get_trading_dates(self, *, market: str = "SH", start_date: str = "", end_date: str = "", **_kw) -> List[str]:
            self.calendar_calls.append({"market": market, "start_date": start_date, "end_date": end_date})
            # 2026-12-12(周六)、2026-12-13(周日) 非交易日被官方交易日历过滤
            return ["20261211", "20261214"]

        def download_history_data(self, symbol: str, *, period: str, start_time: str = "", end_time: str = "") -> Dict[str, Any]:
            self.downloads.append({"symbol": symbol, "period": period, "start_time": start_time, "end_time": end_time})
            return {"ok": True}

        def get_market_data(self, symbols, *, period="1d", fields=(), start_time="", end_time="", **_kw) -> Dict[str, Any]:
            self.queries.append({"symbols": list(symbols), "period": period, "fields": tuple(fields), "start_time": start_time, "end_time": end_time})
            sym = symbols[0]
            # 2026-12-11 09:30:03+08:00 = 1796952603000; 2026-12-12 周六无数据; 2026-12-14 09:30:03+08:00 = 1797211803000
            if start_time == "20261211":
                ts = 1796952603000
            elif start_time == "20261214":
                ts = 1797211803000
            else:
                return {"data": {sym: {"time": []}}}

            if sym == "sh.600000":
                return {
                    "data": {
                        sym: {
                            "time": [ts],
                            "lastPrice": [10.50],
                            "open": [10.40],
                            "high": [10.60],
                            "low": [10.35],
                            "lastClose": [10.38],
                            "volume": [1200.0],
                            "amount": [1260000.0],
                            "bidPrice": [[10.49, 10.48, 10.47, 10.46, 10.45]],
                            "bidVol": [[10, 20, 30, 40, 50]],
                            "askPrice": [[10.50, 10.51, 10.52, 10.53, 10.54]],
                            "askVol": [[15, 25, 35, 45, 55]],
                            "transactionNum": [321],
                            "stockStatus": [2],
                            "openInt": [13],
                        }
                    }
                }
            return {
                "data": {
                    sym: {
                        "time": [ts],
                        "lastPrice": [3420.5],
                        "open": [3410.0],
                        "high": [3425.0],
                        "low": [3405.0],
                        "lastClose": [3400.0],
                        "volume": [500000.0],
                        "amount": [600000000.0],
                        "transactionNum": [9999],
                        "stockStatus": [2],
                    }
                }
            }

    mc = _TickMockClient()
    provider = QmtProvider(client=mc, download_before_read=True)  # type: ignore[arg-type]

    # 跨 4 个自然日（12-11 ~ 12-14，含周六日）经交易日历过滤后仅拆分为 2 次交易日单日请求
    df_stock = provider.fetch("ashare.tick.raw.qmt", "sh.600000", "2026-12-11", "2026-12-14")
    assert len(mc.calendar_calls) == 1
    assert len(mc.downloads) == 2
    assert [d["start_time"] for d in mc.downloads] == ["20261211", "20261214"]
    assert [d["end_time"] for d in mc.downloads] == ["20261211235959", "20261214235959"]
    assert len(mc.queries[0]["fields"]) == 15
    assert df_stock.height == 2
    assert df_stock["volume"][0] == pytest.approx(120000.0)
    assert df_stock["bid1"][0] == pytest.approx(10.49)
    assert df_stock["bid_vol1"][0] == pytest.approx(1000.0)
    assert df_stock["ask_vol5"][0] == pytest.approx(5500.0)
    assert df_stock["transaction_num"][0] == 321
    assert df_stock["stock_status"][0] == 2
    assert df_stock["trade_phase"][0] == 13

    # 同一区间再次拉取另一标的时必须命中交易日历缓存，不重复请求 get_trading_dates
    df_idx_multi = provider.fetch("aindex.tick.raw.qmt", "sh.000001", "2026-12-11", "2026-12-14", download_before_read=False)
    assert df_idx_multi.height == 2
    assert len(mc.calendar_calls) == 1

    # 单日请求直查，不触发额外的 get_trading_dates 调用；指数 tick 无五档列，volume 同样 * 100 转股
    df_idx = provider.fetch("aindex.tick.raw.qmt", "sh.000001", "2026-12-14", "2026-12-14", download_before_read=False)
    assert len(mc.calendar_calls) == 1
    assert df_idx.height == 1
    assert "bid1" not in df_idx.columns
    assert "ask1" not in df_idx.columns
    assert "trade_phase" not in df_idx.columns
    assert df_idx["volume"][0] == pytest.approx(50000000.0)
    assert df_idx["transaction_num"][0] == 9999
    assert df_idx["stock_status"][0] == 2


def test_qmt_provider_adj_factor_xdxr_and_data_adjuster_e2e():
    """验证 ashare.adj_factor.qmt 先全历史 cumprod(dr) 再按区间裁剪，且可直接驱动 DataAdjuster 动态后复权。"""
    import polars as pl

    class _DividMockClient:
        def __init__(self) -> None:
            self.downloads: List[Dict[str, Any]] = []

        def download_history_data(
            self,
            symbol: str,
            *,
            period: str = "1d",
            start_time: str = "",
            end_time: str = "",
            timeout=None,
        ) -> Dict[str, Any]:
            self.downloads.append(
                {"symbol": symbol, "period": period, "start_time": start_time, "end_time": end_time}
            )
            return {"symbol": symbol, "period": period, "done": True}

        def get_divid_factors(self, symbol: str, *, date: str = "") -> Dict[str, Any]:
            return {
                "20240718": {"interest": 0.32, "stockBonus": 0.0, "stockGift": 0.0, "allotNum": 0.0, "allotPrice": 0.0, "gugai": 0.0, "dr": 1.05},
                "20250718": {"interest": 0.41, "stockBonus": 0.0, "stockGift": 0.0, "allotNum": 0.0, "allotPrice": 0.0, "gugai": 0.0, "dr": 1.04},
            }

    mc = _DividMockClient()
    provider = QmtProvider(client=mc)  # type: ignore[arg-type]

    # 仅请求 2025 年窗口时，back_adj_factor 必须仍包含 2024 年的历史累乘 (1.05 * 1.04 = 1.092)
    df_adj_2025 = provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2025-01-01", "2025-12-31")
    assert df_adj_2025.columns == ["symbol", "datetime", "timestamp", "back_adj_factor"]
    assert df_adj_2025.height == 1
    assert df_adj_2025["back_adj_factor"][0] == pytest.approx(1.05 * 1.04)
    # 首次同步触发 1 次单股哨兵 1d 预热下载
    assert len(mc.downloads) == 1
    assert mc.downloads[0] == {
        "symbol": "sh.600000",
        "period": "1d",
        "start_time": "20251231",
        "end_time": "20251231",
    }

    # 全量 xdxr 表 10 列（同一截止日 2025-12-31 不重复触发哨兵下载）
    df_xdxr = provider.fetch("ashare.xdxr.qmt", "sz.000001", "2024-01-01", "2025-12-31")
    assert df_xdxr.columns == list(QMT_XDXR_COLUMNS)
    assert df_xdxr.height == 2
    assert df_xdxr["interest"].to_list() == pytest.approx([0.32, 0.41])
    assert len(mc.downloads) == 1

    # download_before_read=False 时不触发哨兵下载（即便更换截止日）
    provider.fetch("ashare.xdxr.qmt", "sh.600000", "2020-01-01", "2026-12-31", download_before_read=False)
    assert len(mc.downloads) == 1

    # 端到端驱动 DataAdjuster：除权前为 1.0，2024-07-18 起为 1.05，2025-07-18 起为 1.092
    df_adj_all = provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2020-01-01", "2026-12-31")
    # 更换截止日 2026-12-31 且默认 download_before_read=True 时必须触发第 2 次哨兵下载
    assert len(mc.downloads) == 2
    assert mc.downloads[1] == {
        "symbol": "sh.600000",
        "period": "1d",
        "start_time": "20261231",
        "end_time": "20261231",
    }

    # TTL 过期后，同一截止日再次同步必须重新触发哨兵下载（防止长驻单例跨时段/跨日缓存永不失效）
    provider._divid_refreshed_at["20261231"] -= provider._divid_refresh_ttl + 1.0
    provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2020-01-01", "2026-12-31")
    assert len(mc.downloads) == 3

    # 哨兵下载抛异常时不得污染缓存，下次调用必须正常重试
    class _FlakyDividMockClient(_DividMockClient):
        def __init__(self) -> None:
            super().__init__()
            self.should_fail = True

        def download_history_data(self, symbol: str, **kwargs: Any) -> Dict[str, Any]:
            if self.should_fail:
                self.should_fail = False
                raise QmtGatewayError("transient gateway error")
            return super().download_history_data(symbol, **kwargs)

    flaky_mc = _FlakyDividMockClient()
    flaky_provider = QmtProvider(client=flaky_mc)  # type: ignore[arg-type]
    with pytest.raises(QmtGatewayError, match="transient gateway error"):
        flaky_provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2025-01-01", "2025-12-31")
    assert "20251231" not in flaky_provider._divid_refreshed_at
    flaky_provider.fetch("ashare.adj_factor.qmt", "sh.600000", "2025-01-01", "2025-12-31")
    assert len(flaky_mc.downloads) == 1

    df_kline = pl.DataFrame(
        {
            "symbol": ["sh.600000", "sh.600000", "sh.600000"],
            "datetime": [
                "2024-07-17T15:00:00.000+08:00",
                "2024-07-18T15:00:00.000+08:00",
                "2025-07-20T15:00:00.000+08:00",
            ],
            "timestamp": [1721199600000, 1721286000000, 1752994800000],
            "open": [10.0, 10.0, 10.0],
            "high": [10.0, 10.0, 10.0],
            "low": [10.0, 10.0, 10.0],
            "close": [10.0, 10.0, 10.0],
            "volume": [100000.0, 100000.0, 100000.0],
            "amount": [1000000.0, 1000000.0, 1000000.0],
        }
    )
    adjusted = DataAdjuster.adjust(df_kline, df_adj_all, tz="Asia/Shanghai")
    assert adjusted["close"].to_list() == pytest.approx([10.0, 10.5, 10.92])
    # volume 与 amount 严禁复权
    assert adjusted["volume"].to_list() == pytest.approx([100000.0, 100000.0, 100000.0])


def test_qmt_rest_client_clear_cache_sync_and_async() -> None:
    """QmtRestClient / AsyncQmtRestClient.clear_cache 校验参数、保序去重、10000 分块聚合且 503/422 不重试。"""
    import asyncio
    from cq.data.provider.qmt_client import (
        AsyncQmtRestClient,
        MAX_QMT_CLEAR_CACHE_SYMBOLS,
        QmtChannelUnavailableError,
        QmtGatewayError,
        QmtRestClient,
    )

    captured: List[Dict[str, Any]] = []

    class _FakeResp:
        def __init__(self, status_code: int, payload: Dict[str, Any]) -> None:
            self.status_code = status_code
            self._payload = payload
            self.text = str(payload)

        def json(self) -> Dict[str, Any]:
            return self._payload

    class _FakeSession:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResp:
            captured.append({"method": method, "url": url, "json": kwargs.get("json")})
            syms = kwargs["json"]["symbols"]
            return _FakeResp(
                200,
                {
                    "period": kwargs["json"]["period"],
                    "deleted_files": len(syms),
                    "deleted_symbols": list(syms),
                    "missing_symbols": [],
                    "locked_symbols": [],
                },
            )

        def close(self) -> None:
            return None

    client = QmtRestClient(url="http://127.0.0.1:18800", token="tok", max_retries=3)
    client._session = _FakeSession()  # type: ignore[assignment]

    # 保序去重 + start_time/end_time 透传
    res = client.clear_cache(
        ["sh.600000", "sz.000001", "sh.600000"],
        period="tick",
        start_time="20261215",
        end_time="20261216",
    )
    assert res["deleted_files"] == 2
    assert captured[-1] == {
        "method": "POST",
        "url": "http://127.0.0.1:18800/v1/quote/clear-cache",
        "json": {
            "symbols": ["sh.600000", "sz.000001"],
            "period": "tick",
            "start_time": "20261215",
            "end_time": "20261216",
        },
    }

    # 超过 MAX_QMT_CLEAR_CACHE_SYMBOLS (10000) 时自动分块并聚合返回
    captured.clear()
    many_syms = [f"sh.{i:06d}" for i in range(MAX_QMT_CLEAR_CACHE_SYMBOLS + 5)]
    merged = client.clear_cache(many_syms, period="1m")
    assert len(captured) == 2
    assert len(captured[0]["json"]["symbols"]) == MAX_QMT_CLEAR_CACHE_SYMBOLS
    assert len(captured[1]["json"]["symbols"]) == 5
    assert merged["deleted_files"] == MAX_QMT_CLEAR_CACHE_SYMBOLS + 5
    assert len(merged["deleted_symbols"]) == MAX_QMT_CLEAR_CACHE_SYMBOLS + 5

    with pytest.raises(ValueError, match="symbols must be a non-empty"):
        client.clear_cache([], period="1m")
    with pytest.raises(ValueError, match="symbols must be a non-empty"):
        client.clear_cache("", period="1m")
    with pytest.raises(ValueError, match="period must be a non-empty"):
        client.clear_cache(["sh.600000"], period="")

    # 支持单只股票字符串直接传入（不会拆成单字符）
    captured.clear()
    single_res = client.clear_cache("sh.600000", period="1d")
    assert single_res["deleted_files"] == 1
    assert captured[-1]["json"]["symbols"] == ["sh.600000"]

    # 默认 max_retries=3 下，clear-cache 的 503（未配置 QMT_GATEWAY_DATADIR）与 422 均绝不重试（仅发 1 次请求）
    fail_attempts = {"count": 0, "status": 503}

    class _FailStatusSession:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResp:
            fail_attempts["count"] += 1
            return _FakeResp(fail_attempts["status"], {"detail": "QMT_GATEWAY_DATADIR is not configured"})

        def close(self) -> None:
            return None

    client._session = _FailStatusSession()  # type: ignore[assignment]
    with pytest.raises(QmtChannelUnavailableError, match="QMT_GATEWAY_DATADIR"):
        client.clear_cache(["sh.600000"], period="tick")
    assert fail_attempts["count"] == 1

    fail_attempts["count"] = 0
    fail_attempts["status"] = 422
    with pytest.raises(QmtGatewayError):
        client.clear_cache(["sh.600000"], period="tick")
    assert fail_attempts["count"] == 1

    # 异步客户端同样保序去重并发送相同协议体
    async_captured: List[Dict[str, Any]] = []

    class _FakeAsyncSession:
        async def request(self, method: str, url: str, **kwargs: Any) -> _FakeResp:
            async_captured.append({"method": method, "url": url, "json": kwargs.get("json")})
            return _FakeResp(
                200,
                {
                    "period": "tick",
                    "deleted_files": 1,
                    "deleted_symbols": ["sh.600000"],
                    "missing_symbols": [],
                    "locked_symbols": [],
                },
            )

        async def close(self) -> None:
            return None

    async def _run_async() -> None:
        ac = AsyncQmtRestClient(url="http://127.0.0.1:18800", token="tok")
        ac._session = _FakeAsyncSession()  # type: ignore[assignment]
        out = await ac.clear_cache(["sh.600000", "sh.600000"], period="tick")
        assert out["deleted_files"] == 1
        assert async_captured[-1]["json"] == {
            "symbols": ["sh.600000"],
            "period": "tick",
            "start_time": "",
            "end_time": "",
        }

    asyncio.run(_run_async())


def test_qmt_provider_on_batch_written_best_effort_cleanup() -> None:
    """QmtProvider.on_batch_written 默认按批最佳努力清理全周期缓存：locked/503/超时均告警不阻断。"""
    from unittest.mock import patch
    import cq.data.provider.qmt_provider as qmt_provider_mod
    from cq.data.provider.qmt_client import QmtChannelUnavailableError, QmtTimeoutError

    class _CacheMockClient:
        def __init__(self) -> None:
            self.calls: List[Dict[str, Any]] = []
            self.next_locked: List[str] = []
            self.next_exc: Optional[Exception] = None

        def clear_cache(
            self,
            symbols: Any,
            *,
            period: str = "tick",
            start_time: str = "",
            end_time: str = "",
        ) -> Dict[str, Any]:
            self.calls.append(
                {"symbols": list(symbols), "period": period, "start_time": start_time, "end_time": end_time}
            )
            if self.next_exc is not None:
                exc = self.next_exc
                self.next_exc = None
                raise exc
            return {
                "period": period,
                "deleted_files": len(symbols) - len(self.next_locked),
                "deleted_symbols": [s for s in symbols if s not in self.next_locked],
                "missing_symbols": [],
                "locked_symbols": list(self.next_locked),
            }

    mc = _CacheMockClient()
    provider = QmtProvider(client=mc)  # type: ignore[arg-type]

    provider.on_batch_written("ashare.kline.1d.raw.qmt", ["sh.600000", "sz.000001"])
    provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sh.600000"])
    provider.on_batch_written("aindex.kline.1d.raw.qmt", ["sh.000300"])
    provider.on_batch_written("aindex.kline.1m.raw.qmt", ["sh.000300"])
    provider.on_batch_written("ashare.tick.raw.qmt", ["sh.600000"])
    provider.on_batch_written("aindex.tick.raw.qmt", ["sh.000300"])
    # 非行情表与空列表不得触发 clear_cache
    provider.on_batch_written("ashare.sector.qmt", ["SW1银行"])
    provider.on_batch_written("ashare.adj_factor.qmt", ["sh.600000"])
    provider.on_batch_written("ashare.xdxr.qmt", ["sh.600000"])
    provider.on_batch_written("ashare.basic.qmt", ["sh.600000"])
    provider.on_batch_written("aindex.basic.qmt", ["sh.000300"])
    provider.on_batch_written("ashare.kline.1d.raw.qmt", [])

    assert mc.calls == [
        {"symbols": ["sh.600000", "sz.000001"], "period": "1d", "start_time": "", "end_time": ""},
        {"symbols": ["sh.600000"], "period": "1m", "start_time": "", "end_time": ""},
        {"symbols": ["sh.000300"], "period": "1d", "start_time": "", "end_time": ""},
        {"symbols": ["sh.000300"], "period": "1m", "start_time": "", "end_time": ""},
        {"symbols": ["sh.600000"], "period": "tick", "start_time": "", "end_time": ""},
        {"symbols": ["sh.000300"], "period": "tick", "start_time": "", "end_time": ""},
    ]

    # download_before_read=False 时不触发清理
    mc_no_dl = _CacheMockClient()
    provider_no_dl = QmtProvider(client=mc_no_dl, download_before_read=False)  # type: ignore[arg-type]
    provider_no_dl.on_batch_written("ashare.kline.1d.raw.qmt", ["sh.600000"])
    assert mc_no_dl.calls == []

    with patch.object(qmt_provider_mod.logger, "warning") as mock_warn:
        # 1) locked_symbols 仅输出 WARNING 不抛错
        mc.next_locked = ["sh.600000"]
        provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sh.600000"])
        assert mock_warn.call_count == 1
        assert "被进程占用" in mock_warn.call_args[0][0]
        mc.next_locked = []

        # 2) 瞬时超时告警不抛错，且下一批仍会继续尝试清理
        mc.next_exc = QmtTimeoutError("timeout")
        provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sh.600000"])
        assert mock_warn.call_count == 2
        assert "已跳过继续同步" in mock_warn.call_args[0][0]

        calls_before = len(mc.calls)
        provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sz.000001"])
        assert len(mc.calls) == calls_before + 1

        # 3) 网关 503（未配置 QMT_GATEWAY_DATADIR）告警不抛错，并自动跳过同实例后续批次
        mc.next_exc = QmtChannelUnavailableError("QMT_GATEWAY_DATADIR is not configured", status_code=503)
        provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sh.600000"])
        assert mock_warn.call_count == 3
        assert "后续批次自动跳过" in mock_warn.call_args[0][0]

        calls_after_503 = len(mc.calls)
        provider.on_batch_written("ashare.kline.1m.raw.qmt", ["sz.000001"])
        assert len(mc.calls) == calls_after_503


