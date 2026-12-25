"""YahooProvider 与 ProxyConfig 单元测试（纯离线 Mock，零网络依赖）。"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

from curl_cffi import CurlOpt
import polars as pl
import pytest

from cq.data.config import settings
from cq.data.config.models import OfflineConfig, ProxyConfig, resolve_proxy_setting
from cq.data.provider import ProviderManager
from cq.data.provider.yahoo_provider import YAHOO_USINDEX_SPECS, YahooFinanceError, YahooProvider
from cq.data.service.reader import DataReader
from cq.data.service.sync_manager import SyncManager


def _make_mock_response(status_code: int = 200, payload: dict | None = None, text: str = "") -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.json.return_value = payload if payload is not None else {}
    return resp


def _build_chart_payload(
    timestamps: list[int],
    opens: list[float | None],
    highs: list[float | None],
    lows: list[float | None],
    closes: list[float | None],
    volumes: list[float | None],
) -> dict:
    return {
        "chart": {
            "result": [
                {
                    "meta": {"exchangeTimezoneName": "America/New_York"},
                    "timestamp": timestamps,
                    "indicators": {
                        "quote": [
                            {
                                "open": opens,
                                "high": highs,
                                "low": lows,
                                "close": closes,
                                "volume": volumes,
                            }
                        ]
                    },
                }
            ],
            "error": None,
        }
    }


def test_yahoo_provider_registration_and_specs():
    """验证 YahooProvider 及两张内置表已正确注册并绑定美东时区。"""
    assert "yahoo" in ProviderManager.get_all_sources()

    kline_spec = ProviderManager.get_table_spec("usindex.kline.1d.raw.yahoo")
    assert kline_spec is not None
    assert kline_spec.category == "timeseries"
    assert kline_spec.timezone == "America/New_York"
    assert kline_spec.sort_keys == ("timestamp",)
    assert kline_spec.attrs == {
        "market": "usindex",
        "domain": "kline",
        "freq": "1d",
        "adj": "raw",
    }

    basic_spec = ProviderManager.get_table_spec("usindex.basic.yahoo")
    assert basic_spec is not None
    assert basic_spec.category == "fields"
    assert basic_spec.timezone == "America/New_York"
    assert basic_spec.sort_keys == ("symbol",)


def test_yahoo_get_all_symbols_and_basic_table():
    """验证默认 8 个美股核心指数大写代码发现与 basic 静态元数据表。"""
    provider = YahooProvider(min_interval=0)
    symbols = provider.get_all_symbols("usindex.kline.1d.raw.yahoo")
    assert symbols == [s.symbol for s in YAHOO_USINDEX_SPECS]
    assert set(symbols) == {"DJI", "IXIC", "SPX", "NDX", "RUT", "SOX", "VIX", "DXY"}
    assert provider.get_all_symbols("usindex.basic.yahoo") == ["_ALL_"]

    basic_df = provider.fetch("usindex.basic.yahoo", "_ALL_", None, None)
    assert basic_df.height == len(YAHOO_USINDEX_SPECS)
    assert basic_df.columns == ["symbol", "yahoo_symbol", "name", "cn_name", "asset_type", "timezone"]
    spx_row = basic_df.filter(pl.col("symbol") == "SPX").to_dicts()[0]
    assert spx_row["yahoo_symbol"] == "^GSPC"
    assert spx_row["timezone"] == "America/New_York"

    single_df = provider.fetch("usindex.basic.yahoo", "DXY", None, None)
    assert single_df.height == 1
    assert single_df["yahoo_symbol"][0] == "DX-Y.NYB"


def test_yahoo_fetch_kline_dst_alignment_and_cleaning(monkeypatch):
    """验证美东夏令时 (-04:00) / 冬令时 (-05:00) 17:00:00 日界对齐、空行剔除与 9 列基准 Schema。"""
    ny = ZoneInfo("America/New_York")
    ts_summer = int(datetime(2026, 7, 2, 9, 30, tzinfo=ny).timestamp())
    ts_null = int(datetime(2026, 7, 3, 9, 30, tzinfo=ny).timestamp())
    ts_winter = int(datetime(2026, 11, 2, 9, 30, tzinfo=ny).timestamp())
    ts_out_of_range = int(datetime(2026, 12, 1, 9, 30, tzinfo=ny).timestamp())

    payload = _build_chart_payload(
        timestamps=[ts_summer, ts_null, ts_winter, ts_out_of_range],
        opens=[5500.0, None, 5700.0, 5800.0],
        highs=[5520.0, None, 5730.0, 5820.0],
        lows=[5490.0, None, 5690.0, 5790.0],
        closes=[5510.5, None, 5720.25, 5810.0],
        volumes=[None, None, 123456.0, 99999.0],
    )

    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, payload)

    provider = YahooProvider(min_interval=0, max_retries=1)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    df = provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "2026-07-01", "2026-11-10")

    assert df.columns == [
        "symbol", "datetime", "timestamp", "open", "high", "low", "close", "volume", "amount"
    ]
    assert df.height == 2
    assert df["symbol"].to_list() == ["SPX", "SPX"]
    assert df["datetime"].to_list() == [
        "2026-07-02T17:00:00.000-04:00",
        "2026-11-02T17:00:00.000-05:00",
    ]
    assert df["timestamp"].to_list() == [
        int(datetime(2026, 7, 2, 21, 0, tzinfo=timezone.utc).timestamp() * 1000),
        int(datetime(2026, 11, 2, 22, 0, tzinfo=timezone.utc).timestamp() * 1000),
    ]
    assert df["volume"].to_list() == [0.0, 123456.0]
    assert df["amount"].to_list() == [0.0, 0.0]

    call_kwargs = mock_session.get.call_args.kwargs
    assert "range" not in call_kwargs["params"]
    assert call_kwargs["params"]["interval"] == "1d"
    assert call_kwargs["params"]["period1"] < call_kwargs["params"]["period2"]


def test_yahoo_retry_on_transient_429_and_fail_fast_on_404(monkeypatch):
    """验证 429 瞬时限流触发重试恢复，404 不可重试立即抛 YahooFinanceError。"""
    ny = ZoneInfo("America/New_York")
    ts = int(datetime(2026, 12, 15, 9, 30, tzinfo=ny).timestamp())
    ok_payload = _build_chart_payload([ts], [25.0], [26.0], [24.0], [25.4], [0.0])

    mock_session = MagicMock()
    mock_session.get.side_effect = [
        _make_mock_response(429, text="Too Many Requests"),
        _make_mock_response(200, ok_payload),
    ]

    provider = YahooProvider(min_interval=0, max_retries=2)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)

    df = provider.fetch("usindex.kline.1d.raw.yahoo", "VIX", "2026-12-10", "2026-12-16")
    assert df.height == 1
    assert mock_session.get.call_count == 2

    mock_session.reset_mock()
    mock_session.get.side_effect = [_make_mock_response(404, text="Not Found")]
    with pytest.raises(YahooFinanceError, match="HTTP 404"):
        provider.fetch("usindex.kline.1d.raw.yahoo", "VIX", "2026-12-10", "2026-12-16")
    assert mock_session.get.call_count == 1


def test_yahoo_invalid_inputs_and_empty_range(monkeypatch):
    """验证非法参数显式抛错及起始日期晚于结束日期时不发网络请求。"""
    provider = YahooProvider(min_interval=0)

    with pytest.raises(ValueError, match="not supported"):
        provider.get_all_symbols("unknown.table.yahoo")

    with pytest.raises(ValueError, match="Unsupported Yahoo symbol"):
        provider.fetch("usindex.kline.1d.raw.yahoo", "NOT_EXIST", "2026-01-01", "2026-01-10")

    with pytest.raises(ValueError, match="timeout"):
        YahooProvider(timeout=0)

    with pytest.raises(ValueError, match="仅接受布尔值"):
        YahooProvider(proxy="http://127.0.0.1:7890")  # type: ignore[arg-type]

    mock_session = MagicMock()
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)
    empty_df = provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "2026-12-20", "2026-12-01")
    assert empty_df.is_empty()
    assert empty_df.columns == [
        "symbol", "datetime", "timestamp", "open", "high", "low", "close", "volume", "amount"
    ]
    assert mock_session.get.call_count == 0


def test_yahoo_sync_manager_end_to_end(tmp_path, monkeypatch):
    """验证 YahooProvider 与 SyncManager / ParquetStorage / DataReader 端到端闭环。"""
    ny = ZoneInfo("America/New_York")
    ts = int(datetime(2026, 12, 15, 9, 30, tzinfo=ny).timestamp())
    ok_payload = _build_chart_payload([ts], [47600.0], [47800.0], [47500.0], [47713.51], [1000.0])

    provider = YahooProvider(min_interval=0, max_retries=1)
    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, ok_payload)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    mgr = SyncManager(data_dir=str(tmp_path))
    monkeypatch.setattr(mgr.provider_mgr, "get_provider", lambda table_id, **kw: provider)

    mgr.sync(
        table_ids=["usindex.kline.1d.raw.yahoo"],
        start_date="2026-12-10",
        end_date="2026-12-16",
        formats=["parquet"],
        symbol_limit=1,
    )

    meta = mgr.metadata_mgr.load("usindex.kline.1d.raw.yahoo", "parquet")
    assert meta["timezone"] == "America/New_York"
    assert meta["statistics"]["total_rows"] == 1

    reader = DataReader(data_dir=str(tmp_path))
    out_df = reader.read_series("usindex.kline.1d.raw.yahoo", format="parquet")
    assert out_df.height == 1
    assert out_df["symbol"][0] == "DJI"
    assert out_df["datetime"][0] == "2026-12-15T17:00:00.000-05:00"
    assert out_df["close"][0] == pytest.approx(47713.51)


def test_yahoo_pre_1970_negative_timestamp_and_ohlc_invariants(monkeypatch):
    """验证 Windows 平台 1970 年前负时间戳解析、ISO8601 入参、同日去重与 OHLC 物理约束。"""
    ts_1969 = -5400
    ts_dup_1 = int(datetime(2026, 7, 2, 9, 30, tzinfo=ZoneInfo("America/New_York")).timestamp())
    ts_dup_2 = int(datetime(2026, 7, 2, 15, 59, tzinfo=ZoneInfo("America/New_York")).timestamp())

    payload = _build_chart_payload(
        timestamps=[ts_1969, ts_dup_1, ts_dup_2],
        opens=[110.0, 5000.0, 5010.0],
        highs=[None, 5020.0, float("nan")],
        lows=[None, 4990.0, None],
        closes=[105.0, 5005.0, 5020.0],
        volumes=[float("inf"), 100.0, 200.0],
    )
    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, payload)

    provider = YahooProvider(min_interval=0, max_retries=1)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    df = provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "1969-12-31T12:00:00", "2026-07-02T23:59:59")
    assert df.height == 2
    assert df["datetime"].to_list() == [
        "1969-12-31T17:00:00.000-05:00",
        "2026-07-02T17:00:00.000-04:00",
    ]
    assert df["high"][0] == pytest.approx(110.0)
    assert df["low"][0] == pytest.approx(105.0)
    assert df["volume"][0] == 0.0
    assert df["close"][1] == pytest.approx(5020.0)
    assert df["high"][1] == pytest.approx(5020.0)
    assert df["low"][1] == pytest.approx(5010.0)


def test_yahoo_session_proxy_bool_modes_and_close(monkeypatch):
    """验证默认 proxy=False 强制直连、proxy=True 消费顶层 ProxyConfig 或 env 代理及 close() 幂等释放。"""
    created_calls: list[dict] = []

    class DummySession:
        def __init__(self, **kwargs):
            created_calls.append(kwargs)
            self.closed = False

        def close(self):
            self.closed = True

    monkeypatch.setattr("cq.data.provider.http_client.curl_requests.Session", DummySession)

    # 1. 默认 proxy=False 强制直连，通过 CurlOpt.NOPROXY="*" 阻断系统环境代理
    p_default = YahooProvider()
    s1 = p_default._http._get_session()
    assert created_calls[-1]["curl_options"] == {CurlOpt.NOPROXY: "*"}
    assert "proxies" not in created_calls[-1]
    p_default.close()
    p_default.close()
    assert s1.closed is True

    # 2. proxy=True 且顶层未配置 proxy：无环境代理时立即报错，设置环境代理后继承
    monkeypatch.setattr(settings._app, "proxy", None)
    for k in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(ValueError, match="HTTP_PROXY"):
        YahooProvider(proxy=True)

    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")
    p_env = YahooProvider(proxy=True)
    p_env._http._get_session()
    assert "proxies" not in created_calls[-1]
    p_env.close()

    # 3. proxy=True 消费顶层 ProxyConfig
    monkeypatch.setattr(
        settings._app,
        "proxy",
        ProxyConfig(type="http", address="127.0.0.1:7890"),
    )
    p_enabled = YahooProvider(proxy=True)
    p_enabled._http._get_session()
    assert created_calls[-1]["proxies"] == {
        "http": "http://127.0.0.1:7890",
        "https": "http://127.0.0.1:7890",
    }
    p_enabled.close()


def test_top_level_proxy_config_and_provider_bool_switch(monkeypatch):
    """验证顶层 proxy 节点 (type + address / env: true) 严格校验与布尔开关解析。"""
    p_http = ProxyConfig(type="http", address="127.0.0.1:7890")
    assert p_http.to_url() == "http://127.0.0.1:7890"

    p_socks = ProxyConfig(type="socks5h", address="127.0.0.1:1080", username="u", password="p@1")
    assert p_socks.to_url() == "socks5h://u:p%401@127.0.0.1:1080"

    p_env = ProxyConfig(env=True)
    assert p_env.to_url() is None

    # address 不允许包含协议头网址
    with pytest.raises(ValueError, match="host:port"):
        ProxyConfig(type="http", address="http://127.0.0.1:7890")

    with pytest.raises(ValueError, match="address"):
        ProxyConfig(type="http").to_url()

    with pytest.raises(ValueError, match="Invalid proxy type"):
        ProxyConfig(type="ftp", address="127.0.0.1:21")

    for k in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(k, raising=False)

    assert resolve_proxy_setting(True, p_http) == "http://127.0.0.1:7890"
    assert resolve_proxy_setting(False, p_http) == ""

    # 无环境代理时，env: true 或顶层未配均立即报错
    with pytest.raises(ValueError, match="HTTP_PROXY"):
        resolve_proxy_setting(True, p_env)
    with pytest.raises(ValueError, match="HTTP_PROXY"):
        resolve_proxy_setting(True, None)

    # 设置环境代理后通过校验
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    assert resolve_proxy_setting(True, p_env) is None
    assert resolve_proxy_setting(True, None) is None

    with pytest.raises(ValueError, match="仅接受布尔值"):
        resolve_proxy_setting("http://127.0.0.1:7890", p_http)  # type: ignore[arg-type]

    from cq.data.config.app import AppConfig

    cfg = AppConfig.model_validate(
        {
            "proxy": {"type": "http", "address": "127.0.0.1:7890"},
            "providers": {"yahoo": {"proxy": True}},
            "offline": {"storage": {"dir": "data/offline"}},
        }
    )
    assert cfg.proxy is not None
    assert cfg.proxy.to_url() == "http://127.0.0.1:7890"
    assert cfg.providers["yahoo"]["proxy"] is True


def test_yahoo_error_payloads_empty_result_and_invalid_basic_symbol(monkeypatch):
    """验证 chart.error 非空、非法 JSON、空 result/timestamp 与 usindex.basic.yahoo 非法标的。"""
    provider = YahooProvider(min_interval=0)
    mock_session = MagicMock()
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    # chart.error 非空
    err_resp = MagicMock(status_code=200)
    err_resp.json.return_value = {"chart": {"result": None, "error": {"code": "Not Found"}}}
    mock_session.get.return_value = err_resp
    with pytest.raises(YahooFinanceError, match="Yahoo API error"):
        provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "2026-12-01", "2026-12-15")

    # 非法 JSON 响应体
    bad_json_resp = MagicMock(status_code=200)
    bad_json_resp.json.side_effect = ValueError("invalid json")
    mock_session.get.return_value = bad_json_resp
    with pytest.raises(YahooFinanceError, match="Invalid JSON"):
        provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "2026-12-01", "2026-12-15")

    # 空 result / 空 timestamp 返回合法空表
    for empty_payload in (
        {"chart": {"result": [], "error": None}},
        {"chart": {"result": [{"timestamp": [], "indicators": {"quote": [{}]}}], "error": None}},
    ):
        empty_resp = MagicMock(status_code=200)
        empty_resp.json.return_value = empty_payload
        mock_session.get.return_value = empty_resp
        df = provider.fetch("usindex.kline.1d.raw.yahoo", "SPX", "2026-12-01", "2026-12-15")
        assert df.is_empty()
        assert df.columns == [
            "symbol", "datetime", "timestamp", "open", "high", "low", "close", "volume", "amount"
        ]

    # usindex.basic.yahoo 非法标的
    with pytest.raises(ValueError, match="Unsupported Yahoo symbol"):
        provider.fetch("usindex.basic.yahoo", "UNKNOWN_IDX", None, None)
