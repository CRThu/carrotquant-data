"""FredProvider 单元测试（纯离线 Mock，零网络依赖）。"""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

from curl_cffi import CurlOpt
import polars as pl
import pytest

from cq.data.config import settings
from cq.data.config.models import ProxyConfig
from cq.data.provider import ProviderManager
from cq.data.provider.fred_provider import (
    FRED_ALL_RATE_SPECS,
    FredDataError,
    FredProvider,
)
from cq.data.service.reader import DataReader
from cq.data.service.sync_manager import SyncManager


def _make_mock_response(status_code: int = 200, text: str = "") -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    return resp


def test_fred_provider_registration_and_specs():
    """验证 FredProvider 已合并注册为 usrate.1d.fred 与 usrate.basic.fred 并绑定美东时区。"""
    assert "fred" in ProviderManager.get_all_sources()

    rate_spec = ProviderManager.get_table_spec("usrate.1d.fred")
    assert rate_spec is not None
    assert rate_spec.category == "timeseries"
    assert rate_spec.timezone == "America/New_York"
    assert rate_spec.sort_keys == ("timestamp",)
    assert rate_spec.attrs == {"market": "usrate", "domain": "rate", "freq": "1d"}

    basic_spec = ProviderManager.get_table_spec("usrate.basic.fred")
    assert basic_spec is not None
    assert basic_spec.category == "fields"
    assert basic_spec.timezone == "America/New_York"
    assert basic_spec.sort_keys == ("symbol",)
    assert basic_spec.attrs == {"market": "usrate", "domain": "basic"}


def test_fred_get_all_symbols_and_basic_table():
    """验证合并后 21 个美国利率标准代码发现与 basic 元数据全集。"""
    provider = FredProvider(min_interval=0)

    symbols = provider.get_all_symbols("usrate.1d.fred")
    assert symbols == [s.symbol for s in FRED_ALL_RATE_SPECS]
    assert len(symbols) == 21
    assert {"US2Y", "US10Y", "TIPS10Y", "DFEDTARU", "DFEDTARL", "DFEDTAR", "DFF", "SOFR"} <= set(symbols)
    assert provider.get_all_symbols("usrate.basic.fred") == ["_ALL_"]

    basic_df = provider.fetch("usrate.basic.fred", "_ALL_", None, None)
    assert basic_df.height == 21
    assert basic_df.columns == [
        "symbol", "series_id", "group", "maturity", "name", "cn_name", "unit", "timezone"
    ]
    us10y = basic_df.filter(pl.col("symbol") == "US10Y").to_dicts()[0]
    assert us10y["series_id"] == "DGS10"
    assert us10y["group"] == "yield_curve"
    assert us10y["maturity"] == "10Y"

    fed_upper = basic_df.filter(pl.col("symbol") == "DFEDTARU").to_dicts()[0]
    assert fed_upper["series_id"] == "DFEDTARU"
    assert fed_upper["group"] == "policy"


def test_fred_fetch_csv_parsing_dst_and_dot_filtering(monkeypatch):
    """验证 FRED CSV 解析、'.' 节假日缺失值严格过滤、美东 DST 对齐与 cosd/coed 传参。"""
    csv_body = (
        "observation_date,DGS10\n"
        "2026-07-02,4.35\n"
        "2026-07-03,.\n"
        "2026-11-02,4.86\n"
        "2026-12-01,4.90\n"
    )
    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, csv_body)

    provider = FredProvider(min_interval=0, max_retries=1)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    df = provider.fetch("usrate.1d.fred", "US10Y", "2026-07-01", "2026-11-10")

    assert df.columns == ["symbol", "datetime", "timestamp", "value"]
    assert df.height == 2
    assert df["symbol"].to_list() == ["US10Y", "US10Y"]
    assert df["datetime"].to_list() == [
        "2026-07-02T00:00:00.000-04:00",
        "2026-11-02T00:00:00.000-05:00",
    ]
    assert df["timestamp"].to_list() == [
        int(datetime(2026, 7, 2, 4, 0, tzinfo=timezone.utc).timestamp() * 1000),
        int(datetime(2026, 11, 2, 5, 0, tzinfo=timezone.utc).timestamp() * 1000),
    ]
    assert df["value"].to_list() == pytest.approx([4.35, 4.86])

    params = mock_session.get.call_args.kwargs["params"]
    assert params == {"id": "DGS10", "cosd": "2026-07-01", "coed": "2026-11-10"}


def test_fred_retry_and_error_handling(monkeypatch):
    """验证 503 瞬时故障重试恢复、HTML 错误页与非法表/符号立即显式抛错。"""
    ok_csv = "observation_date,DFEDTARU\n2026-12-15,4.25\n"
    mock_session = MagicMock()
    mock_session.get.side_effect = [
        _make_mock_response(503, "Service Unavailable"),
        _make_mock_response(200, ok_csv),
    ]

    provider = FredProvider(min_interval=0, max_retries=2)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)
    monkeypatch.setattr("tenacity.nap.time.sleep", lambda _: None)

    df = provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-01", "2026-12-16")
    assert df.height == 1
    assert df["value"][0] == pytest.approx(4.25)
    assert mock_session.get.call_count == 2

    mock_session.reset_mock()
    mock_session.get.side_effect = [_make_mock_response(200, "<html><body>Error</body></html>")]
    with pytest.raises(FredDataError, match="non-CSV"):
        provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-01", "2026-12-16")

    with pytest.raises(ValueError, match="Unsupported FRED symbol"):
        provider.fetch("usrate.1d.fred", "UNKNOWN_RATE", "2026-12-01", "2026-12-16")

    with pytest.raises(ValueError, match="not supported"):
        provider.get_all_symbols("unknown.table.fred")


def test_fred_sync_manager_end_to_end(tmp_path, monkeypatch):
    """验证 FredProvider 与 SyncManager / ParquetStorage / DataReader 端到端闭环。"""
    csv_body = "observation_date,DGS1MO\n2026-12-14,4.29\n2026-12-15,4.30\n"
    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, csv_body)

    provider = FredProvider(min_interval=0, max_retries=1)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    mgr = SyncManager(data_dir=str(tmp_path))
    monkeypatch.setattr(mgr.provider_mgr, "get_provider", lambda table_id, **kw: provider)

    mgr.sync(
        table_ids=["usrate.1d.fred"],
        start_date="2026-12-10",
        end_date="2026-12-16",
        formats=["parquet"],
        symbol_limit=1,
    )

    meta = mgr.metadata_mgr.load("usrate.1d.fred", "parquet")
    assert meta["timezone"] == "America/New_York"
    assert meta["statistics"]["total_rows"] == 2

    reader = DataReader(data_dir=str(tmp_path))
    out_df = reader.read_series("usrate.1d.fred", format="parquet")
    assert out_df.height == 2
    assert out_df["symbol"].to_list() == ["US1M", "US1M"]
    assert out_df["value"].to_list() == pytest.approx([4.29, 4.30])


def test_fred_header_mismatch_dedup_iso_dates_and_404_fail_fast(monkeypatch):
    """验证 FRED 列头错位报错、同日去重、ISO8601 入参裁剪、404 零重试与空区间跳过请求。"""
    mock_session = MagicMock()
    mock_session.get.return_value = _make_mock_response(200, "observation_date,WRONG_ID\n2026-12-15,4.25\n")
    provider = FredProvider(min_interval=0, max_retries=2)
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    with pytest.raises(FredDataError, match="series column mismatch"):
        provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-01", "2026-12-16")

    dup_csv = "observation_date,DFEDTARU\n2026-12-15,4.00\n2026-12-15,4.25\n2026-12-15,nan\n"
    mock_session.get.return_value = _make_mock_response(200, dup_csv)
    df = provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-15T10:00:00", "2026-12-15T23:59:59")
    assert df.height == 1
    assert df["value"][0] == pytest.approx(4.25)
    assert mock_session.get.call_args.kwargs["params"] == {
        "id": "DFEDTARU",
        "cosd": "2026-12-15",
        "coed": "2026-12-15",
    }

    mock_session.reset_mock()
    mock_session.get.return_value = _make_mock_response(404, "Not Found")
    with pytest.raises(FredDataError, match="HTTP 404"):
        provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-01", "2026-12-16")
    assert mock_session.get.call_count == 1

    mock_session.reset_mock()
    empty_df = provider.fetch("usrate.1d.fred", "DFEDTARU", "2026-12-20", "2026-12-01")
    assert empty_df.is_empty()
    assert empty_df.columns == ["symbol", "datetime", "timestamp", "value"]
    assert mock_session.get.call_count == 0


def test_fred_session_proxy_bool_modes_and_close(monkeypatch):
    """验证 FRED 会话布尔代理开关与 close() 幂等释放。"""
    created_calls: list[dict] = []

    class DummySession:
        def __init__(self, **kwargs):
            created_calls.append(kwargs)
            self.closed = False

        def close(self):
            self.closed = True

    monkeypatch.setattr("cq.data.provider.http_client.curl_requests.Session", DummySession)
    monkeypatch.setattr(
        settings._app,
        "proxy",
        ProxyConfig(type="http", address="127.0.0.1:7890"),
    )

    p = FredProvider(proxy=True)
    s = p._http._get_session()
    assert created_calls[-1]["proxies"] == {
        "http": "http://127.0.0.1:7890",
        "https": "http://127.0.0.1:7890",
    }
    p.close()
    p.close()
    assert s.closed is True

    p_direct = FredProvider(proxy=False)
    p_direct._http._get_session()
    assert created_calls[-1]["curl_options"] == {CurlOpt.NOPROXY: "*"}
    assert "proxies" not in created_calls[-1]
    p_direct.close()


def test_fred_bom_legacy_date_header_basic_and_invalid_proxy(monkeypatch):
    """验证 UTF-8 BOM、旧版 DATE 列头、basic 单标的/非法标的查询与非布尔 proxy 拒收。"""
    with pytest.raises(ValueError, match="仅接受布尔值"):
        FredProvider(proxy="http://127.0.0.1:7890")  # type: ignore[arg-type]

    provider = FredProvider(min_interval=0)
    mock_session = MagicMock()
    monkeypatch.setattr(provider._http, "_get_session", lambda: mock_session)

    # UTF-8 BOM + observation_date
    bom_csv = "\ufeffobservation_date,DGS10\n2026-12-15,4.15\n"
    mock_session.get.return_value = _make_mock_response(200, bom_csv)
    df_bom = provider.fetch("usrate.1d.fred", "US10Y", "2026-12-15", "2026-12-15")
    assert df_bom.height == 1
    assert df_bom["value"][0] == pytest.approx(4.15)

    # 旧版 DATE 列头
    legacy_csv = "DATE,DGS10\n2026-12-15,4.18\n"
    mock_session.get.return_value = _make_mock_response(200, legacy_csv)
    df_legacy = provider.fetch("usrate.1d.fred", "US10Y", "2026-12-15", "2026-12-15")
    assert df_legacy.height == 1
    assert df_legacy["value"][0] == pytest.approx(4.18)

    # usrate.basic.fred 单标的与非法标的
    single = provider.fetch("usrate.basic.fred", "SOFR", None, None)
    assert single.height == 1
    assert single["series_id"][0] == "SOFR"
    with pytest.raises(ValueError, match="Unsupported FRED symbol"):
        provider.fetch("usrate.basic.fred", "UNKNOWN_RATE", None, None)
