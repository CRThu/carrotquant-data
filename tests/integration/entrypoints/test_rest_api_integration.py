"""
tests/integration/test_rest_api_integration.py

FastAPI REST API 全流程端到端集成测试。
测试从元数据探查、物理数据 GET 切片查询到同步触发的完整闭环。
"""

import pytest
from fastapi.testclient import TestClient
from pathlib import Path
from unittest.mock import patch
import polars as pl

from cq.data.entrypoints.rest_api import app
from cq.data.storage.storage_factory import StorageFactory
from cq.data.service.metadata_manager import MetadataManager

client = TestClient(app)


def test_rest_api_full_flow_with_physical_storage(temp_data_dir, monkeypatch):
    """
    测试 REST API 全流程集成 (包含物理文件读写与元数据探查)
    """
    monkeypatch.setattr("cq.data.config.settings.offline.storage.dir", str(temp_data_dir))
    table_id = "ashare.kline.1d.raw.baostock"
    fmt = "parquet"

    df = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001", "sh.600000"],
        "timestamp": [1704067200000, 1704153600000, 1704240000000],
        "datetime": ["2024-01-01T00:00:00.000+08:00", "2024-01-02T00:00:00.000+08:00", "2024-01-03T00:00:00.000+08:00"],
        "open": [10.0, 15.0, 10.5],
        "high": [10.5, 15.5, 10.8],
        "low": [9.8, 14.8, 10.2],
        "close": [10.2, 15.2, 10.6],
        "volume": [1000.0, 2000.0, 1500.0]
    })

    storage = StorageFactory.get_storage(storage_format=fmt, data_dir=str(temp_data_dir), category="timeseries")
    storage.write_series(table_id, df)
    storage.finalize(table_id)

    meta_mgr = MetadataManager(str(temp_data_dir))
    meta_mgr.save(
        table_id=table_id,
        format=fmt,
        metadata={
            "table_id": table_id,
            "category": "timeseries",
            "timezone": "Asia/Shanghai",
            "attrs": {"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw"},
            "schema": {"timestamp": "Int64", "datetime": "String", "symbol": "String", "open": "Float64", "high": "Float64", "low": "Float64", "close": "Float64", "volume": "Float64"},
            "statistics": {
                "start_datetime": "2024-01-01T15:00:00.000+08:00",
                "end_datetime": "2024-01-03T15:00:00.000+08:00",
                "total_rows": 3
            }
        }
    )

    # 2. 验证元数据 REST 接口
    resp_tables = client.get("/api/v1/tables")
    assert resp_tables.status_code == 200
    tables_list = resp_tables.json()["tables"]
    table_ids = [t["table_id"] for t in tables_list]
    assert table_id in table_ids

    resp_syms = client.get(f"/api/v1/tables/{table_id}/symbols")
    assert resp_syms.status_code == 200
    assert set(resp_syms.json()["symbols"]) == {"sh.600000", "sz.000001"}

    resp_schema = client.get(f"/api/v1/tables/{table_id}/schema")
    assert resp_schema.status_code == 200
    assert "close" in resp_schema.json()["schema"]

    # 3. 验证 GET 物理表直读切片与分页 (page=1, page_size=2)
    query_url_p1 = f"/api/v1/tables/{table_id}/data?page=1&page_size=2"
    resp_q1 = client.get(query_url_p1)
    assert resp_q1.status_code == 200
    data_p1 = resp_q1.json()
    assert data_p1["total"] == 3
    assert data_p1["page"] == 1
    assert data_p1["page_size"] == 2
    assert data_p1["total_pages"] == 2
    assert data_p1["count"] == 2
    assert set(data_p1["columns"]) == {"timestamp", "datetime", "symbol", "open", "high", "low", "close", "volume"}
    assert len(data_p1["data"]) == 2

    # 验证 GET 切片查询 (page=2, page_size=2)
    query_url_p2 = f"/api/v1/tables/{table_id}/data?page=2&page_size=2"
    resp_q2 = client.get(query_url_p2)
    assert resp_q2.status_code == 200
    data_p2 = resp_q2.json()
    assert data_p2["page"] == 2
    assert data_p2["count"] == 1
    sym_idx = data_p2["columns"].index("symbol")
    assert data_p2["data"][0][sym_idx] in {"sh.600000", "sz.000001"}

    # 4. 验证带符号和列过滤的 GET 切片查询
    filtered_url = f"/api/v1/tables/{table_id}/data?symbols=sh.600000&columns=timestamp,symbol,close&page=1&page_size=10"
    resp_f = client.get(filtered_url)
    assert resp_f.status_code == 200
    data_f = resp_f.json()
    assert data_f["total"] == 2
    assert data_f["count"] == 2
    assert data_f["columns"] == ["timestamp", "symbol", "close"]
    for row in data_f["data"]:
        assert row[1] == "sh.600000"

    # 5. 验证三模态端点 GET /api/v1/timeseries
    dynamic_url = "/api/v1/timeseries?market=ashare&domain=kline&symbols=sh.600000&freq=1d&adj=raw&columns=timestamp,symbol,close"
    resp_dyn = client.get(dynamic_url)
    assert resp_dyn.status_code == 200
    dyn_data = resp_dyn.json()
    assert dyn_data["category"] == "timeseries"
    assert dyn_data["table_id"] == "ashare.kline.1d.raw.baostock"
    assert dyn_data["total"] == 2
    assert dyn_data["count"] == 2
    assert dyn_data["columns"] == ["timestamp", "symbol", "close"]


def test_rest_api_health_log_config():
    """验证 /api/v1/health 返回包含 log_dir 与 log_level"""
    resp = client.get("/api/v1/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert "log_dir" in data
    assert "log_level" in data
    assert data["log_level"] in ("INFO", "DEBUG", "WARNING", "ERROR")


def test_rest_api_sync_stream_snapshot():
    """验证 /api/v1/sync/stream SSE 连接端点参数、防缓冲 headers 与推流契约"""
    with patch("cq.data.entrypoints.api.sync.StreamingResponse") as mock_stream:
        mock_stream.return_value = {"status": "ok"}
        resp = client.get("/api/v1/sync/stream")
        assert resp.status_code == 200
        assert mock_stream.called
        _, kwargs = mock_stream.call_args
        assert kwargs.get("media_type") == "text/event-stream"
        assert kwargs.get("headers", {}).get("Content-Encoding") == "identity"
        assert kwargs.get("headers", {}).get("Cache-Control") == "no-cache"
        assert kwargs.get("headers", {}).get("X-Accel-Buffering") == "no"


def test_rest_api_logs_stream_headers():
    """验证 /api/v1/logs/stream 带有防 GZip 缓冲 headers"""
    with patch("cq.data.entrypoints.api.logs.StreamingResponse") as mock_stream:
        mock_stream.return_value = {"status": "ok"}
        resp = client.get("/api/v1/logs/stream")
        assert resp.status_code == 200
        assert mock_stream.called
        _, kwargs = mock_stream.call_args
        assert kwargs.get("media_type") == "text/event-stream"
        assert kwargs.get("headers", {}).get("Content-Encoding") == "identity"
        assert kwargs.get("headers", {}).get("Cache-Control") == "no-cache"
        assert kwargs.get("headers", {}).get("X-Accel-Buffering") == "no"


def _sample_df(symbol: str, dt: str, ts: int, open_p: float, close_p: float, volume: float) -> pl.DataFrame:
    return pl.DataFrame({
        "symbol": [symbol],
        "datetime": [dt],
        "timestamp": [ts],
        "open": [open_p],
        "close": [close_p],
        "volume": [volume],
    })


def _assert_route_cases(cases: list[tuple[str, str, float]]) -> None:
    for url, expected_table, expected_close in cases:
        resp = client.get(url)
        assert resp.status_code == 200, f"{url} -> {resp.text}"
        body = resp.json()
        assert body["table_id"] == expected_table
        assert body["count"] == 1
        close_idx = body["columns"].index("close")
        assert body["data"][0][close_idx] == pytest.approx(expected_close)


def test_rest_api_dynamic_routes_ashare(temp_data_dir, monkeypatch):
    """
    真实物理存储端到端验证 REST /api/v1/timeseries (ashare)：
    覆盖 1d/5m/1m × raw/adj(静态+动态) × parquet/csv。
    """
    from cq.data.service.writer import DataWriter

    monkeypatch.setattr("cq.data.config.settings.offline.storage.dir", str(temp_data_dir))
    writer = DataWriter(data_dir=temp_data_dir)

    df_ashare_1d = _sample_df("sh.600000", "2024-06-05T15:00:00.000+08:00", 1717570800000, 10.0, 10.4, 1000.0)
    df_ashare_5m = _sample_df("sh.600000", "2024-06-05T09:35:00.000+08:00", 1717551300000, 10.0, 10.2, 500.0)
    df_ashare_1m = _sample_df("sh.600000", "2024-06-05T09:31:00.000+08:00", 1717551060000, 10.1, 10.5, 200.0)
    df_ashare_factor = pl.DataFrame({
        "symbol": ["sh.600000"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "back_adj_factor": [1.5],
    })

    writer.write(
        "ashare.kline.1d.raw.baostock", df_ashare_1d, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.kline.1d.raw.tdx", df_ashare_1d, category="timeseries", formats=["parquet", "csv"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.kline.5m.raw.tdx", df_ashare_5m, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "5m", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.kline.1m.raw.tdx", df_ashare_1m, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1m", "adj": "raw", "source": "tdx"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.adj_factor.baostock", df_ashare_factor, category="events", formats=["parquet", "csv"], mode="overwrite",
        attrs={"market": "ashare", "domain": "adj_factor", "source": "baostock"}, tz="Asia/Shanghai",
    )
    writer.write(
        "ashare.kline.1d.adj.baostock",
        df_ashare_1d.with_columns(pl.lit(88.0).alias("close")),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "ashare", "domain": "kline", "freq": "1d", "adj": "adj", "source": "baostock"},
        tz="Asia/Shanghai",
    )

    _assert_route_cases([
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=1d&adj=raw&source=baostock&symbols=sh.600000", "ashare.kline.1d.raw.baostock", 10.4),
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=1d&adj=adj&source=baostock&symbols=sh.600000", "ashare.kline.1d.adj.baostock", 88.0),
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=1d&adj=adj&source=tdx&symbols=sh.600000", "ashare.kline.1d.raw.tdx", 10.4 * 1.5),
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=5m&adj=adj&source=tdx&symbols=sh.600000", "ashare.kline.5m.raw.tdx", 10.2 * 1.5),
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=1m&adj=adj&source=tdx&symbols=sh.600000", "ashare.kline.1m.raw.tdx", 10.5 * 1.5),
        ("/api/v1/timeseries?market=ashare&domain=kline&freq=1d&adj=adj&source=tdx&format=csv&symbols=sh.600000", "ashare.kline.1d.raw.tdx", 10.4 * 1.5),
    ])


def test_rest_api_dynamic_routes_etf_index_and_custom_attrs(temp_data_dir, monkeypatch):
    """
    真实物理存储端到端验证 REST /api/v1/timeseries：
    覆盖 aetf 1d/1m 动态复权、aindex 1d/1m 及 adj=adj 拦截、自定义 attrs 外部表路由。
    """
    from cq.data.service.writer import DataWriter
    from cq.data.service.metadata_manager import MetadataManager

    monkeypatch.setattr("cq.data.config.settings.offline.storage.dir", str(temp_data_dir))
    writer = DataWriter(data_dir=temp_data_dir)

    df_etf_1d = _sample_df("sh.510300", "2024-06-05T15:00:00.000+08:00", 1717570800000, 3.5, 3.6, 8000.0)
    df_etf_1m = _sample_df("sh.510300", "2024-06-05T09:31:00.000+08:00", 1717551060000, 3.5, 3.6, 1000.0)
    df_etf_factor = pl.DataFrame({
        "symbol": ["sh.510300"],
        "datetime": ["2024-06-05T15:00:00.000+08:00"],
        "timestamp": [1717570800000],
        "back_adj_factor": [1.2],
    })
    writer.write(
        "aetf.kline.1d.raw.stockdb", df_etf_1d, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "aetf", "domain": "kline", "freq": "1d", "adj": "raw", "source": "stockdb"}, tz="Asia/Shanghai",
    )
    writer.write(
        "aetf.kline.1m.raw.stockdb", df_etf_1m, category="timeseries", formats=["parquet"], mode="overwrite",
        attrs={"market": "aetf", "domain": "kline", "freq": "1m", "adj": "raw", "source": "stockdb"}, tz="Asia/Shanghai",
    )
    writer.write(
        "aetf.adj_factor.stockdb", df_etf_factor, category="events", formats=["parquet"], mode="overwrite",
        attrs={"market": "aetf", "domain": "adj_factor", "source": "stockdb"}, tz="Asia/Shanghai",
    )

    writer.write(
        "aindex.kline.1d.raw.baostock",
        _sample_df("sh.000001", "2024-06-05T15:00:00.000+08:00", 1717570800000, 3090.0, 3100.0, 1000.0),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "aindex", "domain": "kline", "freq": "1d", "adj": "raw", "source": "baostock"},
        tz="Asia/Shanghai",
    )
    writer.write(
        "aindex.kline.1m.raw.tdx",
        _sample_df("sh.000001", "2024-06-05T09:31:00.000+08:00", 1717551060000, 3100.0, 3105.0, 200.0),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "aindex", "domain": "kline", "freq": "1m", "adj": "raw", "source": "tdx"},
        tz="Asia/Shanghai",
    )

    _assert_route_cases([
        ("/api/v1/timeseries?market=aetf&domain=kline&freq=1d&adj=raw&symbols=sh.510300", "aetf.kline.1d.raw.stockdb", 3.6),
        ("/api/v1/timeseries?market=aetf&domain=kline&freq=1d&adj=adj&symbols=sh.510300", "aetf.kline.1d.raw.stockdb", 3.6 * 1.2),
        ("/api/v1/timeseries?market=aetf&domain=kline&freq=1m&adj=adj&symbols=sh.510300", "aetf.kline.1m.raw.stockdb", 3.6 * 1.2),
        ("/api/v1/timeseries?market=aindex&domain=kline&freq=1d&symbols=sh.000001", "aindex.kline.1d.raw.baostock", 3100.0),
        ("/api/v1/timeseries?market=aindex&domain=kline&freq=1m&source=tdx&symbols=sh.000001", "aindex.kline.1m.raw.tdx", 3105.0),
    ])

    # 验证 aindex/kline 显式传 adj=adj 时返回 400，拒绝静默降级
    resp_idx_adj = client.get("/api/v1/timeseries?market=aindex&domain=kline&freq=1d&adj=adj&symbols=sh.000001")
    assert resp_idx_adj.status_code == 400

    # 验证通过 POST /api/v1/write 写入带 attrs 的外部表（表名不含前缀）纯靠 attrs 命中动态路由
    resp_write = client.post(
        "/api/v1/write",
        json={
            "table_id": "my_custom_crypto_alias",
            "category": "timeseries",
            "formats": ["parquet"],
            "tz": "UTC",
            "attrs": {"market": "crypto", "domain": "kline", "freq": "1d", "adj": "raw", "source": "binance"},
            "data": [{"symbol": "BTC.USDT", "timestamp": 1717570800000, "close": 68000.0}],
        },
    )
    assert resp_write.status_code == 200
    resp_crypto = client.get("/api/v1/timeseries?market=crypto&domain=kline&source=binance&symbols=BTC.USDT")
    assert resp_crypto.status_code == 200
    assert resp_crypto.json()["table_id"] == "my_custom_crypto_alias"
    assert resp_crypto.json()["count"] == 1

    # 同 market/domain 下存在多张外部表 (不同 freq/adj 及 provider) 时按 attrs 与 provider 精确收敛
    writer.write(
        "crypto_5m_adj_okx",
        pl.DataFrame({
            "symbol": ["BTC.USDT"],
            "datetime": ["2024-06-05T09:35:00.000+08:00"],
            "timestamp": [1717551300000],
            "close": [68500.0],
        }),
        category="timeseries",
        formats=["parquet"],
        mode="overwrite",
        attrs={"market": "crypto", "domain": "kline", "freq": "5m", "adj": "adj"},
        tz="UTC",
    )
    MetadataManager.generate(
        temp_data_dir / "crypto_5m_adj_okx.parquet",
        category="timeseries",
        table_id="crypto_5m_adj_okx",
        provider="okx",
        attrs={"market": "crypto", "domain": "kline", "freq": "5m", "adj": "adj", "source": "okx"},
    )
    resp_okx = client.get("/api/v1/timeseries?market=crypto&domain=kline&source=okx&freq=5m&adj=adj&symbols=BTC.USDT")
    assert resp_okx.status_code == 200
    assert resp_okx.json()["table_id"] == "crypto_5m_adj_okx"
    assert resp_okx.json()["data"][0][resp_okx.json()["columns"].index("close")] == pytest.approx(68500.0)


def test_rest_api_dynamic_routes_events_and_fields(temp_data_dir, monkeypatch):
    """
    真实物理存储端到端验证 REST 事件/属性表动态路由：
    覆盖 concept / industry / adj_factor / dragon_tiger / inst_trade。
    """
    from cq.data.service.writer import DataWriter

    monkeypatch.setattr("cq.data.config.settings.offline.storage.dir", str(temp_data_dir))
    writer = DataWriter(data_dir=temp_data_dir)

    writer.write(
        "ashare.adj_factor.baostock",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "back_adj_factor": [1.5],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "aetf.adj_factor.stockdb",
        pl.DataFrame({
            "symbol": ["sh.510300"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "back_adj_factor": [1.2],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.concept.eastmoney",
        pl.DataFrame({
            "symbol": ["sh.600000", "sz.000001"],
            "board_code": ["BK0612", "BK0999"],
            "board_name": ["低空经济", "人工智能"],
        }),
        category="fields",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.industry.eastmoney",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "board_code": ["BK0475"],
            "board_name": ["银行"],
        }),
        category="fields",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.dragon_tiger.eastmoney",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "net_buy": [12345.0],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )
    writer.write(
        "ashare.inst_trade.eastmoney",
        pl.DataFrame({
            "symbol": ["sh.600000"],
            "datetime": ["2024-06-05T15:00:00.000+08:00"],
            "timestamp": [1717570800000],
            "inst_net": [5678.0],
        }),
        category="events",
        formats=["parquet"],
        mode="overwrite",
    )

    for url, expected_table in [
        ("/api/v1/fields?market=ashare&domain=concept&filter=board_code:BK0612", "ashare.concept.eastmoney"),
        ("/api/v1/fields?market=ashare&domain=industry&filter=board_code:BK0475", "ashare.industry.eastmoney"),
        ("/api/v1/events?market=ashare&domain=adj_factor&symbols=sh.600000", "ashare.adj_factor.baostock"),
        ("/api/v1/events?market=aetf&domain=adj_factor&symbols=sh.510300", "aetf.adj_factor.stockdb"),
        ("/api/v1/events?market=ashare&domain=dragon_tiger&symbols=sh.600000", "ashare.dragon_tiger.eastmoney"),
        ("/api/v1/events?market=ashare&domain=inst_trade&symbols=sh.600000", "ashare.inst_trade.eastmoney"),
    ]:
        r = client.get(url)
        assert r.status_code == 200, f"{url} -> {r.text}"
        assert r.json()["table_id"] == expected_table
        assert r.json()["count"] == 1


def test_rest_api_timezone_contract_and_write_tz(temp_data_dir, monkeypatch):
    """端到端验证 REST API：POST /write 透传 tz、缺失 timezone 报 400、复权时区不匹配报 400。"""
    import json
    from datetime import datetime
    from zoneinfo import ZoneInfo

    monkeypatch.setattr("cq.data.config.settings.offline.storage.dir", str(temp_data_dir))
    ts_est = int(datetime(2024, 12, 31, 20, 0, 0, tzinfo=ZoneInfo("America/New_York")).timestamp() * 1000)

    # 1. POST /api/v1/write 透传 tz="America/New_York"
    resp_w = client.post(
        "/api/v1/write",
        json={
            "table_id": "us.kline.1d.raw.custom",
            "category": "timeseries",
            "formats": ["parquet"],
            "mode": "overwrite",
            "tz": "America/New_York",
            "data": [{"symbol": "AAPL", "timestamp": ts_est, "close": 250.0}],
        },
    )
    assert resp_w.status_code == 200, resp_w.text

    # 2. 按市场日界 2024-12-31 查询（物理落在 UTC year=2025）
    resp_q = client.get(
        "/api/v1/timeseries?table_id=us.kline.1d.raw.custom&start_date=2024-12-31&end_date=2024-12-31"
    )
    assert resp_q.status_code == 200, resp_q.text
    assert resp_q.json()["count"] == 1
    assert resp_q.json()["timezone"] == "America/New_York"

    # 3. 写入 Asia/Shanghai 因子表，动态复权时区不匹配应返回 400
    resp_f = client.post(
        "/api/v1/write",
        json={
            "table_id": "us.adj_factor.custom",
            "category": "events",
            "formats": ["parquet"],
            "mode": "overwrite",
            "tz": "Asia/Shanghai",
            "data": [{"symbol": "AAPL", "timestamp": ts_est, "back_adj_factor": 2.0}],
        },
    )
    assert resp_f.status_code == 200, resp_f.text
    resp_mismatch = client.get(
        "/api/v1/timeseries?table_id=us.kline.1d.raw.custom&adj=adj&factor_table_id=us.adj_factor.custom"
    )
    assert resp_mismatch.status_code == 400

    # 4. metadata.json 缺失 timezone 时返回 400
    meta_path = temp_data_dir / "us.kline.1d.raw.custom.parquet" / "metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta.pop("timezone", None)
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    resp_missing = client.get("/api/v1/timeseries?table_id=us.kline.1d.raw.custom")
    assert resp_missing.status_code == 400


