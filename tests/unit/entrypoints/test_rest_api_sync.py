"""
tests/unit/test_rest_api_sync.py

FastAPI REST API 扩展端点单元测试。
验证 /api/v1/tables/detailed 与 /api/v1/sync/status 端点结构。
"""

import pytest
from fastapi.testclient import TestClient
from cq.data.entrypoints.rest_api import app


@pytest.fixture
def client():
    return TestClient(app)


def test_api_tables_detailed(client):
    response = client.get("/api/v1/tables/detailed")
    assert response.status_code == 200
    data = response.json()
    assert "tables" in data
    assert "total" in data
    assert data["total"] > 0

    first_table = data["tables"][0]
    assert "table_id" in first_table
    assert "name" in first_table
    assert "formats" in first_table
    assert "parquet" in first_table["formats"]
    assert "csv" in first_table["formats"]
    assert "exists" in first_table["formats"]["parquet"]


def test_api_sync_status(client):
    response = client.get("/api/v1/sync/status")
    assert response.status_code == 200
    data = response.json()
    assert "active_tasks" in data
    assert "statuses" in data


def test_api_tables_detailed_with_metadata(client, tmp_path, monkeypatch):
    """验证 GET /api/v1/tables/detailed 在磁盘有物理元数据时的解析与返回结构"""
    from cq.data.service.metadata_manager import MetadataManager
    from cq.data.config.settings import settings

    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])
    meta_mgr = MetadataManager(str(tmp_path))
    
    table_id = "ashare.kline.1d.adj.baostock"
    dummy_meta = {
        "table_id": table_id,
        "category": "timeseries",
        "format": "parquet",
        "partition": "year",
        "layout": "hive",
        "schema": {"timestamp": "Int64", "close": "Float64"},
        "statistics": {
            "updated_at": "2026-08-10T16:25:00.000+08:00",
            "start_timestamp": 1704067200000,
            "end_timestamp": 1704153600000,
            "start_datetime": "2024-01-01T00:00:00.000+08:00",
            "end_datetime": "2024-01-02T00:00:00.000+08:00",
            "total_rows": 100,
            "symbol_count": 5,
            "time_steps": 2
        }
    }
    meta_mgr.save(table_id, "parquet", dummy_meta)

    response = client.get("/api/v1/tables/detailed")
    assert response.status_code == 200
    data = response.json()
    
    target_table = next((t for t in data["tables"] if t["table_id"] == table_id), None)
    assert target_table is not None
    assert target_table["formats"]["parquet"]["exists"] is True
    assert target_table["formats"]["parquet"]["updated_at"] == "2026-08-10T16:25:00.000+08:00"
    assert target_table["formats"]["parquet"]["total_rows"] == 100
    assert target_table["formats"]["parquet"]["symbol_count"] == 5
    assert target_table["formats"]["parquet"]["start_datetime"] == "2024-01-01T00:00:00.000+08:00"
    assert target_table["formats"]["csv"]["exists"] is False


def test_api_tdx_check_and_download(client, tmp_path):
    from unittest.mock import patch
    from cq.data.service.sync_runner import TDX_DOWNLOAD_TASK_ID, sync_runner
    from cq.data.service.sync_tracker import sync_tracker

    missing_dir = tmp_path / "no_vipdoc"
    res = client.get("/api/v1/tdx/check", params={"vipdoc_dir": str(missing_dir)})
    assert res.status_code == 200, res.text
    assert res.json()["exists"] is False
    assert res.json()["valid"] is False

    vipdoc_dir = tmp_path / "vipdoc"
    vipdoc_dir.mkdir()
    with patch("cq.data.entrypoints.api.system.discover_tdx_symbols_from_local", return_value=["sh.600000"]):
        res_ok = client.get("/api/v1/tdx/check", params={"vipdoc_dir": str(vipdoc_dir)})
    assert res_ok.status_code == 200
    assert res_ok.json()["symbol_count"] == 1
    assert res_ok.json()["valid"] is True

    # POST /api/v1/tdx/download: 正常接收 + 409 冲突 + run_tdx_download_task 失败收敛
    sync_tracker.reset()
    try:
        with patch("cq.data.service.sync_runner.download_and_extract") as mock_dl:
            dl_res = client.post("/api/v1/tdx/download", json={"vipdoc_dir": str(vipdoc_dir)})
            assert dl_res.status_code == 200
            assert dl_res.json()["status"] == "accepted"
            sync_runner.shutdown(wait=True)
            mock_dl.assert_called_once()

        sync_tracker.try_start_task(TDX_DOWNLOAD_TASK_ID)
        conflict_res = client.post("/api/v1/tdx/download", json={"vipdoc_dir": str(vipdoc_dir)})
        assert conflict_res.status_code == 409

        with patch("cq.data.service.sync_runner.download_and_extract", side_effect=RuntimeError("dl err")):
            sync_runner.run_tdx_download_task(vipdoc_dir=str(vipdoc_dir))
        assert TDX_DOWNLOAD_TASK_ID not in sync_tracker.get_active_tasks()
        assert sync_tracker.get_all_statuses()[TDX_DOWNLOAD_TASK_ID]["status"] == "failed"
    finally:
        sync_tracker.reset()


def test_api_dynamic_market_category_metadata_fallback(client, tmp_path, monkeypatch):
    """验证 /api/v1/{market}/{category} 在无访问器时基于 metadata.json['attrs'] 发现外部表与 404 分支"""
    import polars as pl
    import cq.data
    from cq.data.config.settings import settings

    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])

    # 1. 无匹配表时返回 404
    res_404 = client.get("/api/v1/timeseries", params={"market": "us", "domain": "unknown_cat"})
    assert res_404.status_code == 404

    # 2. 写入两张外部 custom kline 表 (不同 freq/adj 与 provider)，验证 disambiguation
    from cq.data.service.metadata_manager import MetadataManager

    cq.data.write(
        "us.kline.1m.raw.custom",
        pl.DataFrame({
            "timestamp": [1704067200000],
            "symbol": ["AAPL"],
            "close": [190.0],
        }),
        category="timeseries",
        data_dir=tmp_path,
        attrs={"market": "us", "domain": "kline", "freq": "1m", "adj": "raw"},
        tz="America/New_York",
    )
    MetadataManager.generate(
        tmp_path / "us.kline.1m.raw.custom.parquet",
        category="timeseries",
        table_id="us.kline.1m.raw.custom",
        provider="custom_src",
        attrs={"market": "us", "domain": "kline", "freq": "1m", "adj": "raw", "source": "custom_src"},
    )
    cq.data.write(
        "us.kline.1d.adj.other",
        pl.DataFrame({
            "timestamp": [1704067200000],
            "symbol": ["AAPL"],
            "close": [195.0],
        }),
        category="timeseries",
        data_dir=tmp_path,
        attrs={"market": "us", "domain": "kline", "freq": "1d", "adj": "adj"},
        tz="America/New_York",
    )
    MetadataManager.generate(
        tmp_path / "us.kline.1d.adj.other.parquet",
        category="timeseries",
        table_id="us.kline.1d.adj.other",
        provider="other_src",
        attrs={"market": "us", "domain": "kline", "freq": "1d", "adj": "adj", "source": "other_src"},
    )

    res = client.get(
        "/api/v1/timeseries",
        params={"market": "us", "domain": "kline", "freq": "1m", "adj": "raw", "source": "custom_src"},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["table_id"] == "us.kline.1m.raw.custom"
    assert body["count"] == 1
    close_idx = body["columns"].index("close")
    assert body["data"][0][close_idx] == pytest.approx(190.0)

    # 不传 source 时通过 freq/adj 消歧命中 us.kline.1d.adj.other
    res2 = client.get(
        "/api/v1/timeseries",
        params={"market": "us", "domain": "kline", "freq": "1d", "adj": "adj", "order": "desc"},
    )
    assert res2.status_code == 200, res2.text
    assert res2.json()["table_id"] == "us.kline.1d.adj.other"


def test_sse_stream_endpoints_headers_and_generators():
    """验证 /api/v1/logs/stream 与 /api/v1/sync/stream SSE 响应头、初始快照与增量推送"""
    import asyncio
    import json
    from unittest.mock import AsyncMock, MagicMock
    from cq.data.entrypoints.api.logs import api_logs_stream, log_broadcaster
    from cq.data.entrypoints.api.sync import api_sync_stream, sync_broadcaster

    async def _run():
        # 测试 sync stream
        req_sync = MagicMock()
        req_sync.is_disconnected = AsyncMock(side_effect=[False, True])
        resp_sync = await api_sync_stream(req_sync)
        assert resp_sync.headers["cache-control"] == "no-cache"
        assert resp_sync.headers["x-accel-buffering"] == "no"

        sync_broadcaster.broadcast({"type": "progress", "task_id": "t1", "progress": 50})
        chunks = []
        async for chunk in resp_sync.body_iterator:
            chunks.append(chunk)
        assert len(chunks) >= 2
        first_payload = json.loads(chunks[0].removeprefix("data: ").strip())
        assert first_payload["type"] == "snapshot"

        # 测试 logs stream
        log_broadcaster.publish(
            {
                "timestamp": "2026-12-02 10:00:00.000",
                "level": "INFO",
                "logger": "cq.data.test",
                "service": "server",
                "message": "hello sse",
            }
        )
        req_log = MagicMock()
        req_log.is_disconnected = AsyncMock(side_effect=[False, True])
        resp_log = await api_logs_stream(req_log, history=50, level=None, service=None, tag=None, keyword=None)
        assert resp_log.headers["content-encoding"] == "identity"
        log_chunks = []
        async for chunk in resp_log.body_iterator:
            log_chunks.append(chunk)
        assert any("hello sse" in c for c in log_chunks)

    asyncio.run(_run())


def test_api_write_data_success_and_empty_error(client, tmp_path, monkeypatch):
    """验证 POST /api/v1/write 空数据校验与正常写入"""
    from cq.data.config.settings import settings

    monkeypatch.setattr(settings.offline.storage, "dir", str(tmp_path))
    monkeypatch.setattr(settings, "mounts", [str(tmp_path)])

    empty_res = client.post(
        "/api/v1/write",
        json={"table_id": "custom.test.table", "category": "fields", "data": []},
    )
    assert empty_res.status_code == 400

    ok_res = client.post(
        "/api/v1/write",
        json={
            "table_id": "custom.test.table",
            "category": "fields",
            "formats": ["parquet"],
            "data": [{"symbol": "sh.600000", "score": 1.5}],
            "attrs": {"market": "ashare", "domain": "custom"},
        },
    )
    assert ok_res.status_code == 200
    assert ok_res.json()["status"] == "success"
    assert ok_res.json()["table_id"] == "custom.test.table"

