"""
tests/unit/test_entrypoint_rest_api.py

FastAPI REST 服务 endpoint 路由单元测试。
包含纯 HTTP GET 数据切片查询与 page / page_size 分页逻辑验证。
"""

import json
import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock
import polars as pl

from cq.data.entrypoints.rest_api import app
from cq.data import __version__

client = TestClient(app)


def test_health_check():
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["version"] == __version__


def test_list_all_tables():
    mock_tables = [
        {"table_id": "ashare.kline.1d.adj.baostock", "category": "timeseries"},
        {"table_id": "ashare.adj_factor.baostock", "category": "event"}
    ]
    with patch("cq.data.entrypoints.api.tables.list_tables", return_value=mock_tables):
        response = client.get("/api/v1/tables")
        assert response.status_code == 200
        data = response.json()
        assert data["tables"] == mock_tables
        assert data["total"] == 2


def test_list_formats():
    with patch("cq.data.entrypoints.api.tables.list_formats", return_value=["csv", "parquet"]):
        response = client.get("/api/v1/tables/ashare.kline.1d.adj.baostock/formats")
        assert response.status_code == 200
        assert response.json() == {
            "table_id": "ashare.kline.1d.adj.baostock",
            "formats": ["csv", "parquet"]
        }


def test_list_symbols():
    with patch("cq.data.entrypoints.api.tables.list_symbols", return_value=["sh.600000", "sz.000001"]):
        response = client.get("/api/v1/tables/ashare.kline.1d.adj.baostock/symbols")
        assert response.status_code == 200
        assert response.json() == {
            "table_id": "ashare.kline.1d.adj.baostock",
            "symbol_count": 2,
            "symbols": ["sh.600000", "sz.000001"]
        }


def test_get_time_range():
    with patch("cq.data.entrypoints.api.tables.get_time_range", return_value=("2024-01-01T15:00:00.000+08:00", "2024-05-20T15:00:00.000+08:00")):
        response = client.get("/api/v1/tables/ashare.kline.1d.adj.baostock/time_range")
        assert response.status_code == 200
        assert response.json()["start_datetime"] == "2024-01-01T15:00:00.000+08:00"


def test_get_schema():
    with patch("cq.data.entrypoints.api.tables.get_schema", return_value={"symbol": "String", "close": "Float64"}):
        response = client.get("/api/v1/tables/ashare.kline.1d.adj.baostock/schema")
        assert response.status_code == 200
        assert response.json()["schema"] == {"symbol": "String", "close": "Float64"}


def test_get_row_count():
    with patch("cq.data.entrypoints.api.tables.get_row_count", return_value=12345):
        response = client.get("/api/v1/tables/ashare.kline.1d.adj.baostock/row_count")
        assert response.status_code == 200
        assert response.json() == {"table_id": "ashare.kline.1d.adj.baostock", "row_count": 12345}


def test_get_query_basic_and_pagination():
    """测试统一 HTTP GET 切片查询与物理分页逻辑"""
    mock_df = pl.DataFrame({
        "timestamp": [100, 200, 300, 400, 500],
        "datetime": [f"2024-01-0{i}T15:00:00.000+08:00" for i in range(1, 6)],
        "symbol": ["sh.600000"] * 5,
        "close": [10.0 + i for i in range(5)]
    })

    with patch("cq.data.entrypoints.api.query.read", return_value=mock_df) as mock_read:
        # 第一页，每页2条
        url = "/api/v1/query?table_id=ashare.kline.1d.adj.baostock&symbols=sh.600000,sz.000001&columns=timestamp,close&page=1&page_size=2"
        response = client.get(url)
        assert response.status_code == 200
        data = response.json()

        assert data["table_id"] == "ashare.kline.1d.adj.baostock"
        assert data["total"] == 5
        assert data["page"] == 1
        assert data["page_size"] == 2
        assert data["total_pages"] == 3
        assert data["count"] == 2
        assert data["columns"] == ["timestamp", "datetime", "symbol", "close"]
        assert len(data["data"]) == 2
        assert data["data"][0][0] == 100
        assert data["data"][1][0] == 200

        # 校验 mock 接收的参数
        mock_read.assert_called_with(
            table_id="ashare.kline.1d.adj.baostock",
            symbols=["sh.600000", "sz.000001"],
            start_date=None,
            end_date=None,
            columns=["timestamp", "close"],
            format="auto"
        )

        # 第二页，每页2条
        url_page2 = "/api/v1/query?table_id=ashare.kline.1d.adj.baostock&page=2&page_size=2"
        resp_p2 = client.get(url_page2)
        assert resp_p2.status_code == 200
        d2 = resp_p2.json()
        assert d2["page"] == 2
        assert d2["count"] == 2
        assert d2["data"][0][0] == 300
        assert d2["data"][1][0] == 400

        # 超出范围的页码
        url_p10 = "/api/v1/query?table_id=ashare.kline.1d.adj.baostock&page=10&page_size=2"
        resp_p10 = client.get(url_p10)
        assert resp_p10.status_code == 200
        d10 = resp_p10.json()
        assert d10["page"] == 10
        assert d10["count"] == 0
        assert d10["columns"] == ["timestamp", "datetime", "symbol", "close"]
        assert d10["data"] == []


def test_get_query_error_handling():
    """测试 GET /query 异常处理与 HTTP 状态码转化"""
    # 验证请求参数异常返回 400 Bad Request
    with patch("cq.data.entrypoints.api.query.read", side_effect=ValueError("Test Invalid Parameter")):
        response_err = client.get("/api/v1/query?table_id=invalid_table")
        assert response_err.status_code == 400
        assert "Test Invalid Parameter" in response_err.json()["detail"]

    # 验证资源不存在异常返回 404 Not Found
    with patch("cq.data.entrypoints.api.query.read", side_effect=FileNotFoundError("Table metadata missing")):
        response_err404 = client.get("/api/v1/query?table_id=missing_table")
        assert response_err404.status_code == 404
        assert "Table metadata missing" in response_err404.json()["detail"]

    # 验证系统内部异常返回 500 Internal Server Error
    with patch("cq.data.entrypoints.api.query.read", side_effect=RuntimeError("Internal Server Exception")):
        response_err500 = client.get("/api/v1/query?table_id=error_table")
        assert response_err500.status_code == 500
        assert "Internal Server Exception" in response_err500.json()["detail"]


def test_cors_middleware_headers():
    """验证 CORS 跨域中间件响应头"""
    response = client.get("/api/v1/tables", headers={"Origin": "http://localhost:5173"})
    assert response.status_code == 200
    assert response.headers.get("access-control-allow-origin") == "*"


def test_query_method_not_allowed_for_post():
    """验证 POST 方法请求切片查询路由被禁止 (返回 405 Method Not Allowed)"""
    response = client.post("/api/v1/query", json={"table_id": "ashare.kline.1d.adj.baostock"})
    assert response.status_code == 405


def test_post_sync_and_active_tasks():
    """验证 POST 数据同步与后台任务状态接口"""
    from cq.data.service.sync_runner import sync_runner
    from cq.data.service.sync_tracker import sync_tracker

    sync_tracker.reset()
    try:
        with patch("cq.data.service.sync_runner.SyncManager") as mock_sm:
            payload = {
                "table_ids": ["ashare.kline.1d.adj.baostock"],
                "formats": ["parquet"],
                "start_date": "2024-01-01"
            }
            response = client.post("/api/v1/sync", json=payload)
            assert response.status_code == 200
            assert response.json()["status"] == "accepted"

            resp_tasks = client.get("/api/v1/tasks")
            assert resp_tasks.status_code == 200
            sync_runner.shutdown(wait=True)
            mock_sm.return_value.sync.assert_called_once()
    finally:
        sync_tracker.reset()


def test_spa_static_serving():
    """验证静态前端 SPA 页面托管与 API 404 回退"""
    response = client.get("/")
    assert response.status_code == 200
    assert "text/html" in response.headers.get("content-type", "")

    response = client.get("/api/v1/non_existent_endpoint")
    assert response.status_code == 404


def test_filesystem_list(tmp_path):
    """验证 GET /api/v1/filesystem/list 本地文件系统探查 API 单元测试"""
    # 建立测试目录与文件
    test_dir = tmp_path / "test_vipdoc"
    test_dir.mkdir()
    sub_dir = test_dir / "sh"
    sub_dir.mkdir()
    sample_file = test_dir / "readme.txt"
    sample_file.write_text("hello tdx")

    # 1. 扫描文件夹路径
    resp = client.get("/api/v1/filesystem/list", params={"path": str(test_dir)})
    assert resp.status_code == 200
    data = resp.json()
    assert data["exists"] is True
    assert data["is_dir"] is True
    assert data["total"] == 2
    names = [item["name"] for item in data["items"]]
    assert "sh" in names
    assert "readme.txt" in names

    # 2. 扫描具体文件路径
    resp_file = client.get("/api/v1/filesystem/list", params={"path": str(sample_file)})
    assert resp_file.status_code == 200
    data_file = resp_file.json()
    assert data_file["exists"] is True
    assert data_file["is_dir"] is False
    assert data_file["items"][0]["name"] == "readme.txt"

    # 3. 扫描不存在路径
    resp_non = client.get("/api/v1/filesystem/list", params={"path": str(tmp_path / "non_existent")})
    assert resp_non.status_code == 200
    data_non = resp_non.json()
    assert data_non["exists"] is False
    assert data_non["total"] == 0


def test_list_tables_detailed_known_tables():
    """验证 GET /api/v1/tables/detailed 接口能正确返回全部 16 个内置预定义表元数据 (包含 TDX 指数与高频)"""
    response = client.get("/api/v1/tables/detailed")
    assert response.status_code == 200
    data = response.json()
    table_ids = [t["table_id"] for t in data["tables"]]
    assert len(table_ids) >= 16

    # 校验 TDX 的全部 6 个表
    expected_tdx = [
        "ashare.kline.1d.raw.tdx",
        "ashare.kline.5m.raw.tdx",
        "ashare.kline.1m.raw.tdx",
        "aindex.kline.1d.raw.tdx",
        "aindex.kline.5m.raw.tdx",
        "aindex.kline.1m.raw.tdx",
    ]
    for tid in expected_tdx:
        assert tid in table_ids, f"Expected TDX table '{tid}' to be present in /tables/detailed"

    # 校验 Baostock 指数与复权因子
    assert "aindex.kline.1d.raw.baostock" in table_ids
    assert "ashare.adj_factor.baostock" in table_ids
    assert "ashare.inst_trade.eastmoney" in table_ids


def test_log_broadcaster_and_stream(tmp_path):
    """验证 LogBroadcaster、REST /api/v1/logs 与 SSE /api/v1/logs/stream"""
    from cq.data.logger import log_broadcaster, log_manager
    from fastapi.responses import StreamingResponse

    log_broadcaster.clear_history()
    dummy_log = {
        "timestamp": "2026-08-11 22:50:00.000",
        "level": "INFO",
        "logger": "cq.data.test_module",
        "service": "server",
        "message": "Unit test broadcast message",
    }
    log_broadcaster.publish(dummy_log)

    # 验证 get_history 能查到与过滤
    history, total, has_more = log_broadcaster.get_history(level="INFO", service="server", keyword="broadcast")
    assert total == 1
    assert has_more is False
    assert history[0]["message"] == "Unit test broadcast message"

    # 测试 GET /api/v1/logs (memory 模式 + 过滤)
    resp_rest = client.get("/api/v1/logs", params={"source": "memory", "level": "INFO", "keyword": "broadcast"})
    assert resp_rest.status_code == 200
    payload = resp_rest.json()
    assert payload["count"] == 1
    assert payload["items"][0]["message"] == "Unit test broadcast message"

    # 测试 GET /api/v1/logs (file 模式尾部分页读取)
    log_file = tmp_path / "server.log"
    log_file.write_text(
        "2026-08-11 22:50:00.000 | INFO     | server | cq.data.test:fn:1 - first file line\n"
        "2026-08-11 22:50:01.000 | ERROR    | server:api | cq.data.test:fn:2 - boom error line\n",
        encoding="utf-8",
    )
    with patch.object(log_manager, "_active_log_dir", tmp_path):
        resp_file = client.get("/api/v1/logs", params={"source": "file", "service": "server", "tag": "api", "level": "ERROR"})
        assert resp_file.status_code == 200
        file_data = resp_file.json()
        assert file_data["count"] == 1
        assert file_data["items"][0]["tag"] == "api"
        assert "boom error line" in file_data["items"][0]["message"]

        # 路径穿越参数应被拒绝 (422 参数校验或 400)
        resp_bad = client.get("/api/v1/logs", params={"source": "file", "service": "../secret"})
        assert resp_bad.status_code in (400, 422)

    # 测试 /api/v1/logs/stream SSE 端点 (使用有限生成器打桩，防止 TestClient 内存 ASGI 管道无法触发断连事件而死锁)
    async def dummy_gen():
        yield f"data: {json.dumps(dummy_log, ensure_ascii=False)}\n\n"

    with patch("cq.data.entrypoints.api.logs.StreamingResponse", return_value=StreamingResponse(dummy_gen(), media_type="text/event-stream")):
        response = client.get("/api/v1/logs/stream")
        assert response.status_code == 200
        assert "text/event-stream" in response.headers.get("content-type", "")
        assert "Unit test broadcast message" in response.text


    resp_query = client.get("/api/v1/query", params={"table_id": "ashare.kline.1d.raw.baostock", "symbols": "sh.600000", "page_size": 10})
    assert resp_query.status_code == 200

    resp_boards = client.get("/api/v1/tables/ashare.concept.eastmoney/boards")
    assert resp_boards.status_code == 200

    resp_fs = client.get("/api/v1/filesystem/list")
    assert resp_fs.status_code == 200


def test_list_sources():
    """测试 GET /api/v1/sources 端点"""
    with patch("cq.data.entrypoints.api.tables.list_sources", return_value=["baostock", "eastmoney", "tdx", "stockdb"]):
        response = client.get("/api/v1/sources")
        assert response.status_code == 200
        data = response.json()
        assert data["total"] == 4
        assert [item["source"] for item in data["sources"]] == ["baostock", "eastmoney", "tdx", "stockdb"]
        by_src = {item["source"]: item for item in data["sources"]}
        assert by_src["baostock"]["name"] == "Baostock"
        assert by_src["baostock"]["description"]
        assert by_src["baostock"]["table_count"] == len(by_src["baostock"]["supported_tables"])
        assert "ashare.kline.1d.raw.baostock" in by_src["baostock"]["supported_tables"]


def test_dynamic_market_data_built_in_kline_with_adj():
    """测试通用动态路由 GET /api/v1/data/ashare/kline 享用服务端后复权与分页"""
    mock_df = pl.DataFrame({
        "timestamp": [1704067200000, 1704153600000],
        "symbol": ["sh.600000", "sh.600000"],
        "open": [10.0, 10.5],
        "close": [10.5, 11.0],
        "volume": [1000, 1200]
    })
    import cq.data
    with patch.object(cq.data.ashare.kline, "get", return_value=mock_df) as mock_get:
        response = client.get(
            "/api/v1/data/ashare/kline",
            params={"symbols": "sh.600000", "freq": "1d", "adj": "adj", "source": "tdx"}
        )
        assert response.status_code == 200
        data = response.json()
        assert data["market"] == "ashare"
        assert data["category"] == "kline"
        assert data["resolved_table_id"] == "ashare.kline.1d.raw.tdx"
        assert data["total"] == 2
        assert data["count"] == 2
        assert data["columns"] == ["timestamp", "symbol", "open", "close", "volume"]
        assert len(data["data"]) == 2

        # 验证调用入参正确传递到 AShareKline.get
        mock_get.assert_called_once()
        _, kwargs = mock_get.call_args
        assert kwargs["symbols"] == ["sh.600000"]
        assert kwargs["freq"] == "1d"
        assert kwargs["adj"] == "adj"
        assert kwargs["source"] == "tdx"


def test_dynamic_market_data_built_in_concept_with_board_code():
    """测试通用动态路由 GET /api/v1/data/ashare/concept 配合 board_code 过滤"""
    mock_df = pl.DataFrame({
        "symbol": ["sh.600000", "sz.000001", "sh.600036"],
        "board_code": ["BK0612", "BK0999", "BK0612"],
        "board_name": ["低空经济", "人工智能", "低空经济"]
    })
    import cq.data
    with patch.object(cq.data.ashare.concept, "get", return_value=mock_df):
        response = client.get(
            "/api/v1/data/ashare/concept",
            params={"board_code": "BK0612"}
        )
        assert response.status_code == 200
        data = response.json()
        assert data["market"] == "ashare"
        assert data["category"] == "concept"
        assert data["total"] == 2  # 过滤后只有 2 行
        assert data["count"] == 2


def test_dynamic_market_data_custom_imported_table():
    """测试通用动态路由未命中内置访问器时，纯基于 metadata.json['attrs'] 匹配外部导入表"""
    mock_df = pl.DataFrame({
        "timestamp": [1704067200000],
        "symbol": ["BTC.USDT"],
        "close": [42500.0]
    })
    with patch("cq.data.entrypoints.api.query.MetadataReader.find_tables", return_value=["crypto_custom_alias"]), \
         patch("cq.data.entrypoints.api.query.MetadataReader.get_attrs", return_value={"market": "crypto", "domain": "kline", "source": "binance", "freq": "1d", "adj": "raw"}), \
         patch("cq.data.entrypoints.api.query.read", return_value=mock_df):
        response = client.get(
            "/api/v1/data/crypto/kline",
            params={"source": "binance", "symbols": "BTC.USDT"}
        )
        assert response.status_code == 200
        data = response.json()
        assert data["market"] == "crypto"
        assert data["category"] == "kline"
        assert data["resolved_table_id"] == "crypto_custom_alias"
        assert data["total"] == 1
        assert data["columns"] == ["timestamp", "symbol", "close"]


def test_dynamic_market_data_not_found_raises_404():
    """测试通用动态路由请求不存在的表时抛出 404"""
    with patch("cq.data.entrypoints.api.query.MetadataReader.find_tables", return_value=[]):
        response = client.get("/api/v1/data/nonexistent/category")
        assert response.status_code == 404
        assert "Resource not found" in response.json()["detail"]


def test_dynamic_market_data_aindex_kline_rejects_adj_explicitly():
    """测试请求 aindex/kline 显式传入 adj=adj 时返回 400，拒绝静默降级为 raw"""
    response = client.get(
        "/api/v1/data/aindex/kline",
        params={"symbols": "sh.000001", "adj": "adj"}
    )
    assert response.status_code == 400
    assert "does not support adjustment mode" in response.json()["detail"]


def test_rest_api_health_endpoint():
    """测试 GET /api/v1/health 返回包含 log_dir 与 log_level"""
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "log_dir" in data
    assert "log_level" in data


def test_rest_api_sync_stream_endpoint():
    """测试 GET /api/v1/sync/stream SSE 端点参数及防缓冲 Header 规范"""
    with patch("cq.data.entrypoints.api.sync.StreamingResponse") as mock_stream:
        mock_stream.return_value = {"status": "ok"}
        response = client.get("/api/v1/sync/stream")
        assert response.status_code == 200
        assert mock_stream.called
        _, kwargs = mock_stream.call_args
        assert kwargs.get("media_type") == "text/event-stream"
        assert kwargs.get("headers", {}).get("Content-Encoding") == "identity"
        assert kwargs.get("headers", {}).get("Cache-Control") == "no-cache"
        assert kwargs.get("headers", {}).get("X-Accel-Buffering") == "no"


def test_tables_boards_and_error_branches():
    """补全 /tables/{table_id}/boards 过滤分页、空表分支及元数据路由异常分支。"""
    boards_df = pl.DataFrame(
        {
            "board_code": ["BK0001", "BK0001", "BK0002"],
            "board_name": ["低空经济", "低空经济", "人工智能"],
            "symbol": ["sh.600000", "sz.000001", "sh.600036"],
        }
    )
    with patch("cq.data.entrypoints.api.tables.read", return_value=boards_df):
        res = client.get("/api/v1/tables/ashare.concept.eastmoney/boards", params={"query": "低空", "page": 1, "page_size": 10})
        assert res.status_code == 200
        body = res.json()
        assert body["total"] == 1
        assert body["boards"][0]["board_code"] == "BK0001"
        assert body["boards"][0]["stock_count"] == 2

    empty_df = pl.DataFrame({"symbol": ["sh.600000"]})
    with patch("cq.data.entrypoints.api.tables.read", return_value=empty_df):
        res_empty = client.get("/api/v1/tables/ashare.concept.eastmoney/boards")
        assert res_empty.status_code == 200
        assert res_empty.json()["boards"] == []

    # 元数据各路由异常分支 -> 500
    for path, target in [
        ("/api/v1/tables", "cq.data.entrypoints.api.tables.list_tables"),
        ("/api/v1/sources", "cq.data.entrypoints.api.tables.list_sources"),
        ("/api/v1/tables/detailed", "cq.data.entrypoints.api.tables.list_tables"),
        ("/api/v1/tables/t1/formats", "cq.data.entrypoints.api.tables.list_formats"),
        ("/api/v1/tables/t1/symbols", "cq.data.entrypoints.api.tables.list_symbols"),
        ("/api/v1/tables/t1/time_range", "cq.data.entrypoints.api.tables.get_time_range"),
        ("/api/v1/tables/t1/schema", "cq.data.entrypoints.api.tables.get_schema"),
        ("/api/v1/tables/t1/row_count", "cq.data.entrypoints.api.tables.get_row_count"),
        ("/api/v1/tables/t1/boards", "cq.data.entrypoints.api.tables.read"),
    ]:
        with patch(target, side_effect=RuntimeError("boom")):
            err_res = client.get(path)
            assert err_res.status_code == 500


def test_system_filesystem_tdx_logs_and_spa_edge_cases(tmp_path):
    """补全 /filesystem/list 文件/不存在路径、/tdx/check 异常、/logs file 400 及 SPAStaticFiles 分支。"""
    import asyncio
    from starlette.exceptions import HTTPException as StarletteHTTPException
    from cq.data.entrypoints.rest_api import SPAStaticFiles

    # 1. filesystem/list: 不存在路径 & 单文件
    res_missing = client.get("/api/v1/filesystem/list", params={"path": str(tmp_path / "nope")})
    assert res_missing.status_code == 200
    assert res_missing.json()["exists"] is False

    sample_file = tmp_path / "demo.txt"
    sample_file.write_text("hello", encoding="utf-8")
    res_file = client.get("/api/v1/filesystem/list", params={"path": str(sample_file)})
    assert res_file.status_code == 200
    assert res_file.json()["is_dir"] is False
    assert res_file.json()["total"] == 1

    # 2. tdx/check 异常分支
    with patch("cq.data.entrypoints.api.system.discover_tdx_symbols_from_local", side_effect=RuntimeError("io err")):
        res_tdx_err = client.get("/api/v1/tdx/check", params={"vipdoc_dir": str(tmp_path)})
        assert res_tdx_err.status_code == 500

    # 3. /logs source=file ValueError -> 400
    with patch("cq.data.entrypoints.api.logs.read_log_file", side_effect=ValueError("bad log arg")):
        res_log_err = client.get("/api/v1/logs", params={"source": "file", "service": "server"})
        assert res_log_err.status_code == 400

    # 4. SPAStaticFiles: /api/* 404 保持 404, 非 /api/* 回退 index.html
    (tmp_path / "index.html").write_text("<html></html>", encoding="utf-8")
    spa = SPAStaticFiles(directory=tmp_path, html=True)
    scope = {"type": "http", "method": "GET", "headers": []}
    with pytest.raises(StarletteHTTPException) as exc_info:
        asyncio.run(spa.get_response("api/v1/unknown", scope))
    assert exc_info.value.status_code == 404

    fallback_resp = asyncio.run(spa.get_response("dashboard/overview", scope))
    assert fallback_resp.status_code == 200


def test_rest_api_logs_stream_endpoint():
    """测试 GET /api/v1/logs/stream SSE 端点参数及防缓冲 Header 规范"""
    with patch("cq.data.entrypoints.api.logs.StreamingResponse") as mock_stream:
        mock_stream.return_value = {"status": "ok"}
        response = client.get("/api/v1/logs/stream")
        assert response.status_code == 200
        assert mock_stream.called
        _, kwargs = mock_stream.call_args
        assert kwargs.get("media_type") == "text/event-stream"
        assert kwargs.get("headers", {}).get("Content-Encoding") == "identity"
        assert kwargs.get("headers", {}).get("Cache-Control") == "no-cache"
        assert kwargs.get("headers", {}).get("X-Accel-Buffering") == "no"


def test_tables_boards_and_error_branches():
    """补全 /tables/{table_id}/boards 过滤分页、空表分支及元数据路由异常分支。"""
    boards_df = pl.DataFrame(
        {
            "board_code": ["BK0001", "BK0001", "BK0002"],
            "board_name": ["低空经济", "低空经济", "人工智能"],
            "symbol": ["sh.600000", "sz.000001", "sh.600036"],
        }
    )
    with patch("cq.data.entrypoints.api.tables.read", return_value=boards_df):
        res = client.get("/api/v1/tables/ashare.concept.eastmoney/boards", params={"query": "低空", "page": 1, "page_size": 10})
        assert res.status_code == 200
        body = res.json()
        assert body["total"] == 1
        assert body["boards"][0]["board_code"] == "BK0001"
        assert body["boards"][0]["stock_count"] == 2

    empty_df = pl.DataFrame({"symbol": ["sh.600000"]})
    with patch("cq.data.entrypoints.api.tables.read", return_value=empty_df):
        res_empty = client.get("/api/v1/tables/ashare.concept.eastmoney/boards")
        assert res_empty.status_code == 200
        assert res_empty.json()["boards"] == []

    # 元数据各路由异常分支 -> 500
    for path, target in [
        ("/api/v1/tables", "cq.data.entrypoints.api.tables.list_tables"),
        ("/api/v1/sources", "cq.data.entrypoints.api.tables.list_sources"),
        ("/api/v1/tables/detailed", "cq.data.entrypoints.api.tables.list_tables"),
        ("/api/v1/tables/t1/formats", "cq.data.entrypoints.api.tables.list_formats"),
        ("/api/v1/tables/t1/symbols", "cq.data.entrypoints.api.tables.list_symbols"),
        ("/api/v1/tables/t1/time_range", "cq.data.entrypoints.api.tables.get_time_range"),
        ("/api/v1/tables/t1/schema", "cq.data.entrypoints.api.tables.get_schema"),
        ("/api/v1/tables/t1/row_count", "cq.data.entrypoints.api.tables.get_row_count"),
        ("/api/v1/tables/t1/boards", "cq.data.entrypoints.api.tables.read"),
    ]:
        with patch(target, side_effect=RuntimeError("boom")):
            err_res = client.get(path)
            assert err_res.status_code == 500


def test_system_filesystem_tdx_logs_and_spa_edge_cases(tmp_path):
    """补全 /filesystem/list 文件/不存在路径、/tdx/check 异常、/logs file 400 及 SPAStaticFiles 分支。"""
    import asyncio
    from starlette.exceptions import HTTPException as StarletteHTTPException
    from cq.data.entrypoints.rest_api import SPAStaticFiles

    # 1. filesystem/list: 不存在路径 & 单文件
    res_missing = client.get("/api/v1/filesystem/list", params={"path": str(tmp_path / "nope")})
    assert res_missing.status_code == 200
    assert res_missing.json()["exists"] is False

    sample_file = tmp_path / "demo.txt"
    sample_file.write_text("hello", encoding="utf-8")
    res_file = client.get("/api/v1/filesystem/list", params={"path": str(sample_file)})
    assert res_file.status_code == 200
    assert res_file.json()["is_dir"] is False
    assert res_file.json()["total"] == 1

    # 2. tdx/check 异常分支
    with patch("cq.data.entrypoints.api.system.discover_tdx_symbols_from_local", side_effect=RuntimeError("io err")):
        res_tdx_err = client.get("/api/v1/tdx/check", params={"vipdoc_dir": str(tmp_path)})
        assert res_tdx_err.status_code == 500

    # 3. /logs source=file ValueError -> 400
    with patch("cq.data.entrypoints.api.logs.read_log_file", side_effect=ValueError("bad log arg")):
        res_log_err = client.get("/api/v1/logs", params={"source": "file", "service": "server"})
        assert res_log_err.status_code == 400

    # 4. SPAStaticFiles: /api/* 404 保持 404, 非 /api/* 回退 index.html
    (tmp_path / "index.html").write_text("<html></html>", encoding="utf-8")
    spa = SPAStaticFiles(directory=tmp_path, html=True)
    scope = {"type": "http", "method": "GET", "headers": []}
    with pytest.raises(StarletteHTTPException) as exc_info:
        asyncio.run(spa.get_response("api/v1/unknown", scope))
    assert exc_info.value.status_code == 404

    fallback_resp = asyncio.run(spa.get_response("dashboard/overview", scope))
    assert fallback_resp.status_code == 200
