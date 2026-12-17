"""QMT Offline 端到端集成测试：本地真实 HTTP Mock Gateway + SyncManager 四阶段落盘闭环 + 后复权契约校验。"""

from __future__ import annotations

import copy
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List
from urllib.parse import unquote, urlparse

import polars as pl

import cq.data as cqdata
from cq.data.config import settings
from cq.data.provider.provider_manager import ProviderManager
from cq.data.service.adjuster import DataAdjuster
from cq.data.service.sync_manager import SyncManager


_VALID_TOKEN = "test-qmt-quote-token"


class _MockGatewayState:
    def __init__(self) -> None:
        self.download_calls: List[Dict[str, Any]] = []
        self.market_calls: List[Dict[str, Any]] = []
        self.clear_cache_calls: List[Dict[str, Any]] = []


def _start_mock_qmt_gateway() -> tuple[ThreadingHTTPServer, threading.Thread, str, _MockGatewayState]:
    state = _MockGatewayState()

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

        def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _check_auth(self) -> bool:
            if self.headers.get("Authorization") != f"Bearer {_VALID_TOKEN}":
                self._send_json(401, {"detail": "invalid bearer token"})
                return False
            return True

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._send_json(200, {"status": "ok"})
                return
            if not self._check_auth():
                return
            if parsed.path == "/v1/quote/sectors":
                self._send_json(
                    200,
                    {
                        "sectors": {
                            "我的/自选": "自选",
                            "沪深板块/沪深京A股": "沪深京A股",
                            "指数板块/申万一级行业板块/SW1银行": "SW1银行",
                        }
                    },
                )
                return
            if parsed.path.startswith("/v1/quote/sectors/") and parsed.path.endswith("/stocks"):
                sector_name = unquote(parsed.path[len("/v1/quote/sectors/") : -len("/stocks")])
                if sector_name in ("沪深京A股", "SW1银行"):
                    self._send_json(200, {"symbols": ["sh.600000", "sz.000001"]})
                    return
                self._send_json(200, {"symbols": []})
                return
            self._send_json(404, {"detail": f"unknown path {parsed.path}"})

        def do_POST(self) -> None:  # noqa: N802
            if not self._check_auth():
                return
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
            parsed = urlparse(self.path)

            if parsed.path == "/v1/quote/download-history":
                state.download_calls.append(body)
                self._send_json(200, {"symbol": body.get("symbol"), "period": body.get("period"), "done": True})
                return

            if parsed.path == "/v1/quote/clear-cache":
                state.clear_cache_calls.append(body)
                syms = body.get("symbols") or []
                self._send_json(
                    200,
                    {
                        "period": body.get("period"),
                        "deleted_files": len(syms),
                        "deleted_symbols": list(syms),
                        "missing_symbols": [],
                        "locked_symbols": [],
                    },
                )
                return

            if parsed.path == "/v1/quote/market-data":
                state.market_calls.append(body)
                period = body.get("period")
                sym = body["symbols"][0]
                if period == "1d":
                    self._send_json(
                        200,
                        {
                            "period": "1d",
                            "data": {
                                sym: {
                                    "time": [1796832000000, 1796918400000],  # 2026-12-10, 2026-12-11 00:00+08
                                    "open": [10.0, 10.2],
                                    "high": [10.5, 10.6],
                                    "low": [9.9, 10.1],
                                    "close": [10.2, 10.5],
                                    "volume": [1000, 2000],
                                    "amount": [1020000.0, 2100000.0],
                                    "preClose": [9.95, 10.2],
                                    "suspendFlag": [0, 0],
                                }
                            },
                        },
                    )
                    return
                if period == "1m":
                    self._send_json(
                        200,
                        {
                            "period": "1m",
                            "data": {
                                sym: {
                                    "time": [1797211800000, 1797211860000],  # 2026-12-14 09:30, 09:31+08
                                    "open": [10.31, 10.32],
                                    "high": [10.33, 10.34],
                                    "low": [10.30, 10.31],
                                    "close": [10.32, 10.33],
                                    "volume": [500, 600],
                                    "amount": [516000.0, 619800.0],
                                    "preClose": [10.38, 10.38],
                                    "suspendFlag": [0, 0],
                                }
                            },
                        },
                    )
                    return
                if period == "tick":
                    self._send_json(
                        200,
                        {
                            "period": "tick",
                            "data": {
                                sym: {
                                    "time": [1797211803000],  # 2026-12-14 09:30:03+08
                                    "lastPrice": [10.32],
                                    "open": [10.31],
                                    "high": [10.33],
                                    "low": [10.30],
                                    "lastClose": [10.38],
                                    "volume": [100],
                                    "amount": [103200.0],
                                    "bidPrice": [[10.31, 10.30, 10.29, 10.28, 10.27]],
                                    "bidVol": [[10, 20, 30, 40, 50]],
                                    "askPrice": [[10.32, 10.33, 10.34, 10.35, 10.36]],
                                    "askVol": [[11, 21, 31, 41, 51]],
                                    "transactionNum": [5],
                                    "stockStatus": [0],
                                    "openInt": [13],
                                }
                            },
                        },
                    )
                    return
                self._send_json(200, {"period": period, "data": {}})
                return

            self._send_json(404, {"detail": f"unknown path {parsed.path}"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://127.0.0.1:{port}", state


def test_qmt_offline_sync_end_to_end(tmp_path):
    """验证顶层 providers.qmt 配置 -> SyncManager 同步 1d / 1m / sector -> cq.data.read() 回读与 preclose 后复权闭环。"""
    orig_raw = copy.deepcopy(settings._raw)
    orig_app = copy.deepcopy(settings._app)

    server, thread, base_url, state = _start_mock_qmt_gateway()
    try:
        cfg_path = tmp_path / "cqdata.yaml"
        cfg_path.write_text(
            f"""
root: "{tmp_path.as_posix()}"
mounts:
  - "data/offline"
providers:
  qmt:
    url: "{base_url}"
    token: "{_VALID_TOKEN}"
    timeout: 10.0
offline:
  storage:
    dir: "data/offline"
""",
            encoding="utf-8",
        )
        settings.configure(config_path=str(cfg_path))
        sync_mgr = SyncManager()

        # 1) 同步 ashare.kline.1d.raw.qmt（端到端自动发现全量标的 sh.600000 / sz.000001）
        sync_mgr.sync(
            table_ids=["ashare.kline.1d.raw.qmt"],
            start_date="2026-12-10",
            end_date="2026-12-11",
            formats=["parquet"],
        )
        df_1d = cqdata.read("ashare.kline.1d.raw.qmt", symbols=["sh.600000"])
        assert df_1d.height == 2
        assert df_1d["datetime"].to_list() == [
            "2026-12-10T15:00:00.000+08:00",
            "2026-12-11T15:00:00.000+08:00",
        ]
        assert df_1d["volume"].to_list() == [100000.0, 200000.0]
        assert df_1d["preclose"].to_list() == [9.95, 10.2]
        assert state.market_calls[-1]["fill_data"] is False
        # 2 只标的均先触发 download-history，并在批次落盘后触发 1 次 clear-cache
        dl_1d = [c for c in state.download_calls if c["period"] == "1d"]
        assert len(dl_1d) == 2
        assert {c["symbol"] for c in dl_1d} == {"sh.600000", "sz.000001"}
        clr_1d = [c for c in state.clear_cache_calls if c["period"] == "1d"]
        assert len(clr_1d) == 1
        assert clr_1d[0] == {
            "symbols": ["sh.600000", "sz.000001"],
            "period": "1d",
            "start_time": "",
            "end_time": "",
        }

        # 验证 preclose 严格参与 DataAdjuster 动态后复权
        factors = pl.DataFrame(
            {
                "symbol": ["sh.600000"],
                "timestamp": [1796832000000 + 15 * 3600 * 1000],
                "back_adj_factor": [2.0],
            }
        )
        adj_df = DataAdjuster.adjust_lazy(
            df_1d.lazy(), factors.lazy(), tz="Asia/Shanghai"
        ).collect()
        assert adj_df["close"].to_list() == [20.4, 21.0]
        assert adj_df["preclose"].to_list() == [19.9, 20.4]

        # 2) 同步 ashare.kline.1m.raw.qmt
        sync_mgr.sync(
            table_ids=["ashare.kline.1m.raw.qmt"],
            start_date="2026-12-14",
            end_date="2026-12-14",
            formats=["parquet"],
        )
        df_1m = cqdata.read("ashare.kline.1m.raw.qmt", symbols=["sh.600000"])
        assert df_1m.height == 2
        assert df_1m["datetime"].to_list() == [
            "2026-12-14T09:30:00.000+08:00",
            "2026-12-14T09:31:00.000+08:00",
        ]
        assert df_1m["volume"].to_list() == [50000.0, 60000.0]
        dl_1m = [c for c in state.download_calls if c["period"] == "1m"]
        assert len(dl_1m) == 2
        assert all(c["end_time"] == "20261214235959" for c in dl_1m)
        clr_1m = [c for c in state.clear_cache_calls if c["period"] == "1m"]
        assert len(clr_1m) == 1
        assert clr_1m[0] == {
            "symbols": ["sh.600000", "sz.000001"],
            "period": "1m",
            "start_time": "",
            "end_time": "",
        }

        # 3) 同步 ashare.tick.raw.qmt (单日 tick 同步后按批清理 period="tick")
        sync_mgr.sync(
            table_ids=["ashare.tick.raw.qmt"],
            start_date="2026-12-14",
            end_date="2026-12-14",
            formats=["parquet"],
        )
        df_tick = cqdata.read("ashare.tick.raw.qmt", symbols=["sh.600000"])
        assert df_tick.height == 1
        clr_tick = [c for c in state.clear_cache_calls if c["period"] == "tick"]
        assert len(clr_tick) == 1
        assert clr_tick[0] == {
            "symbols": ["sh.600000", "sz.000001"],
            "period": "tick",
            "start_time": "",
            "end_time": "",
        }

        # 4) provider_kwargs={"download_before_read": False} 时不触发 clear-cache
        clear_count_before_no_dl = len(state.clear_cache_calls)
        sync_mgr.sync(
            table_ids=["ashare.kline.1d.raw.qmt"],
            start_date="2026-12-10",
            end_date="2026-12-11",
            formats=["parquet"],
            force_refresh=True,
            provider_kwargs={"download_before_read": False},
        )
        assert len(state.clear_cache_calls) == clear_count_before_no_dl

        # 5) 同步 ashare.sector.qmt (fields 表不触发 clear-cache)
        clear_count_before_sector = len(state.clear_cache_calls)
        sync_mgr.sync(
            table_ids=["ashare.sector.qmt"],
            formats=["parquet"],
        )
        df_sec = cqdata.read("ashare.sector.qmt")
        assert df_sec.height == 4
        assert set(df_sec["sector_name"].to_list()) == {"沪深京A股", "SW1银行"}
        assert "自选" not in set(df_sec["sector_name"].to_list())
        assert len(state.clear_cache_calls) == clear_count_before_sector
    finally:
        ProviderManager.close_all()
        settings._raw = orig_raw
        settings._app = orig_app
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
