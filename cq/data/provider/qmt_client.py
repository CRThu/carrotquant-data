"""
cq/data/provider/qmt_client.py

国金大 QMT 外部网关 (qmt-gateway) 统一 HTTP 协议客户端。
Offline 与 Living 共享此协议层 (SSOT)，零跨仓库包依赖。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import threading
import weakref
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import quote, urlsplit, urlunsplit

import websockets
from curl_cffi import requests as curl_requests
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)
from websockets.exceptions import ConnectionClosed

from cq.data.logger import get_logger
from cq.data.utils.time_utils import parse_date_to_ts, ts_to_iso

logger = get_logger(__name__)

DEFAULT_QMT_GATEWAY_URL = "http://127.0.0.1:18800"
DEFAULT_QMT_TIMEOUT_SECONDS = 30.0
DEFAULT_QMT_MAX_RETRIES = 3
DEFAULT_QMT_WS_MAX_SIZE = 16 * 1024 * 1024
# full-tick 统一分批上限：每批 ~150ms / <0.5MB，避免单次大包阻塞大 QMT 主线程或逼近 16MB 帧上限
DEFAULT_QMT_TICK_BATCH_SIZE = 1000
# clear-cache 单次标的数上限，严格对齐 qmt-gateway 的 MAX_CLEAR_CACHE_SYMBOLS
MAX_QMT_CLEAR_CACHE_SYMBOLS = 10000
# 盘前切日后触发 QMT 全市场除权缓存同步落盘的默认单股哨兵（~15ms，Offline 与 Living 共享 SSOT）
DEFAULT_QMT_DIVID_SENTINEL_SYMBOL = "sh.600000"
# Offline 长驻单例复用时的单股哨兵去重 TTL（秒）：覆盖单次全市场同步(~25s)与紧邻双表同步，同时避免跨时段/跨日缓存永不失效
DEFAULT_QMT_DIVID_REFRESH_TTL_SECONDS = 120.0

# QMT 板块树中属于个人/杂项/非公共维度的根节点，Offline 与 Living 共享过滤规则 (SSOT)
EXCLUDED_SECTOR_ROOTS = frozenset({"我的", "持仓板块", "扩展数据", "过期合约"})
QMT_ASHARE_UNIVERSE_SECTOR = "沪深京A股"
QMT_AINDEX_UNIVERSE_SECTORS: Tuple[str, ...] = ("沪深指数", "京市指数")
QMT_SECTOR_COLUMNS = ("sector_path", "sector_name", "symbol")
QMT_SECTOR_SCHEMA: Dict[str, str] = {
    "sector_path": "String",
    "sector_name": "String",
    "symbol": "String",
}

QMT_ADJ_FACTOR_COLUMNS = ("symbol", "datetime", "timestamp", "back_adj_factor")
QMT_ADJ_FACTOR_SCHEMA: Dict[str, str] = {
    "symbol": "String",
    "datetime": "String",
    "timestamp": "Int64",
    "back_adj_factor": "Float64",
}

QMT_XDXR_COLUMNS = (
    "symbol",
    "datetime",
    "timestamp",
    "interest",
    "stock_bonus",
    "stock_gift",
    "allot_num",
    "allot_price",
    "gugai",
    "dr",
)
QMT_XDXR_SCHEMA: Dict[str, str] = {
    "symbol": "String",
    "datetime": "String",
    "timestamp": "Int64",
    "interest": "Float64",
    "stock_bonus": "Float64",
    "stock_gift": "Float64",
    "allot_num": "Float64",
    "allot_price": "Float64",
    "gugai": "Float64",
    "dr": "Float64",
}

_QMT_CLOSE_SHIFT_MS = 15 * 3600 * 1000


class QmtGatewayError(RuntimeError):
    """qmt-gateway 调用异常基类。"""

    def __init__(self, message: str, *, status_code: Optional[int] = None, detail: str = "") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.detail = detail


class QmtAuthError(QmtGatewayError):
    """鉴权失败 (401/403) 或缺失 Bearer Token。"""


class QmtChannelUnavailableError(QmtGatewayError):
    """底层 QMT 物理通道未就绪或已断连 (503)。"""


class QmtTimeoutError(QmtGatewayError):
    """网关 RPC 调用超时 (504) 或本地 HTTP 请求超时。"""


class QmtTransportError(QmtGatewayError):
    """本地与网关之间的底层传输连接异常（连接重置、断连等瞬时故障）。"""


def _is_retryable_qmt_error(exc: BaseException, *, retry_on_503: bool = True) -> bool:
    """判定 QMT REST 异常是否属于瞬时可恢复故障（鉴权/4xx 参数错/客户端已关闭/JSON 畸形绝不重试）。"""
    if isinstance(exc, (QmtTimeoutError, QmtTransportError)):
        return True
    if retry_on_503 and isinstance(exc, QmtChannelUnavailableError):
        return True
    if isinstance(exc, QmtGatewayError) and exc.status_code == 502:
        return True
    return False


def _validate_max_retries(max_retries: int) -> int:
    """校验并返回合法的 max_retries 整数（>= 1）。"""
    if isinstance(max_retries, (bool, float)):
        raise ValueError(f"QMT gateway max_retries must be an integer >= 1, got {max_retries!r}")
    try:
        parsed_retries = int(max_retries)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"QMT gateway max_retries must be an integer >= 1, got {max_retries!r}"
        ) from exc
    if parsed_retries < 1:
        raise ValueError(f"QMT gateway max_retries must be an integer >= 1, got {max_retries!r}")
    return parsed_retries


def _build_retry_log_cb(method: str, path: str, max_retries: int) -> Callable[[RetryCallState], None]:
    """构造同步/异步客户端共用的重试告警回调。"""
    def _log_retry(retry_state: RetryCallState) -> None:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        wait_sec = retry_state.next_action.sleep if retry_state.next_action else 0.0
        logger.warning(
            f"[QMT] {method} {path} 瞬时失败，{wait_sec:.2f}s 后重试 "
            f"({retry_state.attempt_number}/{max_retries}): {exc}"
        )
    return _log_retry


# =========================================================================
# 无状态协议辅助函数（供同步 QmtRestClient 与异步 AsyncQmtRestClient 共享）
# =========================================================================


def _build_auth_headers(token: str, *, require_auth: bool = True) -> Dict[str, str]:
    headers = {"Accept": "application/json"}
    if require_auth:
        if not token:
            raise QmtAuthError(
                "QMT gateway token is not configured. "
                "请在 cqdata.yaml 的 providers.qmt.token 中配置 QUOTE_KEY（支持 ${QMT_GATEWAY_QUOTE_KEY}）。"
            )
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _extract_error_detail(response: Any) -> str:
    """尽力从 FastAPI/qmt-gateway 错误响应中提取可读错误信息。"""
    try:
        payload = response.json()
        if isinstance(payload, dict):
            detail = payload.get("detail") or payload.get("error") or payload.get("message")
            if detail is not None:
                return str(detail)
        return str(payload)
    except Exception:
        return str(response.text).strip()[:512]


def _parse_json_object(response: Any, method: str, path: str) -> Dict[str, Any]:
    """解析 HTTP 200 响应并强校验为 JSON Object；非 200 按状态码映射强类型异常。"""
    status = int(response.status_code)
    if status == 200:
        try:
            data = response.json()
        except Exception as exc:
            raise QmtGatewayError(
                f"QMT gateway returned invalid JSON ({method} {path}): {exc}",
                status_code=status,
            ) from exc
        if not isinstance(data, dict):
            raise QmtGatewayError(
                f"QMT gateway returned non-object JSON ({method} {path}): {type(data).__name__}",
                status_code=status,
            )
        return data

    detail = _extract_error_detail(response)
    if status in (401, 403):
        raise QmtAuthError(
            f"QMT gateway auth failed (HTTP {status}) for {method} {path}: {detail}",
            status_code=status,
            detail=detail,
        )
    if status == 503:
        raise QmtChannelUnavailableError(
            f"QMT gateway quote channel unavailable (HTTP 503) for {method} {path}: {detail}",
            status_code=status,
            detail=detail,
        )
    if status == 504:
        raise QmtTimeoutError(
            f"QMT gateway RPC timeout (HTTP 504) for {method} {path}: {detail}",
            status_code=status,
            detail=detail,
        )
    raise QmtGatewayError(
        f"QMT gateway request failed (HTTP {status}) for {method} {path}: {detail}",
        status_code=status,
        detail=detail,
    )


def _normalize_clear_cache_args(
    symbols: str | Sequence[str],
    *,
    period: str = "tick",
    start_time: str = "",
    end_time: str = "",
) -> Tuple[List[str], str, str, str]:
    """校验并保序去重 clear-cache 入参（支持单标的 str 或标的序列 Sequence[str]）。"""
    if isinstance(symbols, bytes):
        raise ValueError("symbols must be a str or non-empty sequence of str.")
    raw_items: Sequence[str] = [symbols] if isinstance(symbols, str) else symbols
    deduped: List[str] = []
    seen: Set[str] = set()
    for raw in raw_items:
        cleaned = str(raw).strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            deduped.append(cleaned)
    cleaned_period = str(period or "").strip()
    if not deduped:
        raise ValueError("symbols must be a non-empty sequence.")
    if not cleaned_period:
        raise ValueError("period must be a non-empty string.")
    return (
        deduped,
        cleaned_period,
        str(start_time or "").strip(),
        str(end_time or "").strip(),
    )


def _merge_clear_cache_responses(period: str, responses: List[Dict[str, Any]]) -> Dict[str, Any]:
    """聚合多个分块 clear-cache 响应为统一返回结构。"""
    if len(responses) == 1:
        return responses[0]
    deleted_files = 0
    deleted_symbols: List[str] = []
    missing_symbols: List[str] = []
    locked_symbols: List[str] = []
    for resp in responses:
        deleted_files += int(resp.get("deleted_files") or 0)
        deleted_symbols.extend(resp.get("deleted_symbols") or [])
        missing_symbols.extend(resp.get("missing_symbols") or [])
        locked_symbols.extend(resp.get("locked_symbols") or [])
    return {
        "period": period,
        "deleted_files": deleted_files,
        "deleted_symbols": deleted_symbols,
        "missing_symbols": missing_symbols,
        "locked_symbols": locked_symbols,
    }


def _parse_sectors_payload(resp: Dict[str, Any]) -> Dict[str, str]:
    sectors = resp.get("sectors")
    if not isinstance(sectors, dict):
        raise QmtGatewayError(f"Invalid sectors payload from QMT gateway: {type(sectors).__name__}")
    return {str(k): str(v) for k, v in sectors.items()}


def _parse_sector_stocks_payload(resp: Dict[str, Any], sector_name: str) -> List[str]:
    symbols = resp.get("symbols")
    if not isinstance(symbols, list):
        raise QmtGatewayError(
            f"Invalid sector stocks payload for '{sector_name}': {type(symbols).__name__}"
        )
    return [str(s or "").strip() for s in symbols if str(s or "").strip()]


def _parse_trading_dates_payload(resp: Dict[str, Any]) -> List[str]:
    dates = resp.get("dates")
    if not isinstance(dates, list):
        raise QmtGatewayError(f"Invalid trading dates payload: {type(dates).__name__}")
    return [str(d).strip() for d in dates if str(d).strip()]


def _parse_full_tick_payload(resp: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """校验并提取 POST /v1/quote/full-tick 的 ticks 字典（key 统一归一化为小写）。"""
    ticks = resp.get("ticks")
    if not isinstance(ticks, dict):
        raise QmtGatewayError(f"Invalid full-tick payload from QMT gateway: {type(ticks).__name__}")
    out: Dict[str, Dict[str, Any]] = {}
    for sym, tick in ticks.items():
        if isinstance(tick, dict):
            cleaned = str(sym or "").strip().lower()
            if cleaned:
                out[cleaned] = tick
    return out


def filter_public_sectors(sectors: Dict[str, str]) -> List[Tuple[str, str]]:
    """
    过滤 QMT 板块树中的个人/杂项根节点，返回按路径排序的公共 (sector_path, sector_name) 列表。
    Offline ashare.sector.qmt 与 Living ashare.sector.qmt.living 共享此 SSOT 规则。
    """
    result: List[Tuple[str, str]] = []
    for raw_path, raw_name in sectors.items():
        sector_path = str(raw_path or "").strip()
        sector_name = str(raw_name or "").strip()
        if not sector_path or not sector_name:
            continue
        root = sector_path.split("/", 1)[0]
        if root in EXCLUDED_SECTOR_ROOTS:
            continue
        result.append((sector_path, sector_name))
    result.sort(key=lambda item: item[0])
    return result


def http_to_ws_url(base_url: str, ws_path: str = "/v1/ws") -> str:
    """将 HTTP/HTTPS 网关地址映射为 WebSocket 端点地址（默认挂载 /v1/ws）。"""
    cleaned = str(base_url or "").strip().rstrip("/")
    if not cleaned:
        raise ValueError("QMT gateway url must be a non-empty string.")
    parsed = urlsplit(cleaned)
    scheme = parsed.scheme.lower()
    if scheme == "http":
        ws_scheme = "ws"
    elif scheme == "https":
        ws_scheme = "wss"
    elif scheme in ("ws", "wss"):
        ws_scheme = scheme
    else:
        raise ValueError(f"Unsupported QMT gateway url scheme: {parsed.scheme!r}")
    if not parsed.netloc:
        raise ValueError(f"QMT gateway url is missing host: {base_url!r}")

    norm_ws_path = ws_path if ws_path.startswith("/") else f"/{ws_path}"
    base_path = parsed.path.rstrip("/")
    if base_path.endswith(norm_ws_path):
        full_path = base_path
    else:
        full_path = f"{base_path}{norm_ws_path}"
    return urlunsplit((ws_scheme, parsed.netloc, full_path, "", ""))


def format_qmt_compact_date(date_str: str) -> str:
    """将 YYYY-MM-DD 或 YYYYMMDD 强校验并归一化为 QMT 8 位紧凑日期（SSOT，Offline 与 Living 共享）。"""
    compact = str(date_str or "").strip().replace("-", "")
    if len(compact) != 8 or not compact.isdigit():
        raise ValueError(f"Invalid date string for QMT request: {date_str!r}")
    return compact


def extract_tick_time_ms(tick: Dict[str, Any]) -> Optional[int]:
    """提取 Tick 中的有效正整数毫秒时间戳（非法/缺失返回 None，供缓存与 Frame 转换共享）。"""
    raw = tick.get("time")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = int(raw)
        return val if val > 0 else None
    except (TypeError, ValueError):
        return None


def _tick_time_ms(tick: Dict[str, Any]) -> int:
    return extract_tick_time_ms(tick) or 0


def _parse_instrument_detail_payload(resp: Dict[str, Any], symbol: str) -> Optional[Dict[str, Any]]:
    """校验并提取 GET /v1/quote/instruments/{symbol} 的 detail 字典（缺失 detail 键抛错，显式为 None 表示无合约）。"""
    if "detail" not in resp:
        raise QmtGatewayError(
            f"QMT gateway instrument detail payload for '{symbol}' missing 'detail' key"
        )
    detail = resp["detail"]
    if detail is None:
        return None
    if not isinstance(detail, dict):
        raise QmtGatewayError(
            f"Invalid instrument detail payload for '{symbol}': {type(detail).__name__}"
        )
    return detail


def _parse_divid_factors_payload(resp: Dict[str, Any], symbol: str) -> Any:
    """校验并返回 GET /v1/quote/instruments/{symbol}/divid-factors 中的 factors 载荷。"""
    if "factors" not in resp:
        raise QmtGatewayError(
            f"QMT gateway divid-factors payload for {symbol!r} missing 'factors' key"
        )
    factors = resp.get("factors")
    if factors is None:
        return {}
    if not isinstance(factors, dict):
        raise QmtGatewayError(
            f"QMT gateway divid-factors payload for {symbol!r} invalid: "
            f"expected dict or null, got {type(factors).__name__}"
        )
    return factors


def _safe_float_value(raw: Any, default: float = 0.0) -> float:
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = float(raw)
        return val if math.isfinite(val) else default
    except (TypeError, ValueError):
        return default


def _parse_divid_date_key(raw_key: Any, row_time: Any, tz: str) -> Tuple[int, str]:
    """将 QMT 除权事件键（YYYYMMDD / YYYY-MM-DD / 毫秒时间戳）解析为收盘对齐 (timestamp, datetime)。"""
    # 优先解析字符串日期键（如 "20240718" 或 "2024-07-18"）
    key_str = str(raw_key or "").strip()
    compact = key_str.replace("-", "")
    if len(compact) == 8 and compact.isdigit():
        iso_date = f"{compact[:4]}-{compact[4:6]}-{compact[6:8]}"
        ts_ms = parse_date_to_ts(iso_date, source_tz=tz) + _QMT_CLOSE_SHIFT_MS
        return ts_ms, ts_to_iso(ts_ms, display_tz=tz)

    # 其次解析毫秒时间戳（来自 row["time"] 或数值型 index）
    candidate = row_time if row_time is not None else raw_key
    if candidate is not None and not isinstance(candidate, bool):
        try:
            ts_raw = int(candidate)
            if ts_raw > 0:
                iso_date = ts_to_iso(ts_raw, display_tz=tz)[:10]
                ts_ms = parse_date_to_ts(iso_date, source_tz=tz) + _QMT_CLOSE_SHIFT_MS
                return ts_ms, ts_to_iso(ts_ms, display_tz=tz)
        except (TypeError, ValueError):
            pass

    raise ValueError(f"Invalid QMT divid-factor date/timestamp key: key={raw_key!r}, time={row_time!r}")


_QMT_DIVID_LIST_KEYS = (
    "interest",
    "stockBonus",
    "stockGift",
    "allotNum",
    "allotPrice",
    "gugai",
    "dr",
)


def _iter_divid_factor_entries(factors: Dict[str, Any]) -> List[Tuple[Any, Dict[str, Any]]]:
    """兼容大 QMT 原生 7 元素列表 ({ts_ms: [interest, ..., dr]})、dict-of-dicts 与 DataFrame 序列化载荷。"""
    if not factors:
        return []
    if (
        isinstance(factors.get("columns"), list)
        and isinstance(factors.get("index"), list)
        and isinstance(factors.get("data"), list)
    ):
        cols = [str(c) for c in factors["columns"]]
        entries: List[Tuple[Any, Dict[str, Any]]] = []
        for idx_key, row_vals in zip(factors["index"], factors["data"]):
            if not isinstance(row_vals, list):
                raise ValueError(f"Malformed QMT divid-factor DataFrame row for key={idx_key!r}")
            entries.append((idx_key, dict(zip(cols, row_vals))))
        return entries

    entries = []
    for k, v in factors.items():
        if isinstance(v, dict):
            entries.append((k, v))
        elif isinstance(v, (list, tuple)):
            if len(v) < len(_QMT_DIVID_LIST_KEYS):
                raise ValueError(
                    f"Malformed QMT divid-factor list for key={k!r}: "
                    f"expected >= {len(_QMT_DIVID_LIST_KEYS)} items, got {len(v)}"
                )
            entries.append((k, dict(zip(_QMT_DIVID_LIST_KEYS, v))))
        else:
            raise ValueError(
                f"Malformed QMT divid-factor entry for key={k!r}: "
                f"expected list or dict, got {type(v).__name__}"
            )
    return entries


def compute_qmt_divid_rows(
    symbol: str,
    factors: Dict[str, Any],
    *,
    tz: str = "Asia/Shanghai",
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """将 QMT 单标的 get_divid_factors 原始载荷计算为 (adj_factor_rows, xdxr_rows)。

    算法契约（SSOT，Offline 与 Living 共享）：
    - 按 timestamp 升序排列并按当日键去重；
    - `back_adj_factor` 为单次除权因子 `dr` 沿时间轴累乘（`cumprod(dr)`），经实机验证
      6 位小数精确对齐 QMT `get_market_data(dividend_type="back_ratio") / none`。
    """
    norm_sym = str(symbol or "").strip()
    if not norm_sym:
        raise ValueError("symbol must be a non-empty string.")
    if not factors:
        return [], []

    by_ts: Dict[int, Dict[str, Any]] = {}
    for raw_key, item in _iter_divid_factor_entries(factors):
        ts_ms, dt_iso = _parse_divid_date_key(raw_key, item.get("time"), tz)
        by_ts[ts_ms] = {
            "symbol": norm_sym,
            "datetime": dt_iso,
            "timestamp": ts_ms,
            "interest": _safe_float_value(item.get("interest"), 0.0),
            "stock_bonus": _safe_float_value(item.get("stockBonus"), 0.0),
            "stock_gift": _safe_float_value(item.get("stockGift"), 0.0),
            "allot_num": _safe_float_value(item.get("allotNum"), 0.0),
            "allot_price": _safe_float_value(item.get("allotPrice"), 0.0),
            "gugai": _safe_float_value(item.get("gugai"), 0.0),
            "dr": _safe_float_value(item.get("dr"), 0.0),
        }

    xdxr_rows = [by_ts[ts] for ts in sorted(by_ts.keys())]
    adj_rows: List[Dict[str, Any]] = []
    cum_factor = 1.0
    for row in xdxr_rows:
        dr = row["dr"]
        if dr > 0:
            cum_factor *= dr
            adj_rows.append(
                {
                    "symbol": norm_sym,
                    "datetime": row["datetime"],
                    "timestamp": row["timestamp"],
                    "back_adj_factor": cum_factor,
                }
            )
    return adj_rows, xdxr_rows


def _ws_close_code(exc: ConnectionClosed) -> Optional[int]:
    if exc.rcvd is not None:
        return int(exc.rcvd.code)
    return None


class QmtRestClient:
    """
    qmt-gateway 同步 REST 客户端（供 Offline QmtProvider 使用）。

    并发契约：
    - 大 QMT 底层 quote 通道为单线程串行执行，本客户端内部通过 threading.Lock
      强制串行化单实例请求，避免多线程并发竞争 Session 或导致网关排队超时。
    """

    def __init__(
        self,
        url: str = DEFAULT_QMT_GATEWAY_URL,
        token: str = "",
        *,
        timeout: float = DEFAULT_QMT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_QMT_MAX_RETRIES,
        session: Optional[Any] = None,
    ) -> None:
        cleaned_url = str(url or "").strip().rstrip("/")
        if not cleaned_url:
            raise ValueError("QMT gateway url must be a non-empty string.")
        if float(timeout) <= 0:
            raise ValueError(f"QMT gateway timeout must be > 0, got {timeout!r}")
        parsed_retries = _validate_max_retries(max_retries)

        self.base_url = cleaned_url
        self._token = str(token or "").strip()
        self.timeout = float(timeout)
        self.max_retries = parsed_retries
        self._owns_session = session is None
        self._session = session if session is not None else curl_requests.Session()
        self._lock = threading.Lock()
        self._closed = False

    def _request_once(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        headers: Dict[str, str],
        req_url: str,
        req_timeout: float,
    ) -> Dict[str, Any]:
        with self._lock:
            if self._closed:
                raise QmtGatewayError("QmtRestClient is already closed.")
            try:
                resp = self._session.request(
                    method=method,
                    url=req_url,
                    params=params,
                    json=json_body,
                    headers=headers,
                    timeout=req_timeout,
                )
            except TimeoutError as exc:
                raise QmtTimeoutError(f"QMT gateway request timeout ({method} {path}): {exc}") from exc
            except Exception as exc:
                msg = str(exc)
                if "timed out" in msg.lower() or "timeout" in msg.lower():
                    raise QmtTimeoutError(f"QMT gateway request timeout ({method} {path}): {exc}") from exc
                raise QmtTransportError(f"QMT gateway transport error ({method} {path}): {exc}") from exc

        return _parse_json_object(resp, method, path)

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        require_auth: bool = True,
        timeout: Optional[float] = None,
        retry_on_503: bool = True,
    ) -> Dict[str, Any]:
        if self._closed:
            raise QmtGatewayError("QmtRestClient is already closed.")

        req_timeout = self.timeout if timeout is None else float(timeout)
        if req_timeout <= 0:
            raise ValueError(f"QMT gateway request timeout must be > 0, got {timeout!r}")

        headers = _build_auth_headers(self._token, require_auth=require_auth)
        req_url = f"{self.base_url}{path}"

        # 退避休眠置于 self._lock 外，避免单次瞬时抖动期间长时间阻塞其他串行调用
        for attempt in Retrying(
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=1, min=1, max=5),
            retry=retry_if_exception(lambda exc: _is_retryable_qmt_error(exc, retry_on_503=retry_on_503)),
            before_sleep=_build_retry_log_cb(method, path, self.max_retries),
            reraise=True,
        ):
            with attempt:
                return self._request_once(
                    method,
                    path,
                    params=params,
                    json_body=json_body,
                    headers=headers,
                    req_url=req_url,
                    req_timeout=req_timeout,
                )
        raise QmtGatewayError(f"QMT gateway request exhausted retries ({method} {path}).")

    def health(self) -> Dict[str, Any]:
        """存活探针（免鉴权）。"""
        return self._request("GET", "/health", require_auth=False)

    def status(self) -> Dict[str, Any]:
        """查询网关双通道状态机与 WS 概览。"""
        return self._request("GET", "/v1/status")

    def get_full_tick(self, symbols: Sequence[str]) -> Dict[str, Any]:
        """拉取指定标的列表的最新全推 Tick 快照。"""
        sym_list = [str(s).strip() for s in symbols if str(s).strip()]
        if not sym_list:
            raise ValueError("symbols must be a non-empty sequence.")
        return self._request("POST", "/v1/quote/full-tick", json_body={"symbols": sym_list})

    def download_history_data(
        self,
        symbol: str,
        *,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """触发大 QMT 单股历史 K 线本地缓存下载。"""
        cleaned_sym = str(symbol or "").strip()
        cleaned_period = str(period or "").strip()
        if not cleaned_sym:
            raise ValueError("symbol must be a non-empty string.")
        if not cleaned_period:
            raise ValueError("period must be a non-empty string.")
        payload = {
            "symbol": cleaned_sym,
            "period": cleaned_period,
            "start_time": str(start_time or "").strip(),
            "end_time": str(end_time or "").strip(),
        }
        return self._request(
            "POST",
            "/v1/quote/download-history",
            json_body=payload,
            timeout=timeout,
        )

    def clear_cache(
        self,
        symbols: str | Sequence[str],
        *,
        period: str = "tick",
        start_time: str = "",
        end_time: str = "",
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """清理大 QMT 本地历史行情磁盘缓存（POST /v1/quote/clear-cache，自动保序去重与 10000 标的分块）。"""
        deduped, cleaned_period, cleaned_start, cleaned_end = _normalize_clear_cache_args(
            symbols,
            period=period,
            start_time=start_time,
            end_time=end_time,
        )
        responses: List[Dict[str, Any]] = []
        for idx in range(0, len(deduped), MAX_QMT_CLEAR_CACHE_SYMBOLS):
            chunk = deduped[idx : idx + MAX_QMT_CLEAR_CACHE_SYMBOLS]
            payload = {
                "symbols": chunk,
                "period": cleaned_period,
                "start_time": cleaned_start,
                "end_time": cleaned_end,
            }
            # 网关 503 在 clear-cache 上代表未配置 QMT_GATEWAY_DATADIR，属静态配置缺失，不重试
            responses.append(
                self._request(
                    "POST",
                    "/v1/quote/clear-cache",
                    json_body=payload,
                    timeout=timeout,
                    retry_on_503=False,
                )
            )
        return _merge_clear_cache_responses(cleaned_period, responses)

    def get_market_data(
        self,
        symbols: Sequence[str],
        *,
        period: str = "1d",
        fields: Optional[Sequence[str]] = None,
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
        subscribe: bool = False,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """从大 QMT 本地缓存读取多周期 K 线数据（默认 fill_data=False 杜绝假停牌填充）。"""
        sym_list = [str(s).strip() for s in symbols if str(s).strip()]
        if not sym_list:
            raise ValueError("symbols must be a non-empty sequence.")
        payload = {
            "symbols": sym_list,
            "period": str(period).strip(),
            "fields": list(fields) if fields else [],
            "start_time": str(start_time or "").strip(),
            "end_time": str(end_time or "").strip(),
            "count": int(count),
            "dividend_type": str(dividend_type).strip(),
            "fill_data": bool(fill_data),
            "subscribe": bool(subscribe),
        }
        return self._request(
            "POST",
            "/v1/quote/market-data",
            json_body=payload,
            timeout=timeout,
        )

    def get_sector_list(self, parent: str = "") -> Dict[str, str]:
        """获取 QMT 递归展平板块字典：{sector_path: sector_name}。"""
        params = {"parent": parent} if parent else None
        resp = self._request("GET", "/v1/quote/sectors", params=params)
        return _parse_sectors_payload(resp)

    def get_stock_list_in_sector(self, sector_name: str, *, real_timetag: int = -1) -> List[str]:
        """获取指定板块（叶子名）下的标准标的代码列表。"""
        cleaned = str(sector_name or "").strip()
        if not cleaned:
            raise ValueError("sector_name must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        params = {"real_timetag": int(real_timetag)} if real_timetag != -1 else None
        resp = self._request("GET", f"/v1/quote/sectors/{encoded}/stocks", params=params)
        return _parse_sector_stocks_payload(resp, cleaned)

    def get_trading_dates(
        self,
        *,
        market: str = "SH",
        start_date: str = "",
        end_date: str = "",
        count: int = -1,
        period: str = "1d",
    ) -> List[str]:
        """获取交易所历史交易日列表（YYYYMMDD 字符串，截至今日、不含未来日期）。"""
        params: Dict[str, Any] = {
            "market": str(market).strip(),
            "count": int(count),
            "period": str(period).strip(),
        }
        if start_date:
            params["start_date"] = str(start_date).strip()
        if end_date:
            params["end_date"] = str(end_date).strip()
        resp = self._request("GET", "/v1/quote/trading-dates", params=params)
        return _parse_trading_dates_payload(resp)

    def get_instrument_detail(self, symbol: str) -> Optional[Dict[str, Any]]:
        """获取单标的合约静态/缓变基础详情（GET /v1/quote/instruments/{symbol}）。"""
        cleaned = str(symbol or "").strip()
        if not cleaned:
            raise ValueError("symbol must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        resp = self._request("GET", f"/v1/quote/instruments/{encoded}")
        return _parse_instrument_detail_payload(resp, cleaned)

    def get_divid_factors(self, symbol: str, *, date: str = "") -> Dict[str, Any]:
        """获取单标的全历史除权除息原始因子字典（GET /v1/quote/instruments/{symbol}/divid-factors）。"""
        cleaned = str(symbol or "").strip()
        if not cleaned:
            raise ValueError("symbol must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        params = {"date": str(date).strip()} if str(date or "").strip() else None
        resp = self._request("GET", f"/v1/quote/instruments/{encoded}/divid-factors", params=params)
        return _parse_divid_factors_payload(resp, cleaned)

    def close(self) -> None:
        """安全释放内部自建的 HTTP Session。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._owns_session and hasattr(self._session, "close"):
                self._session.close()

    def __enter__(self) -> "QmtRestClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


class AsyncQmtRestClient:
    """
    qmt-gateway 异步 REST 客户端（供 Living 快照、盘后日线与板块维度表共享）。
    复用与同步客户端一致的无状态鉴权、响应校验与错误映射契约 (SSOT)。
    """

    def __init__(
        self,
        url: str = DEFAULT_QMT_GATEWAY_URL,
        token: str = "",
        *,
        timeout: float = DEFAULT_QMT_TIMEOUT_SECONDS,
        max_retries: int = 1,
        session: Optional[Any] = None,
    ) -> None:
        cleaned_url = str(url or "").strip().rstrip("/")
        if not cleaned_url:
            raise ValueError("QMT gateway url must be a non-empty string.")
        if float(timeout) <= 0:
            raise ValueError(f"QMT gateway timeout must be > 0, got {timeout!r}")
        parsed_retries = _validate_max_retries(max_retries)

        self.base_url = cleaned_url
        self._token = str(token or "").strip()
        self.timeout = float(timeout)
        self.max_retries = parsed_retries
        self._owns_session = session is None
        self._session: Optional[Any] = session
        self._closed = False

    async def open(self) -> None:
        """初始化异步 HTTP 会话（幂等）。"""
        if self._closed:
            raise QmtGatewayError("AsyncQmtRestClient is already closed.")
        if self._session is None:
            self._session = curl_requests.AsyncSession()

    async def _ensure_session(self) -> Any:
        if self._closed:
            raise QmtGatewayError("AsyncQmtRestClient is already closed.")
        if self._session is None:
            self._session = curl_requests.AsyncSession()
        return self._session

    async def _request_once(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        headers: Dict[str, str],
        req_url: str,
        req_timeout: float,
    ) -> Dict[str, Any]:
        session = await self._ensure_session()
        try:
            resp = await session.request(
                method=method,
                url=req_url,
                params=params,
                json=json_body,
                headers=headers,
                timeout=req_timeout,
            )
        except TimeoutError as exc:
            raise QmtTimeoutError(f"QMT gateway request timeout ({method} {path}): {exc}") from exc
        except Exception as exc:
            msg = str(exc)
            if "timed out" in msg.lower() or "timeout" in msg.lower():
                raise QmtTimeoutError(f"QMT gateway request timeout ({method} {path}): {exc}") from exc
            raise QmtTransportError(f"QMT gateway transport error ({method} {path}): {exc}") from exc

        return _parse_json_object(resp, method, path)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        require_auth: bool = True,
        timeout: Optional[float] = None,
        retry_on_503: bool = True,
    ) -> Dict[str, Any]:
        if self._closed:
            raise QmtGatewayError("AsyncQmtRestClient is already closed.")

        req_timeout = self.timeout if timeout is None else float(timeout)
        if req_timeout <= 0:
            raise ValueError(f"QMT gateway request timeout must be > 0, got {timeout!r}")

        headers = _build_auth_headers(self._token, require_auth=require_auth)
        req_url = f"{self.base_url}{path}"

        if self.max_retries <= 1:
            return await self._request_once(
                method,
                path,
                params=params,
                json_body=json_body,
                headers=headers,
                req_url=req_url,
                req_timeout=req_timeout,
            )

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=1, min=1, max=5),
            retry=retry_if_exception(lambda exc: _is_retryable_qmt_error(exc, retry_on_503=retry_on_503)),
            before_sleep=_build_retry_log_cb(method, path, self.max_retries),
            reraise=True,
        ):
            with attempt:
                return await self._request_once(
                    method,
                    path,
                    params=params,
                    json_body=json_body,
                    headers=headers,
                    req_url=req_url,
                    req_timeout=req_timeout,
                )
        raise QmtGatewayError(f"QMT gateway request exhausted retries ({method} {path}).")

    async def health(self) -> Dict[str, Any]:
        """存活探针（免鉴权）。"""
        return await self._request("GET", "/health", require_auth=False)

    async def status(self) -> Dict[str, Any]:
        """查询网关双通道状态机与 WS 概览。"""
        return await self._request("GET", "/v1/status")

    async def get_full_tick(self, symbols: Sequence[str]) -> Dict[str, Any]:
        """拉取指定标的列表的最新全推 Tick 快照。"""
        sym_list = [str(s).strip() for s in symbols if str(s).strip()]
        if not sym_list:
            raise ValueError("symbols must be a non-empty sequence.")
        return await self._request("POST", "/v1/quote/full-tick", json_body={"symbols": sym_list})

    async def get_sector_list(self, parent: str = "") -> Dict[str, str]:
        """获取 QMT 递归展平板块字典：{sector_path: sector_name}。"""
        params = {"parent": parent} if parent else None
        resp = await self._request("GET", "/v1/quote/sectors", params=params)
        return _parse_sectors_payload(resp)

    async def get_stock_list_in_sector(self, sector_name: str, *, real_timetag: int = -1) -> List[str]:
        """获取指定板块（叶子名）下的标准标的代码列表。"""
        cleaned = str(sector_name or "").strip()
        if not cleaned:
            raise ValueError("sector_name must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        params = {"real_timetag": int(real_timetag)} if real_timetag != -1 else None
        resp = await self._request("GET", f"/v1/quote/sectors/{encoded}/stocks", params=params)
        return _parse_sector_stocks_payload(resp, cleaned)

    async def download_history_data(
        self,
        symbol: str,
        *,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """异步触发大 QMT 单股历史 K 线本地缓存下载（盘前切日后亦用于哨兵预热全市场除权缓存）。"""
        cleaned_sym = str(symbol or "").strip()
        cleaned_period = str(period or "").strip()
        if not cleaned_sym:
            raise ValueError("symbol must be a non-empty string.")
        if not cleaned_period:
            raise ValueError("period must be a non-empty string.")
        payload = {
            "symbol": cleaned_sym,
            "period": cleaned_period,
            "start_time": str(start_time or "").strip(),
            "end_time": str(end_time or "").strip(),
        }
        return await self._request(
            "POST",
            "/v1/quote/download-history",
            json_body=payload,
            timeout=timeout,
        )

    async def clear_cache(
        self,
        symbols: str | Sequence[str],
        *,
        period: str = "tick",
        start_time: str = "",
        end_time: str = "",
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """异步清理大 QMT 本地历史行情磁盘缓存（POST /v1/quote/clear-cache，自动保序去重与 10000 标的分块）。"""
        deduped, cleaned_period, cleaned_start, cleaned_end = _normalize_clear_cache_args(
            symbols,
            period=period,
            start_time=start_time,
            end_time=end_time,
        )
        responses: List[Dict[str, Any]] = []
        for idx in range(0, len(deduped), MAX_QMT_CLEAR_CACHE_SYMBOLS):
            chunk = deduped[idx : idx + MAX_QMT_CLEAR_CACHE_SYMBOLS]
            payload = {
                "symbols": chunk,
                "period": cleaned_period,
                "start_time": cleaned_start,
                "end_time": cleaned_end,
            }
            # 网关 503 在 clear-cache 上代表未配置 QMT_GATEWAY_DATADIR，属静态配置缺失，不重试
            responses.append(
                await self._request(
                    "POST",
                    "/v1/quote/clear-cache",
                    json_body=payload,
                    timeout=timeout,
                    retry_on_503=False,
                )
            )
        return _merge_clear_cache_responses(cleaned_period, responses)

    async def get_instrument_detail(self, symbol: str) -> Optional[Dict[str, Any]]:
        """异步获取单标的合约静态/缓变基础详情（GET /v1/quote/instruments/{symbol}）。"""
        cleaned = str(symbol or "").strip()
        if not cleaned:
            raise ValueError("symbol must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        resp = await self._request("GET", f"/v1/quote/instruments/{encoded}")
        return _parse_instrument_detail_payload(resp, cleaned)

    async def get_divid_factors(self, symbol: str, *, date: str = "") -> Dict[str, Any]:
        """异步获取单标的全历史除权除息原始因子字典。"""
        cleaned = str(symbol or "").strip()
        if not cleaned:
            raise ValueError("symbol must be a non-empty string.")
        encoded = quote(cleaned, safe="")
        params = {"date": str(date).strip()} if str(date or "").strip() else None
        resp = await self._request("GET", f"/v1/quote/instruments/{encoded}/divid-factors", params=params)
        return _parse_divid_factors_payload(resp, cleaned)

    async def close(self) -> None:
        """安全释放内部自建的异步 HTTP Session。"""
        if self._closed:
            return
        self._closed = True
        session = self._session
        self._session = None
        if self._owns_session and session is not None and hasattr(session, "close"):
            res = session.close()
            if inspect.isawaitable(res):
                await res

    async def __aenter__(self) -> "AsyncQmtRestClient":
        await self.open()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()


_UNHEALTHY_QUOTE_STATES = frozenset({"disconnected", "error", "stopped", "down", "unavailable"})


@dataclass(eq=False)
class QmtWsTickSubscription:
    """QmtWsTickCache 增量推送订阅句柄，按可选标的集合过滤并唤醒等待协程。"""

    symbols: Optional[frozenset[str]] = None
    pending_symbols: Set[str] = field(default_factory=set)
    state_changed: bool = False
    event: asyncio.Event = field(default_factory=asyncio.Event)


class QmtWsTickCache:
    """
    qmt-gateway WS /v1/ws 共享实时全推内存缓存。

    设计意图：
    - 订阅 `quote.tick`（全市场 3s 推送）与 `gateway.state`（quote 通道健康事件），
      在内存中维护 `{symbol: raw_tick}` 最新截面，供 `ashare.snapshot.living` 与 `aindex.snapshot.living` 无阻塞复用；
    - 建连与断线重连（含背压 Close Code 1008）后，在后台通过 REST `get_full_tick` 补齐冷门/未变动标的基线，
      且仅在不回退时间戳的前提下合入缓存，防止旧 REST 快照覆盖更新的 WS 推送帧。
    """

    def __init__(
        self,
        base_url: str = DEFAULT_QMT_GATEWAY_URL,
        token: str = "",
        *,
        timeout: float = DEFAULT_QMT_TIMEOUT_SECONDS,
        rest_client: Optional[AsyncQmtRestClient] = None,
        ws_connect: Optional[Callable[..., Any]] = None,
        reconnect_initial_delay: float = 0.5,
        reconnect_max_delay: float = 10.0,
        ping_interval: float = 20.0,
        max_size: int = DEFAULT_QMT_WS_MAX_SIZE,
        batch_size: int = DEFAULT_QMT_TICK_BATCH_SIZE,
    ) -> None:
        self.base_url = str(base_url or "").strip().rstrip("/")
        self.ws_url = http_to_ws_url(self.base_url)
        self._token = str(token or "").strip()
        self.timeout = float(timeout)
        self._owns_rest = rest_client is None
        self._rest = rest_client or AsyncQmtRestClient(
            url=self.base_url,
            token=self._token,
            timeout=self.timeout,
        )
        self._ws_connect = ws_connect or websockets.connect
        self._reconnect_initial_delay = max(0.05, float(reconnect_initial_delay))
        self._reconnect_max_delay = max(self._reconnect_initial_delay, float(reconnect_max_delay))
        self._ping_interval = max(0.2, float(ping_interval))
        self._max_size = max_size
        self._batch_size = max(1, int(batch_size))

        self._ticks: Dict[str, Dict[str, Any]] = {}
        self._tracked_symbols: set[str] = set()
        self._warmed_symbols: set[str] = set()
        self._connected: bool = False
        self._quote_channel_state: str = "unknown"
        self._last_error: Optional[str] = None
        self._last_tick_ts: int = 0
        self._reconnect_count: int = 0
        self._backpressure_1008_count: int = 0

        self._stop_event: Optional[asyncio.Event] = None
        self._ready_event: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task[None]] = None
        self._rebaseline_task: Optional[asyncio.Task[None]] = None
        self._subscriptions: Set[QmtWsTickSubscription] = set()

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def quote_channel_state(self) -> str:
        return self._quote_channel_state

    @property
    def last_error(self) -> Optional[str]:
        return self._last_error

    @property
    def last_tick_ts(self) -> int:
        return self._last_tick_ts

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def backpressure_1008_count(self) -> int:
        return self._backpressure_1008_count

    def is_healthy(self) -> bool:
        """WS 已连通且上游 quote 通道未报告断开/故障时视为健康。"""
        return self._connected and self._quote_channel_state.lower() not in _UNHEALTHY_QUOTE_STATES

    async def start(self) -> None:
        """启动后台 WS 订阅协程（幂等；缺失 Token 时立即抛出 QmtAuthError）。"""
        _build_auth_headers(self._token, require_auth=True)
        if self._task is not None and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._ready_event = asyncio.Event()
        self._task = asyncio.create_task(self._run_loop(), name=f"qmt-ws-cache:{self.ws_url}")

    async def wait_ready(self, timeout: float = 3.0) -> bool:
        """等待首次 WS 建连并完成 subscribe（超时返回 False）。"""
        if self._connected:
            return True
        if self._ready_event is None:
            return False
        try:
            await asyncio.wait_for(self._ready_event.wait(), timeout=max(0.05, float(timeout)))
            return self._connected
        except asyncio.TimeoutError:
            return False

    async def stop(self) -> None:
        """停止后台 WS 协程并释放内部 REST 客户端。"""
        if self._stop_event is not None:
            self._stop_event.set()

        # 必须先停止主循环 _task，再停止 _rebaseline_task，防止停机窗口内主循环新派发补齐任务造成泄露
        for task in (self._task, self._rebaseline_task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass
        self._task = None
        self._rebaseline_task = None
        self._connected = False
        self._notify_state_change()
        if self._owns_rest:
            await self._rest.close()

    def subscribe_updates(self, symbols: Optional[Sequence[str]] = None) -> QmtWsTickSubscription:
        """注册增量 Tick 推送订阅句柄（支持按标的集合过滤）。"""
        norm_set = (
            frozenset(str(s).strip().lower() for s in symbols if str(s).strip())
            if symbols is not None
            else None
        )
        sub = QmtWsTickSubscription(symbols=norm_set)
        self._subscriptions.add(sub)
        return sub

    def update_subscription_symbols(
        self,
        sub: QmtWsTickSubscription,
        symbols: Optional[Sequence[str]],
    ) -> None:
        """动态更新订阅句柄关心的标的集合，并同步裁剪待消费队列防止跨表串帧。"""
        sub.symbols = (
            frozenset(str(s).strip().lower() for s in symbols if str(s).strip())
            if symbols is not None
            else None
        )
        if sub.symbols is not None and sub.pending_symbols:
            sub.pending_symbols.intersection_update(sub.symbols)
            if not sub.pending_symbols and not sub.state_changed:
                sub.event.clear()

    def unsubscribe_updates(self, sub: QmtWsTickSubscription) -> None:
        """注销增量 Tick 推送订阅句柄。"""
        self._subscriptions.discard(sub)

    def _notify_tick_updates(self, updated_symbols: Sequence[str]) -> None:
        if not updated_symbols or not self._subscriptions:
            return
        updated_set = set(updated_symbols)
        for sub in list(self._subscriptions):
            matched = updated_set if sub.symbols is None else (updated_set & sub.symbols)
            if matched:
                sub.pending_symbols.update(matched)
                sub.event.set()

    def _notify_state_change(self) -> None:
        for sub in list(self._subscriptions):
            sub.state_changed = True
            sub.event.set()

    async def wait_updates(
        self,
        sub: QmtWsTickSubscription,
        *,
        timeout: Optional[float] = None,
        coalesce_seconds: float = 0.05,
    ) -> List[str]:
        """
        等待并返回自上次消费以来发生更新的标的代码列表。
        - 采用固定首帧时间窗（coalesce_seconds）聚合同一波次先后到达的交易所分包，不重置防抖避免饥饿；
        - 当连接断开或上游通道不健康时立即唤醒并抛出 QmtChannelUnavailableError。
        """
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else (loop.time() + max(0.0, float(timeout)))

        while True:
            if not self.is_healthy():
                sub.pending_symbols.clear()
                sub.state_changed = False
                sub.event.clear()
                raise QmtChannelUnavailableError(
                    self._last_error or "QMT WS tick cache is disconnected or unhealthy"
                )
            if sub.pending_symbols:
                break

            sub.event.clear()

            if deadline is None:
                await sub.event.wait()
            else:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return []
                try:
                    await asyncio.wait_for(sub.event.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    return []

            if sub.state_changed:
                sub.state_changed = False
                if not self.is_healthy():
                    sub.pending_symbols.clear()
                    sub.event.clear()
                    raise QmtChannelUnavailableError(
                        self._last_error or "QMT WS tick cache is disconnected or unhealthy"
                    )

        if coalesce_seconds > 0:
            sleep_s = coalesce_seconds
            if deadline is not None:
                sleep_s = min(sleep_s, max(0.0, deadline - loop.time()))
            if sleep_s > 0:
                await asyncio.sleep(sleep_s)
                if not self.is_healthy():
                    sub.pending_symbols.clear()
                    sub.state_changed = False
                    sub.event.clear()
                    raise QmtChannelUnavailableError(
                        self._last_error or "QMT WS tick cache is disconnected or unhealthy"
                    )

        batch = sorted(sub.pending_symbols)
        sub.pending_symbols.clear()
        sub.state_changed = False
        sub.event.clear()
        return batch

    def _merge_ticks(
        self,
        incoming: Dict[str, Dict[str, Any]],
        *,
        preserve_newer: bool = False,
        notify: bool = False,
    ) -> int:
        updated = 0
        updated_symbols: List[str] = []
        for sym, tick in incoming.items():
            if not isinstance(tick, dict):
                continue
            norm_sym = str(sym or "").strip().lower()
            if not norm_sym:
                continue
            if preserve_newer and norm_sym in self._ticks:
                if _tick_time_ms(tick) < _tick_time_ms(self._ticks[norm_sym]):
                    continue
            self._ticks[norm_sym] = tick
            ts = _tick_time_ms(tick)
            if ts > self._last_tick_ts:
                self._last_tick_ts = ts
            updated += 1
            if notify:
                updated_symbols.append(norm_sym)
        if notify and updated_symbols:
            self._notify_tick_updates(updated_symbols)
        return updated

    async def _fetch_full_tick_batched(
        self,
        symbols: Sequence[str],
        *,
        batch_size: Optional[int] = None,
        mark_warmed: bool = True,
        notify: bool = False,
    ) -> int:
        """按分批上限串行调用 REST full-tick 并以不回退时间戳合入缓存，每批前响应停机信号。"""
        step = max(1, int(self._batch_size if batch_size is None else batch_size))
        total_updated = 0
        for idx in range(0, len(symbols), step):
            if self._stop_event is not None and self._stop_event.is_set():
                break
            batch = list(symbols[idx : idx + step])
            resp = await self._rest.get_full_tick(batch)
            ticks = _parse_full_tick_payload(resp)
            if mark_warmed:
                self._warmed_symbols.update(batch)
            total_updated += self._merge_ticks(ticks, preserve_newer=True, notify=notify)
        return total_updated

    async def warm_symbols(
        self,
        symbols: Sequence[str],
        *,
        force: bool = False,
        batch_size: Optional[int] = None,
    ) -> int:
        """
        将目标标的纳入跟踪集合，并对缓存中尚未尝试预热（或 force=True 时全量）的标的按批通过 REST full-tick 补齐基线。
        已尝试过但 QMT 未返回的停牌/退市标的记入 _warmed_symbols，避免每 3s 轮询重复请求 REST。
        """
        norm = [str(s).strip().lower() for s in symbols if str(s).strip()]
        if not norm:
            return 0
        if batch_size is not None:
            self._batch_size = max(1, int(batch_size))
        self._tracked_symbols.update(norm)
        missing = norm if force else [
            s for s in norm if s not in self._ticks and s not in self._warmed_symbols
        ]
        if not missing:
            return 0
        return await self._fetch_full_tick_batched(
            missing,
            batch_size=self._batch_size,
            mark_warmed=True,
        )

    def get_ticks(self, symbols: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        """非阻塞读取指定标的的最新内存快照切片。"""
        out: Dict[str, Dict[str, Any]] = {}
        for sym in symbols:
            norm = str(sym or "").strip().lower()
            tick = self._ticks.get(norm)
            if tick is not None:
                out[norm] = tick
        return out

    def _schedule_rebaseline(self) -> None:
        """重连或通道恢复后在后台异步按批补齐冷门标的，避免阻塞 WS 接收循环或发单次大包打爆大 QMT。"""
        if not self._tracked_symbols:
            return
        if self._rebaseline_task is not None and not self._rebaseline_task.done():
            return
        symbols_snapshot = sorted(self._tracked_symbols)

        async def _do_rebaseline() -> None:
            try:
                await self._fetch_full_tick_batched(
                    symbols_snapshot,
                    batch_size=self._batch_size,
                    mark_warmed=True,
                    notify=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"[QMT:WS] 重连基线补齐失败 ({len(symbols_snapshot)} symbols): {exc}")

        self._rebaseline_task = asyncio.create_task(_do_rebaseline(), name="qmt-ws-rebaseline")

    def _handle_message(self, raw_message: Any) -> None:
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8", errors="replace")
        if not isinstance(raw_message, str):
            return
        try:
            msg = json.loads(raw_message)
        except json.JSONDecodeError:
            logger.warning(f"[QMT:WS] 收到非法 JSON 帧: {raw_message[:120]!r}")
            return
        if not isinstance(msg, dict):
            return

        msg_type = msg.get("type")
        if msg_type == "event":
            topic = msg.get("topic")
            data = msg.get("data")
            if not isinstance(data, dict):
                return
            if topic == "quote.tick":
                ticks = data.get("ticks")
                if isinstance(ticks, dict):
                    self._merge_ticks(ticks, preserve_newer=False, notify=True)
            elif topic == "gateway.state":
                if str(data.get("channel") or "").lower() == "quote":
                    new_state = str(data.get("state") or "").strip().lower()
                    reason = str(data.get("reason") or "").strip()
                    self._quote_channel_state = new_state or "unknown"
                    if new_state in _UNHEALTHY_QUOTE_STATES:
                        self._last_error = f"QMT quote channel state={new_state}" + (
                            f" ({reason})" if reason else ""
                        )
                        logger.warning(f"[QMT:WS] {self._last_error}")
                        self._notify_state_change()
                    elif new_state in ("connected", "ready", "ok", "online"):
                        self._last_error = None
                        self._schedule_rebaseline()
        elif msg_type == "error":
            detail = msg.get("message") or msg.get("detail") or msg.get("error") or str(msg)
            self._last_error = f"QMT WS server error: {detail}"
            logger.warning(f"[QMT:WS] {self._last_error}")

    async def _recv_loop(self, ws: Any, stop_event: asyncio.Event) -> None:
        ping_seq = 0
        awaiting_pong = False
        while not stop_event.is_set():
            recv_task = asyncio.create_task(ws.recv())
            stop_task = asyncio.create_task(stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {recv_task, stop_task},
                    timeout=self._ping_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except BaseException:
                for t in (recv_task, stop_task):
                    t.cancel()
                    try:
                        await t
                    except BaseException:
                        pass
                raise

            for t in pending:
                t.cancel()
                try:
                    await t
                except BaseException:
                    pass

            if stop_event.is_set():
                # 回收并发完成的 recv_task 异常，避免触发 "Task exception was never retrieved"
                if recv_task in done and not recv_task.cancelled():
                    recv_task.exception()
                return

            if recv_task in done:
                raw_msg = recv_task.result()
                awaiting_pong = False
                self._handle_message(raw_msg)
            else:
                if awaiting_pong:
                    raise TimeoutError(
                        f"QMT WS heartbeat pong timeout after {self._ping_interval:.1f}s"
                    )
                # 首个空闲周期主动发送应用层 ping，若下个周期仍无任何下行帧则判定半开死链触发重连
                ping_seq += 1
                awaiting_pong = True
                await ws.send(json.dumps({"op": "ping", "req_id": f"ping-{ping_seq}"}))

    async def _wait_backoff(self, delay: float, stop_event: asyncio.Event) -> bool:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
            return True
        except asyncio.TimeoutError:
            return False

    async def _run_loop(self) -> None:
        assert self._stop_event is not None
        assert self._ready_event is not None
        stop_event = self._stop_event
        backoff = self._reconnect_initial_delay
        has_connected_once = False

        while not stop_event.is_set():
            headers = _build_auth_headers(self._token, require_auth=True)
            try:
                async with self._ws_connect(
                    self.ws_url,
                    additional_headers={"Authorization": headers["Authorization"]},
                    open_timeout=min(self.timeout, 10.0),
                    ping_interval=None,
                    max_size=self._max_size,
                ) as ws:
                    await ws.send(
                        json.dumps({"op": "subscribe", "req_id": "sub-tick", "topic": "quote.tick"})
                    )
                    await ws.send(
                        json.dumps({"op": "subscribe", "req_id": "sub-state", "topic": "gateway.state"})
                    )
                    self._connected = True
                    # 重连成功后重置上游通道状态，避免重启前的旧 disconnected 状态永久污染 is_healthy()
                    self._quote_channel_state = "unknown"
                    self._last_error = None
                    backoff = self._reconnect_initial_delay
                    if has_connected_once:
                        self._reconnect_count += 1
                        # 仅由后台分批 _schedule_rebaseline() 补齐，不再清空 _warmed_symbols 避免前后台并发重复打 REST
                        self._schedule_rebaseline()
                    else:
                        has_connected_once = True
                        self._ready_event.set()

                    await self._recv_loop(ws, stop_event)
            except asyncio.CancelledError:
                self._connected = False
                self._notify_state_change()
                raise
            except ConnectionClosed as exc:
                self._connected = False
                code = _ws_close_code(exc)
                if code == 1008:
                    self._backpressure_1008_count += 1
                    self._last_error = "QMT WS closed with code 1008 (slow consumer backpressure)"
                    logger.warning(f"[QMT:WS] {self._last_error}，将自动重连并补齐基线")
                else:
                    self._last_error = f"QMT WS connection closed (code={code}): {exc}"
                    logger.warning(f"[QMT:WS] {self._last_error}")
                self._notify_state_change()
            except Exception as exc:
                self._connected = False
                self._last_error = f"QMT WS error: {exc}"
                logger.warning(f"[QMT:WS] 连接异常: {exc}")
                self._notify_state_change()

            if stop_event.is_set():
                break
            if await self._wait_backoff(backoff, stop_event):
                break
            backoff = min(self._reconnect_max_delay, backoff * 2.0)

        self._connected = False


@dataclass
class _WsHubEntry:
    cache: QmtWsTickCache
    refcount: int = 0


class _LoopWsHub:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.entries: Dict[Tuple[str, str], _WsHubEntry] = {}


class QmtWsTickCacheHub:
    """
    按 (event_loop, ws_url, token) 维度复用的共享 QmtWsTickCache 注册表。
    使 ashare.snapshot.living 与 aindex.snapshot.living 共享同一条 WS /v1/ws 长连接，避免重复全市场推送开销。
    """

    _loops: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _LoopWsHub]" = weakref.WeakKeyDictionary()

    @classmethod
    def _get_loop_hub(cls) -> _LoopWsHub:
        loop = asyncio.get_running_loop()
        hub = cls._loops.get(loop)
        if hub is None:
            hub = _LoopWsHub()
            cls._loops[loop] = hub
        return hub

    @classmethod
    async def acquire(
        cls,
        base_url: str,
        token: str,
        *,
        timeout: float = DEFAULT_QMT_TIMEOUT_SECONDS,
    ) -> QmtWsTickCache:
        ws_url = http_to_ws_url(base_url)
        key = (ws_url, str(token or "").strip())
        hub = cls._get_loop_hub()
        async with hub.lock:
            entry = hub.entries.get(key)
            if entry is not None:
                entry.refcount += 1
                return entry.cache
            cache = QmtWsTickCache(base_url=base_url, token=token, timeout=timeout)
            try:
                await cache.start()
            except Exception:
                await cache.stop()
                raise
            hub.entries[key] = _WsHubEntry(cache=cache, refcount=1)
            return cache

    @classmethod
    async def release(cls, base_url: str, token: str) -> None:
        ws_url = http_to_ws_url(base_url)
        key = (ws_url, str(token or "").strip())
        hub = cls._get_loop_hub()
        async with hub.lock:
            entry = hub.entries.get(key)
            if entry is None:
                return
            entry.refcount -= 1
            if entry.refcount <= 0:
                hub.entries.pop(key, None)
                await entry.cache.stop()
