"""
cq/data/living/provider/xueqiu.py

雪球实时行情驱动 (stock.xueqiu.com/v5/stock/batch/quote.json)。
内置防并发雪崩的游客 xq_a_token 自动初始化与过期刷新机制；成交量原生为股 (/100 转手)。
"""

from __future__ import annotations

import asyncio
import weakref
from typing import Any, Dict, List, Optional, Sequence

from cq.data.living.config.models import ProviderConfig
from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider._utils import (
    build_time_fields_from_ms,
    chunk_sequence,
    normalize_symbol,
    safe_float,
    split_symbol,
)
from cq.data.living.provider.base import BaseAsyncHttpProvider, TFrame
from cq.data.living.provider.registry import register_living_provider

_XUEQIU_HOME_URL = "https://xueqiu.com"
_XUEQIU_BATCH_URL = "https://stock.xueqiu.com/v5/stock/batch/quote.json"

# 进程级共享游客 xq_a_token（仅缓存字符串，各实例独立维护 HTTP Session，避免高频重复打首页触发风控）
_SHARED_TOKEN: Optional[str] = None
_SHARED_TOKEN_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


def reset_shared_token() -> None:
    """清空进程级缓存的雪球游客 Token（主要用于测试隔离）。"""
    global _SHARED_TOKEN
    _SHARED_TOKEN = None


def _get_shared_token_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _SHARED_TOKEN_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _SHARED_TOKEN_LOCKS[loop] = lock
    return lock


def to_xueqiu_symbol(symbol: str) -> str:
    """转换为雪球大写格式 (如 'SH600000')。"""
    market, code = split_symbol(symbol)
    return f"{market.upper()}{code.upper()}"


class _XueqiuBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """雪球批量 JSON 行情公共内核。"""

    source_name = "xueqiu"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = 200
    default_max_concurrency = 2
    default_timeout_seconds = 3.0
    retry_backoff_seconds = 0.2

    def __init__(self, config: Optional[ProviderConfig] = None, **kwargs):
        super().__init__(config=config, **kwargs)
        self._has_token: bool = False

    async def _ensure_token(self, force_refresh: bool = False) -> None:
        """加锁获取或复用进程级游客 Cookie (xq_a_token)，避免多实例/并发批请求重复打首页。"""
        global _SHARED_TOKEN
        if self._has_token and not force_refresh:
            return
        lock = _get_shared_token_lock()
        async with lock:
            if self._has_token and not force_refresh:
                return
            session = await self._ensure_session()
            cookies = getattr(session, "cookies", None)
            if not force_refresh and _SHARED_TOKEN and cookies is not None:
                cookies.set("xq_a_token", _SHARED_TOKEN, domain=".xueqiu.com")
                self._has_token = True
                return

            resp = await session.get(_XUEQIU_HOME_URL, timeout=self.timeout_seconds)
            if resp.status_code >= 400:
                raise RuntimeError(f"Xueqiu token init failed with HTTP {resp.status_code}")

            if cookies is not None:
                resp_cookies = getattr(resp, "cookies", None)
                token = (
                    (resp_cookies.get("xq_a_token") if resp_cookies is not None else None)
                    or cookies.get("xq_a_token")
                )
                if not token:
                    raise RuntimeError("Xueqiu token init returned HTTP 200 without xq_a_token cookie")
                _SHARED_TOKEN = str(token)
            self._has_token = True

    async def _fetch_batch(self, batch_symbols: Sequence[str]) -> List[TFrame]:
        await self._ensure_token()
        session = await self._ensure_session()
        xq_symbols = ",".join(to_xueqiu_symbol(sym) for sym in batch_symbols)

        resp = await session.get(
            _XUEQIU_BATCH_URL,
            params={"symbol": xq_symbols},
            timeout=self.timeout_seconds,
        )
        # 若 token 过期或短时限流导致 400/401/403，短暂退避后刷新一次并重试
        if resp.status_code in (400, 401, 403):
            if self.retry_backoff_seconds > 0:
                await asyncio.sleep(self.retry_backoff_seconds)
            await self._ensure_token(force_refresh=True)
            resp = await session.get(
                _XUEQIU_BATCH_URL,
                params={"symbol": xq_symbols},
                timeout=self.timeout_seconds,
            )

        if resp.status_code != 200:
            raise RuntimeError(f"Xueqiu HTTP {resp.status_code}")

        payload = resp.json()
        if not isinstance(payload, dict) or payload.get("error_code", 0) not in (0, None):
            raise RuntimeError(
                f"Xueqiu API error {payload.get('error_code')}: {payload.get('error_description')}"
            )

        items = (payload.get("data") or {}).get("items") or []
        frames: List[TFrame] = []
        for entry in items:
            quote = entry.get("quote") if isinstance(entry, dict) else None
            if not isinstance(quote, dict):
                continue
            raw_sym = str(quote.get("symbol") or "").strip()
            if not raw_sym:
                continue
            try:
                symbol = normalize_symbol(raw_sym)
            except ValueError:
                continue
            frame = self._parse_quote(symbol, quote)
            if frame is not None:
                frames.append(frame)
        return frames

    def _parse_quote(self, symbol: str, quote: Dict[str, Any]) -> Optional[TFrame]:
        raise NotImplementedError

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        normalized = self._validate_symbols(symbols)
        batches = chunk_sequence(normalized, self.batch_size)
        return await self._gather_batches(batches, self._fetch_batch)


@register_living_provider("xueqiu", "ashare.snapshot", market="ashare", domain="snapshot")
class XueqiuAShareProvider(_XueqiuBaseProvider[AShareSnapshotFrame]):
    """雪球 A 股个股实时快照驱动。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)

    def _parse_quote(self, symbol: str, quote: Dict[str, Any]) -> Optional[AShareSnapshotFrame]:
        raw_ts = quote.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(quote.get("current"))

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            price=price,
            open=safe_float(quote.get("open")),
            high=safe_float(quote.get("high")),
            low=safe_float(quote.get("low")),
            close=price,
            preclose=safe_float(quote.get("last_close")),
            volume=safe_float(quote.get("volume")) / 100.0,
            amount=safe_float(quote.get("amount")),
        )


@register_living_provider("xueqiu", "aindex.snapshot", market="aindex", domain="snapshot")
class XueqiuIndexProvider(_XueqiuBaseProvider[AIndexSnapshotFrame]):
    """雪球 A 股指数实时快照驱动。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)

    def _parse_quote(self, symbol: str, quote: Dict[str, Any]) -> Optional[AIndexSnapshotFrame]:
        raw_ts = quote.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(quote.get("current"))

        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            price=price,
            open=safe_float(quote.get("open")),
            high=safe_float(quote.get("high")),
            low=safe_float(quote.get("low")),
            close=price,
            preclose=safe_float(quote.get("last_close")),
            volume=safe_float(quote.get("volume")) / 100.0,
            amount=safe_float(quote.get("amount")),
        )
