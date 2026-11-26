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


def to_xueqiu_symbol(symbol: str) -> str:
    """转换为雪球大写格式 (如 'SH600000')。"""
    market, code = split_symbol(symbol)
    return f"{market.upper()}{code.upper()}"


class _XueqiuBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """雪球批量 JSON 行情公共内核。"""

    source_name = "xueqiu"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = 400
    default_max_concurrency = 6
    default_timeout_seconds = 3.0

    def __init__(self, config: Optional[ProviderConfig] = None, **kwargs):
        super().__init__(config=config, **kwargs)
        self._has_token: bool = False
        self._token_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
            weakref.WeakKeyDictionary()
        )

    def _get_token_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._token_locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._token_locks[loop] = lock
        return lock

    async def _ensure_token(self, force_refresh: bool = False) -> None:
        """加锁获取游客 Cookie (xq_a_token)，避免并发批请求重复刷新首页。"""
        if self._has_token and not force_refresh:
            return
        lock = self._get_token_lock()
        async with lock:
            if self._has_token and not force_refresh:
                return
            session = await self._ensure_session()
            resp = await session.get(_XUEQIU_HOME_URL, timeout=self.timeout_seconds)
            if resp.status_code >= 400:
                raise RuntimeError(f"Xueqiu token init failed with HTTP {resp.status_code}")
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
        # 若 token 过期导致 400/401/403，刷新一次后立即重试一次
        if resp.status_code in (400, 401, 403):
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


@register_living_provider("xueqiu", "ashare.snapshot")
class XueqiuAShareProvider(_XueqiuBaseProvider[AShareSnapshotFrame]):
    """雪球 A 股个股实时快照驱动。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)

    def _parse_quote(self, symbol: str, quote: Dict[str, Any]) -> Optional[AShareSnapshotFrame]:
        raw_ts = quote.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(quote.get("current"))

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(quote.get("open")),
            high=safe_float(quote.get("high")),
            low=safe_float(quote.get("low")),
            close=price,
            pre_close=safe_float(quote.get("last_close")),
            volume=safe_float(quote.get("volume")) / 100.0,
            amount=safe_float(quote.get("amount")),
            high_limit=safe_float(quote.get("limit_up")),
            low_limit=safe_float(quote.get("limit_down")),
        )


@register_living_provider("xueqiu", "aindex.snapshot")
class XueqiuIndexProvider(_XueqiuBaseProvider[AIndexSnapshotFrame]):
    """雪球 A 股指数实时快照驱动。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)

    def _parse_quote(self, symbol: str, quote: Dict[str, Any]) -> Optional[AIndexSnapshotFrame]:
        raw_ts = quote.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(quote.get("current"))

        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(quote.get("open")),
            high=safe_float(quote.get("high")),
            low=safe_float(quote.get("low")),
            close=price,
            pre_close=safe_float(quote.get("last_close")),
            volume=safe_float(quote.get("volume")) / 100.0,
            amount=safe_float(quote.get("amount")),
        )
