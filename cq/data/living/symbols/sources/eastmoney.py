"""
cq/data/living/symbols/sources/eastmoney.py

东方财富标的池发现数据源 (push2 clist 全市场分页)。
复用 em_utils 协议常量与 AsyncEastMoneyRateLimiter 风控限流器。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from curl_cffi.requests import AsyncSession

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.limiter import AsyncRateLimiter, RateLimiterRegistry
from cq.data.living.provider._utils import safe_float
from cq.data.living.provider.eastmoney import (
    CLIST_URLS,
    _AINDEX_CLIST_FS,
    _ASHARE_CLIST_FS,
    _EM_REFERER,
    _EM_UT,
    from_em_market_code,
)
from cq.data.living.symbols.base import BaseSymbolSource
from cq.data.living.symbols.sources.registry import register_symbol_source
from cq.data.provider.em_utils import EM_PROXY

_SYMBOL_FIELDS = "f2,f12,f13,f18"


class _EastMoneySymbolBaseSource(BaseSymbolSource):
    """东方财富 clist 分页标的代码发现公共内核。"""

    source_name = "eastmoney"
    default_timeout_seconds = 10.0
    clist_fs: str = ""
    filter_zombie_and_cb: bool = False

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        session: Optional[AsyncSession] = None,
        rate_limiter: Optional[AsyncRateLimiter] = None,
        page_size: int = 100,
        **kwargs,
    ):
        super().__init__(config=config, **kwargs)
        self._external_session = session is not None
        self._session = session
        limiter_key = (config.get("limiter") if config is not None else None) or self.source_name
        self._limiter = rate_limiter or RateLimiterRegistry.get(
            limiter_key,
            default_concurrency=1,
            default_min_interval=1.0,
            default_jitter_range=(0.1, 0.5),
            default_rpm=45,
        )
        self._page_size = max(20, int(page_size))

    async def open(self) -> None:
        if self._session is None:
            self._session = AsyncSession(
                impersonate="chrome",
                timeout=self.timeout_seconds,
            )

    async def close(self) -> None:
        if self._session is not None and not self._external_session:
            await self._session.close()
        if not self._external_session:
            self._session = None

    async def _ensure_session(self) -> AsyncSession:
        if self._session is None:
            await self.open()
        assert self._session is not None
        return self._session

    async def _request_clist_page(self, page: int) -> Dict[str, Any]:
        session = await self._ensure_session()
        params = {
            "pn": page,
            "pz": self._page_size,
            "po": 1,
            "np": 1,
            "ut": _EM_UT,
            "fltt": 2,
            "invt": 2,
            "fid": "f12",
            "fs": self.clist_fs,
            "fields": _SYMBOL_FIELDS,
        }
        headers = {"Referer": _EM_REFERER}
        proxies = {"http": EM_PROXY, "https": EM_PROXY} if EM_PROXY else None
        last_exc: Optional[Exception] = None

        for url in CLIST_URLS:
            try:
                req_kwargs: Dict[str, Any] = {
                    "params": params,
                    "headers": headers,
                    "timeout": self.timeout_seconds,
                }
                if proxies is not None:
                    req_kwargs["proxies"] = proxies
                async with self._limiter.slot():
                    resp = await session.get(url, **req_kwargs)
                if resp.status_code != 200:
                    raise RuntimeError(f"EM clist HTTP {resp.status_code}")
                data = resp.json()
                if isinstance(data, dict) and data.get("data"):
                    return data["data"]
            except Exception as exc:
                last_exc = exc

        raise RuntimeError(f"EastMoney clist all endpoints failed: {last_exc}")

    async def fetch_symbols(self) -> List[str]:
        if not self.clist_fs:
            return []

        first_data = await self._request_clist_page(1)
        total = int(first_data.get("total") or 0)
        items = list(first_data.get("diff") or [])

        if total > len(items) and items:
            page_sz = len(items)
            total_pages = (total + page_sz - 1) // page_sz
            for page in range(2, total_pages + 1):
                page_data = await self._request_clist_page(page)
                items.extend(page_data.get("diff") or [])

        symbols: List[str] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            code = str(item.get("f12") or "").strip()
            if not code:
                continue
            sym = from_em_market_code(item.get("f13", 0), code)
            if self.filter_zombie_and_cb:
                price = safe_float(item.get("f2"))
                pre_close = safe_float(item.get("f18"))
                if pre_close <= 0 and price <= 0:
                    continue
                if sym.startswith("bj.81"):
                    continue
            symbols.append(sym)
        return sorted(set(symbols))


@register_symbol_source("eastmoney", "ashare")
class EastMoneyAShareSymbolSource(_EastMoneySymbolBaseSource):
    """东方财富 A 股个股标的池发现源（自动过滤退市僵尸股与北交所定向可转债）。"""

    supported_kind = "ashare"
    clist_fs = _ASHARE_CLIST_FS
    filter_zombie_and_cb = True


@register_symbol_source("eastmoney", "aindex")
class EastMoneyIndexSymbolSource(_EastMoneySymbolBaseSource):
    """东方财富 A 股核心指数标的池发现源。"""

    supported_kind = "aindex"
    clist_fs = _AINDEX_CLIST_FS
    filter_zombie_and_cb = False
