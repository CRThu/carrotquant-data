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
from cq.data.living.symbols.base import BaseSymbolSource
from cq.data.living.symbols.sources.registry import register_symbol_source
from cq.data.provider.http_client import AsyncCurlClient
from cq.data.provider.em_utils import (
    AINDEX_CLIST_FS,
    ASHARE_CLIST_FS,
    EM_REFERER,
    EM_UT,
    PUSH2_URLS,
    from_em_market_code,
)

_SYMBOL_FIELDS = "f2,f12,f13,f14,f18"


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
        limiters: Optional[Any] = None,
        page_size: int = 100,
        **kwargs,
    ):
        super().__init__(config=config, limiters=limiters, **kwargs)
        http_kwargs: Dict[str, Any] = {
            "proxy": config.get("proxy", False) if config is not None else False,
            "timeout": self.timeout_seconds,
            "session": session,
        }
        if self._proxy_config is not None:
            http_kwargs["global_proxy"] = self._proxy_config
        self._http = AsyncCurlClient(**http_kwargs)
        limiter_key = (config.get("limiter") if config is not None else None) or self.source_name
        limiter_mgr = limiters if limiters is not None else RateLimiterRegistry
        self._limiter = rate_limiter or limiter_mgr.get(
            limiter_key,
            default_concurrency=1,
            default_min_interval=1.0,
            default_jitter_range=(0.1, 0.5),
            default_rpm=45,
        )
        self._page_size = max(20, int(page_size))

    async def open(self) -> None:
        await self._http.open()

    async def close(self) -> None:
        await self._http.close()

    async def _request_clist_page(self, page: int) -> Dict[str, Any]:
        session = await self._http.ensure_session()
        params = {
            "pn": page,
            "pz": self._page_size,
            "po": 1,
            "np": 1,
            "ut": EM_UT,
            "fltt": 2,
            "invt": 2,
            "fid": "f12",
            "fs": self.clist_fs,
            "fields": _SYMBOL_FIELDS,
        }
        headers = {"Referer": EM_REFERER}
        last_exc: Optional[Exception] = None

        for url in PUSH2_URLS:
            try:
                async with self._limiter.slot():
                    resp = await session.get(
                        url,
                        params=params,
                        headers=headers,
                        timeout=self.timeout_seconds,
                    )
                if resp.status_code != 200:
                    raise RuntimeError(f"EM clist HTTP {resp.status_code}")
                data = resp.json()
                if isinstance(data, dict) and data.get("data"):
                    return data["data"]
                last_exc = RuntimeError(f"EM clist empty data from {url}")
            except Exception as exc:
                last_exc = exc

        raise RuntimeError(f"EastMoney clist all endpoints failed: {last_exc}")

    async def fetch_symbols(self) -> Dict[str, str]:
        if not self.clist_fs:
            return {}

        first_data = await self._request_clist_page(1)
        total = int(first_data.get("total") or 0)
        items = list(first_data.get("diff") or [])

        if total > len(items) and items:
            page_sz = len(items)
            total_pages = (total + page_sz - 1) // page_sz
            for page in range(2, total_pages + 1):
                page_data = await self._request_clist_page(page)
                page_diff = page_data.get("diff") or []
                if not page_diff:
                    raise RuntimeError(
                        f"EastMoney symbol clist pagination truncated at page {page}/{total_pages}"
                    )
                items.extend(page_diff)

        names: Dict[str, str] = {}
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
            names[sym] = str(item.get("f14") or "").strip()
        return names


@register_symbol_source("eastmoney", "ashare")
class EastMoneyAShareSymbolSource(_EastMoneySymbolBaseSource):
    """东方财富 A 股个股标的池发现源（自动过滤退市僵尸股与北交所定向可转债）。"""

    supported_kind = "ashare"
    clist_fs = ASHARE_CLIST_FS
    filter_zombie_and_cb = True


@register_symbol_source("eastmoney", "aindex")
class EastMoneyIndexSymbolSource(_EastMoneySymbolBaseSource):
    """东方财富 A 股核心指数标的池发现源。"""

    supported_kind = "aindex"
    clist_fs = AINDEX_CLIST_FS
    filter_zombie_and_cb = False
