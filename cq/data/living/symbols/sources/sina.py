"""
cq/data/living/symbols/sources/sina.py

新浪财经 Market_Center 分页标的池发现源 (~0.8s 覆盖今日在市全量标的代码)。
"""

from __future__ import annotations

import asyncio
from typing import Any, List, Optional

from curl_cffi.requests import AsyncSession

from cq.data.living.config.models import SourceItemConfig
from cq.data.living.provider._utils import from_compact_symbol
from cq.data.living.symbols.base import BaseSymbolSource
from cq.data.living.symbols.sources.registry import register_symbol_source

_SINA_HEADERS = {"Referer": "https://finance.sina.com.cn"}
_SINA_NODE_COUNT_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeStockCount"
)
_SINA_NODE_DATA_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeData"
)


class _SinaSymbolBaseSource(BaseSymbolSource):
    """新浪 Market_Center 分页发现公共内核。"""

    source_name = "sina"
    default_timeout_seconds = 5.0
    discovery_node: str = ""
    discovery_page_size: int = 100
    discovery_concurrency: int = 10

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        session: Optional[AsyncSession] = None,
        **kwargs,
    ):
        super().__init__(config=config, **kwargs)
        self._external_session = session is not None
        self._session = session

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

    async def fetch_symbols(self) -> List[str]:
        if not self.discovery_node:
            return []

        session = await self._ensure_session()
        count_resp = await session.get(
            _SINA_NODE_COUNT_URL,
            params={"node": self.discovery_node},
            headers=_SINA_HEADERS,
            timeout=self.timeout_seconds,
        )
        if count_resp.status_code != 200:
            raise RuntimeError(f"Sina node count HTTP {count_resp.status_code}")

        total = int(count_resp.json())
        if total <= 0:
            return []
        pages = (total + self.discovery_page_size - 1) // self.discovery_page_size
        sem = asyncio.Semaphore(self.discovery_concurrency)

        async def _fetch_page(page: int) -> List[str]:
            async with sem:
                resp = await session.get(
                    _SINA_NODE_DATA_URL,
                    params={
                        "page": page,
                        "num": self.discovery_page_size,
                        "sort": "symbol",
                        "asc": 1,
                        "node": self.discovery_node,
                    },
                    headers=_SINA_HEADERS,
                    timeout=self.timeout_seconds,
                )
                if resp.status_code != 200:
                    raise RuntimeError(f"Sina node data page={page} HTTP {resp.status_code}")
                rows: Any = resp.json()
                if not isinstance(rows, list):
                    return []
                out: List[str] = []
                for row in rows:
                    raw_sym = row.get("symbol") if isinstance(row, dict) else None
                    if not isinstance(raw_sym, str) or not raw_sym.strip():
                        continue
                    try:
                        out.append(from_compact_symbol(raw_sym))
                    except ValueError:
                        continue
                return out

        chunks = await asyncio.gather(*(_fetch_page(p) for p in range(1, pages + 1)))
        merged = {sym for chunk in chunks for sym in chunk}
        return sorted(merged)


@register_symbol_source("sina", "ashare")
class SinaAShareSymbolSource(_SinaSymbolBaseSource):
    """新浪 A 股个股标的池发现源 (node=hs_a)。"""

    supported_kind = "ashare"
    discovery_node = "hs_a"


@register_symbol_source("sina", "aindex")
class SinaIndexSymbolSource(_SinaSymbolBaseSource):
    """新浪 A 股指数标的池发现源 (node=hs_s)。"""

    supported_kind = "aindex"
    discovery_node = "hs_s"
