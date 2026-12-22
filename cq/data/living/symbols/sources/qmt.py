"""
cq/data/living/symbols/sources/qmt.py

国金大 QMT (qmt-gateway) 标的池发现数据源（A 股个股与指数）。
复用 qmt_client 板块常量与 build_qmt_rest_client，自动继承顶层 providers.qmt 配置。
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional, Set, Tuple

from cq.data.config.living import SourceItemConfig
from cq.data.living.provider.qmt import build_qmt_rest_client
from cq.data.living.symbols.base import BaseSymbolSource
from cq.data.living.symbols.sources.registry import register_symbol_source
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_MAX_RETRIES,
    DEFAULT_QMT_TIMEOUT_SECONDS,
    QMT_AINDEX_UNIVERSE_SECTORS,
    QMT_ASHARE_UNIVERSE_SECTOR,
    AsyncQmtRestClient,
)


_DEFAULT_DETAIL_CONCURRENCY = 16


class _QmtSymbolBaseSource(BaseSymbolSource):
    """QMT 板块成分全量标的代码发现公共内核。"""

    source_name = "qmt"
    default_timeout_seconds = DEFAULT_QMT_TIMEOUT_SECONDS
    universe_sectors: Tuple[str, ...] = ()

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        rest_client: Optional[AsyncQmtRestClient] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(config=config, **kwargs)
        self._client, self._owns_client, _, _, _ = build_qmt_rest_client(
            config,
            rest_client=rest_client,
            timeout=self.timeout_seconds,
            max_retries=DEFAULT_QMT_MAX_RETRIES,
        )

    async def open(self) -> None:
        if self._owns_client:
            await self._client.open()

    async def _fetch_instrument_name(self, sym: str, sem: asyncio.Semaphore) -> Tuple[str, str]:
        async with sem:
            detail = await self._client.get_instrument_detail(sym)
        name = str(detail.get("InstrumentName") or "").strip() if isinstance(detail, dict) else ""
        return sym, name

    async def fetch_symbols(self) -> Dict[str, str]:
        """拉取指定 QMT 权威板块成分股并并发补齐合约中文名称（本地网关 RPC）。"""
        if not self.universe_sectors:
            return {}
        merged: Set[str] = set()
        for sector in self.universe_sectors:
            symbols = await self._client.get_stock_list_in_sector(sector)
            for sym in symbols:
                cleaned = str(sym or "").strip()
                if cleaned:
                    merged.add(cleaned)
        ordered = sorted(merged)
        if not ordered:
            return {}
        sem = asyncio.Semaphore(_DEFAULT_DETAIL_CONCURRENCY)
        pairs: List[Tuple[str, str]] = await asyncio.gather(
            *(self._fetch_instrument_name(sym, sem) for sym in ordered)
        )
        return dict(pairs)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.close()


@register_symbol_source("qmt", "ashare")
class QmtAShareSymbolSource(_QmtSymbolBaseSource):
    """QMT A 股个股标的池发现源（沪深京A股）。"""

    supported_kind = "ashare"
    universe_sectors = (QMT_ASHARE_UNIVERSE_SECTOR,)


@register_symbol_source("qmt", "aindex")
class QmtIndexSymbolSource(_QmtSymbolBaseSource):
    """QMT A 股指数标的池发现源（沪深指数 + 京市指数）。"""

    supported_kind = "aindex"
    universe_sectors = QMT_AINDEX_UNIVERSE_SECTORS
