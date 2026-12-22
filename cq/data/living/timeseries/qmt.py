"""盘后日线 (ashare.kline.1d.raw.living) QMT 采集实现（复用全市场 full-tick 与 frames_to_daily_result）。"""

from __future__ import annotations

from typing import Any, List, Optional

from cq.data.config.living import ProviderConfig, SourceItemConfig
from cq.data.living.model import TableFetchResult
from cq.data.living.provider.qmt import QmtAShareProvider, build_qmt_rest_client
from cq.data.living.table_source import BaseTableSource
from cq.data.living.timeseries._utils import frames_to_daily_result
from cq.data.living.timeseries.registry import register_timeseries_source
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_MAX_RETRIES,
    QMT_ASHARE_UNIVERSE_SECTOR,
    AsyncQmtRestClient,
)


@register_timeseries_source("qmt", "ashare.kline.1d.raw.living", market="ashare", domain="kline", freq="1d", adj="raw")
class QmtDailyKlineSource(BaseTableSource):
    """复用共享标的代码池 (SymbolPoolService) 与 QMT REST full-tick 拉取当日收盘 1d K 线。"""

    name = "qmt"

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        rest_client: Optional[AsyncQmtRestClient] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(config=config, **kwargs)
        self._client, self._owns_client, url, token, timeout = build_qmt_rest_client(
            config,
            rest_client=rest_client,
            max_retries=DEFAULT_QMT_MAX_RETRIES,
        )
        raw_batch_size = config.get("batch_size") if config is not None else None
        batch_size = int(raw_batch_size) if raw_batch_size is not None else None

        self._provider = QmtAShareProvider(
            config=ProviderConfig(
                name=self.name,
                url=url,
                token=token,
                timeout=timeout,
                batch_size=batch_size,
                mode="rest",
            ),
            rest_client=self._client,
        )

    async def _resolve_symbols(self) -> List[str]:
        if self.config is not None:
            explicit = self.config.get("symbols")
            if isinstance(explicit, (list, tuple)) and explicit:
                return [str(s).strip() for s in explicit if str(s).strip()]
        if self._symbol_pool is not None:
            await self._symbol_pool.ensure_ready(save=True)
            symbols = self._symbol_pool.symbols
            if symbols:
                return list(symbols)
        return sorted(set(await self._client.get_stock_list_in_sector(QMT_ASHARE_UNIVERSE_SECTOR)))

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        symbols = await self._resolve_symbols()
        frames = await self._provider.fetch_quotes(symbols=symbols)
        return frames_to_daily_result(
            frames,
            source=self.name,
            trade_date=trade_date,
            tz_name=self.timezone,
        )

    async def close(self) -> None:
        await self._provider.close()
        if self._owns_client:
            await self._client.close()
