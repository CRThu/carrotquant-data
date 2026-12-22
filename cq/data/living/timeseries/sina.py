"""盘后日线 (ashare.kline.1d.raw.living) 新浪采集实现（复用标的代码池与新浪批量快照）。"""

from __future__ import annotations

from typing import List

from cq.data.config.living import ProviderConfig, SourceItemConfig
from cq.data.living.model import TableFetchResult
from cq.data.living.provider.sina import SinaAShareProvider
from cq.data.living.symbols.sources.sina import SinaAShareSymbolSource
from cq.data.living.table_source import BaseTableSource
from cq.data.living.timeseries._utils import frames_to_daily_result
from cq.data.living.timeseries.registry import register_timeseries_source


@register_timeseries_source("sina", "ashare.kline.1d.raw.living", market="ashare", domain="kline", freq="1d", adj="raw")
class SinaDailyKlineSource(BaseTableSource):
    """复用共享标的代码池 (SymbolPoolService) 与新浪批量快照拉取当日收盘 1d K 线。"""

    name = "sina"

    def __init__(self, config: SourceItemConfig | None = None, **kwargs) -> None:
        super().__init__(config=config, **kwargs)
        timeout = float(config.get("timeout", 3.0)) if config is not None else 3.0
        batch_size = int(config.get("batch_size", 800)) if config is not None else 800
        proxy_cfg = self._context.proxy if self._context is not None else None
        provider_cfg = ProviderConfig(
            name=self.name,
            timeout=timeout,
            batch_size=batch_size,
            proxy=config.get("proxy", False) if config is not None else False,
        )
        self._provider = SinaAShareProvider(config=provider_cfg, proxy_config=proxy_cfg)
        self._symbol_source = SinaAShareSymbolSource(config=config, proxy_config=proxy_cfg)

    async def _resolve_symbols(self) -> List[str]:
        if self.config is not None:
            explicit = self.config.get("symbols")
            if isinstance(explicit, (list, tuple)) and explicit:
                return [str(s).strip() for s in explicit if s]
        if self._symbol_pool is not None:
            await self._symbol_pool.ensure_ready(save=True)
            symbols = self._symbol_pool.symbols
            if symbols:
                return list(symbols)
        return sorted((await self._symbol_source.fetch_symbols()).keys())

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        symbols = await self._resolve_symbols()
        frames = await self._provider.fetch_quotes(symbols=symbols)
        return frames_to_daily_result(frames, source=self.name, trade_date=trade_date, tz_name=self.timezone)

    async def close(self) -> None:
        await self._provider.close()
        await self._symbol_source.close()
