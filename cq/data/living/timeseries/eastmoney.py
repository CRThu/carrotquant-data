"""盘后日线 (ashare.kline.1d.raw.living) 东财采集实现（复用实时全市场快照驱动）。"""

from __future__ import annotations

from cq.data.config.living import ProviderConfig, SourceItemConfig
from cq.data.living.model import TableFetchResult
from cq.data.living.provider.eastmoney import EastMoneyAShareProvider
from cq.data.living.table_source import BaseTableSource
from cq.data.living.timeseries._utils import frames_to_daily_result
from cq.data.living.timeseries.registry import register_timeseries_source


@register_timeseries_source("eastmoney", "ashare.kline.1d.raw.living", market="ashare", domain="kline", freq="1d", adj="raw")
class EastMoneyDailyKlineSource(BaseTableSource):
    """复用东财全市场快照驱动拉取当日收盘定格 1d K 线。"""

    name = "eastmoney"

    def __init__(self, config: SourceItemConfig | None = None, **kwargs) -> None:
        super().__init__(config=config, **kwargs)
        timeout = float(config.get("timeout", 5.0)) if config is not None else 5.0
        proxy_cfg = self._context.proxy if self._context is not None else None
        provider_cfg = ProviderConfig(
            name=self.name,
            timeout=timeout,
            proxy=config.get("proxy", False) if config is not None else False,
        )
        self._provider = EastMoneyAShareProvider(
            config=provider_cfg,
            limiters=self._context.limiters if self._context is not None else None,
            proxy_config=proxy_cfg,
        )

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        frames = await self._provider.fetch_quotes(symbols=None)
        return frames_to_daily_result(frames, source=self.name, trade_date=trade_date, tz_name=self.timezone)

    async def close(self) -> None:
        await self._provider.close()
