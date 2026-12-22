"""QMT 独立板块成分映射表 (fields: ashare.sector.qmt.living) 采集实现。"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from cq.data.config.living import SourceItemConfig
from cq.data.living.fields.registry import register_field_source
from cq.data.living.model import TableFetchResult
from cq.data.living.provider.qmt import build_qmt_rest_client
from cq.data.living.table_source import BaseTableSource
from cq.data.provider.qmt_client import (
    DEFAULT_QMT_MAX_RETRIES,
    QMT_SECTOR_COLUMNS,
    QMT_SECTOR_SCHEMA,
    AsyncQmtRestClient,
    filter_public_sectors,
)


@register_field_source("qmt", "ashare.sector.qmt.living", market="ashare", domain="sector")
class QmtSectorFieldSource(BaseTableSource):
    """
    QMT 独立板块成分股维度表采集源（与东财 ashare.industry.eastmoney.living / ashare.concept.eastmoney.living 物理隔离）。
    复用 qmt_client.filter_public_sectors 排除个人/杂项根节点，按单通道串行拉取成分股。
    """

    name = "qmt"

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
            max_retries=DEFAULT_QMT_MAX_RETRIES,
        )

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        raw_sectors = await self._client.get_sector_list()
        public_sectors = filter_public_sectors(raw_sectors)
        total = len(public_sectors)
        rows: List[Dict[str, Any]] = []

        for idx, (sector_path, sector_name) in enumerate(public_sectors, start=1):
            if self.should_stop():
                raise InterruptedError("QmtSectorFieldSource aborted by stop signal")
            symbols = sorted(set(await self._client.get_stock_list_in_sector(sector_name)))
            for sym in symbols:
                rows.append(
                    {
                        "sector_path": sector_path,
                        "sector_name": sector_name,
                        "symbol": sym,
                    }
                )
            self.report_progress(idx, total, sector_path, log_label="ashare.sector.qmt.living")

        return TableFetchResult(
            columns=list(QMT_SECTOR_COLUMNS),
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=dict(QMT_SECTOR_SCHEMA),
        )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.close()
