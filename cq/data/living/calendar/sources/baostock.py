"""
cq/data/living/calendar/sources/baostock.py

BaoStock 交易日历源 (query_trade_dates)。
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, Optional

import baostock as bs

from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.calendar.sources.registry import register_calendar_source
from cq.data.living.config.models import SourceItemConfig
from cq.data.provider.baostock_provider import BaostockProvider
from cq.data.utils.logger_utils import SuppressOutput


@register_calendar_source("baostock")
class BaostockCalendarSource(BaseCalendarSource):
    """BaoStock 交易日历源 (query_trade_dates)。"""

    source_name = "baostock"
    default_timeout_seconds = 10.0

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        bs_module: Any = None,
        **kwargs,
    ):
        super().__init__(config=config, **kwargs)
        self._bs = bs_module or bs

    def _fetch_sync(self, start_date: str, end_date: str) -> Dict[str, bool]:
        with BaostockProvider._lock:
            with SuppressOutput():
                lg = self._bs.login()
            if getattr(lg, "error_code", "1") != "0":
                raise RuntimeError(
                    f"Baostock login failed: {getattr(lg, 'error_msg', 'unknown')}"
                )
            try:
                rs = self._bs.query_trade_dates(
                    start_date=start_date,
                    end_date=end_date,
                )
                if getattr(rs, "error_code", "1") != "0":
                    raise RuntimeError(
                        f"Baostock query_trade_dates failed: {getattr(rs, 'error_msg', 'unknown')}"
                    )
                result: Dict[str, bool] = {}
                while rs.next():
                    row = rs.get_row_data()
                    if len(row) >= 2 and row[0]:
                        result[str(row[0]).strip()] = str(row[1]).strip() == "1"
                return dict(sorted(result.items()))
            finally:
                with SuppressOutput():
                    self._bs.logout()

    async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
        return await asyncio.to_thread(self._fetch_sync, start_date, end_date)
