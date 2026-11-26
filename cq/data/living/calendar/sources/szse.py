"""
cq/data/living/calendar/sources/szse.py

深交所官方月度交易日历源 (https://www.szse.cn)。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from curl_cffi.requests import AsyncSession

from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.calendar.sources.registry import register_calendar_source
from cq.data.living.config.models import SourceItemConfig

_SZSE_MONTH_LIST_URL = "https://www.szse.cn/api/report/exchange/onepersistenthour/monthList"


def _iter_year_months(start_date: str, end_date: str) -> List[Tuple[int, int]]:
    s = datetime.strptime(start_date, "%Y-%m-%d").date()
    e = datetime.strptime(end_date, "%Y-%m-%d").date()
    if e < s:
        raise ValueError(f"end_date ({end_date}) must be >= start_date ({start_date})")
    months: List[Tuple[int, int]] = []
    cur_y, cur_m = s.year, s.month
    while (cur_y, cur_m) <= (e.year, e.month):
        months.append((cur_y, cur_m))
        if cur_m == 12:
            cur_y += 1
            cur_m = 1
        else:
            cur_m += 1
    return months


@register_calendar_source("szse")
class SzseCalendarSource(BaseCalendarSource):
    """深交所官方月度交易日历源 (https://www.szse.cn)。"""

    source_name = "szse"
    default_timeout_seconds = 5.0

    def __init__(
        self,
        config: Optional[SourceItemConfig] = None,
        *,
        session: Optional[AsyncSession] = None,
        max_concurrency: int = 6,
        **kwargs,
    ):
        super().__init__(config=config, **kwargs)
        self._external_session = session is not None
        self._session = session
        self.max_concurrency = max(1, int(max_concurrency))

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

    async def _fetch_month(self, year: int, month: int) -> Dict[str, bool]:
        session = await self._ensure_session()
        month_str = f"{year:04d}-{month:02d}"
        resp = await session.get(
            _SZSE_MONTH_LIST_URL,
            params={"month": month_str},
            timeout=self.timeout_seconds,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"SZSE calendar HTTP {resp.status_code} for {month_str}")

        payload: Any = resp.json()
        rows = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise RuntimeError(f"Invalid SZSE calendar payload for {month_str}")

        result: Dict[str, bool] = {}
        for item in rows:
            if not isinstance(item, dict):
                continue
            d_str = str(item.get("jyrq") or "").strip()
            flag = str(item.get("jybz") or "").strip()
            if d_str:
                result[d_str] = flag == "1"
        return result

    async def fetch_range(self, start_date: str, end_date: str) -> Dict[str, bool]:
        ym_list = _iter_year_months(start_date, end_date)
        sem = asyncio.Semaphore(self.max_concurrency)

        async def _run_one(y: int, m: int) -> Dict[str, bool]:
            async with sem:
                return await self._fetch_month(y, m)

        chunks = await asyncio.gather(*(_run_one(y, m) for y, m in ym_list))
        merged: Dict[str, bool] = {}
        for chunk in chunks:
            for d_str, is_open in chunk.items():
                if start_date <= d_str <= end_date:
                    merged[d_str] = is_open
        return dict(sorted(merged.items()))
