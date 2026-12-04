"""
cq/data/living/provider/sina.py

新浪财经实时行情驱动 (hq.sinajs.cn)。
需携带 Referer: https://finance.sina.com.cn；注意个股成交量返回股 (/100 转手)，指数成交量原生为手。
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider._utils import (
    SH_TZ,
    build_time_fields_from_ms,
    chunk_sequence,
    decode_response_text,
    from_compact_symbol,
    safe_float,
    to_compact_symbol,
)
from cq.data.living.provider.base import BaseAsyncHttpProvider, TFrame
from cq.data.living.provider.registry import register_living_provider

_SINA_URL = "https://hq.sinajs.cn/list="
_SINA_HEADERS = {"Referer": "https://finance.sina.com.cn"}


def build_time_fields_from_wallclock(
    date_str: str,
    time_str: str,
    tz: ZoneInfo = SH_TZ,
) -> Tuple[int, str, str, str]:
    """将新浪本地挂钟日期与时间字符串转为标准四时间字段。"""
    clean_date = date_str.strip()
    clean_time = time_str.strip()
    if not clean_date or not clean_time:
        return build_time_fields_from_ms(None, tz=tz)
    try:
        dt = datetime.strptime(f"{clean_date} {clean_time}", "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=tz
        )
        return build_time_fields_from_ms(int(dt.timestamp() * 1000), tz=tz)
    except ValueError:
        return build_time_fields_from_ms(None, tz=tz)


class _SinaBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """新浪财经批量行情解析公共内核。"""

    source_name = "sina"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = 800
    default_max_concurrency = 7
    default_timeout_seconds = 2.0

    async def _fetch_batch(self, batch_symbols: Sequence[str]) -> List[TFrame]:
        session = await self._ensure_session()
        query = ",".join(to_compact_symbol(sym) for sym in batch_symbols)
        resp = await session.get(
            f"{_SINA_URL}{query}",
            headers=_SINA_HEADERS,
            timeout=self.timeout_seconds,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Sina HTTP {resp.status_code}")

        raw_text = decode_response_text(resp, encoding="gbk")
        return self._parse_payload(raw_text)

    def _parse_payload(self, raw_text: str) -> List[TFrame]:
        frames: List[TFrame] = []
        for line in raw_text.strip().split(";"):
            line = line.strip()
            if not line or '="' not in line:
                continue
            header, rest = line.split('="', 1)
            body = rest.rstrip('"')
            if not body:
                continue
            items = body.split(",")
            if len(items) < 32:
                continue

            compact_key = header.split("_")[-1].strip()
            try:
                symbol = from_compact_symbol(compact_key)
            except ValueError:
                continue

            frame = self._parse_items(symbol, items)
            if frame is not None:
                frames.append(frame)
        return frames

    def _parse_items(self, symbol: str, items: List[str]) -> Optional[TFrame]:
        raise NotImplementedError

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        normalized = self._validate_symbols(symbols)
        batches = chunk_sequence(normalized, self.batch_size)
        return await self._gather_batches(batches, self._fetch_batch)


@register_living_provider("sina", "ashare.snapshot", market="ashare", domain="snapshot")
class SinaAShareProvider(_SinaBaseProvider[AShareSnapshotFrame]):
    """新浪 A 股个股实时快照驱动 (含五档盘口，股 -> 手归一化)。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)

    def _parse_items(self, symbol: str, items: List[str]) -> Optional[AShareSnapshotFrame]:
        price = safe_float(items[3])
        bids: List[Tuple[float, float]] = []
        asks: List[Tuple[float, float]] = []

        for i in range(5):
            bv = safe_float(items[10 + i * 2]) / 100.0
            bp = safe_float(items[11 + i * 2])
            if bp > 0 or bv > 0:
                bids.append((bp, bv))
            av = safe_float(items[20 + i * 2]) / 100.0
            ap = safe_float(items[21 + i * 2])
            if ap > 0 or av > 0:
                asks.append((ap, av))

        ts_ms, dt_str, date_str, time_str = build_time_fields_from_wallclock(
            items[30], items[31]
        )

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=ts_ms,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(items[1]),
            high=safe_float(items[4]),
            low=safe_float(items[5]),
            close=price,
            pre_close=safe_float(items[2]),
            volume=safe_float(items[8]) / 100.0,
            amount=safe_float(items[9]),
            bids=bids,
            asks=asks,
        )


@register_living_provider("sina", "aindex.snapshot", market="aindex", domain="snapshot")
class SinaIndexProvider(_SinaBaseProvider[AIndexSnapshotFrame]):
    """新浪 A 股指数实时快照驱动 (沪市指数成交量原生为手，深/北交所指数为股需 /100 转为手)。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)

    def _parse_items(self, symbol: str, items: List[str]) -> Optional[AIndexSnapshotFrame]:
        price = safe_float(items[3])
        ts_ms, dt_str, date_str, time_str = build_time_fields_from_wallclock(
            items[30], items[31]
        )
        raw_vol = safe_float(items[8])
        volume_lots = raw_vol if symbol.startswith("sh.") else raw_vol / 100.0
        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=ts_ms,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(items[1]),
            high=safe_float(items[4]),
            low=safe_float(items[5]),
            close=price,
            pre_close=safe_float(items[2]),
            volume=volume_lots,
            amount=safe_float(items[9]),
        )
