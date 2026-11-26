"""
cq/data/living/provider/tencent.py

腾讯财经实时行情驱动 (qt.gtimg.cn)。
支持 800 标的/请求并发打包，包含完整五档盘口、涨跌停价，并自动归一化科创板 688 成交量单位 (股 -> 手)。
"""

from __future__ import annotations

from datetime import datetime
from typing import List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from curl_cffi import CurlHttpVersion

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

_TENCENT_URL = "https://qt.gtimg.cn/q="


def build_time_fields_from_compact(
    compact_dt: str,
    tz: ZoneInfo = SH_TZ,
) -> Tuple[int, str, str, str]:
    """解析腾讯紧凑时间戳 'YYYYMMDDHHMMSS' 为标准四时间字段。"""
    clean = compact_dt.strip()
    if len(clean) >= 14 and clean[:14].isdigit():
        try:
            dt = datetime.strptime(clean[:14], "%Y%m%d%H%M%S").replace(tzinfo=tz)
            return build_time_fields_from_ms(int(dt.timestamp() * 1000), tz=tz)
        except ValueError:
            pass
    return build_time_fields_from_ms(None, tz=tz)


class _TencentBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """腾讯行情 HTTP 批量解析公共内核。"""

    source_name = "tencent"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = 800
    default_max_concurrency = 7
    default_timeout_seconds = 2.0
    # 腾讯 qt.gtimg.cn CDN 在 HTTP/2 大包并发下会触发 curl(16) framing 错误，强制走 HTTP/1.1
    http_version = CurlHttpVersion.V1_1

    async def _fetch_batch(self, batch_symbols: Sequence[str]) -> List[TFrame]:
        session = await self._ensure_session()
        query = ",".join(to_compact_symbol(sym) for sym in batch_symbols)
        resp = await session.get(
            f"{_TENCENT_URL}{query}",
            timeout=self.timeout_seconds,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Tencent HTTP {resp.status_code}")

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
            parts = body.split("~")
            if len(parts) < 38:
                continue

            compact_key = header.split("_")[-1].strip()
            try:
                symbol = from_compact_symbol(compact_key)
            except ValueError:
                continue

            frame = self._parse_parts(symbol, parts)
            if frame is not None:
                frames.append(frame)
        return frames

    @staticmethod
    def _parse_amount(parts: List[str]) -> float:
        # parts[35] 形如 "10.64/51510/54986947"，第3段为精确成交额(元)，精度高于 parts[37](万元)
        if len(parts) > 35 and "/" in parts[35]:
            segs = parts[35].split("/")
            if len(segs) >= 3:
                exact_amt = safe_float(segs[2], -1.0)
                if exact_amt >= 0:
                    return exact_amt
        return safe_float(parts[37]) * 10000.0

    def _parse_parts(self, symbol: str, parts: List[str]) -> Optional[TFrame]:
        raise NotImplementedError

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        normalized = self._validate_symbols(symbols)
        batches = chunk_sequence(normalized, self.batch_size)
        return await self._gather_batches(batches, self._fetch_batch)


@register_living_provider("tencent", "ashare.snapshot")
class TencentAShareProvider(_TencentBaseProvider[AShareSnapshotFrame]):
    """腾讯 A 股个股实时快照驱动 (含五档盘口与科创板 688 成交量单位归一化)。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)

    def _parse_parts(self, symbol: str, parts: List[str]) -> Optional[AShareSnapshotFrame]:
        _, code = symbol.split(".", 1)
        price = safe_float(parts[3])
        pre_close = safe_float(parts[4])
        open_px = safe_float(parts[5])
        high_px = safe_float(parts[33])
        low_px = safe_float(parts[34])

        raw_vol = safe_float(parts[6])
        # 腾讯接口科创板 688 成交量字段返回股数，其余主板/创业板/北交所返回手数，统一归一化为手
        volume_lots = raw_vol / 100.0 if code.startswith("688") else raw_vol
        amount = self._parse_amount(parts)

        bids: List[Tuple[float, float]] = []
        asks: List[Tuple[float, float]] = []
        if len(parts) >= 29:
            for i in range(5):
                bp = safe_float(parts[9 + i * 2])
                bv = safe_float(parts[10 + i * 2])
                if bp > 0 or bv > 0:
                    bids.append((bp, bv))
                ap = safe_float(parts[19 + i * 2])
                av = safe_float(parts[20 + i * 2])
                if ap > 0 or av > 0:
                    asks.append((ap, av))

        raw_hl = safe_float(parts[47]) if len(parts) > 47 else 0.0
        raw_ll = safe_float(parts[48]) if len(parts) > 48 else 0.0
        high_limit = raw_hl if raw_hl > 0 else 0.0
        low_limit = raw_ll if raw_ll > 0 else 0.0

        ts_ms, dt_str, date_str, time_str = build_time_fields_from_compact(
            parts[30] if len(parts) > 30 else ""
        )

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=ts_ms,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=open_px,
            high=high_px,
            low=low_px,
            close=price,
            pre_close=pre_close,
            volume=volume_lots,
            amount=amount,
            bids=bids,
            asks=asks,
            high_limit=high_limit,
            low_limit=low_limit,
        )


@register_living_provider("tencent", "aindex.snapshot")
class TencentIndexProvider(_TencentBaseProvider[AIndexSnapshotFrame]):
    """腾讯 A 股指数实时快照驱动。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)

    def _parse_parts(self, symbol: str, parts: List[str]) -> Optional[AIndexSnapshotFrame]:
        price = safe_float(parts[3])
        ts_ms, dt_str, date_str, time_str = build_time_fields_from_compact(
            parts[30] if len(parts) > 30 else ""
        )
        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=ts_ms,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(parts[5]),
            high=safe_float(parts[33]),
            low=safe_float(parts[34]),
            close=price,
            pre_close=safe_float(parts[4]),
            volume=safe_float(parts[6]),
            amount=self._parse_amount(parts),
        )
