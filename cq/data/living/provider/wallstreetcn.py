"""
cq/data/living/provider/wallstreetcn.py

华尔街见闻实时行情驱动 (api-ddc-wscn.awtmt.com)。
独立 CDN 通道，纯结构化 JSON；个股与指数 turnover_volume 均为股数，统一除以 100 转换为手。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

from cq.data.living.model.frame import AIndexSnapshotFrame, AShareSnapshotFrame
from cq.data.living.provider._utils import (
    build_time_fields_from_ms,
    chunk_sequence,
    normalize_symbol,
    safe_float,
    split_symbol,
)
from cq.data.living.provider.base import BaseAsyncHttpProvider, TFrame
from cq.data.living.provider.registry import register_living_provider

_WSCN_URL = "https://api-ddc-wscn.awtmt.com/market/real"
_WSCN_STOCK_FIELDS = (
    "symbol,prod_code,last_px,open_px,high_px,low_px,preclose_px,"
    "turnover_volume,turnover_value,bid_grp,offer_grp,update_time"
)
_WSCN_INDEX_FIELDS = (
    "symbol,prod_code,last_px,open_px,high_px,low_px,preclose_px,"
    "turnover_volume,turnover_value,update_time"
)


def to_wscn_symbol(symbol: str) -> str:
    """转换为华尔街见闻格式 (上交所用 .SS，深交所用 .SZ，北交所用 .BJ)。"""
    market, code = split_symbol(symbol)
    suffix = "SS" if market == "sh" else market.upper()
    return f"{code}.{suffix}"


def from_wscn_symbol(prod_code: str) -> str:
    """将华尔街见闻代码 (如 '600000.SS') 还原为 'sh.600000'。"""
    return normalize_symbol(prod_code)


def _parse_order_group(raw_grp: Any) -> List[Tuple[float, float]]:
    """解析华尔街见闻五档盘口字符串 ('price,vol_shares,orders,...') -> [(price, vol_lots), ...]"""
    if not isinstance(raw_grp, str) or not raw_grp.strip():
        return []
    tokens = [t for t in raw_grp.split(",") if t != ""]
    levels: List[Tuple[float, float]] = []
    for i in range(0, len(tokens) - 2, 3):
        if len(levels) >= 5:
            break
        px = safe_float(tokens[i])
        vol_lots = safe_float(tokens[i + 1]) / 100.0
        if px > 0 or vol_lots > 0:
            levels.append((px, vol_lots))
    return levels


class _WallstreetcnBaseProvider(BaseAsyncHttpProvider[TFrame]):
    """华尔街见闻批量快照公共内核。"""

    source_name = "wallstreetcn"
    requires_symbols = True
    supports_full_market = False
    default_batch_size = 400
    default_max_concurrency = 6
    default_timeout_seconds = 2.0
    fields_param: str = _WSCN_STOCK_FIELDS

    async def _fetch_batch(self, batch_symbols: Sequence[str]) -> List[TFrame]:
        session = await self._ensure_session()
        prod_codes = ",".join(to_wscn_symbol(sym) for sym in batch_symbols)
        resp = await session.get(
            _WSCN_URL,
            params={"prod_code": prod_codes, "fields": self.fields_param},
            timeout=self.timeout_seconds,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Wallstreetcn HTTP {resp.status_code}")

        payload = resp.json()
        if not isinstance(payload, dict) or payload.get("code") not in (20000, 200):
            raise RuntimeError(
                f"Wallstreetcn API error: {payload.get('code')} {payload.get('message')}"
            )

        data = payload.get("data") or {}
        field_names: List[str] = data.get("fields") or []
        snapshot: Dict[str, Any] = data.get("snapshot") or {}

        frames: List[TFrame] = []
        for raw_code, row in snapshot.items():
            row_map = self._row_to_dict(field_names, row)
            if not row_map:
                continue
            try:
                symbol = from_wscn_symbol(raw_code)
            except ValueError:
                continue
            frame = self._parse_row(symbol, row_map)
            if frame is not None:
                frames.append(frame)
        return frames

    @staticmethod
    def _row_to_dict(field_names: List[str], row: Any) -> Dict[str, Any]:
        if isinstance(row, dict):
            return row
        if isinstance(row, list) and field_names:
            return dict(zip(field_names, row))
        return {}

    def _parse_row(self, symbol: str, row: Dict[str, Any]) -> Optional[TFrame]:
        raise NotImplementedError

    async def fetch_quotes(
        self,
        symbols: Optional[Sequence[str]] = None,
    ) -> List[TFrame]:
        normalized = self._validate_symbols(symbols)
        batches = chunk_sequence(normalized, self.batch_size)
        return await self._gather_batches(batches, self._fetch_batch)


@register_living_provider("wallstreetcn", "ashare.snapshot", market="ashare", domain="snapshot")
class WallstreetcnAShareProvider(_WallstreetcnBaseProvider[AShareSnapshotFrame]):
    """华尔街见闻 A 股个股实时快照驱动。"""

    supported_table = "ashare.snapshot"
    probe_symbols = ("sh.600000",)
    fields_param = _WSCN_STOCK_FIELDS

    def _parse_row(self, symbol: str, row: Dict[str, Any]) -> Optional[AShareSnapshotFrame]:
        raw_ts = row.get("update_time")
        ts_ms = int(raw_ts) * 1000 if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(row.get("last_px"))

        return AShareSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(row.get("open_px")),
            high=safe_float(row.get("high_px")),
            low=safe_float(row.get("low_px")),
            close=price,
            pre_close=safe_float(row.get("preclose_px")),
            volume=safe_float(row.get("turnover_volume")) / 100.0,
            amount=safe_float(row.get("turnover_value")),
            bids=_parse_order_group(row.get("bid_grp")),
            asks=_parse_order_group(row.get("offer_grp")),
        )


@register_living_provider("wallstreetcn", "aindex.snapshot", market="aindex", domain="snapshot")
class WallstreetcnIndexProvider(_WallstreetcnBaseProvider[AIndexSnapshotFrame]):
    """华尔街见闻 A 股指数实时快照驱动。"""

    supported_table = "aindex.snapshot"
    probe_symbols = ("sh.000001",)
    fields_param = _WSCN_INDEX_FIELDS

    def _parse_row(self, symbol: str, row: Dict[str, Any]) -> Optional[AIndexSnapshotFrame]:
        raw_ts = row.get("update_time")
        ts_ms = int(raw_ts) * 1000 if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        timestamp, dt_str, date_str, time_str = build_time_fields_from_ms(ts_ms)
        price = safe_float(row.get("last_px"))

        return AIndexSnapshotFrame(
            symbol=symbol,
            timestamp=timestamp,
            datetime=dt_str,
            date=date_str,
            time=time_str,
            price=price,
            open=safe_float(row.get("open_px")),
            high=safe_float(row.get("high_px")),
            low=safe_float(row.get("low_px")),
            close=price,
            pre_close=safe_float(row.get("preclose_px")),
            volume=safe_float(row.get("turnover_volume")) / 100.0,
            amount=safe_float(row.get("turnover_value")),
        )
