"""盘后定时日线 (ashare.kline.1d) 共享 Schema 与帧转换辅助函数。"""

from __future__ import annotations

from typing import Any, Dict, List, Sequence

from cq.data.living.model import AShareSnapshotFrame, TableFetchResult
from cq.data.living.utils import trade_date_close_ts
from cq.data.utils.time_utils import align_to_day_end, parse_date_to_ts, ts_to_iso

DAILY_KLINE_COLUMNS = [
    "symbol",
    "timestamp",
    "datetime",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "volume",
    "amount",
]

DAILY_KLINE_SCHEMA: Dict[str, str] = {
    "symbol": "String",
    "timestamp": "Int64",
    "datetime": "String",
    "open": "Float64",
    "high": "Float64",
    "low": "Float64",
    "close": "Float64",
    "pre_close": "Float64",
    "volume": "Float64",
    "amount": "Float64",
}


def frames_to_daily_result(
    frames: Sequence[AShareSnapshotFrame],
    *,
    source: str,
    trade_date: str,
    tz_name: str,
) -> TableFetchResult:
    """将全市场快照帧集合标准化为当日收盘 1d 时序结果（严格基于 timestamp 过滤）。"""
    day_start_ts = parse_date_to_ts(trade_date, source_tz=tz_name)
    day_end_ts = align_to_day_end(day_start_ts, display_tz=tz_name)
    ts_ms = trade_date_close_ts(trade_date, tz_name)
    dt_iso = ts_to_iso(ts_ms, display_tz=tz_name)
    rows: List[Dict[str, Any]] = []
    for frame in frames:
        if frame.close <= 0:
            continue
        if frame.timestamp > 0 and not (day_start_ts <= frame.timestamp <= day_end_ts):
            continue
        rows.append(
            {
                "symbol": frame.symbol,
                "timestamp": ts_ms,
                "datetime": dt_iso,
                "open": frame.open,
                "high": frame.high,
                "low": frame.low,
                "close": frame.close,
                "pre_close": frame.pre_close,
                "volume": frame.volume,
                "amount": frame.amount,
            }
        )
    return TableFetchResult(
        columns=list(DAILY_KLINE_COLUMNS),
        rows=rows,
        source=source,
        trade_date=trade_date,
        schema=dict(DAILY_KLINE_SCHEMA),
    )
