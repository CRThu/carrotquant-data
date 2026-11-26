"""
cq/data/living/provider/_utils.py

Living 行情驱动公共无状态辅助工具：
- 标准代码解析与腾讯/新浪紧凑格式互转 (sh.600000 <-> sh600000)
- 时区时间字段构造 (基于 zoneinfo 与 cq.data.utils.time_utils)
- 安全数值转换、序列分片与响应字节解码
"""

from __future__ import annotations

import time
from typing import Any, List, Optional, Sequence, Tuple, TypeVar
from zoneinfo import ZoneInfo

from cq.data.utils.time_utils import ts_to_iso, ts_to_str

SH_TZ = ZoneInfo("Asia/Shanghai")
T = TypeVar("T")


def split_symbol(symbol: str) -> Tuple[str, str]:
    """
    解析标准代码或紧凑代码为 (market, code) 小写元组。
    支持: 'sh.600000', 'SH600000', '600000.SS', '600000.SH', 'sz.000001', 'bj.832000'
    """
    raw = symbol.strip()
    if not raw:
        raise ValueError("Empty symbol")

    lower = raw.lower()
    if "." in lower:
        left, right = lower.split(".", 1)
        if left in ("sh", "sz", "bj") and right:
            return left, right
        if right in ("sh", "ss"):
            return "sh", left
        if right in ("sz", "bj"):
            return right, left

    if len(lower) > 2 and lower[:2] in ("sh", "sz", "bj"):
        return lower[:2], lower[2:]

    raise ValueError(f"Unsupported symbol format: {symbol}")


def normalize_symbol(symbol: str) -> str:
    """归一化为标准内部格式 (如 'sh.600000')。"""
    market, code = split_symbol(symbol)
    return f"{market}.{code}"


def to_compact_symbol(symbol: str) -> str:
    """转换为腾讯/新浪紧凑格式 (如 'sh600000')。"""
    market, code = split_symbol(symbol)
    return f"{market}{code}"


def from_compact_symbol(compact: str) -> str:
    """将 'sh600000' 还原为 'sh.600000'。"""
    return normalize_symbol(compact)


def safe_float(val: Any, default: float = 0.0) -> float:
    """安全将行情字段转为 float，兼容 '-', '', None 等空值占位符。"""
    if val is None or val == "" or val == "-":
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def chunk_sequence(items: Sequence[T], size: int) -> List[List[T]]:
    """按固定容量切分序列。"""
    if size <= 0:
        raise ValueError(f"Chunk size must be positive, got {size}")
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def build_time_fields_from_ms(
    ts_ms: Optional[int],
    tz: ZoneInfo = SH_TZ,
) -> Tuple[int, str, str, str]:
    """
    由 UTC 毫秒戳构造标准四时间字段: (timestamp, datetime_iso, date, time)。
    若未提供有效时间戳，取当前系统时钟。
    """
    effective_ms = int(ts_ms) if ts_ms and ts_ms > 0 else int(time.time() * 1000)
    tz_name = tz.key if hasattr(tz, "key") else "Asia/Shanghai"
    iso_dt = ts_to_iso(effective_ms, display_tz=tz_name)
    date_str = ts_to_str(effective_ms, fmt="%Y-%m-%d", display_tz=tz_name)
    time_str = ts_to_str(effective_ms, fmt="%H:%M:%S", display_tz=tz_name)
    return effective_ms, iso_dt, date_str, time_str


def decode_response_text(resp: Any, encoding: str = "utf-8") -> str:
    """安全解码 HTTP 响应文本，优先使用字节 content 按目标编码解码。"""
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)) and content:
        return bytes(content).decode(encoding, errors="replace")
    text = getattr(resp, "text", "")
    return text if isinstance(text, str) else ""
