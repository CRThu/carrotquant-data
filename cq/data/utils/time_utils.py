from datetime import datetime, timedelta
from typing import Any, List, Optional, Tuple
from zoneinfo import ZoneInfo

DEFAULT_TIMEZONE = "UTC"
DAY_MS = 86_400 * 1000
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=ZoneInfo("UTC"))


def ts_to_str(ts_ms: Optional[int], fmt: str = "%Y-%m-%d", display_tz: str = DEFAULT_TIMEZONE) -> str:
    """
    通用毫秒戳转字符串工具。
    支持自定义 format 和动态时区。

    Args:
        ts_ms: UTC 0 毫秒戳
        fmt: 时间格式字符串
        display_tz: 目标时区名称 (IANA 格式，默认 UTC)
    """
    if ts_ms is None:
        return ""
    try:
        dt = datetime.fromtimestamp(ts_ms / 1000, tz=ZoneInfo(display_tz))
        # 针对毫秒的处理：若 format 包含 %f，截断到 3 位
        result = dt.strftime(fmt)
        if ".%f" in fmt:
            return result[:-3]
        return result
    except (ValueError, OSError, OverflowError):
        return "1970-01-01"


def ts_to_iso(ts_ms: Optional[int], display_tz: str = DEFAULT_TIMEZONE) -> str:
    """
    将 UTC 0 毫秒戳转换为 ISO8601 字符串，包含时区偏移。

    Args:
        ts_ms: UTC 0 毫秒戳
        display_tz: 目标时区名称 (IANA 格式，默认 UTC)

    Returns:
        ISO8601 字符串，如 "2024-01-01T00:00:00.000+00:00"
    """
    if ts_ms is None:
        return ""
    try:
        # 基于 UTC 纪元加减避免 Windows CRT fromtimestamp 对 1970 年前负时间戳抛 OSError
        dt = (_EPOCH_UTC + timedelta(milliseconds=ts_ms)).astimezone(ZoneInfo(display_tz))
        return dt.isoformat(timespec="milliseconds")
    except (ValueError, OSError, OverflowError):
        return ""


def align_to_day_start(ts_ms: Optional[int], display_tz: str = DEFAULT_TIMEZONE) -> int:
    """
    将时间戳向下对齐到指定时区当天 00:00:00.000。
    确保 Provider 无论是否按天截断，都能拿到完整的一天数据。
    """
    if ts_ms is None:
        return 0
    try:
        dt = datetime.fromtimestamp(ts_ms / 1000, tz=ZoneInfo(display_tz))
        day_start = dt.replace(hour=0, minute=0, second=0, microsecond=0)
        return int(day_start.timestamp() * 1000)
    except (ValueError, OSError, OverflowError):
        return ts_ms


def align_to_day_end(ts_ms: Optional[int], display_tz: str = DEFAULT_TIMEZONE) -> int:
    """
    将时间戳向上对齐到指定时区当天 23:59:59.999。
    确保 Provider 无论是否按天截断，都能拿到完整的一天数据。
    """
    if ts_ms is None:
        return 0
    try:
        dt = datetime.fromtimestamp(ts_ms / 1000, tz=ZoneInfo(display_tz))
        day_end = dt.replace(hour=23, minute=59, second=59, microsecond=999000)
        return int(day_end.timestamp() * 1000)
    except (ValueError, OSError, OverflowError):
        return ts_ms


def _parse_iso_datetime(text: str, source_tz: str) -> datetime:
    """解析 YYYY-MM-DD 或带时间/偏移的 ISO8601 字符串为时区感知的 datetime。"""
    if len(text) == 10:
        return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=ZoneInfo(source_tz))
    # 兼容带 'Z' 或 '+HH:MM' 偏移的完整 ISO8601 字符串，但拒绝非 ISO 分隔符如 '2024/01/01'
    if "-" not in text[:10]:
        raise ValueError(f"Unsupported date format: {text}")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo(source_tz))
    return dt


def parse_date_to_ts(date_val: Any, source_tz: str = DEFAULT_TIMEZONE) -> int:
    """
    通用日期解析：支持 yyyy-mm-dd / ISO8601 字符串或毫秒级整数。
    将无偏移输入日期视为指定时区的挂钟时间，返回对应的 UTC 0 毫秒戳。

    Args:
        date_val: 日期值 (yyyy-mm-dd / ISO8601 字符串或毫秒级整数)
        source_tz: 输入日期的时区名称 (IANA 格式，默认 UTC)

    Returns:
        UTC 0 毫秒戳
    """
    if isinstance(date_val, int):
        return max(0, date_val)
    if isinstance(date_val, str):
        text = date_val.strip()
        if not text:
            return 0
        dt = _parse_iso_datetime(text, source_tz)
        return max(0, int(dt.timestamp() * 1000))
    raise ValueError(f"Unsupported date format: {date_val}")


def ts_to_ymd(ts_ms: int, tz: str = DEFAULT_TIMEZONE) -> Tuple[int, int, int]:
    """将毫秒时间戳转换到指定时区（默认 UTC 0）下的 (year, month, day) 元组。"""
    dt = datetime.fromtimestamp(max(0, ts_ms) / 1000, tz=ZoneInfo(tz))
    return (dt.year, dt.month, dt.day)


def parse_date_to_ymd(
    date_val: Any,
    source_tz: str = DEFAULT_TIMEZONE,
    target_tz: Optional[str] = None,
) -> Optional[Tuple[int, int, int]]:
    """
    统一将外部日期输入（'YYYY-MM-DD' / 带偏移 ISO 字符串 / 毫秒时间戳）归一化为 (year, month, day) 日历元组。
    若指定 target_tz（如 'UTC'），会先按 source_tz（或字符串自带偏移）解析为绝对时刻再投影到 target_tz。
    """
    if date_val is None:
        return None
    if isinstance(date_val, str):
        text = date_val.strip()
        if not text:
            return None
        try:
            dt = _parse_iso_datetime(text, source_tz)
        except ValueError:
            return None
        if target_tz is not None:
            dt = dt.astimezone(ZoneInfo(target_tz))
        return (dt.year, dt.month, dt.day)
    if isinstance(date_val, int):
        try:
            return ts_to_ymd(date_val, tz=target_tz or source_tz)
        except (ValueError, OSError, OverflowError):
            return None
    return None


def date_bounds_to_utc_ymds(
    start_date: Any = None,
    end_date: Any = None,
    *,
    source_tz: str = DEFAULT_TIMEZONE,
) -> Tuple[Optional[Tuple[int, int, int]], Optional[Tuple[int, int, int]]]:
    """将指定时区的起止日期边界投影为 UTC 0 下的 (start_ymd, end_ymd) 元组对。"""
    s_ymd = ts_to_ymd(parse_date_to_ts(start_date, source_tz=source_tz), tz="UTC") if start_date is not None else None
    e_ymd = (
        ts_to_ymd(align_to_day_end(parse_date_to_ts(end_date, source_tz=source_tz), display_tz=source_tz), tz="UTC")
        if end_date is not None
        else None
    )
    return s_ymd, e_ymd


def local_day_to_utc_ymds(
    date_val: str,
    *,
    source_tz: str = DEFAULT_TIMEZONE,
) -> List[Tuple[int, int, int]]:
    """将指定时区的单个本地自然日映射为对应的 UTC 0 日历元组列表（同日 1 个，跨 UTC 零点 2 个）。"""
    text = date_val.strip()[:10]
    if not text:
        return []
    s_ymd, e_ymd = date_bounds_to_utc_ymds(text, text, source_tz=source_tz)
    if s_ymd is None:
        return []
    return [s_ymd] if e_ymd is None or s_ymd == e_ymd else [s_ymd, e_ymd]