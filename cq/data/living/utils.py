"""
cq/data/living/utils.py

Living 模块公共无状态工具集：
- 原子化 JSON 读写（.tmp -> fsync -> os.replace）
- 每日定时刷新判定（基于 update_at 与时区水位线）
"""

from __future__ import annotations

import json
import os
from datetime import datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """原子化写入 JSON 文件，防止中断导致缓存损坏。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)


def parse_update_at(value: Optional[str]) -> Optional[str]:
    """校验并规范化每日刷新时间字符串（如 '9:15' -> '09:15'）。"""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    parts = raw.split(":")
    if len(parts) not in (2, 3):
        raise ValueError(f"Invalid update_at format (expected HH:MM or HH:MM:SS): {value!r}")
    hour = int(parts[0])
    minute = int(parts[1])
    second = int(parts[2]) if len(parts) == 3 else 0
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise ValueError(f"update_at time out of range: {value!r}")
    return f"{hour:02d}:{minute:02d}:{second:02d}" if len(parts) == 3 else f"{hour:02d}:{minute:02d}"


def should_refresh_daily_cache(
    updated_at: Optional[str],
    update_at: Optional[str],
    timezone: str = "Asia/Shanghai",
    *,
    now: Optional[datetime] = None,
) -> bool:
    """
    判断本地日历或标的池缓存是否需要执行每日全量刷新。

    规则:
    - update_at 为 None 时关闭自动刷新，返回 False；
    - 无有效 updated_at（首次无缓存）时返回 True；
    - 当地时间已过今日 update_at 且缓存 updated_at 早于今日 update_at 时返回 True。
    """
    normalized_at = parse_update_at(update_at)
    if normalized_at is None:
        return False
    if not updated_at:
        return True

    tz = ZoneInfo(timezone)
    if now is None:
        now_local = datetime.now(tz)
    elif now.tzinfo is None:
        now_local = now.replace(tzinfo=tz)
    else:
        now_local = now.astimezone(tz)

    try:
        updated_dt = datetime.fromisoformat(updated_at)
        if updated_dt.tzinfo is None:
            updated_dt = updated_dt.replace(tzinfo=tz)
        else:
            updated_dt = updated_dt.astimezone(tz)
    except ValueError:
        return True

    parts = [int(p) for p in normalized_at.split(":")]
    cutoff_time = dt_time(parts[0], parts[1], parts[2] if len(parts) == 3 else 0)
    today_cutoff = datetime.combine(now_local.date(), cutoff_time, tzinfo=tz)

    return now_local >= today_cutoff and updated_dt < today_cutoff


def is_cache_expired(
    updated_at: Optional[str],
    max_stale_days: Optional[int],
    timezone: str = "Asia/Shanghai",
    *,
    now: Optional[datetime] = None,
) -> bool:
    """判断本地缓存是否已超过最大允许陈旧天数 ``max_stale_days``。"""
    if max_stale_days is None:
        return False
    if not updated_at:
        return True

    tz = ZoneInfo(timezone)
    if now is None:
        now_local = datetime.now(tz)
    elif now.tzinfo is None:
        now_local = now.replace(tzinfo=tz)
    else:
        now_local = now.astimezone(tz)

    try:
        updated_dt = datetime.fromisoformat(updated_at)
        if updated_dt.tzinfo is None:
            updated_dt = updated_dt.replace(tzinfo=tz)
        else:
            updated_dt = updated_dt.astimezone(tz)
    except ValueError:
        return True

    return (now_local - updated_dt) > timedelta(days=max_stale_days)
