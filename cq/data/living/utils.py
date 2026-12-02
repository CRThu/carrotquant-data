"""
cq/data/living/utils.py

Living 模块公共无状态工具集：
- 原子化 JSON 读写（.tmp -> fsync -> os.replace）
- 每日定时刷新判定（基于 update_at 与时区水位线）
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple
from zoneinfo import ZoneInfo

from curl_cffi.requests import AsyncSession
from cq.data.logger import get_logger

logger = get_logger(__name__)


class AsyncHttpSessionMixin:
    """基于 curl_cffi.AsyncSession 的轻量异步 HTTP 会话复用混入类。"""

    impersonate: Optional[str] = "chrome"
    http_version: Optional[Any] = None
    timeout_seconds: float = 5.0

    def _init_http_session(self, session: Optional[AsyncSession] = None) -> None:
        self._external_session = session is not None
        self._session: Optional[AsyncSession] = session

    async def open(self) -> None:
        if self._session is None:
            kwargs: Dict[str, Any] = {"timeout": self.timeout_seconds}
            if self.impersonate:
                kwargs["impersonate"] = self.impersonate
            if self.http_version is not None:
                kwargs["http_version"] = self.http_version
            self._session = AsyncSession(**kwargs)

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


async def run_cached_refresh(
    *,
    is_loaded: bool,
    load_fn: Callable[[], bool],
    is_valid_fn: Callable[[], bool],
    needs_refresh_fn: Callable[[], bool],
    sync_fn: Callable[[], Awaitable[Any]],
    last_attempt_mono: Optional[float],
    retry_seconds: float,
    tag: str,
    on_error: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, Optional[float]]:
    """
    通用缓存与顺位同步冷却状态机（供 TradeCalendarService 与 SymbolPoolService 共用）。
    返回 ``(did_sync, next_attempt_mono)``。
    """
    if not is_loaded:
        load_fn()
    has_valid_cache = is_valid_fn()
    if not (needs_refresh_fn() or not has_valid_cache):
        return False, last_attempt_mono

    now_mono = time.monotonic()
    if (
        has_valid_cache
        and last_attempt_mono is not None
        and (now_mono - last_attempt_mono) < retry_seconds
    ):
        return False, last_attempt_mono

    try:
        await sync_fn()
        return True, None
    except Exception as exc:
        if on_error is not None:
            on_error(str(exc))
        if not has_valid_cache:
            raise
        logger.error(
            f"[{tag}] 例行刷新失败，继续沿用本地旧缓存 "
            f"(将在 {retry_seconds:.0f}s 后重试): {exc}"
        )
        return False, now_mono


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
    require_cutoff_when_empty: bool = False,
) -> bool:
    """
    判断本地日历、标的池或定时表缓存是否需要执行每日全量刷新。

    规则:
    - update_at 为 None 时关闭自动刷新，返回 False；
    - 无有效 updated_at（首次无缓存）时：
      - 默认（require_cutoff_when_empty=False）立即返回 True（适用于基础维度表）；
      - 若 require_cutoff_when_empty=True（适用于盘后强时效事件表），仅在到达今日 update_at 后返回 True；
    - 当地时间已过今日 update_at 且缓存 updated_at 早于今日 update_at 时返回 True。
    """
    normalized_at = parse_update_at(update_at)
    if normalized_at is None:
        return False

    tz = ZoneInfo(timezone)
    if now is None:
        now_local = datetime.now(tz)
    elif now.tzinfo is None:
        now_local = now.replace(tzinfo=tz)
    else:
        now_local = now.astimezone(tz)

    parts = [int(p) for p in normalized_at.split(":")]
    cutoff_time = dt_time(parts[0], parts[1], parts[2] if len(parts) == 3 else 0)
    today_cutoff = datetime.combine(now_local.date(), cutoff_time, tzinfo=tz)

    if not updated_at:
        return now_local >= today_cutoff if require_cutoff_when_empty else True

    try:
        updated_dt = datetime.fromisoformat(updated_at)
        if updated_dt.tzinfo is None:
            updated_dt = updated_dt.replace(tzinfo=tz)
        else:
            updated_dt = updated_dt.astimezone(tz)
    except ValueError:
        return now_local >= today_cutoff if require_cutoff_when_empty else True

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


def trade_date_close_ts(trade_date: str, tz_name: str = "Asia/Shanghai") -> int:
    """将 YYYY-MM-DD 交易日对齐至市场收盘时间 (15:00:00) 的 UTC 毫秒时间戳。"""
    dt = datetime.strptime(trade_date[:10], "%Y-%m-%d").replace(
        hour=15, minute=0, second=0, microsecond=0, tzinfo=ZoneInfo(tz_name)
    )
    return int(dt.timestamp() * 1000)
