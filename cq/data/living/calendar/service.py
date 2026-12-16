"""
cq/data/living/calendar/service.py

交易日历顺位回退更新、原子化本地 JSON 缓存与 O(1) 内存时段判定服务。
遵循单一活动源原则：按配置顺位依次请求，主力源成功即采信返回，异常时自动顺位回退。
"""

from __future__ import annotations

import json
import os
import time
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Union
from zoneinfo import ZoneInfo

from cq.data.logger import get_logger

logger = get_logger(__name__)

from cq.data.config.models import ProxyConfig
from cq.data.living.calendar.base import BaseCalendarSource
from cq.data.living.calendar.sources import CalendarSourceRegistry
from cq.data.living.config.models import CalendarConfig
from cq.data.living.utils import atomic_write_json, run_cached_refresh, should_refresh_daily_cache
from cq.data.utils.time_utils import ts_to_iso


class TradeCalendarService:
    """
    通用市场交易日历服务：
    - sync(): 严格遵循 CalendarConfig.sources 优先级顺位拉取，成功即止，故障时自动顺位回退，并原子落盘至本地 JSON；
    - 运行期纯内存 O(1) 查询交易日与开盘时段 (支持跨日夜盘与多时区)。
    """

    def __init__(
        self,
        config: Optional[CalendarConfig] = None,
        *,
        sources: Optional[Sequence[BaseCalendarSource]] = None,
        market: str = "cn_stock",
        refresh_retry_seconds: Optional[float] = None,
        proxy_config: Optional[ProxyConfig] = None,
    ):
        if config is None:
            raise ValueError("TradeCalendarService requires an explicit CalendarConfig with timezone")
        self.config = config
        self.market = market
        self._proxy_config = proxy_config
        self._tz = ZoneInfo(self.config.timezone)
        self._explicit_sources = list(sources) if sources is not None else None
        retry_val = self.config.retry_interval_seconds if refresh_retry_seconds is None else refresh_retry_seconds
        self._refresh_retry_seconds = max(0.0, float(retry_val))
        self._last_refresh_attempt_mono: Optional[float] = None
        self._trading_days_set: Set[str] = set()
        self._trading_days_sorted: List[str] = []
        self._covered_start: Optional[str] = None
        self._covered_end: Optional[str] = None
        self._active_source: Optional[str] = None
        self._updated_at: Optional[str] = None
        self._last_error: Optional[str] = None

    @property
    def cache_path(self) -> Path:
        return Path(self.config.file)

    @property
    def trading_days(self) -> List[str]:
        return list(self._trading_days_sorted)

    @property
    def active_source(self) -> Optional[str]:
        return self._active_source

    def _set_trading_days(
        self,
        days: Sequence[str],
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> None:
        sorted_days = sorted({str(d).strip() for d in days if str(d).strip()})
        self._trading_days_sorted = sorted_days
        self._trading_days_set = set(sorted_days)
        self._covered_start = start_date or (sorted_days[0] if sorted_days else None)
        self._covered_end = end_date or (sorted_days[-1] if sorted_days else None)

    def load(self) -> bool:
        """从本地 JSON 缓存载入交易日历；文件不存在时返回 False。"""
        path = self.cache_path
        if not path.is_file():
            return False
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        days = data.get("trading_days") or []
        self._active_source = data.get("source")
        self._updated_at = data.get("updated_at")
        self._set_trading_days(
            days,
            start_date=data.get("start_date"),
            end_date=data.get("end_date"),
        )
        return True

    def _is_within_coverage(self, now: Optional[datetime] = None) -> bool:
        """检查当前日期是否处于已加载日历的 ``[start_date, end_date]`` 覆盖范围内。"""
        if not (self._trading_days_sorted and self._covered_start and self._covered_end):
            return False
        today_str = self._to_date_str(now)
        return self._covered_start <= today_str <= self._covered_end

    def is_cache_valid(self, now: Optional[datetime] = None) -> bool:
        """判断本地日历缓存是否有效（非空且覆盖当前日期）。"""
        return self._is_within_coverage(now=now)

    def needs_refresh(self, now: Optional[datetime] = None) -> bool:
        """基于覆盖区间与 update_at 判断本地日历缓存是否需要执行刷新。"""
        if not self._is_within_coverage(now=now):
            return True
        return should_refresh_daily_cache(
            self._updated_at,
            self.config.update_at,
            self.config.timezone,
            now=now,
        )

    async def ensure_ready(
        self,
        *,
        save: bool = True,
        now: Optional[datetime] = None,
        respect_cooldown: bool = True,
    ) -> bool:
        """
        确保本地日历已加载且在有效期内；需要刷新时自动执行同步，返回是否触发了同步。
        无有效缓存或已超出覆盖范围时，全源失败直接抛错；有效期内例行刷新失败打 error 日志并按冷却间隔重试。
        """
        did_sync, self._last_refresh_attempt_mono = await run_cached_refresh(
            is_loaded=bool(self._trading_days_sorted),
            load_fn=self.load,
            is_valid_fn=lambda: self.is_cache_valid(now=now),
            needs_refresh_fn=lambda: self.needs_refresh(now=now),
            sync_fn=lambda: self.sync(save=save),
            last_attempt_mono=self._last_refresh_attempt_mono if respect_cooldown else None,
            retry_seconds=self._refresh_retry_seconds if respect_cooldown else 0.0,
            tag=f"Calendar:{self.market}",
            on_error=lambda err: setattr(self, "_last_error", err),
        )
        return did_sync

    async def sync(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        *,
        save: bool = True,
    ) -> Dict[str, Any]:
        """
        按配置顺位优先级依次请求日历源；首个健康返回非空结果即采信并停止继续请求。
        默认拉取当前年份全年 ('YYYY-01-01' 至 'YYYY-12-31')。
        """
        now_local = datetime.now(self._tz)
        s_date = start_date or f"{now_local.year:04d}-01-01"
        e_date = end_date or f"{now_local.year:04d}-12-31"

        if self._explicit_sources is not None:
            ordered_sources = list(self._explicit_sources)
            should_close = False
        else:
            sorted_cfgs = sorted(self.config.sources, key=lambda c: c.priority)
            create_kwargs = (
                {"proxy_config": self._proxy_config} if self._proxy_config is not None else {}
            )
            ordered_sources = [
                CalendarSourceRegistry.create(cfg, **create_kwargs)
                for cfg in sorted_cfgs
            ]
            should_close = True

        if not ordered_sources:
            raise ValueError("CalendarConfig.sources must not be empty")

        errors: List[str] = []
        chosen_name: Optional[str] = None
        chosen_map: Dict[str, bool] = {}

        for src in ordered_sources:
            try:
                if should_close:
                    async with src:
                        day_map = await src.fetch_range(s_date, e_date)
                else:
                    day_map = await src.fetch_range(s_date, e_date)

                if not day_map:
                    raise RuntimeError("Empty calendar response")

                chosen_name = src.name
                chosen_map = day_map
                break
            except Exception as exc:
                errors.append(f"{src.name}: {exc}")
                logger.warning(f"[Calendar] 源 '{src.name}' 拉取失败，尝试下一顺位备源: {exc}")

        if chosen_name is None:
            err_msg = f"All calendar sources failed: {errors}"
            self._last_error = err_msg
            raise RuntimeError(err_msg)

        if not self._trading_days_sorted and self.cache_path.is_file():
            self.load()

        self._active_source = chosen_name
        self._last_error = None
        fetched_days = [d for d, is_open in sorted(chosen_map.items()) if is_open]
        # 保留历史缓存中落在本次区间 [s_date, e_date] 之外的交易日，仅覆盖刷新当前区间，避免跨年丢失上年末数据
        preserved_days = [d for d in self._trading_days_sorted if d < s_date or d > e_date]
        merged_days = sorted({*preserved_days, *fetched_days})
        merged_start = min(self._covered_start, s_date) if self._covered_start else s_date
        merged_end = max(self._covered_end, e_date) if self._covered_end else e_date
        self._set_trading_days(merged_days, start_date=merged_start, end_date=merged_end)

        updated_at = ts_to_iso(
            int(datetime.now(self._tz).timestamp() * 1000),
            self.config.timezone,
        )
        self._updated_at = updated_at
        payload = {
            "version": 1,
            "market": self.market,
            "timezone": self.config.timezone,
            "updated_at": updated_at,
            "source": chosen_name,
            "start_date": merged_start,
            "end_date": merged_end,
            "total_trading_days": len(merged_days),
            "trading_days": merged_days,
        }
        if save:
            atomic_write_json(self.cache_path, payload)
        return payload

    def _to_date_str(self, target: Optional[Union[date, datetime, str]]) -> str:
        if target is None:
            return datetime.now(self._tz).strftime("%Y-%m-%d")
        if isinstance(target, datetime):
            dt = target.astimezone(self._tz) if target.tzinfo else target.replace(tzinfo=self._tz)
            return dt.strftime("%Y-%m-%d")
        if isinstance(target, date):
            return target.strftime("%Y-%m-%d")
        return str(target).strip()[:10]

    def is_trading_day(self, target: Optional[Union[date, datetime, str]] = None) -> bool:
        """O(1) 判断目标日期是否为交易日。"""
        return self._to_date_str(target) in self._trading_days_set

    def is_in_session(self, dt: Optional[datetime] = None) -> bool:
        """
        判断给定时刻是否处于配置开盘时段内 (支持跨日夜盘)。
        - 常规时段 (start <= end): 要求当日是交易日且 start <= time <= end；
        - 跨日夜盘 (end < start):
          - time >= start: 要求当日是交易日；
          - time <= end: 要求前一个自然日是交易日 (夜盘延续)。
        """
        if dt is None:
            local_dt = datetime.now(self._tz)
        elif dt.tzinfo is None:
            local_dt = dt.replace(tzinfo=self._tz)
        else:
            local_dt = dt.astimezone(self._tz)

        today_str = local_dt.strftime("%Y-%m-%d")
        prev_str = (local_dt.date() - timedelta(days=1)).strftime("%Y-%m-%d")
        cur_time = local_dt.strftime("%H:%M:%S")

        for sess in self.config.parsed_sessions:
            if not sess.cross_midnight:
                if today_str in self._trading_days_set and sess.start <= cur_time <= sess.end:
                    return True
            else:
                if cur_time >= sess.start and today_str in self._trading_days_set:
                    return True
                if cur_time <= sess.end and prev_str in self._trading_days_set:
                    return True
        return False

    def get_trading_days(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> List[str]:
        """按可选起止日期过滤返回已加载的交易日列表。"""
        days = self._trading_days_sorted
        if start_date:
            idx = bisect_left(days, start_date)
            days = days[idx:]
        if end_date:
            idx = bisect_right(days, end_date)
            days = days[:idx]
        return list(days)

    def get_next_trading_day(
        self,
        target: Optional[Union[date, datetime, str]] = None,
    ) -> Optional[str]:
        """返回严格晚于 target 的下一个交易日。"""
        d_str = self._to_date_str(target)
        idx = bisect_right(self._trading_days_sorted, d_str)
        if idx < len(self._trading_days_sorted):
            return self._trading_days_sorted[idx]
        return None

    def get_prev_trading_day(
        self,
        target: Optional[Union[date, datetime, str]] = None,
    ) -> Optional[str]:
        """返回严格早于 target 的上一个交易日。"""
        d_str = self._to_date_str(target)
        idx = bisect_left(self._trading_days_sorted, d_str)
        if idx > 0:
            return self._trading_days_sorted[idx - 1]
        return None

    def seconds_until_next_session(
        self,
        dt: Optional[datetime] = None,
        *,
        max_sleep: float = 60.0,
    ) -> float:
        """
        计算距离下一个开盘时段的等待秒数（以 ``max_sleep`` 封顶防止时钟跳变或日历动态刷新漏检）。
        若当前已在交易时段内，返回 0.0。
        """
        if dt is None:
            local_dt = datetime.now(self._tz)
        elif dt.tzinfo is None:
            local_dt = dt.replace(tzinfo=self._tz)
        else:
            local_dt = dt.astimezone(self._tz)

        if self.is_in_session(local_dt):
            return 0.0

        cap = max(0.05, float(max_sleep))
        sessions = self.config.parsed_sessions
        if not sessions or not self._trading_days_sorted:
            return cap

        today_str = local_dt.strftime("%Y-%m-%d")
        candidate_days: List[str] = []
        if today_str in self._trading_days_set:
            candidate_days.append(today_str)
        next_day = self.get_next_trading_day(today_str)
        if next_day is not None:
            candidate_days.append(next_day)

        best_delta: Optional[float] = None
        for day_str in candidate_days:
            day_date = date.fromisoformat(day_str)
            for sess in sessions:
                hh, mm, ss = (int(x) for x in sess.start.split(":"))
                open_dt = datetime(
                    day_date.year, day_date.month, day_date.day,
                    hh, mm, ss, tzinfo=self._tz,
                )
                delta = (open_dt - local_dt).total_seconds()
                if delta > 0 and (best_delta is None or delta < best_delta):
                    best_delta = delta

        if best_delta is None:
            return cap
        return min(cap, max(0.05, best_delta))

    def get_status(self) -> Dict[str, Any]:
        """返回交易日历健康状态摘要（供 LivingRuntime.get_health 聚合）。"""
        return {
            "source": self._active_source,
            "total_days": len(self._trading_days_sorted),
            "is_trading_day": self.is_trading_day(),
            "in_session": self.is_in_session(),
            "valid": self.is_cache_valid(),
            "updated_at": self._updated_at,
            "last_error": self._last_error,
        }
