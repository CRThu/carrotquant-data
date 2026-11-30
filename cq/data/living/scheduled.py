"""Living 定时表共享调度内核（统一驱动 events 与 fields）。

- BaseTableSource / TableFetchResult: 通用定时表采集契约；
- EastMoneyScheduledBase: 东财异步限流 + 线程池调度公共基类；
- ScheduledTableRunner: 统一调度器（events 跨日立即清空失效，fields 缓变保留），
  全运行期分级容错、按 retry_interval 冷却重试、绝不 Fast-Fail 阻断服务。
"""

from __future__ import annotations

import asyncio
import json
import time
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from loguru import logger

from cq.data.living.cache import SnapshotCache, now_ms
from cq.data.living.calendar.service import TradeCalendarService
from cq.data.living.config.models import EventConfig, FieldConfig, SourceItemConfig
from cq.data.living.limiter import RateLimiterRegistry
from cq.data.living.model import TableFetchResult
from cq.data.living.storage import SCHEDULED_CATEGORIES
from cq.data.living.utils import atomic_write_json, is_cache_expired, should_refresh_daily_cache
from cq.data.utils.time_utils import ts_to_iso

ScheduledTableConfig = EventConfig | FieldConfig
TableSourceFactory = Callable[[SourceItemConfig, str], "BaseTableSource"]
SnapshotListener = Callable[[str, int], Awaitable[None]]
ScheduledStatusListener = Callable[[str, bool, Optional[str], str], Awaitable[None]]


class BaseTableSource(ABC):
    """定时表（events / fields）采集数据源基类。"""

    name: str = ""

    def __init__(self, config: Optional[SourceItemConfig] = None) -> None:
        self.config = config
        self._stop_event: Optional[asyncio.Event] = None

    def bind_stop_event(self, stop_event: Optional[asyncio.Event]) -> None:
        """绑定运行时停机信号，便于长耗时同步采集提前响应退出。"""
        self._stop_event = stop_event

    def should_stop(self) -> bool:
        return self._stop_event is not None and self._stop_event.is_set()

    @abstractmethod
    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        """拉取指定表在 ``trade_date``（YYYY-MM-DD）的数据。"""


class EastMoneyScheduledBase(BaseTableSource):
    """东财定时表异步采集公共基类（统一限流 + 线程池调度）。"""

    name = "eastmoney"
    _table_schema: Optional[Dict[str, str]] = None

    def _fetch_sync(self, trade_date: str) -> Tuple[List[str], List[Dict[str, Any]]]:
        raise NotImplementedError

    async def fetch(self, table: str, trade_date: str) -> TableFetchResult:
        limiter = RateLimiterRegistry.get(self.name)
        async with limiter.slot():
            cols, rows = await asyncio.to_thread(self._fetch_sync, trade_date)
        return TableFetchResult(
            columns=cols,
            rows=rows,
            source=self.name,
            trade_date=trade_date,
            schema=dict(self._table_schema) if self._table_schema else None,
        )


class ScheduledTableRunner:
    """
    定时表（events / fields）独立调度器。
    """

    def __init__(
        self,
        config: ScheduledTableConfig,
        *,
        kind: str,
        calendar: TradeCalendarService,
        cache: SnapshotCache,
        source_factory: TableSourceFactory,
        on_snapshot: Optional[SnapshotListener] = None,
        on_status: Optional[ScheduledStatusListener] = None,
        storage: Optional[Any] = None,
        idle_sleep_seconds: float = 10.0,
    ) -> None:
        if kind not in SCHEDULED_CATEGORIES:
            raise ValueError(f"ScheduledTableRunner.kind 必须是 'events' 或 'fields'，收到: {kind!r}")

        self.config = config
        self.kind = kind
        self.table = config.table
        self.invalidate_on_new_day = kind == "events"
        self.calendar = calendar
        self.cache = cache
        cal_cfg = getattr(calendar, "config", None)
        self._tz_name = getattr(cal_cfg, "timezone", "Asia/Shanghai")
        self._tz = ZoneInfo(self._tz_name)
        self._source_factory = source_factory
        self._on_snapshot = on_snapshot
        self._on_status = on_status
        self._storage = storage
        self._idle_sleep_seconds = max(0.05, float(idle_sleep_seconds))

        self._sources: List[BaseTableSource] = []
        self._active_source: Optional[str] = None
        self._updated_at: Optional[str] = None
        self._loaded_trade_date: Optional[str] = None
        self._last_attempt_mono: Optional[float] = None
        self._last_save_attempt_mono: Optional[float] = None
        self._last_error: Optional[str] = None
        self._ready: bool = False
        self._pending_save: Optional[TableFetchResult] = None

        self.cache.register_table(self.table, mode=self.kind)

    @property
    def timezone(self) -> str:
        """返回该定时表绑定的市场时区名称。"""
        return self._tz_name

    @property
    def cache_path(self) -> Optional[Path]:
        return Path(self.config.file) if self.config.file else None

    def _today_str(self, now: Optional[datetime] = None) -> str:
        dt = now or datetime.now(self._tz)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=self._tz)
        else:
            dt = dt.astimezone(self._tz)
        return dt.strftime("%Y-%m-%d")

    def open(self) -> None:
        """初始化所有配置的数据源实例（配置非法时在此阶段暴露）。"""
        if self._sources:
            return
        if not self.config.sources:
            raise ValueError(f"定时表 '{self.table}' 未配置任何数据源 (sources)")
        ordered = sorted(self.config.sources, key=lambda s: s.priority)
        self._sources = [self._source_factory(src, self.table) for src in ordered]

    def load_cache(self, *, now: Optional[datetime] = None) -> bool:
        """
        从可选本地 JSON 缓存载入数据：
        - events: 仅当缓存的 trade_date 等于今日时有效，跨日直接丢弃；
        - fields: 未超过 max_stale_days 时载入有效截面。
        """
        path = self.cache_path
        if path is None or not path.is_file():
            return False

        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as exc:
            logger.warning(f"[Living:{self.kind}] 读取缓存失败 ({path}): {exc}")
            return False

        cached_trade_date = data.get("trade_date")
        cached_updated_at = data.get("updated_at")
        rows = data.get("rows") or []
        columns = data.get("columns") or []
        source = data.get("source") or "cache"
        today_str = self._today_str(now)

        if self.invalidate_on_new_day:
            if cached_trade_date != today_str:
                logger.info(
                    f"[Living:{self.kind}] {self.table} 缓存已跨日 "
                    f"(cached={cached_trade_date}, today={today_str})，按强时效策略失效"
                )
                return False
        else:
            max_stale = getattr(self.config, "max_stale_days", 7)
            if is_cache_expired(
                cached_updated_at,
                max_stale,
                self._tz_name,
                now=now,
            ):
                logger.info(f"[Living:{self.kind}] {self.table} 缓存已超过 max_stale_days，等待刷新")
                return False

        if not rows:
            return False

        ts = int(data.get("ts") or now_ms())
        self.cache.replace_rows(
            self.table,
            columns=columns,
            rows=rows,
            source=source,
            ts=ts,
            mode=self.kind,
        )
        self._active_source = source
        self._updated_at = cached_updated_at
        self._loaded_trade_date = cached_trade_date
        self._ready = True
        return True

    def _save_cache(self, result: TableFetchResult, updated_at: str, ts: int) -> None:
        path = self.cache_path
        if path is None:
            return
        payload = {
            "table": self.table,
            "kind": self.kind,
            "source": result.source,
            "trade_date": result.trade_date,
            "updated_at": updated_at,
            "ts": ts,
            "columns": result.columns,
            "rows": result.rows,
        }
        atomic_write_json(path, payload)

    async def _emit_status(self, connected: bool, source: Optional[str], reason: str) -> None:
        if self._on_status is not None:
            await self._on_status(self.table, connected, source, reason)

    def _invalidate_if_new_day(self, today_str: str) -> None:
        """强时效事件表在跨日时立即清空旧数据与昨日错误状态，防止隔夜状态残留。"""
        if not self.invalidate_on_new_day:
            return
        if self._loaded_trade_date is not None and self._loaded_trade_date != today_str:
            self.cache.clear_table(self.table)
            self._loaded_trade_date = None
            self._updated_at = None
            self._last_error = None
            self._ready = False
            logger.info(f"[Living:{self.kind}] {self.table} 已跨日 ({today_str})，清空昨日事件快照")

    async def poll_once(
        self,
        *,
        now: Optional[datetime] = None,
        stop_event: Optional[asyncio.Event] = None,
    ) -> bool:
        """
        执行一次定时检查与按需拉取（不主动抛出异常）。
        返回本次是否成功刷新并发布了新数据。
        """
        today_str = self._today_str(now)
        self._invalidate_if_new_day(today_str)

        now_mono = time.monotonic()
        retry_s = self.config.retry_interval_seconds
        if self._pending_save is not None and self._storage is not None:
            if self._last_save_attempt_mono is None or (now_mono - self._last_save_attempt_mono) >= retry_s:
                self._last_save_attempt_mono = now_mono
                try:
                    await self._storage.save_result(
                        self.table,
                        self._pending_save,
                        kind=self.kind,
                        tz_name=self._tz_name,
                    )
                    self._pending_save = None
                    self._last_error = None
                except Exception as exc:
                    self._last_error = str(exc)
                    logger.error(f"[Living:{self.kind}] {self.table} 补偿写入 Parquet 失败: {exc}")

        if not self.calendar.is_trading_day(now):
            return False

        if not should_refresh_daily_cache(
            self._updated_at,
            self.config.update_at,
            self._tz_name,
            now=now,
            require_cutoff_when_empty=self.invalidate_on_new_day,
        ):
            return False

        if self._last_attempt_mono is not None and (now_mono - self._last_attempt_mono) < retry_s:
            return False
        self._last_attempt_mono = now_mono

        if not self._sources:
            self.open()

        errors: List[str] = []
        empty_sources: List[str] = []
        for src in self._sources:
            src.bind_stop_event(stop_event)
            try:
                result = await src.fetch(self.table, today_str)
            except InterruptedError:
                logger.info(f"[Living:{self.kind}] {self.table} 收到停机信号，中止本轮采集")
                return False
            except Exception as exc:
                errors.append(f"{src.name}: {exc}")
                logger.warning(f"[Living:{self.kind}] {self.table} 源 [{src.name}] 拉取异常: {exc}")
                continue

            if not result.rows:
                empty_sources.append(src.name)
                logger.info(
                    f"[Living:{self.kind}] {self.table} 源 [{src.name}] 今日 ({today_str}) 暂无数据，尝试下一顺位源"
                )
                continue

            ts = now_ms()
            updated_at_str = ts_to_iso(ts, display_tz=self._tz_name)
            self.cache.replace_rows(
                self.table,
                columns=result.columns,
                rows=result.rows,
                source=result.source,
                ts=ts,
                mode=self.kind,
            )
            self._active_source = result.source
            self._updated_at = updated_at_str
            self._loaded_trade_date = result.trade_date or today_str
            self._last_error = None
            self._ready = True

            try:
                self._save_cache(result, updated_at_str, ts)
            except Exception as exc:
                logger.error(f"[Living:{self.kind}] {self.table} 写入本地缓存失败: {exc}")

            if self._storage is not None:
                try:
                    await self._storage.save_result(
                        self.table,
                        result,
                        kind=self.kind,
                        tz_name=self._tz_name,
                    )
                    self._pending_save = None
                except Exception as exc:
                    # 缓存与内存截面已就绪，保留待补偿结果供下轮按 retry_interval 重试落盘
                    self._pending_save = result
                    self._last_error = str(exc)
                    logger.error(f"[Living:{self.kind}] {self.table} 写入 Parquet 失败: {exc}")

            logger.info(
                f"[Living:{self.kind}] {self.table} 已刷新 ({len(result.rows)} rows, source={result.source})"
            )
            if self._on_snapshot is not None:
                await self._on_snapshot(self.table, ts)
            await self._emit_status(True, result.source, "refreshed")
            return True

        if errors and not empty_sources:
            self._last_error = "; ".join(errors)
            logger.error(f"[Living:{self.kind}] {self.table} 本轮全部源失败 (不阻断服务): {self._last_error}")
            await self._emit_status(False, None, self._last_error)
        elif empty_sources:
            logger.info(
                f"[Living:{self.kind}] {self.table} 今日 ({today_str}) 暂无数据 "
                f"(empty={empty_sources})，将在 {self.config.retry_interval} 后重试"
            )
        return False

    async def run(self, stop_event: asyncio.Event) -> None:
        """持续按交易日历与 update_at 定时运行，直到收到停机信号。"""
        while not stop_event.is_set():
            try:
                await self.calendar.ensure_ready(save=True)
                await self.poll_once(stop_event=stop_event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = str(exc)
                logger.error(f"[Living:{self.kind}] {self.table} 调度异常 (已隔离): {exc}")

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._idle_sleep_seconds)
            except asyncio.TimeoutError:
                pass

    def get_status(self) -> Dict[str, Any]:
        """返回当前表运行状态快照，供 health 端点聚合。"""
        row_count, source, ts = self.cache.get_table_meta(self.table)
        return {
            "kind": self.kind,
            "ready": self._ready,
            "active_source": source or self._active_source,
            "row_count": row_count,
            "trade_date": self._loaded_trade_date,
            "updated_at": self._updated_at,
            "last_update_ts": ts,
            "last_error": self._last_error,
        }
